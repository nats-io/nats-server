// Copyright 2022-2026 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"bytes"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
)

const (
	AuthCalloutSubject    = "$SYS.REQ.USER.AUTH"
	AuthRequestSubject    = "nats-authorization-request"
	AuthRequestXKeyHeader = "Nats-Server-Xkey"

	// Auth callout replies are sent to the server's response inboxes.
	authCalloutReplySubjects = "$SYS._INBOX.>"
)

func titleCase(m string) string {
	r := []rune(m)
	if len(r) == 0 {
		return _EMPTY_
	}
	return string(append([]rune{unicode.ToUpper(r[0])}, r[1:]...))
}

// Process a callout on this client's behalf.
func (s *Server) processClientOrLeafCallout(c *client, opts *Options, proxyRequired, trustedProxy bool, ujwt string) (authorized bool, errStr string) {
	isOperatorMode := s.trustedKeys != nil

	// this is the account the user connected in, or the one running the callout
	var acc *Account
	if !isOperatorMode && opts.AuthCallout != nil && opts.AuthCallout.Account != _EMPTY_ {
		aname := opts.AuthCallout.Account
		var err error
		acc, err = s.LookupAccount(aname)
		if err != nil {
			errStr = fmt.Sprintf("No valid account %q for auth callout request: %v", aname, err)
			s.Warnf(errStr)
			return false, errStr
		}
	} else {
		acc = c.acc
	}
	if acc == nil {
		// FIX for https://github.com/nats-io/nats-server/issues/7841
		// hand rolled creds on leafnode became crasher here
		errStr = fmt.Sprintf("%s not mapped to a callout account", c.kindString())
		s.Warnf(errStr)
		return false, errStr
	}

	// Check if we have been requested to encrypt.
	var xkp nkeys.KeyPair
	var xkey string
	var pubAccXKey string
	if !isOperatorMode && opts.AuthCallout != nil && opts.AuthCallout.XKey != _EMPTY_ {
		pubAccXKey = opts.AuthCallout.XKey
	} else if isOperatorMode {
		pubAccXKey = acc.externalAuthXKey()
	}
	// If set grab server's matching xkey keypair and public key (X25519 or X-Wing).
	if pubAccXKey != _EMPTY_ {
		// These are only set on creation, so lock not needed.
		if xkp, xkey = s.serverXKeyFor(pubAccXKey); xkp == nil {
			errStr = fmt.Sprintf("auth callout not available for account %q", acc.Name)
			s.Warnf(errStr)
			return false, errStr
		}
	}

	// Determine request signing mode (classical Ed25519 compatibility vs PQ) and
	// target request subject before subscribing so response verification binds
	// strictly to the exact server ID sent in this request.
	nowUnix := time.Now().UTC().Unix()
	var useClassical bool
	var jwtSub string
	var rolledCompat bool
	var compatTrustExp int64
	if !isOperatorMode && opts.AuthCallout != nil {
		jwtSub = canonicalKeyID(opts.AuthCallout.Issuer)
		useClassical = nkeys.Algorithm(pubAccXKey) != nkeys.AlgXWingMLDSA44 &&
			nkeys.Algorithm(opts.AuthCallout.Issuer) == nkeys.AlgEd25519
	} else {
		useClassical, jwtSub, rolledCompat, compatTrustExp = acc.classicalAuthCalloutCompat(nowUnix)
		// If the account rolled over to PQ and allowed_algorithms disallows Ed25519,
		// cut over immediately to PQ mode rather than failing a rolled PQ account.
		if useClassical && rolledCompat && !s.isKeyAlgorithmAllowed(nkeys.AlgEd25519) {
			useClassical = false
			jwtSub = acc.currentSubject()
			rolledCompat = false
			compatTrustExp = 0
		} else if useClassical && rolledCompat {
			s.warnAuthCalloutCompat(acc, jwtSub, compatTrustExp, pubAccXKey, "account rolled over")
		}
	}
	reqKP, reqServerID, err := s.authCalloutSigner(useClassical)
	if err != nil {
		errStr = fmt.Sprintf("Auth callout not available for account %q: %v", acc.Name, err)
		s.Warnf(errStr)
		return false, errStr
	}

	// Create a one-time classical Ed25519 keypair for the user. We will expect its
	// canonical ID in the signed response to prevent replay attacks while staying
	// compact and compatible with both classical and post-quantum callout services.
	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	pub, _ := ukp.ID()

	// Shutdown() stops eventing before it closes the listeners, so a client can
	// get here after the system account is gone.
	s.mu.RLock()
	if s.sys == nil {
		s.mu.RUnlock()
		errStr = "Authorization callout not available, eventing shut down"
		s.Debugf(errStr)
		return false, errStr
	}
	reply := s.newRespInbox()
	s.mu.RUnlock()
	respCh := make(chan string, 1)
	var replied atomic.Bool

	decodeResponse := func(rc *client, rmsg []byte, acc *Account) (*jwt.UserClaims, int64, string, error) {
		account := acc.Name
		_, msg := rc.msgParts(rmsg)

		// This signals not authorized.
		// Since this is an account subscription will always have "\r\n".
		if len(msg) <= LEN_CR_LF {
			return nil, 0, _EMPTY_, fmt.Errorf("auth callout violation: %q on account %q", "no reason supplied", account)
		}
		// Strip trailing CRLF.
		msg = msg[:len(msg)-LEN_CR_LF]
		// If we sent an encrypted request the response could be encrypted as well.
		// we are expecting the input to be `eyJ` if it is a JWT
		if xkp != nil && len(msg) > 0 && !bytes.HasPrefix(msg, []byte(jwtPrefix)) {
			var err error
			msg, err = xkp.Open(msg, pubAccXKey)
			if err != nil {
				return nil, 0, _EMPTY_, fmt.Errorf("error decrypting auth callout response on account %q: %v", account, err)
			}
		}

		verifyOpts := s.verifyOptions()
		var resolveRespKey jwt.KeyResolver
		if isOperatorMode {
			resolveRespKey = acc.resolveKey
		} else if opts.AuthCallout != nil && opts.AuthCallout.Issuer != _EMPTY_ {
			expectedIssuer := opts.AuthCallout.Issuer
			expectedID := canonicalKeyID(expectedIssuer)
			resolveRespKey = func(issuerID string) (string, bool) {
				if issuerID == expectedID {
					return expectedIssuer, true
				}
				return _EMPTY_, false
			}
		}

		respClaims, err := jwt.DecodeWithResolver(string(msg), resolveRespKey, verifyOpts...)
		if err != nil {
			if errors.Is(err, jwt.ErrUnknownIssuer) {
				return nil, 0, _EMPTY_, errors.New("auth callout signing key is unknown")
			}
			return nil, 0, _EMPTY_, err
		}
		cr, ok := respClaims.(*jwt.AuthorizationResponseClaims)
		if !ok {
			return nil, 0, _EMPTY_, errors.New("not an authorization response claim")
		}
		vr := jwt.CreateValidationResults()
		cr.Validate(vr)
		if len(vr.Issues) > 0 {
			return nil, 0, _EMPTY_, fmt.Errorf("authorization response had validation errors: %v", vr.Issues[0])
		}

		// the subject is the user id
		if cr.Subject != pub {
			return nil, 0, _EMPTY_, errors.New("auth callout violation: auth callout response is not for expected user")
		}

		// check the audience to match the exact server ID sent in this request
		if cr.Audience != reqServerID {
			return nil, 0, _EMPTY_, errors.New("auth callout violation: auth callout response is not for server")
		}
		// Reject outstanding classical-compatibility replies if predecessor trust expired in flight.
		if rolledCompat && compatTrustExp > 0 && time.Now().UTC().Unix() >= compatTrustExp {
			return nil, 0, _EMPTY_, errors.New("auth callout signing key predecessor trust has expired")
		}

		var respPredExp int64
		// Always verify response issuer authorization (even when encrypted).
		if isOperatorMode {
			if predExp, isPred := acc.predecessorAuthExpiry(cr.Issuer, cr.IssuerAccount); isPred {
				if predExp > 0 && time.Now().UTC().Unix() >= predExp {
					return nil, 0, _EMPTY_, errors.New("auth callout signing key predecessor auth window has expired")
				}
				respPredExp = predExp
				s.warnAuthCalloutCompat(acc, cr.Issuer, predExp, pubAccXKey, "callout service signed response with predecessor key")
			}
			// The asserted issuer account, if any, must be the callout account (or a predecessor).
			if cr.IssuerAccount != _EMPTY_ && !acc.hasAccountID(cr.IssuerAccount) {
				return nil, 0, _EMPTY_, fmt.Errorf("auth callout response issuer account %q is not the callout account", cr.IssuerAccount)
			}
			// The actual signer must be an authorized issuer (honoring strict signing keys).
			if _, ok := acc.hasIssuer(cr.Issuer); !ok {
				return nil, 0, _EMPTY_, errors.New("auth callout signing key is unknown")
			}
		} else if opts.AuthCallout == nil || cr.Issuer != canonicalKeyID(opts.AuthCallout.Issuer) {
			// The signer must be the configured issuer.
			return nil, 0, _EMPTY_, errors.New("auth callout signing key is unknown")
		}

		// check if had an error message from the auth account
		if cr.Error != _EMPTY_ {
			return nil, 0, _EMPTY_, fmt.Errorf("auth callout service returned an error: %v", cr.Error)
		}

		// Parse and verify the returned User JWT using the issuing account's keys.
		ut, err := jwt.ParseUnverified(cr.Jwt)
		if err != nil {
			return nil, 0, _EMPTY_, err
		}
		if ut.Type() != jwt.UserClaim {
			return nil, 0, _EMPTY_, errors.New("not user claim")
		}
		var verified jwt.Claims
		if isOperatorMode {
			uIssuerAcc := ut.Issuer()
			if ia := ut.IssuerAccount(); ia != _EMPTY_ {
				uIssuerAcc = ia
			}
			if !acc.hasAccountID(uIssuerAcc) && !acc.isAllowedAcount(uIssuerAcc) {
				return nil, 0, _EMPTY_, fmt.Errorf("account %q not permitted as valid account option for auth callout for account %q",
					ut.Issuer(), account)
			}
			targetAcc, err := s.LookupAccount(uIssuerAcc)
			if err != nil {
				return nil, 0, _EMPTY_, fmt.Errorf("no valid account %q for auth callout response on account %q: %v", uIssuerAcc, account, err)
			}
			targetAcc.mu.RLock()
			tIssuer := targetAcc.Issuer
			targetAcc.mu.RUnlock()
			if !s.isTrustedIssuer(tIssuer) {
				return nil, 0, _EMPTY_, errors.New("target account JWT not signed by trusted operator")
			}
			verified, err = ut.Verify(targetAcc.resolveKey, verifyOpts...)
			if err != nil {
				if errors.Is(err, jwt.ErrUnknownIssuer) {
					return nil, 0, _EMPTY_, fmt.Errorf("user JWT issuer %q is not known", ut.Issuer())
				}
				return nil, 0, _EMPTY_, err
			}
		} else {
			if opts.AuthCallout == nil || opts.AuthCallout.Issuer == _EMPTY_ {
				return nil, 0, _EMPTY_, errors.New("auth callout signing key is unknown")
			}
			verified, err = ut.VerifyWithKey(opts.AuthCallout.Issuer, verifyOpts...)
			if err != nil {
				return nil, 0, _EMPTY_, err
			}
		}
		return verified.(*jwt.UserClaims), respPredExp, ut.Algorithm(), nil
	}

	// getIssuerAccount returns the issuer (as per JWT) - it also asserts that
	// only in operator mode we expect to receive `issuer_account`.
	getIssuerAccount := func(arc *jwt.UserClaims, account string) (string, error) {
		// Make sure correct issuer.
		var issuer string
		if opts.AuthCallout != nil {
			issuer = canonicalKeyID(opts.AuthCallout.Issuer)
		} else {
			// Operator mode is who we send the request on unless switching accounts.
			issuer = acc.Name
		}

		// the jwt issuer can be a signing key
		jwtIssuer := arc.Issuer
		if arc.IssuerAccount != _EMPTY_ {
			if !isOperatorMode {
				// this should be invalid - effectively it would allow the auth callout
				// to issue on another account which may be allowed given the configuration
				// where the auth callout account can handle multiple different ones..
				return _EMPTY_, fmt.Errorf("error non operator mode account %q: attempted to use issuer_account", account)
			}
			jwtIssuer = arc.IssuerAccount
		}

		if isOperatorMode {
			if !acc.hasAccountID(jwtIssuer) && !acc.isAllowedAcount(jwtIssuer) {
				return _EMPTY_, fmt.Errorf("account %q not permitted as valid account option for auth callout for account %q",
					arc.Issuer, account)
			}
		} else if jwtIssuer != issuer {
			return _EMPTY_, fmt.Errorf("wrong issuer for auth callout response on account %q, expected %q got %q", account, issuer, jwtIssuer)
		}
		return jwtIssuer, nil
	}

	getExpirationAndAllowedConnections := func(arc *jwt.UserClaims, account string) (time.Duration, map[string]struct{}, error) {
		if !validateSrc(arc, c.host) {
			c.Errorf("Bad src Ip %s", c.host)
			return 0, nil, fmt.Errorf("authorized user on account %q not allowed from source %q", account, c.host)
		}
		allowNow, expiration := validateTimes(arc)
		if !allowNow {
			c.Errorf("Outside connect times")
			return 0, nil, fmt.Errorf("authorized user on account %q outside of valid connect times", account)
		}

		allowedConnTypes, err := convertAllowedConnectionTypes(arc.User.AllowedConnectionTypes)
		if err != nil {
			c.Debugf("%v", err)
			if len(allowedConnTypes) == 0 {
				return 0, nil, fmt.Errorf("authorized user on account %q using invalid connection type", account)
			}
		}
		if !c.connectionTypeAllowed(allowedConnTypes) {
			return 0, nil, fmt.Errorf("authorized user on account %q not allowed to use connection type", account)
		}
		return expiration, allowedConnTypes, nil
	}

	assignAccountAndPermissions := func(arc *jwt.UserClaims, account string) (*Account, error) {
		// Apply to this client.
		var err error
		issuerAccount, err := getIssuerAccount(arc, account)
		if err != nil {
			return nil, err
		}

		// if we are not in operator mode, they can specify placement as a tag
		var placement string
		if !isOperatorMode {
			// only allow placement if we are not in operator mode
			placement = arc.Audience
		} else {
			placement = issuerAccount
		}

		targetAcc, err := s.LookupAccount(placement)
		if err != nil {
			return nil, fmt.Errorf("no valid account %q for auth callout response on account %q: %v", placement, account, err)
		}
		if isOperatorMode {
			if predExp, isPred := targetAcc.predecessorAuthExpiry(arc.Issuer, arc.IssuerAccount); isPred && predExp > 0 && time.Now().UTC().Unix() >= predExp {
				return nil, fmt.Errorf("user JWT predecessor account key auth window has expired")
			}
			// this will validate the signing key that emitted the user, and if it is a signing
			// key it assigns the permissions from the target account
			if scope, ok := targetAcc.hasIssuer(arc.Issuer); !ok {
				return nil, fmt.Errorf("user JWT issuer %q is not known", arc.Issuer)
			} else if scope != nil {
				// this possibly has to be different because it could just be a plain issued by a non-scoped signing key
				if err := scope.ValidateScopedSigner(arc); err != nil {
					return nil, fmt.Errorf("user JWT is not valid: %v", err)
				} else if uSc, ok := scope.(*jwt.UserScope); !ok {
					return nil, fmt.Errorf("user JWT is not a valid scoped user")
				} else if arc.User.UserPermissionLimits, err = processUserPermissionsTemplate(uSc.Template, arc, targetAcc); err != nil {
					return nil, fmt.Errorf("user JWT generated invalid permissions: %v", err)
				}
			}
		}
		return targetAcc, nil
	}

	processReply := func(_ *subscription, rc *client, racc *Account, subject, reply string, rmsg []byte) {
		// Only handle the first reply, later ones would block on respCh or override the result.
		if !replied.CompareAndSwap(false, true) {
			return
		}
		arc, respPredExp, userAlg, err := decodeResponse(rc, rmsg, racc)
		if err != nil {
			c.authViolation()
			respCh <- titleCase(err.Error())
			return
		}
		// If the caller had established that the user should go through a proxy,
		// or if the `arc` JWT requires it, and we don't have a trusted proxy,
		// reject the connection.
		if (proxyRequired || arc.ProxyRequired) && !trustedProxy {
			err = ErrAuthProxyRequired
			c.setAuthError(err)
			c.authViolation()
			respCh <- titleCase(err.Error())
			return
		}
		vr := jwt.CreateValidationResults()
		arc.Validate(vr)
		if len(vr.Issues) > 0 {
			c.authViolation()
			respCh <- fmt.Sprintf("Error validating user JWT: %v", vr.Issues[0])
			return
		}

		// Make sure that the user is what we requested.
		if arc.Subject != pub {
			c.authViolation()
			respCh <- fmt.Sprintf("Expected authorized user of %q but got %q on account %q", pub, arc.Subject, racc.Name)
			return
		}

		targetAcc, err := assignAccountAndPermissions(arc, racc.Name)
		if err != nil {
			c.authViolation()
			respCh <- titleCase(err.Error())
			return
		}

		// Checked after the scoped template, which may restrict connection types.
		expiration, allowedConnTypes, err := getExpirationAndAllowedConnections(arc, racc.Name)
		if err != nil {
			c.authViolation()
			respCh <- titleCase(err.Error())
			return
		}

		// The scoped template may have introduced a proxy requirement.
		if arc.ProxyRequired && !trustedProxy {
			err = ErrAuthProxyRequired
			c.setAuthError(err)
			c.authViolation()
			respCh <- titleCase(err.Error())
			return
		}

		// the JWT is cleared, because if in operator mode it may hold the JWT
		// for the bearer token that connected to the callout if in operator mode
		// the permissions are already set on the client, this prevents a decode
		// on c.RegisterNKeyUser which would have wrong values
		c.mu.Lock()
		c.opts.JWT = _EMPTY_
		c.mu.Unlock()

		// Build internal user and bind to the targeted account.
		nkuser := buildInternalNkeyUser(arc, allowedConnTypes, targetAcc)
		nkuser.jwtAlg = userAlg
		if err := c.RegisterNkeyUser(nkuser); err != nil {
			c.authViolation()
			respCh <- fmt.Sprintf("Could not register auth callout user: %v", err)
			return
		}

		c.mu.Lock()
		c.flags.set(authCallout)
		// See if the response wants to override the username.
		if arc.Name != _EMPTY_ {
			c.opts.Username = arc.Name
			// Clear any others.
			c.opts.Nkey = _EMPTY_
			c.pubKey = _EMPTY_
			c.opts.Token = _EMPTY_
		}
		// Carry the user's tags and name onto the client, as with regular JWT auth.
		c.tags = arc.Tags
		c.nameTag = arc.Name
		c.mu.Unlock()

		// Check if we need to set an auth timer if the user jwt or any predecessor trust expires.
		claimsForExp := *arc.Claims()
		if respPredExp > 0 && (claimsForExp.Expires == 0 || respPredExp < claimsForExp.Expires) {
			claimsForExp.Expires = respPredExp
		}
		if isOperatorMode {
			if userPredExp, isPred := targetAcc.predecessorAuthExpiry(arc.Issuer, arc.IssuerAccount); isPred && userPredExp > 0 {
				if claimsForExp.Expires == 0 || userPredExp < claimsForExp.Expires {
					claimsForExp.Expires = userPredExp
				}
			}
		}
		c.setExpiration(&claimsForExp, expiration)

		respCh <- _EMPTY_
	}

	// create a subscription to receive a response from the authcallout
	sub, err := acc.subscribeInternal(reply, processReply)
	if err != nil {
		errStr = fmt.Sprintf("Error setting up reply subscription for auth request: %v", err)
		s.Warnf(errStr)
		return false, errStr
	}
	defer acc.unsubscribeInternal(sub)

	// Build our request claims - jwtSub was resolved for classical compat vs PQ mode above.
	// The public key of the server, if set is available on Varz.Key
	// This means that when a service connects, it can now peer
	// authenticate if it wants to - but that also means that it needs to be
	// listening to cluster changes
	claim := jwt.NewAuthorizationRequestClaims(jwtSub)
	claim.Audience = AuthRequestSubject
	// Set expected public user nkey.
	claim.UserNkey = pub

	s.mu.RLock()
	claim.Server = jwt.ServerID{
		Name:    s.info.Name,
		Host:    s.info.Host,
		ID:      reqServerID,
		Version: s.info.Version,
		Cluster: s.info.Cluster,
	}
	s.mu.RUnlock()

	// Tags
	claim.Server.Tags = s.getOpts().Tags

	// Check if we have been requested to encrypt.
	// FIXME: possibly this public key also needs to be on the
	//  Varz, because then it can be peer verified?
	if xkp != nil {
		claim.Server.XKey = xkey
	}

	authTimeout := secondsToDuration(s.getOpts().AuthTimeout)
	reqExp := time.Now().Add(time.Duration(authTimeout)).UTC().Unix()
	if rolledCompat && compatTrustExp > 0 && reqExp > compatTrustExp {
		reqExp = compatTrustExp
	}
	claim.Expires = reqExp

	// Grab client info for the request.
	c.mu.Lock()
	c.fillClientInfo(&claim.ClientInformation)
	c.fillConnectOpts(&claim.ConnectOptions, ujwt)
	// If we have a sig in the client opts, fill in nonce.
	if claim.ConnectOptions.SignedNonce != _EMPTY_ {
		claim.ClientInformation.Nonce = string(c.nonce)
	}

	// TLS
	if c.flags.isSet(handshakeComplete) && c.nc != nil {
		var ct jwt.ClientTLS
		conn := c.nc.(*tls.Conn)
		cs := conn.ConnectionState()
		ct.Version = tlsVersion(cs.Version)
		ct.Cipher = tls.CipherSuiteName(cs.CipherSuite)
		// Check verified chains.
		for _, vs := range cs.VerifiedChains {
			var certs []string
			for _, c := range vs {
				blk := &pem.Block{
					Type:  "CERTIFICATE",
					Bytes: c.Raw,
				}
				certs = append(certs, string(pem.EncodeToMemory(blk)))
			}
			ct.VerifiedChains = append(ct.VerifiedChains, certs)
		}
		// If we do not have verified chains put in peer certs.
		if len(ct.VerifiedChains) == 0 {
			for _, c := range cs.PeerCertificates {
				blk := &pem.Block{
					Type:  "CERTIFICATE",
					Bytes: c.Raw,
				}
				ct.Certs = append(ct.Certs, string(pem.EncodeToMemory(blk)))
			}
		}
		claim.TLS = &ct
	}
	c.mu.Unlock()

	b, err := claim.Encode(reqKP)
	if err != nil {
		errStr = fmt.Sprintf("Error encoding auth request claim on account %q: %v", acc.Name, err)
		s.Warnf(errStr)
		return false, errStr
	}
	req := []byte(b)
	var hdr []byte

	// Check if we have been asked to encrypt.
	if xkp != nil {
		req, err = xkp.Seal([]byte(req), pubAccXKey)
		if err != nil {
			errStr = fmt.Sprintf("Error encrypting auth request claim on account %q: %v", acc.Name, err)
			s.Warnf(errStr)
			return false, errStr
		}
		hdr = genHeader(hdr, AuthRequestXKeyHeader, xkey)
	}

	// Send out our request.
	if err := s.sendInternalAccountMsgWithReply(acc, AuthCalloutSubject, reply, hdr, req, false); err != nil {
		errStr = fmt.Sprintf("Error sending authorization request: %v", err)
		s.Debugf(errStr)
		return false, errStr
	}
	select {
	case errStr = <-respCh:
		if authorized = errStr == _EMPTY_; !authorized {
			s.Warnf(errStr)
		}
	case <-time.After(authTimeout):
		s.Debugf(fmt.Sprintf("Authorization callout response not received in time on account %q", acc.Name))
	}

	return authorized, errStr
}

// Deny the auth callout subjects for a client in an auth callout account.
// Lock should be held.
func (c *client) denyAuthCalloutSubjects(authUser bool) {
	// Auth users receive the requests and reply to them, but must not send requests.
	if authUser {
		c.mergeDenyPermissions(pub, []string{AuthCalloutSubject})
		return
	}
	// Callout users must not see or answer other users' requests and replies.
	c.mergeDenyPermissions(both, []string{AuthCalloutSubject, authCalloutReplySubjects})
}

// Fill in client information for the request.
// Lock should be held.
func (c *client) fillClientInfo(ci *jwt.ClientInformation) {
	if c == nil || (c.kind != CLIENT && c.kind != LEAF && c.kind != JETSTREAM && c.kind != ACCOUNT) {
		return
	}

	// Do it this way to fail to compile if fields are added to jwt.ClientInformation.
	*ci = jwt.ClientInformation{
		Host:    c.host,
		ID:      c.cid,
		User:    c.getRawAuthUser(),
		Name:    c.opts.Name,
		Tags:    c.tags,
		NameTag: c.nameTag,
		Kind:    c.kindString(),
		Type:    c.clientTypeString(),
		MQTT:    c.getMQTTClientID(),
	}
}

// Fill in client options.
// Lock should be held.
func (c *client) fillConnectOpts(opts *jwt.ConnectOptions, ujwt string) {
	if c == nil || (c.kind != CLIENT && c.kind != LEAF && c.kind != JETSTREAM && c.kind != ACCOUNT) {
		return
	}

	o := c.opts
	if ujwt == _EMPTY_ {
		// The caller may supply a reconstructed JWT that should be sent to auth
		// callout without storing it in c.opts.JWT. If not, fall back to the client
		// option as before.
		ujwt = o.JWT
	}

	// Do it this way to fail to compile if fields are added to jwt.ClientInformation.
	*opts = jwt.ConnectOptions{
		JWT:         ujwt,
		Nkey:        o.Nkey,
		SignedNonce: o.Sig,
		Token:       o.Token,
		Username:    o.Username,
		Password:    o.Password,
		Name:        o.Name,
		Lang:        o.Lang,
		Version:     o.Version,
		Protocol:    o.Protocol,
	}
}
