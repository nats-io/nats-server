// Copyright 2018-2026 The NATS Authors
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
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
)

// All JWTs once encoded start with this
const jwtPrefix = "eyJ"

// canonicalKeyID returns the canonical NKey ID for a full public key (56 chars for
// Ed25519; 60/85/111 chars for ML-DSA-44/65/87), or returns pubOrID unchanged if it
// is already an ID or invalid.
func canonicalKeyID(pubOrID string) string {
	if pubOrID == _EMPTY_ {
		return _EMPTY_
	}
	if id, err := nkeys.IDFromPublicKey(pubOrID); err == nil {
		return id
	}
	return pubOrID
}

type supportedAlgorithm struct {
	jwtAlg  string
	nkeyAlg nkeys.Alg
}

// supportedAlgorithms is the single ordered source of truth for allowed_algorithms
// validation, JWT-to-NKey mapping, and server key algorithm preference.
var supportedAlgorithms = []supportedAlgorithm{
	{jwtAlg: jwt.AlgorithmMLDSA44, nkeyAlg: nkeys.AlgMLDSA44},
	{jwtAlg: jwt.AlgorithmMLDSA65, nkeyAlg: nkeys.AlgMLDSA65},
	{jwtAlg: jwt.AlgorithmMLDSA87, nkeyAlg: nkeys.AlgMLDSA87},
	{jwtAlg: jwt.AlgorithmNkey, nkeyAlg: nkeys.AlgEd25519},
	{jwtAlg: jwt.AlgorithmNkeyOld, nkeyAlg: nkeys.AlgEd25519},
}

func lookupSupportedAlgorithm(alg string) (supportedAlgorithm, bool) {
	for _, sa := range supportedAlgorithms {
		if strings.EqualFold(sa.jwtAlg, alg) {
			return sa, true
		}
	}
	return supportedAlgorithm{}, false
}

func validateAllowedAlgorithms(algs []string) error {
	for _, alg := range algs {
		if _, ok := lookupSupportedAlgorithm(alg); !ok {
			return fmt.Errorf("unsupported algorithm %q in allowed_algorithms", alg)
		}
	}
	return nil
}

// expandAllowedAlgorithms returns the effective allowed JWT algorithm list.
// When "ed25519" is specified without "ed25519-nkey", "ed25519-nkey" is added
// so v2 classical JWTs are accepted alongside v1 JWTs.
func expandAllowedAlgorithms(algs []string) ([]string, bool) {
	if len(algs) == 0 {
		return nil, false
	}
	out := make([]string, 0, len(algs)+1)
	var hasEdOld, hasEdNkey bool
	for _, a := range algs {
		out = append(out, a)
		switch strings.ToLower(a) {
		case jwt.AlgorithmNkeyOld:
			hasEdOld = true
		case jwt.AlgorithmNkey:
			hasEdNkey = true
		}
	}
	if hasEdOld && !hasEdNkey {
		out = append(out, jwt.AlgorithmNkey)
		return out, true
	}
	return out, false
}

func nkeyAlgForJWTAlg(alg string) (nkeys.Alg, bool) {
	sa, ok := lookupSupportedAlgorithm(alg)
	return sa.nkeyAlg, ok
}

func allowedKeyAlgsFromList(algs []string) map[nkeys.Alg]struct{} {
	m := make(map[nkeys.Alg]struct{}, len(supportedAlgorithms))
	if len(algs) == 0 {
		for _, sa := range supportedAlgorithms {
			m[sa.nkeyAlg] = struct{}{}
		}
		return m
	}
	for _, a := range algs {
		if sa, ok := lookupSupportedAlgorithm(a); ok {
			m[sa.nkeyAlg] = struct{}{}
		}
	}
	return m
}

func preferredPQServerKeyAlg(opts *Options) nkeys.Alg {
	var algs []string
	if opts != nil {
		algs = opts.AllowedAlgorithms
	}
	allowed := allowedKeyAlgsFromList(algs)
	if opts != nil {
		for _, op := range opts.TrustedOperators {
			if alg := nkeys.Algorithm(op.Subject); alg.IsPostQuantum() {
				if _, ok := allowed[alg]; ok {
					return alg
				}
			}
		}
		for _, tk := range opts.TrustedKeys {
			if alg := nkeys.Algorithm(tk); alg.IsPostQuantum() {
				if _, ok := allowed[alg]; ok {
					return alg
				}
			}
		}
	}
	for _, sa := range supportedAlgorithms {
		if sa.nkeyAlg.IsPostQuantum() {
			if _, ok := allowed[sa.nkeyAlg]; ok {
				return sa.nkeyAlg
			}
		}
	}
	return nkeys.AlgUnknown
}

func serverKeyAlgForOptions(opts *Options) nkeys.Alg {
	var algs []string
	if opts != nil {
		algs = opts.AllowedAlgorithms
	}
	allowed := allowedKeyAlgsFromList(algs)
	_, edAllowed := allowed[nkeys.AlgEd25519]

	// Determine whether the server is configured for a post-quantum operator
	// or disallows classical Ed25519. Pure classical deployments stay on
	// Ed25519 so INFO.server_id and classical auth-callout server.id remain
	// identical and 56-char compatible.
	preferPQ := !edAllowed
	if !preferPQ && opts != nil {
		if len(opts.TrustedOperators) > 0 {
			for _, op := range opts.TrustedOperators {
				if nkeys.Algorithm(op.Subject).IsPostQuantum() {
					preferPQ = true
					break
				}
			}
		} else {
			for _, tk := range opts.TrustedKeys {
				if nkeys.Algorithm(tk).IsPostQuantum() {
					preferPQ = true
					break
				}
			}
		}
	}

	if preferPQ {
		if pqAlg := preferredPQServerKeyAlg(opts); pqAlg.IsPostQuantum() {
			return pqAlg
		}
	}
	if edAllowed {
		return nkeys.AlgEd25519
	}
	for _, sa := range supportedAlgorithms {
		if _, ok := allowed[sa.nkeyAlg]; ok {
			return sa.nkeyAlg
		}
	}
	return supportedAlgorithms[0].nkeyAlg
}

// ReadOperatorJWT will read a jwt file for an operator claim. This can be a decorated file.
func ReadOperatorJWT(jwtfile string) (*jwt.OperatorClaims, error) {
	_, claim, err := readOperatorJWT(jwtfile)
	return claim, err
}

func readOperatorJWT(jwtfile string) (string, *jwt.OperatorClaims, error) {
	opJWT, _, claim, err := readOperatorOrRotationJWT(jwtfile)
	return opJWT, claim, err
}

// readOperatorOrRotationJWT reads either a standalone OperatorClaims JWT or an
// off-runtime operator RotationClaims JWT (used for SIGHUP operator rotation).
// When a RotationClaims JWT is provided, it returns the embedded OperatorClaims
// raw JWT as opJWT, the outer RotationClaims JWT as rotJWT, and the decoded
// embedded *jwt.OperatorClaims.
func readOperatorOrRotationJWT(jwtfile string) (string, string, *jwt.OperatorClaims, error) {
	contents, err := os.ReadFile(jwtfile)
	if err != nil {
		// Check to see if the JWT has been inlined.
		if !strings.HasPrefix(jwtfile, jwtPrefix) {
			return "", "", nil, err
		}
		// We may have an inline jwt here.
		contents = []byte(jwtfile)
	}
	defer wipeSlice(contents)

	theJWT, err := jwt.ParseDecoratedJWT(contents)
	if err != nil {
		return "", "", nil, err
	}
	ut, err := jwt.ParseUnverified(theJWT)
	if err != nil {
		return "", "", nil, err
	}
	switch ut.Type() {
	case jwt.OperatorClaim:
		opc, err := jwt.DecodeOperatorClaims(theJWT)
		if err != nil {
			return "", "", nil, err
		}
		return theJWT, "", opc, nil
	case jwt.RotationClaim:
		rc, err := jwt.DecodeRotationClaims(theJWT)
		if err != nil {
			return "", "", nil, err
		}
		if rc.OperatorJWT == _EMPTY_ || rc.AccountJWT != _EMPTY_ {
			return "", "", nil, errors.New("rotation JWT does not contain an operator JWT")
		}
		opc, err := jwt.DecodeOperatorClaims(rc.OperatorJWT)
		if err != nil {
			return "", "", nil, fmt.Errorf("invalid embedded operator JWT in rotation request: %w", err)
		}
		return rc.OperatorJWT, theJWT, opc, nil
	default:
		return "", "", nil, fmt.Errorf("expected operator or rotation JWT, got %q", ut.Type())
	}
}

// Just wipe slice with 'x', for clearing contents of nkey seed file.
func wipeSlice(buf []byte) {
	for i := range buf {
		buf[i] = 'x'
	}
}

// validateTrustedOperators will check that we do not have conflicts with
// assigned trusted keys and trusted operators. If operators are defined we
// will expand the trusted keys in options.
func validateTrustedOperators(o *Options) error {
	return validateTrustedOperatorsWithTimeCheck(o, true)
}

func firstBlockingValidationIssue(vr *jwt.ValidationResults, includeTimeChecks bool) *jwt.ValidationIssue {
	for _, issue := range vr.Issues {
		if issue.Blocking || (includeTimeChecks && issue.TimeCheck) {
			return issue
		}
	}
	return nil
}

func validateTrustedOperatorsWithTimeCheck(o *Options, checkTime bool) error {
	if len(o.TrustedOperators) == 0 {
		// if we have no operator, default sentinel shouldn't be set
		if o.DefaultSentinel != _EMPTY_ {
			return fmt.Errorf("default sentinel requires operators and accounts")
		}
		return nil
	}
	if o.DefaultSentinel != _EMPTY_ {
		ut, err := jwt.ParseUnverified(o.DefaultSentinel)
		if err != nil || ut.Type() != jwt.UserClaim {
			return fmt.Errorf("default sentinel JWT not valid")
		}
		juc, ok := ut.UnverifiedClaims().(*jwt.UserClaims)
		if !ok {
			return fmt.Errorf("default sentinel JWT not valid")
		}
		// Self-verify classical Ed25519 sentinels eagerly; PQ sentinels will be
		// cryptographically verified against the account key at connect time.
		if !nkeys.Algorithm(juc.Issuer).IsPostQuantum() {
			if _, err := ut.Verify(nil); err != nil {
				return fmt.Errorf("default sentinel JWT not valid")
			}
		}

		if !juc.BearerToken && juc.IssuerAccount != "" && juc.HasEmptyPermissions() {
			// we cannot resolve the account yet - but this looks like a scoped user
			// it will be rejected at runtime if not valid
		} else if !juc.BearerToken {
			return fmt.Errorf("default sentinel must be a bearer token")
		}
	}
	if o.AccountResolver == nil {
		return fmt.Errorf("operators require an account resolver to be configured")
	}
	if len(o.Accounts) > 0 {
		return fmt.Errorf("operators do not allow Accounts to be configured directly")
	}
	if len(o.Users) > 0 || len(o.Nkeys) > 0 {
		return fmt.Errorf("operators do not allow users to be configured directly")
	}
	if len(o.TrustedOperators) > 0 && len(o.TrustedKeys) > 0 {
		return fmt.Errorf("conflicting options for 'TrustedKeys' and 'TrustedOperators'")
	}
	operatorSystemAccount := _EMPTY_
	for _, op := range o.TrustedOperators {
		if op.SystemAccount == _EMPTY_ {
			continue
		}
		opSysID := canonicalKeyID(op.SystemAccount)
		if operatorSystemAccount != _EMPTY_ && opSysID != operatorSystemAccount {
			return fmt.Errorf("system_account in operator JWTs must be identical")
		}
		operatorSystemAccount = opSysID
	}
	if o.SystemAccount != _EMPTY_ {
		if !nkeys.IsValidAccountID(o.SystemAccount) {
			return fmt.Errorf("system_account %q is not a valid account ID", o.SystemAccount)
		}
	}
	if o.SystemAccount != _EMPTY_ && operatorSystemAccount != _EMPTY_ && o.SystemAccount != operatorSystemAccount {
		return fmt.Errorf("system_account in config and operator JWT must be identical")
	} else if o.SystemAccount == _EMPTY_ {
		o.SystemAccount = operatorSystemAccount
	}
	if o.SystemAccount == _EMPTY_ {
		// In case the system account is not defined in config or shared by all operators.
		// If it would be needed due to the nats account resolver, raise an error.
		switch o.AccountResolver.(type) {
		case *DirAccResolver, *CacheDirAccResolver:
			return fmt.Errorf("using nats based account resolver - the system account needs to be specified in configuration or the operator jwt")
		}
	}

	expandedAlgs, _ := expandAllowedAlgorithms(o.AllowedAlgorithms)
	allowedKeyAlgs := allowedKeyAlgsFromList(expandedAlgs)
	var allowedJWTAlgs map[string]struct{}
	if len(expandedAlgs) > 0 {
		allowedJWTAlgs = make(map[string]struct{}, len(expandedAlgs))
		for _, a := range expandedAlgs {
			allowedJWTAlgs[strings.ToLower(a)] = struct{}{}
		}
	}
	srvMajor, srvMinor, srvUpdate, _ := versionComponents(VERSION)
	for _, opc := range o.TrustedOperators {
		// Validate operator claims without letting optional URL formatting issues
		// block server startup or config reload.
		opCopy := *opc
		opCopy.AccountServerURL = _EMPTY_
		opCopy.OperatorServiceURLs = nil
		vr := jwt.CreateValidationResults()
		opCopy.Validate(vr)
		if issue := firstBlockingValidationIssue(vr, checkTime); issue != nil {
			return fmt.Errorf("operator %s is not valid: %v", opc.Subject, issue)
		}
		if _, ok := allowedKeyAlgs[nkeys.Algorithm(opc.Issuer)]; !ok {
			return fmt.Errorf("operator %s uses disallowed algorithm %q", opc.Subject, nkeys.Algorithm(opc.Issuer))
		}
		if len(allowedJWTAlgs) > 0 {
			if rawJWT := findOperatorRawJWT(o, opc.Subject); rawJWT != _EMPTY_ {
				if ut, err := jwt.ParseUnverified(rawJWT); err == nil {
					if alg := ut.Algorithm(); alg != _EMPTY_ {
						if _, ok := allowedJWTAlgs[strings.ToLower(alg)]; !ok {
							return fmt.Errorf("operator %s uses disallowed JWT algorithm %q", opc.Subject, alg)
						}
					}
				}
			}
		}
		if major, minor, update, err := jwt.ParseServerVersion(opc.AssertServerVersion); err != nil {
			return fmt.Errorf("operator %s expects version %s got error instead: %s",
				opc.Subject, opc.AssertServerVersion, err)
		} else if major > srvMajor {
			return fmt.Errorf("operator %s expected major version %d > server major version %d",
				opc.Subject, major, srvMajor)
		} else if srvMajor > major {
		} else if minor > srvMinor {
			return fmt.Errorf("operator %s expected minor version %d > server minor version %d",
				opc.Subject, minor, srvMinor)
		} else if srvMinor > minor {
		} else if update > srvUpdate {
			return fmt.Errorf("operator %s expected update version %d > server update version %d",
				opc.Subject, update, srvUpdate)
		}
	}
	// If we have operators, fill in the trusted keys.
	// FIXME(dlc) - We had TrustedKeys before TrustedOperators. The jwt.OperatorClaims
	// has a DidSign(). Use that longer term. For now we can expand in place.
	for _, opc := range o.TrustedOperators {
		if o.TrustedKeys == nil {
			o.TrustedKeys = make([]string, 0, 4)
		}
		if !opc.StrictSigningKeyUsage {
			if pub := opc.SubjectPublicKey(); pub != _EMPTY_ {
				o.TrustedKeys = append(o.TrustedKeys, pub)
			} else {
				o.TrustedKeys = append(o.TrustedKeys, opc.Subject)
			}
		}
		o.TrustedKeys = append(o.TrustedKeys, opc.SigningKeys...)
	}
	if len(o.TrustedOperators) > 0 && len(o.TrustedKeys) == 0 {
		return fmt.Errorf("trusted operators produced no usable signing keys")
	}
	for _, key := range o.TrustedKeys {
		if !nkeys.IsValidPublicOperatorKey(key) {
			return fmt.Errorf("trusted Keys %q are required to be a valid public operator nkey", key)
		}
	}
	if len(o.resolverPinnedAccounts) > 0 {
		for key := range o.resolverPinnedAccounts {
			if !nkeys.IsValidAccountID(key) {
				return fmt.Errorf("pinned account key %q is not a valid account ID", key)
			}
		}
		// ensure the system account (belonging to the operator can always connect)
		if o.SystemAccount != _EMPTY_ {
			o.resolverPinnedAccounts[o.SystemAccount] = struct{}{}
		}
	}

	// If we have an auth callout defined make sure we are not in operator mode.
	if o.AuthCallout != nil {
		return errors.New("operators do not allow authorization callouts to be configured directly")
	}

	return nil
}

func validateSrc(claims *jwt.UserClaims, host string) bool {
	if claims == nil {
		return false
	} else if len(claims.Src) == 0 {
		return true
	} else if host == "" {
		return false
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	for _, cidr := range claims.Src {
		if _, net, err := net.ParseCIDR(cidr); err != nil {
			return false // should not happen as this jwt is invalid
		} else if net.Contains(ip) {
			return true
		}
	}
	return false
}

func validateTimes(claims *jwt.UserClaims) (bool, time.Duration) {
	return validateTimesAt(claims, time.Now())
}

func validateTimesAt(claims *jwt.UserClaims, now time.Time) (bool, time.Duration) {
	if claims == nil {
		return false, time.Duration(0)
	} else if len(claims.Times) == 0 {
		return true, time.Duration(0)
	}
	loc := time.Local
	if claims.Locale != "" {
		var err error
		if loc, err = time.LoadLocation(claims.Locale); err != nil {
			return false, time.Duration(0) // parsing not expected to fail at this point
		}
		now = now.In(loc)
	}

	var ok bool
	var validFor time.Duration

	for _, timeRange := range claims.Times {
		start, err := time.ParseInLocation("15:04:05", timeRange.Start, loc)
		if err != nil {
			return false, time.Duration(0) // parsing not expected to fail at this point
		}
		end, err := time.ParseInLocation("15:04:05", timeRange.End, loc)
		if err != nil {
			return false, time.Duration(0) // parsing not expected to fail at this point
		}

		y, m, d := now.Date()
		start = time.Date(y, m, d, start.Hour(), start.Minute(), start.Second(), 0, loc)
		end = time.Date(y, m, d, end.Hour(), end.Minute(), end.Second(), 0, loc)

		inRange, expires := validateTimeRangeAt(start, end, now)
		if inRange && (!ok || expires > validFor) {
			ok = true
			validFor = expires
		}
	}
	return ok, validFor
}

// Returns true if now is within `start` and `end`, and
// how much time is left until `end`.
// False if `now` is not within range.
func validateTimeRangeAt(start, end, now time.Time) (bool, time.Duration) {
	// Now falls within range.
	// For example 11:00-22:00 at 13:00
	if start.Before(now) && end.After(now) {
		return true, end.Sub(now)
	}

	// Range crosses midnight.
	if start.After(end) {
		// Now is after midnight.
		// For example 22:00-06:00 at 05:00.
		if end.After(now) {
			return true, end.Sub(now)
		}

		// Now is before midnight.
		// For example 22:00-06:00 at 23:30.
		end = end.AddDate(0, 0, 1)
		if start.Before(now) && end.After(now) {
			return true, end.Sub(now)
		}
	}
	return false, time.Duration(0)
}
