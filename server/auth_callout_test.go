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
	"bufio"
	"bytes"
	"crypto/fips140"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

// Helper function to decode an auth request.
func decodeAuthRequest(t testing.TB, ejwt []byte) (string, *jwt.ServerID, *jwt.ClientInformation, *jwt.ConnectOptions, *jwt.ClientTLS) {
	t.Helper()
	ac, err := jwt.DecodeAuthorizationRequestClaims(string(ejwt))
	require_NoError(t, err)
	return ac.UserNkey, &ac.Server, &ac.ClientInformation, &ac.ConnectOptions, ac.TLS
}

func authCalloutMQTTConnectPacket(clientID, user, pass string) []byte {
	flags := byte(mqttConnFlagCleanSession)
	if user != _EMPTY_ {
		flags |= mqttConnFlagUsernameFlag
	}
	if pass != _EMPTY_ {
		flags |= mqttConnFlagPasswordFlag
	}

	pkLen := 2 + len(mqttProtoName) +
		1 +
		1 +
		2 +
		2 + len(clientID)

	if user != _EMPTY_ {
		pkLen += 2 + len(user)
	}
	if pass != _EMPTY_ {
		pkLen += 2 + len(pass)
	}

	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketConnect)
	w.WriteVarInt(pkLen)
	w.WriteString(string(mqttProtoName))
	w.WriteByte(0x4)
	w.WriteByte(flags)
	w.WriteUint16(0)
	w.WriteString(clientID)
	if user != _EMPTY_ {
		w.WriteString(user)
	}
	if pass != _EMPTY_ {
		w.WriteBytes([]byte(pass))
	}
	return w.Bytes()
}

func authCalloutMQTTConnect(t testing.TB, host string, port int, clientID, user, pass string) (net.Conn, byte) {
	t.Helper()

	c, err := net.Dial("tcp", net.JoinHostPort(host, fmt.Sprintf("%d", port)))
	require_NoError(t, err)

	c.SetDeadline(time.Now().Add(2 * time.Second))
	defer c.SetDeadline(time.Time{})

	_, err = c.Write(authCalloutMQTTConnectPacket(clientID, user, pass))
	require_NoError(t, err)

	var ack [4]byte
	_, err = io.ReadFull(c, ack[:])
	require_NoError(t, err)
	if ack[0] != mqttPacketConnectAck || ack[1] != 2 {
		t.Fatalf("Expected MQTT CONNACK, got %v", ack[:])
	}
	return c, ack[3]
}

func TestTitleCaseEmptyString(t *testing.T) {
	defer require_NoPanic(t)
	require_Equal(t, titleCase(_EMPTY_), _EMPTY_)
}

const (
	authCalloutPub        = "UBO2MQV67TQTVIRV3XFTEZOACM4WLOCMCDMAWN5QVN5PI2N6JHTVDRON"
	authCalloutSeed       = "SUAP277QP7U4JMFFPVZHLJYEQJ2UHOTYVEIZJYAWRJXQLP4FRSEHYZJJOU"
	authCalloutIssuer     = "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
	authCalloutIssuerSeed = "SAANDLKMXL6CUS3CP52WIXBEDN6YJ545GDKC65U5JZPPV6WH6ESWUA6YAI"
	authCalloutIssuerSK   = "SAAE46BB675HKZKSVJEUZAKKWIV6BJJO6XYE46Z3ZHO7TCI647M3V42IJE"
)

func serviceResponse(t testing.TB, userID string, serverID string, uJwt string, errMsg string, expires time.Duration) []byte {
	cr := jwt.NewAuthorizationResponseClaims(userID)
	cr.Audience = serverID
	cr.Error = errMsg
	cr.Jwt = uJwt
	if expires != 0 {
		cr.Expires = time.Now().Add(expires).Unix()
	}
	aa, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)
	token, err := cr.Encode(aa)
	require_NoError(t, err)
	return []byte(token)
}

func newScopedRole(t *testing.T, role string, pub []string, sub []string, allowResponses bool) (*jwt.UserScope, nkeys.KeyPair) {
	akp, pk := createKey(t)
	r := jwt.NewUserScope()
	r.Key = pk
	r.Template.Sub.Allow.Add(sub...)
	r.Template.Pub.Allow.Add(pub...)
	if allowResponses {
		r.Template.Resp = &jwt.ResponsePermission{
			MaxMsgs: 1,
			Expires: time.Second * 3,
		}
	}
	r.Role = role
	return r, akp
}

// Will create a signed user jwt as an authorized user.
func createAuthUser(t testing.TB, user, name, account, issuerAccount string, akp nkeys.KeyPair, expires time.Duration, limits *jwt.UserPermissionLimits) string {
	t.Helper()

	if akp == nil {
		var err error
		akp, err = nkeys.FromSeed([]byte(authCalloutIssuerSeed))
		require_NoError(t, err)
	}

	uc := jwt.NewUserClaims(user)
	if issuerAccount != "" {
		if _, err := nkeys.FromPublicKey(issuerAccount); err != nil {
			t.Fatalf("issuer account is not a public key: %v", err)
		}
		uc.IssuerAccount = issuerAccount
	}
	// The callout uses the audience as the target account
	// only if in non-operator mode, otherwise the user JWT has
	// correct attribution - issuer or issuer_account
	if _, err := nkeys.FromPublicKey(account); err != nil {
		// if it is not a public key, set the audience
		uc.Audience = account
	}

	if name != _EMPTY_ {
		uc.Name = name
	}
	if expires != 0 {
		uc.Expires = time.Now().Add(expires).Unix()
	}
	if limits != nil {
		uc.UserPermissionLimits = *limits
	}

	vr := jwt.CreateValidationResults()
	uc.Validate(vr)
	require_Len(t, len(vr.Errors()), 0)

	tok, err := uc.Encode(akp)
	require_NoError(t, err)

	return tok
}

type authTest struct {
	t          *testing.T
	srv        *Server
	conf       string
	authClient *nats.Conn
	clients    []*nats.Conn
}

func NewAuthTest(t *testing.T, config string, authHandler nats.MsgHandler, clientOptions ...nats.Option) *authTest {
	a := &authTest{t: t}
	a.conf = createConfFile(t, []byte(config))
	a.srv, _ = RunServerWithConfig(a.conf)

	var err error
	a.authClient = a.ConnectCallout(clientOptions...)
	_, err = a.authClient.Subscribe(AuthCalloutSubject, authHandler)
	require_NoError(t, err)
	return a
}

func (at *authTest) NewClient(clientOptions ...nats.Option) (*nats.Conn, error) {
	conn, err := nats.Connect(at.srv.ClientURL(), clientOptions...)
	if err != nil {
		return nil, err
	}
	at.clients = append(at.clients, conn)
	return conn, nil
}

func (at *authTest) ConnectCallout(clientOptions ...nats.Option) *nats.Conn {
	conn, err := at.NewClient(clientOptions...)
	if err != nil {
		err = fmt.Errorf("callout client failed: %w", err)
	}
	require_NoError(at.t, err)
	return conn
}

func (at *authTest) Connect(clientOptions ...nats.Option) *nats.Conn {
	conn, err := at.NewClient(clientOptions...)
	require_NoError(at.t, err)
	return conn
}

func (at *authTest) WSNewClient(clientOptions ...nats.Option) (*nats.Conn, error) {
	pi := at.srv.PortsInfo(10 * time.Millisecond)
	require_False(at.t, pi == nil)

	// test cert is SAN to DNS localhost, not local IPs returned by server in test environments
	wssUrl := strings.Replace(pi.WebSocket[0], "127.0.0.1", "localhost", 1)

	// Seeing 127.0.1.1 in some test environments...
	wssUrl = strings.Replace(wssUrl, "127.0.1.1", "localhost", 1)

	conn, err := nats.Connect(wssUrl, clientOptions...)
	if err != nil {
		return nil, err
	}
	at.clients = append(at.clients, conn)
	return conn, nil
}

func (at *authTest) WSConnect(clientOptions ...nats.Option) *nats.Conn {
	conn, err := at.WSNewClient(clientOptions...)
	require_NoError(at.t, err)
	return conn
}

func (at *authTest) RequireConnectError(clientOptions ...nats.Option) {
	_, err := at.NewClient(clientOptions...)
	require_Error(at.t, err)
}

func (at *authTest) Cleanup() {
	if at.authClient != nil {
		at.authClient.Close()
	}
	if at.srv != nil {
		at.srv.Shutdown()
		removeFile(at.t, at.conf)
	}
}

func TestAuthCalloutReloadAuthChanges(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		authorization {
			users: [
				{ user: auth, password: pwd }
				{ user: other, password: pwd, permissions: { publish: [foo] } }
			]
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [auth]
			}
		}
	`
	handler := func(m *nats.Msg) {
		user, si, _, _, _ := decodeAuthRequest(t, m.Data)
		ujwt := createAuthUser(t, user, "", globalAccountName, "", nil, 0, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
	}
	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()
	require_NoError(t, at.authClient.Flush())
	closed := make(chan struct{}, 1)
	nc := at.Connect(nats.UserInfo("external", "pwd"), nats.NoReconnect(),
		nats.ClosedHandler(func(*nats.Conn) { closed <- struct{}{} }))
	defer nc.Close()

	// An unchanged reload and non-auth changes must preserve the connection,
	// even though diffOptions always schedules authorization reloads.
	for _, suffix := range []string{"", "\nlogtime: false\n"} {
		changeCurrentConfigContentWithNewContent(t, at.conf, []byte(conf+suffix))
		require_NoError(t, at.srv.Reload())
		require_NoError(t, nc.Flush())
	}

	// Permissions do not change callout authentication.
	for _, updated := range []string{
		strings.Replace(conf, "publish: [foo]", "publish: [bar]", 1),
	} {
		changeCurrentConfigContentWithNewContent(t, at.conf, []byte(updated))
		require_NoError(t, at.srv.Reload())
		require_NoError(t, nc.Flush())
	}

	// Server tags are inputs to the callout decision.
	changeCurrentConfigContentWithNewContent(t, at.conf, []byte(conf+"\nserver_tags: [updated]\n"))
	require_NoError(t, at.srv.Reload())
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Tag change did not disconnect the callout client")
	}
}

func TestAuthCalloutReloadDelegatedProxyRequired(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		accounts {
			AUTH { users: [{user: auth, password: pwd}] }
			APP { users: [{user: delegated, password: pwd, proxy_required: false}] }
		}
		authorization {
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [auth]
			}
		}
	`
	handler := func(m *nats.Msg) {
		user, si, _, _, _ := decodeAuthRequest(t, m.Data)
		ujwt := createAuthUser(t, user, "callout-identity", "APP", "", nil, 0, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
	}
	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()
	require_NoError(t, at.authClient.Flush())
	closed := make(chan struct{}, 1)
	nc := at.Connect(nats.UserInfo("delegated", "pwd"), nats.NoReconnect(),
		nats.ClosedHandler(func(*nats.Conn) { closed <- struct{}{} }))
	require_NoError(t, nc.Flush())

	updated := strings.Replace(conf, "proxy_required: false", "proxy_required: true", 1)
	changeCurrentConfigContentWithNewContent(t, at.conf, []byte(updated))
	require_NoError(t, at.srv.Reload())
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Delegated client remained connected after proxy policy changed")
	}
	// The callout still approves, but the static proxy requirement must win.
	_, err := at.NewClient(nats.UserInfo("delegated", "pwd"), nats.NoReconnect())
	require_Error(t, err)
	require_NoError(t, at.authClient.Flush())
}

func TestAuthCalloutBasics(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		authorization {
			timeout: 1s
			users: [ { user: "auth", password: "pwd" } ]
			auth_callout {
				# Needs to be a public account nkey, will work for both server config and operator mode.
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				# users that will power the auth callout service.
				auth_users: [ auth ]
			}
		}
	`
	callouts := uint32(0)
	handler := func(m *nats.Msg) {
		atomic.AddUint32(&callouts, 1)
		user, si, ci, opts, _ := decodeAuthRequest(t, m.Data)
		require_True(t, si.Name == "A")
		require_True(t, ci.Host == "127.0.0.1")
		// Allow dlc user.
		if (opts.Username == "dlc" && opts.Password == "zzz") || opts.Token == "SECRET_TOKEN" {
			var j jwt.UserPermissionLimits
			j.Pub.Allow.Add("$SYS.>")
			j.Payload = 1024
			j.Subs = 10
			if opts.Token == "SECRET_TOKEN" {
				// Token MUST NOT be exposed in user info.
				require_Equal(t, ci.User, "[REDACTED]")
			}
			ujwt := createAuthUser(t, user, _EMPTY_, globalAccountName, "", nil, 10*time.Minute, &j)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else if opts.Username == "proxy" {
			var j jwt.UserPermissionLimits
			j.ProxyRequired = true
			ujwt := createAuthUser(t, user, _EMPTY_, globalAccountName, "", nil, 10*time.Minute, &j)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else {
			// Nil response signals no authentication.
			m.Respond(nil)
		}
	}
	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()

	// This one should fail since bad password.
	at.RequireConnectError(nats.UserInfo("dlc", "xxx"))

	// This one should fail because it will require to be proxied and it is not.
	at.RequireConnectError(nats.UserInfo("proxy", "xxx"))

	// This one will use callout since not defined in server config.
	nc := at.Connect(nats.UserInfo("dlc", "zzz"))
	defer nc.Close()
	// Limits from the callout response must be applied.
	requireClientLimits(t, at.srv, nc, 1024, 10)

	resp, err := nc.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response := ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)

	userInfo := response.Data.(*UserInfo)

	dlc := &UserInfo{
		UserID:      "dlc",
		Account:     globalAccountName,
		AccountName: globalAccountName,
		Permissions: &Permissions{
			Publish: &SubjectPermission{
				Allow: []string{"$SYS.>"},
				Deny:  []string{AuthCalloutSubject, authCalloutReplySubjects}, // Will be auto-added since in auth account.
			},
			Subscribe: &SubjectPermission{
				Deny: []string{AuthCalloutSubject, authCalloutReplySubjects}, // Will be auto-added since in auth account.
			},
		},
	}
	expires := userInfo.Expires
	userInfo.Expires = 0
	// Deny order isn't fixed.
	slices.Sort(userInfo.Permissions.Publish.Deny)
	slices.Sort(userInfo.Permissions.Subscribe.Deny)
	if !reflect.DeepEqual(dlc, userInfo) {
		t.Fatalf("User info for %q did not match", "dlc")
	}
	if expires > 10*time.Minute || expires < (10*time.Minute-5*time.Second) {
		t.Fatalf("Expected expires of ~%v, got %v", 10*time.Minute, expires)
	}

	// Callout with a token should also work, regardless of it being redacted in the user info.
	nc.Close()
	nc = at.Connect(nats.Token("SECRET_TOKEN"))
	defer nc.Close()

	resp, err = nc.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response = ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)

	userInfo = response.Data.(*UserInfo)
	dlc = &UserInfo{
		// Token MUST NOT be exposed in user info.
		UserID:      "[REDACTED]",
		Account:     globalAccountName,
		AccountName: globalAccountName,
		Permissions: &Permissions{
			Publish: &SubjectPermission{
				Allow: []string{"$SYS.>"},
				Deny:  []string{AuthCalloutSubject, authCalloutReplySubjects}, // Will be auto-added since in auth account.
			},
			Subscribe: &SubjectPermission{
				Deny: []string{AuthCalloutSubject, authCalloutReplySubjects}, // Will be auto-added since in auth account.
			},
		},
	}
	expires = userInfo.Expires
	userInfo.Expires = 0
	// Deny order isn't fixed.
	slices.Sort(userInfo.Permissions.Publish.Deny)
	slices.Sort(userInfo.Permissions.Subscribe.Deny)
	if !reflect.DeepEqual(dlc, userInfo) {
		t.Fatalf("User info for %q did not match", "dlc")
	}
	if expires > 10*time.Minute || expires < (10*time.Minute-5*time.Second) {
		t.Fatalf("Expected expires of ~%v, got %v", 10*time.Minute, expires)
	}
}

func TestAuthCalloutUpdateAccountClaimsClearsExternalAuthorization(t *testing.T) {
	opts := defaultServerOptions
	s := New(&opts)
	defer s.Shutdown()

	_, authAccPub := createKey(t)
	_, authUserPub := createKey(t)
	_, allowedAccPub := createKey(t)
	_, deniedAccPub := createKey(t)

	authAcc, err := s.RegisterAccount(authAccPub)
	require_NoError(t, err)

	claim := jwt.NewAccountClaims(authAccPub)
	claim.Name = "AUTH"
	claim.EnableExternalAuthorization(authUserPub)
	claim.Authorization.AllowedAccounts.Add(allowedAccPub)
	claim.Authorization.XKey = "test-xkey"
	s.UpdateAccountClaims(authAcc, claim)

	require_True(t, authAcc.hasExternalAuth())
	require_True(t, authAcc.isExternalAuthUser(authUserPub))
	require_True(t, authAcc.isAllowedAcount(allowedAccPub))
	require_False(t, authAcc.isAllowedAcount(deniedAccPub))
	require_Equal(t, authAcc.externalAuthXKey(), "test-xkey")

	claim = jwt.NewAccountClaims(authAccPub)
	claim.Name = "AUTH"
	s.UpdateAccountClaims(authAcc, claim)

	require_False(t, authAcc.hasExternalAuth())
	require_False(t, authAcc.isExternalAuthUser(authUserPub))
	require_False(t, authAcc.isAllowedAcount(allowedAccPub))
	require_Equal(t, authAcc.externalAuthXKey(), _EMPTY_)
}

func TestAuthCalloutMQTTJwtPassedInConnectOptions(t *testing.T) {
	storeDir := t.TempDir()
	conf := fmt.Sprintf(`
		listen: "127.0.0.1:-1"
		server_name: A
		jetstream: { max_mem_store: 256MB, max_file_store: 1GB, store_dir: %q }
		mqtt { host: "127.0.0.1", port: -1 }
		authorization {
			timeout: 1s
			users: [ { user: "auth", password: "pwd" } ]
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [ auth ]
			}
		}
	`, storeDir)

	ukp, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	require_NoError(t, err)
	upub, err := ukp.PublicKey()
	require_NoError(t, err)
	expectedJWT := createAuthUser(t, upub, _EMPTY_, globalAccountName, "", nil, 10*time.Minute, nil)
	seenJWT := make(chan string, 1)
	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		select {
		case seenJWT <- opts.JWT:
		default:
		}
		if opts.JWT != expectedJWT {
			m.Respond(nil)
			return
		}
		ujwt := createAuthUser(t, user, _EMPTY_, globalAccountName, "", nil, 10*time.Minute, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
	}

	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()

	mc, rc := authCalloutMQTTConnect(t, at.srv.getOpts().MQTT.Host, at.srv.getOpts().MQTT.Port, "mqtt-auth-callout", "ignored", expectedJWT)
	defer mc.Close()

	select {
	case got := <-seenJWT:
		require_Equal(t, got, expectedJWT)
	case <-time.After(2 * time.Second):
		t.Fatal("Did not receive auth callout request")
	}
	require_Equal(t, rc, mqttConnAckRCConnectionAccepted)
}

func TestAuthCalloutNonOperatorMQTTOpaquePassword(t *testing.T) {
	storeDir := t.TempDir()
	conf := fmt.Sprintf(`
		listen: "127.0.0.1:-1"
		server_name: A
		jetstream: { max_mem_store: 256MB, max_file_store: 1GB, store_dir: %q }
		mqtt { host: "127.0.0.1", port: -1 }
		authorization {
			timeout: 1s
			users: [ { user: "auth", password: "pwd" } ]
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [ auth ]
			}
		}
	`, storeDir)

	const opaquePassword = "external-jwt-or-token"
	type seenConnectOptions struct {
		jwt      string
		password string
	}
	seen := make(chan seenConnectOptions, 1)
	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		select {
		case seen <- seenConnectOptions{jwt: opts.JWT, password: opts.Password}:
		default:
		}
		if opts.JWT != _EMPTY_ || opts.Password != opaquePassword {
			m.Respond(nil)
			return
		}
		ujwt := createAuthUser(t, user, _EMPTY_, globalAccountName, "", nil, 10*time.Minute, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
	}

	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()

	mc, rc := authCalloutMQTTConnect(t, at.srv.getOpts().MQTT.Host, at.srv.getOpts().MQTT.Port, "mqtt-auth-callout", "ignored", opaquePassword)
	defer mc.Close()

	got := require_ChanRead(t, seen, 2*time.Second)
	require_Equal(t, got.jwt, _EMPTY_)
	require_Equal(t, got.password, opaquePassword)
	require_Equal(t, rc, mqttConnAckRCConnectionAccepted)
}

func TestAuthCalloutMultiAccounts(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: ZZ
		accounts {
            AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO {}
			BAR {}
			BAZ {}
		}
		authorization {
			timeout: 1s
			auth_callout {
				# Needs to be a public account nkey, will work for both server config and operator mode.
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`
	handler := func(m *nats.Msg) {
		user, si, ci, opts, _ := decodeAuthRequest(t, m.Data)
		require_True(t, si.Name == "ZZ")
		require_True(t, ci.Host == "127.0.0.1")
		// Allow dlc user and map to the BAZ account.
		if opts.Username == "dlc" && opts.Password == "zzz" {
			ujwt := createAuthUser(t, user, _EMPTY_, "BAZ", "", nil, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else {
			// Nil response signals no authentication.
			m.Respond(nil)
		}
	}

	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()

	// This one will use callout since not defined in server config.
	nc := at.Connect(nats.UserInfo("dlc", "zzz"))
	defer nc.Close()

	resp, err := nc.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response := ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)
	userInfo := response.Data.(*UserInfo)

	require_True(t, userInfo.UserID == "dlc")
	require_True(t, userInfo.Account == "BAZ")
}

func TestAuthCalloutReloadAccountMaxConnections(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		accounts {
			AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO { limits { max_connections: 3 } }
		}
		authorization {
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`
	var callouts atomic.Uint32
	handler := func(m *nats.Msg) {
		callouts.Add(1)
		user, si, _, _, _ := decodeAuthRequest(t, m.Data)
		ujwt := createAuthUser(t, user, "", "FOO", "", nil, 0, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
	}
	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()
	require_NoError(t, at.authClient.Flush())
	closed := make(chan *nats.Conn, 2)
	connect := func() *nats.Conn {
		return at.Connect(nats.UserInfo("external", "pwd"), nats.NoReconnect(),
			nats.ClosedHandler(func(nc *nats.Conn) { closed <- nc }))
	}
	clients := []*nats.Conn{connect(), connect()}
	reload := func(limit int) {
		t.Helper()
		updated := strings.Replace(conf, "max_connections: 3", fmt.Sprintf("max_connections: %d", limit), 1)
		changeCurrentConfigContentWithNewContent(t, at.conf, []byte(updated))
		require_NoError(t, at.srv.Reload())
	}

	// Existing connections may fill the limit, including on unchanged reloads.
	for range 2 {
		reload(2)
		for _, nc := range clients {
			require_NoError(t, nc.Flush())
		}
	}

	// Lowering the limit below the current count must close only the excess.
	reload(1)
	var disconnected *nats.Conn
	select {
	case disconnected = <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Reload did not enforce the account connection limit")
	}
	require_Error(t, disconnected.LastError())
	require_Contains(t, disconnected.LastError().Error(), ErrTooManyAccountConnections.Error())
	for _, nc := range clients {
		if nc != disconnected {
			require_NoError(t, nc.Flush())
		}
	}
	acc, err := at.srv.LookupAccount("FOO")
	require_NoError(t, err)
	require_Equal(t, acc.NumLocalConnections(), 1)
	require_Equal(t, callouts.Load(), uint32(2))
}

func TestAuthCalloutNotInvokedOnAccountMaxConnections(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: ZZ
		accounts {
			AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO {
				users [ {user: "foo", password: "pwd"} ]
				limits { max_connections: 1 }
			}
		}
		authorization {
			timeout: 1s
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`
	callouts := uint32(0)
	handler := func(m *nats.Msg) {
		atomic.AddUint32(&callouts, 1)
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		if opts.Username == "foo" && opts.Password == "pwd" {
			ujwt := createAuthUser(t, user, _EMPTY_, "FOO", "", nil, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else {
			m.Respond(nil)
		}
	}
	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()

	// The first connection takes the only slot for FOO. Since no allowed_accounts
	// are set, every account is delegated, so this one goes through the callout.
	nc := at.Connect(nats.UserInfo("foo", "pwd"))
	defer nc.Close()
	require_Equal(t, atomic.LoadUint32(&callouts), 1)

	// The second connection has valid credentials, but the account is full.
	// This must be rejected with the max connections error and must not be
	// delegated to the auth callout service.
	_, err := at.NewClient(nats.UserInfo("foo", "pwd"))
	require_Error(t, err)
	require_Contains(t, err.Error(), ErrTooManyAccountConnections.Error())
	// The callout request is sent asynchronously, so give it a moment to
	// (not) arrive before checking.
	time.Sleep(250 * time.Millisecond)
	require_Equal(t, atomic.LoadUint32(&callouts), 1)
}

func TestAuthCalloutAllowedAccounts(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: ZZ
		accounts {
			AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO { users [ {user: "foo", password: "pwd"} ] }
			BAR {}
			SYS { users [ {user: "sys", password: "pwd"} ] }
		}
		system_account: SYS
		no_auth_user: foo
		authorization {
			timeout: 1s
			auth_callout {
				# Needs to be a public account nkey, will work for both server config and operator mode.
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
				allowed_accounts: [ BAR ]
			}
		}
	`
	handler := func(m *nats.Msg) {
		t.Helper()
		user, si, ci, opts, _ := decodeAuthRequest(t, m.Data)
		require_True(t, si.Name == "ZZ")
		require_True(t, ci.Host == "127.0.0.1")
		// Allow dlc user and map to the BAZ account.
		if opts.Username == "dlc" && opts.Password == "zzz" {
			ujwt := createAuthUser(t, user, _EMPTY_, "BAR", "", nil, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else {
			// Nil response signals no authentication.
			m.Respond(nil)
		}
	}

	check := func(at *authTest, user, password, account string) {
		t.Helper()

		var nc *nats.Conn
		// Assume no auth user.
		if password == "" {
			nc = at.Connect()
		} else {
			nc = at.Connect(nats.UserInfo(user, password))
		}
		defer nc.Close()

		resp, err := nc.Request(userDirectInfoSubj, nil, time.Second)
		require_NoError(t, err)
		response := ServerAPIResponse{Data: &UserInfo{}}
		err = json.Unmarshal(resp.Data, &response)
		require_NoError(t, err)
		userInfo := response.Data.(*UserInfo)

		require_True(t, userInfo.UserID == user)
		require_True(t, userInfo.Account == account)
	}

	tests := []struct {
		user     string
		password string
		account  string
	}{
		{"dlc", "zzz", "BAR"},
		{"foo", "", "FOO"},
		{"sys", "pwd", "SYS"},
	}

	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()

	for _, test := range tests {
		t.Run(test.user, func(t *testing.T) {
			at.t = t
			check(at, test.user, test.password, test.account)
		})
	}
}

// A credential-less client that sends a non-CONNECT protocol op first (e.g.
// PING) must be run through the same auth callout as a CONNECT client. Prior to
// the fix, the pre-CONNECT no_auth_user fast path in the parser registered the
// user directly and never invoked the callout, letting a client the callout
// would have denied become fully authorized.
func TestAuthCalloutNoAuthUserPreConnectInvokesCallout(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: ZZ
		accounts {
			AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO { users [ {user: "foo", password: "pwd"} ] }
			SYS { users [ {user: "sys", password: "pwd"} ] }
		}
		system_account: SYS
		no_auth_user: foo
		authorization {
			timeout: 1s
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
				# allowed_accounts absent => every account (including FOO, the
				# no_auth_user's account) is in scope, so the callout is the gate.
			}
		}
	`
	var calloutInvoked atomic.Int32
	handler := func(m *nats.Msg) {
		calloutInvoked.Add(1)
		// Deny everyone: a nil response signals no authentication.
		m.Respond(nil)
	}

	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()

	// Raw TCP connection so we control the first protocol op. Send PING before
	// any CONNECT, which is what triggers the pre-CONNECT fast path.
	c, err := net.Dial("tcp", at.srv.Addr().String())
	require_NoError(t, err)
	defer c.Close()

	br := bufio.NewReader(c)
	// Read and discard the initial INFO line.
	_, err = br.ReadString('\n')
	require_NoError(t, err)

	_, err = c.Write([]byte("PING\r\n"))
	require_NoError(t, err)

	require_NoError(t, c.SetReadDeadline(time.Now().Add(2*time.Second)))
	line, err := br.ReadString('\n')
	require_NoError(t, err)

	// The callout denied the client, so we must get an authorization violation,
	// never a PONG.
	require_False(t, strings.HasPrefix(line, "PONG"))
	require_Contains(t, line, "Authorization Violation")

	// The callout must actually have been consulted on this path.
	require_True(t, calloutInvoked.Load() > 0)
}

// A PING-first no_auth_user admitted by an auth callout with an expiring JWT
// must still be disconnected at expiry. The pre-CONNECT fast path installs the
// JWT expiration timer and the auth-timeout timer in the same c.atmr slot, so
// it must clear the auth timer before authenticating (mirroring processConnect)
// rather than after, or it would drop the expiration timer and leave the client
// connected past expiry.
func TestAuthCalloutNoAuthUserPreConnectHonorsExpiration(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: ZZ
		accounts {
			AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO { users [ {user: "foo", password: "pwd"} ] }
			SYS { users [ {user: "sys", password: "pwd"} ] }
		}
		system_account: SYS
		no_auth_user: foo
		authorization {
			timeout: 1s
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`
	handler := func(m *nats.Msg) {
		user, si, _, _, _ := decodeAuthRequest(t, m.Data)
		// Grant, mapping to FOO with a short JWT expiry so the server must
		// install and honor an expiration timer.
		ujwt := createAuthUser(t, user, "foo", "FOO", "", nil, time.Second, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
	}

	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()

	c, err := net.Dial("tcp", at.srv.Addr().String())
	require_NoError(t, err)
	defer c.Close()

	br := bufio.NewReader(c)
	// Read and discard the initial INFO line.
	_, err = br.ReadString('\n')
	require_NoError(t, err)

	_, err = c.Write([]byte("PING\r\n"))
	require_NoError(t, err)

	// The callout granted the connection, so the first reply is a PONG.
	require_NoError(t, c.SetReadDeadline(time.Now().Add(2*time.Second)))
	line, err := br.ReadString('\n')
	require_NoError(t, err)
	require_True(t, strings.HasPrefix(line, "PONG"))

	// The JWT expires ~1s out. The expiration timer must survive and fire,
	// disconnecting us with an auth-expired error.
	require_NoError(t, c.SetReadDeadline(time.Now().Add(5*time.Second)))
	var expired bool
	for {
		line, err = br.ReadString('\n')
		if err != nil {
			// Server closed the connection after signaling expiry.
			break
		}
		if strings.Contains(line, "User Authentication Expired") {
			expired = true
		}
	}
	require_True(t, expired)
}

func TestAuthCalloutClientTLSCerts(t *testing.T) {
	conf := `
		listen: "localhost:-1"
		server_name: T

		tls {
			cert_file = "../test/configs/certs/tlsauth/server.pem"
			key_file = "../test/configs/certs/tlsauth/server-key.pem"
			ca_file = "../test/configs/certs/tlsauth/ca.pem"
			verify = true
		}

		accounts {
            AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO {}
		}
		authorization {
			timeout: 1s
			auth_callout {
				# Needs to be a public account nkey, will work for both server config and operator mode.
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`
	handler := func(m *nats.Msg) {
		user, si, ci, _, ctls := decodeAuthRequest(t, m.Data)
		require_True(t, si.Name == "T")
		require_True(t, ci.Host == "127.0.0.1")
		require_True(t, ctls != nil)
		// Zero since we are verified and will be under verified chains.
		require_True(t, len(ctls.Certs) == 0)
		require_True(t, len(ctls.VerifiedChains) == 1)
		// Since we have a CA.
		require_True(t, len(ctls.VerifiedChains[0]) == 2)
		blk, _ := pem.Decode([]byte(ctls.VerifiedChains[0][0]))
		cert, err := x509.ParseCertificate(blk.Bytes)
		require_NoError(t, err)
		if strings.HasPrefix(cert.Subject.String(), "CN=example.com") {
			// Override blank name here, server will substitute.
			ujwt := createAuthUser(t, user, "dlc", "FOO", "", nil, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		}
	}

	ac := NewAuthTest(t, conf, handler,
		nats.UserInfo("auth", "pwd"),
		nats.ClientCert("../test/configs/certs/tlsauth/client2.pem", "../test/configs/certs/tlsauth/client2-key.pem"),
		nats.RootCAs("../test/configs/certs/tlsauth/ca.pem"))
	defer ac.Cleanup()

	// Will use client cert to determine user.
	nc := ac.Connect(
		nats.ClientCert("../test/configs/certs/tlsauth/client2.pem", "../test/configs/certs/tlsauth/client2-key.pem"),
		nats.RootCAs("../test/configs/certs/tlsauth/ca.pem"),
	)
	defer nc.Close()

	resp, err := nc.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response := ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)
	userInfo := response.Data.(*UserInfo)

	require_True(t, userInfo.UserID == "dlc")
	require_True(t, userInfo.Account == "FOO")
}

func TestAuthCalloutOptionalClientTLSCerts(t *testing.T) {
	conf := `
		listen: "localhost:-1"
		tls {
			cert_file: "../test/configs/certs/tlsauth/server.pem"
			key_file: "../test/configs/certs/tlsauth/server-key.pem"
			ca_file: "../test/configs/certs/tlsauth/ca.pem"
			verify: optional
		}
		accounts {
			AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO {}
		}
		authorization {
			timeout: 1s
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`
	certPEM, err := os.ReadFile("../test/configs/certs/tlsauth/client2.pem")
	require_NoError(t, err)
	certBlock, _ := pem.Decode(certPEM)
	require_NotNil(t, certBlock)

	for _, withCert := range []bool{true, false} {
		t.Run(fmt.Sprintf("%v", withCert), func(t *testing.T) {
			seen := make(chan *jwt.ClientTLS, 1)
			handler := func(m *nats.Msg) {
				user, si, _, _, ctls := decodeAuthRequest(t, m.Data)
				seen <- ctls
				ujwt := createAuthUser(t, user, "client", "FOO", "", nil, 0, nil)
				require_NoError(t, m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0)))
			}
			ac := NewAuthTest(t, conf, handler,
				nats.UserInfo("auth", "pwd"),
				nats.RootCAs("../test/configs/certs/tlsauth/ca.pem"),
			)
			defer ac.Cleanup()

			clientOpts := []nats.Option{
				nats.RootCAs("../test/configs/certs/tlsauth/ca.pem"),
				nats.NoReconnect(),
			}
			if withCert {
				clientOpts = append(clientOpts, nats.ClientCert(
					"../test/configs/certs/tlsauth/client2.pem",
					"../test/configs/certs/tlsauth/client2-key.pem"),
				)
			}
			nc := ac.Connect(clientOpts...)
			defer nc.Close()

			ctls := require_ChanRead(t, seen, time.Second)
			require_NotNil(t, ctls)
			require_NotEqual(t, ctls.Version, "")
			require_NotEqual(t, ctls.Cipher, "")
			require_Equal(t, len(ctls.Certs), 0)
			if withCert {
				require_Equal(t, len(ctls.VerifiedChains), 1)
				require_Equal(t, len(ctls.VerifiedChains[0]), 2)
				block, _ := pem.Decode([]byte(ctls.VerifiedChains[0][0]))
				require_NotNil(t, block)
				require_True(t, bytes.Equal(block.Bytes, certBlock.Bytes))
			} else {
				require_Equal(t, len(ctls.VerifiedChains), 0)
			}
		})
	}
}

func TestAuthCalloutVerifiedUserCalloutsWithSig(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		authorization {
			timeout: 1s
			users: [
				{ user: "auth", password: "pwd" }
 				{ nkey: "UBO2MQV67TQTVIRV3XFTEZOACM4WLOCMCDMAWN5QVN5PI2N6JHTVDRON" }
 			]
			auth_callout {
				# Needs to be a public account nkey, will work for both server config and operator mode.
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				# users that will power the auth callout service.
				auth_users: [ auth ]
			}
		}
	`
	callouts := uint32(0)
	handler := func(m *nats.Msg) {
		atomic.AddUint32(&callouts, 1)
		user, si, ci, opts, _ := decodeAuthRequest(t, m.Data)
		require_True(t, si.Name == "A")
		require_True(t, ci.Host == "127.0.0.1")
		require_True(t, opts.SignedNonce != _EMPTY_)
		require_True(t, ci.Nonce != _EMPTY_)
		ujwt := createAuthUser(t, user, _EMPTY_, globalAccountName, "", nil, 0, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
	}
	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	seedFile := createTempFile(t, _EMPTY_)
	defer removeFile(t, seedFile.Name())
	seedFile.WriteString(authCalloutSeed)
	nkeyOpt, err := nats.NkeyOptionFromSeed(seedFile.Name())
	require_NoError(t, err)

	nc := ac.Connect(nkeyOpt)
	defer nc.Close()

	// Make sure that the callout was called.
	if atomic.LoadUint32(&callouts) != 1 {
		t.Fatalf("Expected callout to be called")
	}

	resp, err := nc.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response := ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)

	userInfo := response.Data.(*UserInfo)

	dlc := &UserInfo{
		UserID:      "UBO2MQV67TQTVIRV3XFTEZOACM4WLOCMCDMAWN5QVN5PI2N6JHTVDRON",
		Account:     globalAccountName,
		AccountName: globalAccountName,
		Permissions: &Permissions{
			Publish: &SubjectPermission{
				Deny: []string{AuthCalloutSubject, authCalloutReplySubjects}, // Will be auto-added since in auth account.
			},
			Subscribe: &SubjectPermission{
				Deny: []string{AuthCalloutSubject, authCalloutReplySubjects}, // Will be auto-added since in auth account.
			},
		},
	}
	// Deny order isn't fixed.
	slices.Sort(userInfo.Permissions.Publish.Deny)
	slices.Sort(userInfo.Permissions.Subscribe.Deny)
	if !reflect.DeepEqual(dlc, userInfo) {
		t.Fatalf("User info for %q did not match", "dlc")
	}
}

// For creating the authorized users in operator mode.
func createAuthServiceUser(t *testing.T, accKp nkeys.KeyPair) (pub, creds string) {
	t.Helper()
	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, accKp.Algorithm())
	seed, _ := ukp.Seed()
	upub, _ := ukp.PublicKey()
	uclaim := newJWTTestUserClaims()
	uclaim.Name = "auth-service"
	uclaim.Subject = upub
	vr := jwt.ValidationResults{}
	uclaim.Validate(&vr)
	require_Len(t, len(vr.Errors()), 0)
	ujwt, err := uclaim.Encode(accKp)
	require_NoError(t, err)
	return upub, genCredsFile(t, ujwt, seed)
}

func createBasicAccountUser(t *testing.T, accKp nkeys.KeyPair) (creds string) {
	return createBasicAccount(t, "auth-client", accKp, true)
}

func createBasicAccountLeaf(t *testing.T, accKp nkeys.KeyPair) (creds string) {
	return createBasicAccount(t, "auth-leaf", accKp, false)
}

func createBasicAccountBearer(t *testing.T, accKp nkeys.KeyPair) string {
	t.Helper()
	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, accKp.Algorithm())
	upub, _ := ukp.PublicKey()
	uclaim := newJWTTestUserClaims()
	uclaim.Name = "default_sentinel"
	uclaim.Subject = upub
	uclaim.BearerToken = true

	uclaim.Permissions.Pub.Deny.Add(">")
	uclaim.Permissions.Sub.Deny.Add(">")

	vr := jwt.ValidationResults{}
	uclaim.Validate(&vr)
	require_Len(t, len(vr.Errors()), 0)
	ujwt, err := uclaim.Encode(accKp)
	require_NoError(t, err)
	return ujwt
}

func createBasicAccount(t *testing.T, name string, accKp nkeys.KeyPair, addDeny bool) (creds string) {
	t.Helper()
	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, accKp.Algorithm())
	seed, _ := ukp.Seed()
	upub, _ := ukp.PublicKey()
	uclaim := newJWTTestUserClaims()
	uclaim.Subject = upub
	uclaim.Name = name
	if addDeny {
		// For these deny all permission
		uclaim.Permissions.Pub.Deny.Add(">")
		uclaim.Permissions.Sub.Deny.Add(">")
	}
	vr := jwt.ValidationResults{}
	uclaim.Validate(&vr)
	require_Len(t, len(vr.Errors()), 0)
	ujwt, err := uclaim.Encode(accKp)
	require_NoError(t, err)
	return genCredsFile(t, ujwt, seed)
}

func TestAuthCalloutOperatorModeInvalidSentinelDoesNotCallout(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysJWT, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	akp, apub := createKey(t)
	authUser, authCreds := createAuthServiceUser(t, akp)
	defer removeFile(t, authCreds)
	authClaim := jwt.NewAccountClaims(apub)
	authClaim.EnableExternalAuthorization(authUser)
	authJWT, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	sentinel, err := nkeys.CreateUser()
	require_NoError(t, err)
	sentinelPub, err := sentinel.PublicKey()
	require_NoError(t, err)
	sentinelClaim := jwt.NewUserClaims(sentinelPub)
	sentinelClaim.Pub.Deny.Add(">")
	sentinelClaim.Sub.Deny.Add(">")
	sentinelJWT, err := sentinelClaim.Encode(akp)
	require_NoError(t, err)

	conf := fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
			%s: %s
		}
	`, ojwt, spub, apub, authJWT, spub, sysJWT)

	var callouts atomic.Uint32
	at := NewAuthTest(t, conf, func(_ *nats.Msg) {
		callouts.Add(1)
	}, nats.UserCredentials(authCreds))
	defer at.Cleanup()

	globalRequests := make(chan struct{}, 1)
	sub, err := at.srv.gacc.subscribeInternal(AuthCalloutSubject, func(_ *subscription, _ *client, _ *Account, _, _ string, _ []byte) {
		globalRequests <- struct{}{}
	})
	require_NoError(t, err)
	defer at.srv.gacc.unsubscribeInternal(sub)

	other, _ := createKey(t)
	_, err = at.NewClient(
		nats.UserJWT(
			func() (string, error) { return sentinelJWT, nil },
			func(nonce []byte) ([]byte, error) { return other.Sign(nonce) },
		),
		nats.UserInfo("victim", "password"),
		nats.Token("token"),
	)
	require_Error(t, err)
	require_Equal(t, callouts.Load(), uint32(0))
	select {
	case <-globalRequests:
		t.Fatal("Invalid sentinel triggered an auth callout in the global account")
	case <-time.After(250 * time.Millisecond):
	}
}

func createScopedUser(t *testing.T, accKp nkeys.KeyPair, sk nkeys.KeyPair) (creds string) {
	t.Helper()
	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, sk.Algorithm())
	seed, _ := ukp.Seed()
	upub, _ := ukp.PublicKey()
	uclaim := newJWTTestUserClaims()
	apk, _ := accKp.PublicKey()
	uclaim.IssuerAccount = apk
	uclaim.Subject = upub
	uclaim.Name = "scoped-user"
	uclaim.SetScoped(true)

	// Uncomment this to set the sub limits
	// uclaim.Limits.Subs = 0
	vr := jwt.ValidationResults{}
	uclaim.Validate(&vr)
	require_Len(t, len(vr.Errors()), 0)
	ujwt, err := uclaim.Encode(sk)
	require_NoError(t, err)
	return genCredsFile(t, ujwt, seed)
}

func TestAuthCalloutOperatorNoServerConfigCalloutAllowed(t *testing.T) {
	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		resolver: MEM
		authorization {
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [ auth ]
			}
		}
    `, ojwt)))
	defer removeFile(t, conf)

	opts := LoadConfig(conf)
	_, err := NewServer(opts)
	require_Error(t, err, errors.New("operators do not allow authorization callouts to be configured directly"))
}

func TestAuthCalloutOperatorModeBasics(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// TEST account.
	tkp, tpub := createKey(t)
	tSigningKp, tSigningPub := createKey(t)
	accClaim := jwt.NewAccountClaims(tpub)
	accClaim.Name = "TEST"
	accClaim.SigningKeys.Add(tSigningPub)
	scope, scopedKp := newScopedRole(t, "foo", []string{"foo.>", "$SYS.REQ.USER.INFO"}, []string{"foo.>", "_INBOX.>"}, false)
	accClaim.SigningKeys.AddScopedSigner(scope)
	accJwt, err := accClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH service account.
	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)

	apub, err := akp.PublicKey()
	require_NoError(t, err)

	// The authorized user for the service.
	upub, creds := createAuthServiceUser(t, akp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(apub)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	authClaim.Authorization.AllowedAccounts.Add(tpub)
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	defaultSentinel := createBasicAccountBearer(t, akp)

	conf := fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
			%s: %s
			%s: %s
		}
        default_sentinel: %s
    `, ojwt, spub, apub, authJwt, tpub, accJwt, spub, sysJwt, defaultSentinel)

	const secretToken = "--XX--"
	const dummyToken = "--ZZ--"
	const skKeyToken = "--SK--"
	const scopedToken = "--Scoped--"
	const badScopedToken = "--BADScoped--"
	const defaultToken = "--Default--"
	const nonceChallengeToken = "--NonceChallenge--"

	dkp, notAllowAccountPub := createKey(t)
	handler := func(m *nats.Msg) {
		user, si, client, opts, _ := decodeAuthRequest(t, m.Data)
		if opts.Token == secretToken {
			ujwt := createAuthUser(t, user, "dlc", tpub, "", tkp, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else if opts.Token == dummyToken {
			ujwt := createAuthUser(t, user, "dummy", notAllowAccountPub, "", dkp, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else if opts.Token == skKeyToken {
			ujwt := createAuthUser(t, user, "sk", tpub, tpub, tSigningKp, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else if opts.Token == scopedToken {
			// must have no limits set
			ujwt := createAuthUser(t, user, "scoped", tpub, tpub, scopedKp, 0, &jwt.UserPermissionLimits{})
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else if opts.Token == badScopedToken {
			// limits are nil - here which result in a default user - this will fail scoped
			ujwt := createAuthUser(t, user, "bad-scoped", tpub, tpub, scopedKp, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else if opts.Token == defaultToken {
			ujwt := createAuthUser(t, user, "default", tpub, "", tkp, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else if opts.Token == nonceChallengeToken {
			pub, err := nkeys.FromPublicKey(opts.Nkey)
			require_NoError(t, err)
			sig, err := base64.RawURLEncoding.DecodeString(opts.SignedNonce)
			require_NoError(t, err)
			// validate the signature of the nonce using the user nkey
			err = pub.Verify([]byte(client.Nonce), sig)
			require_NoError(t, err)
			ujwt := createAuthUser(t, user, "nonced", tpub, "", tkp, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else {
			m.Respond(nil)
		}
	}

	ac := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer ac.Cleanup()
	resp, err := ac.authClient.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response := ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)

	userInfo := response.Data.(*UserInfo)
	expected := &UserInfo{
		UserID:      upub,
		Account:     apub,
		AccountName: "AUTH",
		UserName:    "auth-service",
		Permissions: &Permissions{
			Publish: &SubjectPermission{
				Deny: []string{AuthCalloutSubject}, // Will be auto-added since in auth account.
			},
			Subscribe: &SubjectPermission{},
		},
	}
	if !reflect.DeepEqual(expected, userInfo) {
		t.Fatalf("User info did not match expected, expected auto-deny permissions on callout subject")
	}

	// Bearer token etc..
	// This is used by all users, and the customization will be in other connect args.
	// This needs to also be bound to the authorization account.
	creds = createBasicAccountUser(t, akp)
	defer removeFile(t, creds)

	// We require a token.
	ac.RequireConnectError(nats.UserCredentials(creds))

	// Send correct token. This should switch us to the test account.
	nc := ac.Connect(nats.UserCredentials(creds), nats.Token(secretToken))
	require_NoError(t, err)
	defer nc.Close()

	resp, err = nc.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response = ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)

	userInfo = response.Data.(*UserInfo)

	// Make sure we switch accounts.
	if userInfo.Account != tpub {
		t.Fatalf("Expected to be switched to %q, but got %q", tpub, userInfo.Account)
	}

	// Now make sure that if the authorization service switches to an account that is not allowed, we reject.
	ac.RequireConnectError(nats.UserCredentials(creds), nats.Token(dummyToken))

	// Send the signing key token. This should switch us to the test account, but the user
	// is signed with the account signing key
	nc = ac.Connect(nats.UserCredentials(creds), nats.Token(skKeyToken))
	defer nc.Close()

	resp, err = nc.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response = ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)

	userInfo = response.Data.(*UserInfo)
	if userInfo.Account != tpub {
		t.Fatalf("Expected to be switched to %q, but got %q", tpub, userInfo.Account)
	}

	// bad scoped user
	ac.RequireConnectError(nats.UserCredentials(creds), nats.Token(badScopedToken))

	// Send the signing key token. This should switch us to the test account, but the user
	// is signed with the account signing key
	nc = ac.Connect(nats.UserCredentials(creds), nats.Token(scopedToken))
	require_NoError(t, err)
	defer nc.Close()

	resp, err = nc.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response = ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)

	userInfo = response.Data.(*UserInfo)
	if userInfo.Account != tpub {
		t.Fatalf("Expected to be switched to %q, but got %q", tpub, userInfo.Account)
	}
	require_True(t, len(userInfo.Permissions.Publish.Allow) == 2)
	slices.Sort(userInfo.Permissions.Publish.Allow)
	require_Equal(t, "foo.>", userInfo.Permissions.Publish.Allow[1])
	slices.Sort(userInfo.Permissions.Subscribe.Allow)
	require_True(t, len(userInfo.Permissions.Subscribe.Allow) == 2)
	require_Equal(t, "foo.>", userInfo.Permissions.Subscribe.Allow[1])

	// this connects without a credential, so will be assigned the default sentinel
	nc = ac.Connect(nats.Token(defaultToken))
	require_NoError(t, err)
	defer nc.Close()

	resp, err = nc.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response = ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	ui := response.Data.(*UserInfo)
	require_Equal(t, "default", ui.UserID)
	require_NoError(t, err)

	// this provides no sentinel (ie. default sentinel used), allowing to provide a nkey that will be used in the nonce challenge
	// we make sure that the nkey is not rejected, and the connection should succeed if nonce challenge can be verified.
	nkUsr, err := nkeys.CreateUser()
	require_NoError(t, err)
	nkPub, err := nkUsr.PublicKey()
	require_NoError(t, err)
	nc = ac.Connect(nats.Token(nonceChallengeToken), nats.Nkey(nkPub, func(nonce []byte) ([]byte, error) {
		return nkUsr.Sign(nonce)
	}))
	require_NoError(t, err)
	defer nc.Close()

	resp, err = nc.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response = ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	ui = response.Data.(*UserInfo)
	require_Equal(t, "nonced", ui.UserID)
	require_NoError(t, err)

}

func testAuthCalloutScopedUser(t *testing.T, allowAnyAccount bool) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// TEST account.
	_, tpub := createKey(t)
	_, tSigningPub := createKey(t)
	accClaim := jwt.NewAccountClaims(tpub)
	accClaim.Name = "TEST"
	accClaim.SigningKeys.Add(tSigningPub)
	scope, scopedKp := newScopedRole(t, "foo", []string{"foo.>", "$SYS.REQ.USER.INFO"}, []string{"foo.>", "_INBOX.>"}, true)
	scope.Template.Limits.Subs = 10
	scope.Template.Limits.Payload = 512
	accClaim.SigningKeys.AddScopedSigner(scope)
	accJwt, err := accClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH service account.
	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)

	apub, err := akp.PublicKey()
	require_NoError(t, err)

	// The authorized user for the service.
	upub, creds := createAuthServiceUser(t, akp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(apub)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	if allowAnyAccount {
		authClaim.Authorization.AllowedAccounts.Add("*")
	} else {
		authClaim.Authorization.AllowedAccounts.Add(tpub)
	}
	// the scope for the bearer token which has no permissions
	sentinelScope, authKP := newScopedRole(t, "sentinel", nil, nil, false)
	sentinelScope.Template.Sub.Deny.Add(">")
	sentinelScope.Template.Pub.Deny.Add(">")
	sentinelScope.Template.Limits.Subs = 0
	sentinelScope.Template.Payload = 0
	authClaim.SigningKeys.AddScopedSigner(sentinelScope)

	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	conf := fmt.Sprintf(`
        listen: 127.0.0.1:-1
        operator: %s
        system_account: %s
        resolver: MEM
        resolver_preload: {
            %s: %s
            %s: %s
            %s: %s
        }
    `, ojwt, spub, apub, authJwt, tpub, accJwt, spub, sysJwt)

	const scopedToken = "--Scoped--"
	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		if opts.Token == scopedToken {
			// must have no limits set
			ujwt := createAuthUser(t, user, "scoped", tpub, tpub, scopedKp, 0, &jwt.UserPermissionLimits{})
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else {
			m.Respond(nil)
		}
	}

	ac := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer ac.Cleanup()
	resp, err := ac.authClient.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response := ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)

	userInfo := response.Data.(*UserInfo)
	expected := &UserInfo{
		UserID:      upub,
		Account:     apub,
		AccountName: "AUTH",
		UserName:    "auth-service",
		Permissions: &Permissions{
			Publish: &SubjectPermission{
				Deny: []string{AuthCalloutSubject}, // Will be auto-added since in auth account.
			},
			Subscribe: &SubjectPermission{},
		},
	}
	if !reflect.DeepEqual(expected, userInfo) {
		t.Fatalf("User info did not match expected, expected auto-deny permissions on callout subject")
	}

	// Bearer token - this has no permissions see sentinelScope
	// This is used by all users, and the customization will be in other connect args.
	// This needs to also be bound to the authorization account.
	creds = createScopedUser(t, akp, authKP)
	defer removeFile(t, creds)

	// Send the signing key token. This should switch us to the test account, but the user
	// is signed with the account signing key
	nc := ac.Connect(nats.UserCredentials(creds), nats.Token(scopedToken))

	resp, err = nc.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response = ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)

	userInfo = response.Data.(*UserInfo)
	if userInfo.Account != tpub {
		t.Fatalf("Expected to be switched to %q, but got %q", tpub, userInfo.Account)
	}
	require_True(t, len(userInfo.Permissions.Publish.Allow) == 2)
	slices.Sort(userInfo.Permissions.Publish.Allow)
	require_Equal(t, "foo.>", userInfo.Permissions.Publish.Allow[1])
	slices.Sort(userInfo.Permissions.Subscribe.Allow)
	require_True(t, len(userInfo.Permissions.Subscribe.Allow) == 2)
	require_Equal(t, "foo.>", userInfo.Permissions.Subscribe.Allow[1])
	// Limits come from the scoped signing key template.
	requireClientLimits(t, ac.srv, nc, 512, 10)

	_, err = nc.Subscribe("foo.>", func(msg *nats.Msg) {
		t.Log("got request on foo.>")
		require_NoError(t, msg.Respond(nil))
	})
	require_NoError(t, err)

	m, err := nc.Request("foo.bar", nil, time.Second)
	require_NoError(t, err)
	require_NotNil(t, m)
	t.Log("go response from foo.bar")

	nc.Close()
}

func TestAuthCalloutScopedUserTemplateProxyRequired(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// TEST account with a scoped signing key that requires a proxy.
	_, tpub := createKey(t)
	accClaim := jwt.NewAccountClaims(tpub)
	accClaim.Name = "TEST"
	proxyScope, proxyKp := newScopedRole(t, "proxy", []string{">"}, []string{">"}, false)
	proxyScope.Template.ProxyRequired = true
	accClaim.SigningKeys.AddScopedSigner(proxyScope)
	okScope, okKp := newScopedRole(t, "ok", []string{">"}, []string{">"}, false)
	accClaim.SigningKeys.AddScopedSigner(okScope)
	accJwt, err := accClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH service account.
	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)
	apub, err := akp.PublicKey()
	require_NoError(t, err)

	upub, creds := createAuthServiceUser(t, akp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(apub)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	authClaim.Authorization.AllowedAccounts.Add(tpub)
	sentinelScope, sentinelKp := newScopedRole(t, "sentinel", nil, nil, false)
	sentinelScope.Template.Sub.Deny.Add(">")
	sentinelScope.Template.Pub.Deny.Add(">")
	authClaim.SigningKeys.AddScopedSigner(sentinelScope)
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	sentinelCreds := createScopedUser(t, akp, sentinelKp)
	defer removeFile(t, sentinelCreds)

	conf := fmt.Sprintf(`
        listen: 127.0.0.1:-1
        operator: %s
        system_account: %s
        resolver: MEM
        resolver_preload: {
            %s: %s
            %s: %s
            %s: %s
        }
    `, ojwt, spub, apub, authJwt, tpub, accJwt, spub, sysJwt)

	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		var skp nkeys.KeyPair
		switch opts.Token {
		case "proxy":
			skp = proxyKp
		case "ok":
			skp = okKp
		default:
			m.Respond(nil)
			return
		}
		// The user JWT itself has no constraints, only the scoped template does.
		ujwt := createAuthUser(t, user, _EMPTY_, tpub, tpub, skp, 0, &jwt.UserPermissionLimits{})
		m.Respond(serviceResponse(t, user, si.ID, ujwt, _EMPTY_, 0))
	}

	ac := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer ac.Cleanup()

	nc := ac.Connect(nats.UserCredentials(sentinelCreds), nats.Token("ok"))
	nc.Close()

	_, err = ac.NewClient(nats.UserCredentials(sentinelCreds), nats.Token("proxy"))
	require_True(t, errors.Is(err, nats.ErrAuthorization))
	checkFor(t, time.Second, 10*time.Millisecond, func() error {
		cz, err := ac.srv.Connz(&ConnzOptions{State: ConnClosed})
		require_NoError(t, err)
		for _, ci := range cz.Conns {
			if ci.Reason == ProxyRequired.String() {
				return nil
			}
		}
		return errors.New("no connection closed with proxy required reason")
	})
}

func TestAuthCalloutAllowedConnectionTypes(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		websocket { listen: "127.0.0.1:-1", no_tls: true }
		authorization {
			timeout: 1s
			users: [ { user: "auth", password: "pwd" } ]
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [ auth ]
			}
		}
	`
	tests := []struct {
		name            string
		connectionTypes []string
		ws              bool
		allowed         bool
	}{
		{"allowed", []string{jwt.ConnectionTypeStandard}, false, true},
		{"not allowed", []string{jwt.ConnectionTypeWebsocket}, false, false},
		{"allowed websocket", []string{jwt.ConnectionTypeWebsocket}, true, true},
		{"not allowed websocket", []string{jwt.ConnectionTypeStandard}, true, false},
		{"allowed lowercase", []string{strings.ToLower(jwt.ConnectionTypeStandard)}, false, true},
		{"allowed with unknown", []string{jwt.ConnectionTypeStandard, "SomeNewType"}, false, true},
		{"not allowed with unknown", []string{"SomeNewType"}, false, false},
	}
	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		var j jwt.UserPermissionLimits
		j.Subs = jwt.NoLimit
		j.Payload = jwt.NoLimit
		for _, test := range tests {
			if test.name == opts.Username {
				j.AllowedConnectionTypes = test.connectionTypes
			}
		}
		ujwt := createAuthUser(t, user, _EMPTY_, globalAccountName, "", nil, 10*time.Minute, &j)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
	}
	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var nc *nats.Conn
			var err error
			if test.ws {
				nc, err = at.WSNewClient(nats.UserInfo(test.name, "pwd"))
			} else {
				nc, err = at.NewClient(nats.UserInfo(test.name, "pwd"))
			}
			if test.allowed {
				require_NoError(t, err)
				nc.Close()
			} else {
				require_True(t, errors.Is(err, nats.ErrAuthorization))
			}
		})
	}
}

func TestAuthCalloutScopedUserTemplateAllowedConnectionTypes(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// TEST account with a scoped signing key that only allows websocket.
	_, tpub := createKey(t)
	accClaim := jwt.NewAccountClaims(tpub)
	accClaim.Name = "TEST"
	wsScope, wsKp := newScopedRole(t, "ws", []string{">"}, []string{">"}, false)
	wsScope.Template.AllowedConnectionTypes.Add(jwt.ConnectionTypeWebsocket)
	accClaim.SigningKeys.AddScopedSigner(wsScope)
	okScope, okKp := newScopedRole(t, "ok", []string{">"}, []string{">"}, false)
	accClaim.SigningKeys.AddScopedSigner(okScope)
	accJwt, err := accClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH service account.
	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)
	apub, err := akp.PublicKey()
	require_NoError(t, err)

	upub, creds := createAuthServiceUser(t, akp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(apub)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	authClaim.Authorization.AllowedAccounts.Add(tpub)
	sentinelScope, sentinelKp := newScopedRole(t, "sentinel", nil, nil, false)
	sentinelScope.Template.Sub.Deny.Add(">")
	sentinelScope.Template.Pub.Deny.Add(">")
	authClaim.SigningKeys.AddScopedSigner(sentinelScope)
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	sentinelCreds := createScopedUser(t, akp, sentinelKp)
	defer removeFile(t, sentinelCreds)

	conf := fmt.Sprintf(`
        listen: 127.0.0.1:-1
        operator: %s
        system_account: %s
        resolver: MEM
        resolver_preload: {
            %s: %s
            %s: %s
            %s: %s
        }
    `, ojwt, spub, apub, authJwt, tpub, accJwt, spub, sysJwt)

	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		var skp nkeys.KeyPair
		switch opts.Token {
		case "ws":
			skp = wsKp
		case "ok":
			skp = okKp
		default:
			m.Respond(nil)
			return
		}
		// The user JWT itself has no constraints, only the scoped template does.
		ujwt := createAuthUser(t, user, _EMPTY_, tpub, tpub, skp, 0, &jwt.UserPermissionLimits{})
		m.Respond(serviceResponse(t, user, si.ID, ujwt, _EMPTY_, 0))
	}

	ac := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer ac.Cleanup()

	nc := ac.Connect(nats.UserCredentials(sentinelCreds), nats.Token("ok"))
	nc.Close()

	// Only allowed to connect over websocket.
	_, err = ac.NewClient(nats.UserCredentials(sentinelCreds), nats.Token("ws"))
	require_True(t, errors.Is(err, nats.ErrAuthorization))
}

func TestAuthCalloutSrc(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// TEST account with a plain signing key, and scoped signing keys with and without src.
	_, tpub := createKey(t)
	accClaim := jwt.NewAccountClaims(tpub)
	accClaim.Name = "TEST"
	skKp, skPub := createKey(t)
	accClaim.SigningKeys.Add(skPub)
	srcScope, srcKp := newScopedRole(t, "src", []string{">"}, []string{">"}, false)
	srcScope.Template.Src.Set("10.0.0.0/8")
	accClaim.SigningKeys.AddScopedSigner(srcScope)
	okScope, okKp := newScopedRole(t, "ok", []string{">"}, []string{">"}, false)
	accClaim.SigningKeys.AddScopedSigner(okScope)
	accJwt, err := accClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH service account.
	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)
	apub, err := akp.PublicKey()
	require_NoError(t, err)

	upub, creds := createAuthServiceUser(t, akp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(apub)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	authClaim.Authorization.AllowedAccounts.Add(tpub)
	sentinelScope, sentinelKp := newScopedRole(t, "sentinel", nil, nil, false)
	sentinelScope.Template.Sub.Deny.Add(">")
	sentinelScope.Template.Pub.Deny.Add(">")
	authClaim.SigningKeys.AddScopedSigner(sentinelScope)
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	sentinelCreds := createScopedUser(t, akp, sentinelKp)
	defer removeFile(t, sentinelCreds)

	conf := fmt.Sprintf(`
        listen: 127.0.0.1:-1
        operator: %s
        system_account: %s
        resolver: MEM
        resolver_preload: {
            %s: %s
            %s: %s
            %s: %s
        }
    `, ojwt, spub, apub, authJwt, tpub, accJwt, spub, sysJwt)

	tests := []struct {
		name    string
		skp     nkeys.KeyPair
		src     string
		allowed bool
	}{
		{"allowed", skKp, "127.0.0.0/8", true},
		{"not allowed", skKp, "10.0.0.0/8", false},
		{"allowed with other", skKp, "10.0.0.0/8,127.0.0.1/32", true},
		{"scoped allowed", okKp, _EMPTY_, true},
		{"scoped not allowed", srcKp, _EMPTY_, false},
	}
	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		for _, test := range tests {
			if test.name != opts.Token {
				continue
			}
			// Scoped users must have no limits of their own, the template sets src.
			var j jwt.UserPermissionLimits
			if test.src != _EMPTY_ {
				j.Subs = jwt.NoLimit
				j.Payload = jwt.NoLimit
				j.Src.Set(test.src)
			}
			ujwt := createAuthUser(t, user, _EMPTY_, tpub, tpub, test.skp, 0, &j)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, _EMPTY_, 0))
			return
		}
		m.Respond(nil)
	}

	ac := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer ac.Cleanup()

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			nc, err := ac.NewClient(nats.UserCredentials(sentinelCreds), nats.Token(test.name))
			if test.allowed {
				require_NoError(t, err)
				nc.Close()
			} else {
				require_True(t, errors.Is(err, nats.ErrAuthorization))
			}
		})
	}
}

func TestAuthCalloutScopedUserAssignedAccount(t *testing.T) {
	testAuthCalloutScopedUser(t, false)
}

func TestAuthCalloutScopedUserAllAccount(t *testing.T) {
	testAuthCalloutScopedUser(t, true)
}

const (
	curveSeed   = "SXAAXMRAEP6JWWHNB6IKFL554IE6LZVT6EY5MBRICPILTLOPHAG73I3YX4"
	curvePublic = "XAB3NANV3M6N7AHSQP2U5FRWKKUT7EG2ZXXABV4XVXYQRJGM4S2CZGHT"
)

func TestAuthCalloutEncryptionUnavailable(t *testing.T) {
	for _, operator := range []bool{false, true} {
		t.Run(fmt.Sprintf("operator=%t", operator), func(t *testing.T) {
			s, err := NewServer(DefaultOptions())
			require_NoError(t, err)
			// Match the server identity created in FIPS mode.
			s.xkp, s.info.XKey = nil, _EMPTY_
			acc := NewAccount("AUTH")
			opts := &Options{}
			if operator {
				s.trustedKeys = []string{ojwt}
				s.operatorMode.Store(true)
				acc.extAuth = &jwt.ExternalAuthorization{XKey: curvePublic}
			} else {
				opts.AuthCallout = &AuthCallout{XKey: curvePublic}
			}
			l := &captureWarnLogger{warn: make(chan string, 10)}
			s.SetLogger(l, false, false)
			c := &client{acc: acc}
			ok, reason := s.processClientOrLeafCallout(c, opts, false, false, _EMPTY_)
			require_False(t, ok)
			require_Contains(t, reason, "auth callout not available")
			select {
			case warning := <-l.warn:
				require_Equal(t, warning, reason)
			case <-time.After(time.Second):
				t.Fatal("Expected a warning for unavailable callout encryption")
			}
		})
	}
}

func TestAuthCalloutServerConfigEncryption(t *testing.T) {
	tmpl := `
		listen: "127.0.0.1:-1"
		server_name: A
		authorization {
			timeout: 1s
			users: [ { user: "auth", password: "pwd" } ]
			auth_callout {
				# Needs to be a public account nkey, will work for both server config and operator mode.
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				# users that will power the auth callout service.
				auth_users: [ auth ]
				# This is a public xkey (x25519). The auth service has the private key.
				xkey: "%s"
			}
		}
	`
	conf := fmt.Sprintf(tmpl, curvePublic)

	rkp, err := nkeys.FromCurveSeed([]byte(curveSeed))
	require_NoError(t, err)

	handler := func(m *nats.Msg) {
		// This will be encrypted.
		_, err := jwt.DecodeAuthorizationRequestClaims(string(m.Data))
		require_Error(t, err)

		xkey := m.Header.Get(AuthRequestXKeyHeader)
		require_True(t, xkey != _EMPTY_)
		decrypted, err := rkp.Open(m.Data, xkey)
		require_NoError(t, err)
		user, si, ci, opts, _ := decodeAuthRequest(t, decrypted)
		// The header xkey must match the signed xkey in server info.
		require_True(t, si.XKey == xkey)
		require_True(t, si.Name == "A")
		require_True(t, ci.Host == "127.0.0.1")
		// Allow dlc user.
		if opts.Username == "dlc" && opts.Password == "zzz" {
			ujwt := createAuthUser(t, user, _EMPTY_, globalAccountName, "", nil, 10*time.Minute, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else if opts.Username == "dlc" && opts.Password == "xxx" {
			ujwt := createAuthUser(t, user, _EMPTY_, globalAccountName, "", nil, 10*time.Minute, nil)
			// Encrypt this response.
			data, err := rkp.Seal(serviceResponse(t, user, si.ID, ujwt, "", 0), si.XKey) // Server's public xkey.
			require_NoError(t, err)
			m.Respond(data)
		} else {
			// Nil response signals no authentication.
			m.Respond(nil)
		}
	}

	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	nc := ac.Connect(nats.UserInfo("dlc", "zzz"))
	defer nc.Close()

	// Authorization services can optionally encrypt the responses using the server's public xkey.
	nc = ac.Connect(nats.UserInfo("dlc", "xxx"))
	defer nc.Close()
}

func TestAuthCalloutOperatorModeStampedTrustedKeys(t *testing.T) {
	// Operator mode through trusted keys stamped in the binary, instead of an operator in the config.
	opub, err := oKp.PublicKey()
	require_NoError(t, err)
	trustedKeys = opub
	defer func() { trustedKeys = _EMPTY_ }()

	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH callout service account with a signing key.
	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)
	apub, err := akp.PublicKey()
	require_NoError(t, err)
	skKp, skPub := createKey(t)

	upub, creds := createAuthServiceUser(t, akp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(apub)
	authClaim.Name = "AUTH"
	authClaim.SigningKeys.Add(skPub)
	authClaim.EnableExternalAuthorization(upub)
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	conf := fmt.Sprintf(`
		listen: 127.0.0.1:-1
		system_account: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
			%s: %s
		}
	`, spub, apub, authJwt, spub, sysJwt)

	const signingKeyToken = "--SK--"

	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		signer := akp
		var issuerAccount string
		if opts.Token == signingKeyToken {
			signer, issuerAccount = skKp, apub
		}
		cr := jwt.NewAuthorizationResponseClaims(user)
		cr.Audience = si.ID
		cr.Jwt = createAuthUser(t, user, "user", apub, issuerAccount, signer, 0, nil)
		cr.IssuerAccount = issuerAccount
		token, err := cr.Encode(signer)
		require_NoError(t, err)
		m.Respond([]byte(token))
	}

	ac := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer ac.Cleanup()
	require_Len(t, len(ac.srv.getOpts().TrustedKeys), 0)

	ucreds := createBasicAccountUser(t, akp)
	defer removeFile(t, ucreds)

	// Responses signed by the account or its signing key are accepted, as in operator mode.
	ac.Connect(nats.UserCredentials(ucreds)).Close()
	ac.Connect(nats.UserCredentials(ucreds), nats.Token(signingKeyToken)).Close()
}

func TestAuthCalloutOperatorModeEncryption(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// TEST account.
	tkp, tpub := createKey(t)
	accClaim := jwt.NewAccountClaims(tpub)
	accClaim.Name = "TEST"
	accJwt, err := accClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH service account.
	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)

	apub, err := akp.PublicKey()
	require_NoError(t, err)

	// The authorized user for the service.
	upub, creds := createAuthServiceUser(t, akp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(apub)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	authClaim.Authorization.AllowedAccounts.Add(tpub)
	authClaim.Authorization.XKey = curvePublic

	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	conf := fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
			%s: %s
			%s: %s
		}
    `, ojwt, spub, apub, authJwt, tpub, accJwt, spub, sysJwt)

	rkp, err := nkeys.FromCurveSeed([]byte(curveSeed))
	require_NoError(t, err)

	const tokenA = "--XX--"
	const tokenB = "--ZZ--"

	handler := func(m *nats.Msg) {
		// Make sure this is an encrypted request.
		if bytes.HasPrefix(m.Data, []byte(jwtPrefix)) {
			t.Fatalf("Request not encrypted")
		}
		xkey := m.Header.Get(AuthRequestXKeyHeader)
		require_True(t, xkey != _EMPTY_)
		decrypted, err := rkp.Open(m.Data, xkey)
		require_NoError(t, err)
		user, si, ci, opts, _ := decodeAuthRequest(t, decrypted)
		// The header xkey must match the signed xkey in server info.
		require_True(t, si.XKey == xkey)
		require_True(t, ci.Host == "127.0.0.1")
		if opts.Token == tokenA {
			ujwt := createAuthUser(t, user, "dlc", tpub, "", tkp, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else if opts.Token == tokenB {
			ujwt := createAuthUser(t, user, "rip", tpub, "", tkp, 0, nil)
			// Encrypt this response.
			data, err := rkp.Seal(serviceResponse(t, user, si.ID, ujwt, "", 0), si.XKey) // Server's public xkey.
			require_NoError(t, err)
			m.Respond(data)
		} else {
			m.Respond(nil)
		}
	}

	ac := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer ac.Cleanup()

	// Bearer token etc..
	// This is used by all users, and the customization will be in other connect args.
	// This needs to also be bound to the authorization account.
	creds = createBasicAccountUser(t, akp)
	defer removeFile(t, creds)

	// This will receive an encrypted request to the auth service but send plaintext response.
	nc := ac.Connect(nats.UserCredentials(creds), nats.Token(tokenA))
	defer nc.Close()

	// This will receive an encrypted request to the auth service and send an encrypted response.
	nc = ac.Connect(nats.UserCredentials(creds), nats.Token(tokenB))
	defer nc.Close()
}

func TestAuthCalloutServerTags(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		server_tags: ["foo", "bar"]
		authorization {
			users: [ { user: "auth", password: "pwd" } ]
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [ auth ]
			}
		}
	`

	tch := make(chan jwt.TagList, 1)
	handler := func(m *nats.Msg) {
		user, si, _, _, _ := decodeAuthRequest(t, m.Data)
		tch <- si.Tags
		ujwt := createAuthUser(t, user, _EMPTY_, globalAccountName, "", nil, 10*time.Minute, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
	}

	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	nc := ac.Connect()
	defer nc.Close()

	tags := <-tch
	require_True(t, len(tags) == 2)
	require_True(t, tags.Contains("foo"))
	require_True(t, tags.Contains("bar"))
}

func TestAuthCalloutServerClusterAndVersion(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		authorization {
			users: [ { user: "auth", password: "pwd" } ]
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [ auth ]
			}
		}
		cluster { name: HUB }
	`
	ch := make(chan string, 2)
	handler := func(m *nats.Msg) {
		user, si, _, _, _ := decodeAuthRequest(t, m.Data)
		ch <- si.Cluster
		ch <- si.Version
		ujwt := createAuthUser(t, user, _EMPTY_, globalAccountName, "", nil, 10*time.Minute, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
	}

	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	nc := ac.Connect()
	defer nc.Close()

	cluster := <-ch
	require_True(t, cluster == "HUB")

	version := <-ch
	require_True(t, len(version) > 0)
	ok, err := versionAtLeastCheckError(version, 2, 10, 0)
	require_NoError(t, err)
	require_True(t, ok)
}

func TestAuthCalloutErrorResponse(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		authorization {
			users: [ { user: "auth", password: "pwd" } ]
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [ auth ]
			}
		}
	`
	handler := func(m *nats.Msg) {
		user, si, _, _, _ := decodeAuthRequest(t, m.Data)
		m.Respond(serviceResponse(t, user, si.ID, "", "BAD AUTH", 0))
	}

	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	ac.RequireConnectError(nats.UserInfo("dlc", "zzz"))
}

func TestAuthCalloutAuthUserFailDoesNotInvokeCallout(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		authorization {
			users: [ { user: "auth", password: "pwd" } ]
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [ auth ]
			}
		}
	`
	callouts := uint32(0)
	handler := func(m *nats.Msg) {
		user, si, _, _, _ := decodeAuthRequest(t, m.Data)
		atomic.AddUint32(&callouts, 1)
		m.Respond(serviceResponse(t, user, si.ID, "", "WRONG PASSWORD", 0))
	}

	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	ac.RequireConnectError(nats.UserInfo("auth", "zzz"))

	if atomic.LoadUint32(&callouts) != 0 {
		t.Fatalf("Expected callout to not be called")
	}
}

func TestAuthCalloutSingleAuthUser(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		authorization {
			user: "auth"
			password: "pwd"
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [ auth ]
			}
		}
	`
	callouts := uint32(0)
	handler := func(m *nats.Msg) {
		atomic.AddUint32(&callouts, 1)
		// Nil response signals no authentication.
		m.Respond(nil)
	}

	// The auth user must not be sent to the callout, otherwise it can't connect.
	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()
	require_Equal(t, atomic.LoadUint32(&callouts), 0)

	// The auth user with a wrong password is rejected without the callout.
	ac.RequireConnectError(nats.UserInfo("auth", "zzz"))
	require_Equal(t, atomic.LoadUint32(&callouts), 0)

	// Any other user goes through the callout.
	ac.RequireConnectError(nats.UserInfo("other", "pwd"))
	require_Equal(t, atomic.LoadUint32(&callouts), 1)
}

func TestAuthCalloutWebsocketOverrideAuthUser(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		authorization {
			user: "other"
			password: "pwd"
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [ auth ]
			}
		}
		websocket {
			listen: "127.0.0.1:-1"
			no_tls: true
			authorization {
				username: "auth"
				password: "pwd"
			}
		}
	`
	callouts := uint32(0)
	handler := func(m *nats.Msg) {
		atomic.AddUint32(&callouts, 1)
		// Nil response signals no authentication.
		m.Respond(nil)
	}

	ac := &authTest{t: t}
	ac.conf = createConfFile(t, []byte(conf))
	ac.srv, _ = RunServerWithConfig(ac.conf)
	defer ac.Cleanup()

	// The websocket auth user must not be sent to the callout, otherwise it can't connect.
	ac.authClient = ac.WSConnect(nats.UserInfo("auth", "pwd"))
	_, err := ac.authClient.Subscribe(AuthCalloutSubject, handler)
	require_NoError(t, err)
	require_NoError(t, ac.authClient.Flush())
	require_Equal(t, atomic.LoadUint32(&callouts), 0)

	// The websocket auth user's credentials on the regular listener go through the callout.
	ac.RequireConnectError(nats.UserInfo("auth", "pwd"))
	require_Equal(t, atomic.LoadUint32(&callouts), 1)
}

func TestAuthCalloutAuthUserNkeyInjectionDoesNotSkipCallout(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		authorization {
			users: [
				{ user: "auth", password: "pwd" }
				{ user: "ordinary", password: "valid_pass" }
			]
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [ auth ]
			}
		}
	`
	callouts := uint32(0)
	handler := func(m *nats.Msg) {
		atomic.AddUint32(&callouts, 1)
		// Nil response signals no authentication.
		m.Respond(nil)
	}

	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	// Raw TCP connection since the client library refuses an nkey without a server nonce.
	c, err := net.Dial("tcp", ac.srv.Addr().String())
	require_NoError(t, err)
	defer c.Close()

	br := bufio.NewReader(c)
	_, err = br.ReadString('\n')
	require_NoError(t, err)

	// Inject an auth user as nkey in the CONNECT options, this must not skip the callout.
	_, err = c.Write([]byte("CONNECT {\"verbose\":false,\"user\":\"ordinary\",\"pass\":\"valid_pass\",\"nkey\":\"auth\"}\r\nPING\r\n"))
	require_NoError(t, err)

	require_NoError(t, c.SetReadDeadline(time.Now().Add(2*time.Second)))
	line, err := br.ReadString('\n')
	require_NoError(t, err)
	require_False(t, strings.HasPrefix(line, "PONG"))
	require_Contains(t, line, "Authorization Violation")

	if atomic.LoadUint32(&callouts) != 1 {
		t.Fatalf("Expected callout to be called")
	}
}

func TestAuthCalloutOperatorModeAuthUserFailDoesNotInvokeCallout(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH service account.
	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)
	apub, err := akp.PublicKey()
	require_NoError(t, err)

	// The authorized user for the service.
	upub, creds := createAuthServiceUser(t, akp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(apub)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	conf := fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
			%s: %s
		}
	`, ojwt, spub, apub, authJwt, spub, sysJwt)

	callouts := uint32(0)
	handler := func(m *nats.Msg) {
		atomic.AddUint32(&callouts, 1)
		// Nil response signals no authentication.
		m.Respond(nil)
	}

	ac := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer ac.Cleanup()

	contents, err := os.ReadFile(creds)
	require_NoError(t, err)
	ujwt, err := jwt.ParseDecoratedJWT(contents)
	require_NoError(t, err)

	// Raw TCP connection since the client library always signs the nonce.
	c, err := net.Dial("tcp", ac.srv.Addr().String())
	require_NoError(t, err)
	defer c.Close()

	br := bufio.NewReader(c)
	_, err = br.ReadString('\n')
	require_NoError(t, err)

	// The auth service user's JWT without a valid nonce signature must be rejected without the callout.
	_, err = fmt.Fprintf(c, "CONNECT {\"verbose\":false,\"jwt\":%q}\r\nPING\r\n", ujwt)
	require_NoError(t, err)

	// Must be rejected immediately, not after waiting for the callout to time out.
	require_NoError(t, c.SetReadDeadline(time.Now().Add(time.Second)))
	line, err := br.ReadString('\n')
	require_NoError(t, err)
	require_Contains(t, line, "Authorization Violation")

	if atomic.LoadUint32(&callouts) != 0 {
		t.Fatalf("Expected callout to not be called")
	}
}

func TestAuthCalloutOperatorModeAuthUserNkeyInjectionDoesNotSkipCallout(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH service account.
	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)
	apub, err := akp.PublicKey()
	require_NoError(t, err)

	// The authorized user for the service.
	upub, creds := createAuthServiceUser(t, akp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(apub)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	conf := fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
			%s: %s
		}
	`, ojwt, spub, apub, authJwt, spub, sysJwt)

	callouts := uint32(0)
	handler := func(m *nats.Msg) {
		atomic.AddUint32(&callouts, 1)
		// Nil response signals no authentication.
		m.Respond(nil)
	}

	ac := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer ac.Cleanup()

	// An ordinary user in the AUTH account, which must go through the callout.
	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, akp.Algorithm())
	upubOrdinary, _ := ukp.PublicKey()
	uclaim := newJWTTestUserClaims()
	uclaim.Name = "ordinary"
	uclaim.Subject = upubOrdinary
	ujwt, err := uclaim.Encode(akp)
	require_NoError(t, err)

	// Raw TCP connection since the client library doesn't allow sending both a JWT and an nkey.
	c, err := net.Dial("tcp", ac.srv.Addr().String())
	require_NoError(t, err)
	defer c.Close()

	br := bufio.NewReader(c)
	l, err := br.ReadString('\n')
	require_NoError(t, err)
	var info Info
	require_NoError(t, json.Unmarshal([]byte(strings.TrimPrefix(strings.TrimSpace(l), "INFO ")), &info))
	sig, err := ukp.Sign([]byte(info.Nonce))
	require_NoError(t, err)

	// Inject the auth service user as nkey in the CONNECT options, this must not skip the callout.
	cs := fmt.Sprintf("CONNECT {\"verbose\":false,\"jwt\":%q,\"sig\":%q,\"nkey\":%q}\r\nPING\r\n",
		ujwt, base64.RawURLEncoding.EncodeToString(sig), upub)
	_, err = c.Write([]byte(cs))
	require_NoError(t, err)

	require_NoError(t, c.SetReadDeadline(time.Now().Add(2*time.Second)))
	line, err := br.ReadString('\n')
	require_NoError(t, err)
	require_False(t, strings.HasPrefix(line, "PONG"))
	require_Contains(t, line, "Authorization Violation")

	if atomic.LoadUint32(&callouts) != 1 {
		t.Fatalf("Expected callout to be called")
	}
}

func TestAuthCalloutEmptyAuthUserDoesNotSkipCallout(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		authorization {
			user: "auth"
			password: "pwd"
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [ auth, "" ]
			}
		}
		websocket {
			listen: "127.0.0.1:-1"
			no_tls: true
			authorization {
				token: "secret"
			}
		}
	`
	callouts := uint32(0)
	handler := func(m *nats.Msg) {
		atomic.AddUint32(&callouts, 1)
		// Nil response signals no authentication.
		m.Respond(nil)
	}

	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	// A token has no user, which must not match an empty auth user and skip the callout.
	_, err := ac.WSNewClient(nats.Token("secret"))
	require_Error(t, err)
	require_Equal(t, atomic.LoadUint32(&callouts), 1)
}

func TestAuthCalloutAuthErrEvents(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		accounts {
            AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO {}
			BAR {}
		}
		authorization {
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`

	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		// Allow dlc user and map to the BAZ account.
		if opts.Username == "dlc" && opts.Password == "zzz" {
			ujwt := createAuthUser(t, user, _EMPTY_, "FOO", "", nil, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else if opts.Username == "dlc" {
			m.Respond(serviceResponse(t, user, si.ID, "", "WRONG PASSWORD", 0))
		} else if opts.Username == "rip" {
			m.Respond(serviceResponse(t, user, si.ID, "", "BAD CREDS", 0))
		} else if opts.Username == "proxy" {
			var j jwt.UserPermissionLimits
			j.ProxyRequired = true
			ujwt := createAuthUser(t, user, _EMPTY_, "FOO", "", nil, 0, &j)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		}
	}

	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	// This is where the event fires, in this account.
	sub, err := ac.authClient.SubscribeSync(authErrorAccountEventSubj)
	require_NoError(t, err)

	// This one will use callout since not defined in server config.
	nc := ac.Connect(nats.UserInfo("dlc", "zzz"))
	defer nc.Close()
	checkSubsPending(t, sub, 0)

	checkAuthErrEvent := func(user, pass, reason string) {
		ac.RequireConnectError(nats.UserInfo(user, pass))

		m, err := sub.NextMsg(time.Second)
		require_NoError(t, err)

		var dm DisconnectEventMsg
		err = json.Unmarshal(m.Data, &dm)
		require_NoError(t, err)

		// Convert both reasons to lower case to do the comparison.
		dmr := strings.ToLower(dm.Reason)
		r := strings.ToLower(reason)

		if !strings.Contains(dmr, r) {
			t.Fatalf("Expected %q reason, but got %q", r, dmr)
		}
	}

	checkAuthErrEvent("dlc", "xxx", "WRONG PASSWORD")
	checkAuthErrEvent("rip", "abc", "BAD CREDS")
	// The auth callout uses as the reason the error string, not a closed state.
	checkAuthErrEvent("proxy", "proxy", ErrAuthProxyRequired.Error())
}

func TestAuthCalloutConnectEvents(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		accounts {
            AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO {}
			BAR {}
			$SYS { users = [ { user: "admin", pass: "s3cr3t!" } ] }
		}
		authorization {
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth, admin ]
			}
		}
	`

	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		// Allow dlc user and map to the BAZ account.
		if opts.Username == "dlc" && opts.Password == "zzz" {
			ujwt := createAuthUser(t, user, _EMPTY_, "FOO", "", nil, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else if opts.Username == "rip" && opts.Password == "xxx" {
			ujwt := createAuthUser(t, user, _EMPTY_, "BAR", "", nil, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else {
			m.Respond(serviceResponse(t, user, si.ID, "", "BAD CREDS", 0))
		}
	}

	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	// Setup system user.
	snc := ac.Connect(nats.UserInfo("admin", "s3cr3t!"))
	defer snc.Close()

	// Allow this connect event to pass us by..
	time.Sleep(250 * time.Millisecond)

	// Watch for connect events.
	csub, err := snc.SubscribeSync(fmt.Sprintf(connectEventSubj, "*"))
	require_NoError(t, err)

	// Watch for disconnect events.
	dsub, err := snc.SubscribeSync(fmt.Sprintf(disconnectEventSubj, "*"))
	require_NoError(t, err)

	// Connections updates. Old
	acOldSub, err := snc.SubscribeSync(fmt.Sprintf(accConnsEventSubjOld, "*"))
	require_NoError(t, err)

	// Connections updates. New
	acNewSub, err := snc.SubscribeSync(fmt.Sprintf(accConnsEventSubjNew, "*"))
	require_NoError(t, err)

	snc.Flush()

	checkConnectEvents := func(user, pass, acc string) {
		nc := ac.Connect(nats.UserInfo(user, pass))
		require_NoError(t, err)

		m, err := csub.NextMsg(time.Second)
		require_NoError(t, err)

		var cm ConnectEventMsg
		err = json.Unmarshal(m.Data, &cm)
		require_NoError(t, err)
		require_True(t, cm.Client.User == user)
		require_True(t, cm.Client.Account == acc)

		// Check that we have updates, 1 each, for the connections updates.
		m, err = acOldSub.NextMsg(time.Second)
		require_NoError(t, err)

		var anc AccountNumConns
		err = json.Unmarshal(m.Data, &anc)
		require_NoError(t, err)
		require_True(t, anc.AccountStat.Account == acc)
		require_True(t, anc.AccountStat.Conns == 1)

		m, err = acNewSub.NextMsg(time.Second)
		require_NoError(t, err)

		err = json.Unmarshal(m.Data, &anc)
		require_NoError(t, err)
		require_True(t, anc.AccountStat.Account == acc)
		require_True(t, anc.AccountStat.Conns == 1)

		// Force the disconnect.
		nc.Close()

		m, err = dsub.NextMsg(time.Second)
		require_NoError(t, err)

		var dm DisconnectEventMsg
		err = json.Unmarshal(m.Data, &dm)
		require_NoError(t, err)

		m, err = acOldSub.NextMsg(time.Second)
		require_NoError(t, err)
		err = json.Unmarshal(m.Data, &anc)
		require_NoError(t, err)
		require_True(t, anc.AccountStat.Account == acc)
		require_True(t, anc.AccountStat.Conns == 0)

		m, err = acNewSub.NextMsg(time.Second)
		require_NoError(t, err)
		err = json.Unmarshal(m.Data, &anc)
		require_NoError(t, err)
		require_True(t, anc.AccountStat.Account == acc)
		require_True(t, anc.AccountStat.Conns == 0)

		// Make sure no double events sent.
		time.Sleep(200 * time.Millisecond)
		checkSubsPending(t, csub, 0)
		checkSubsPending(t, dsub, 0)
		checkSubsPending(t, acOldSub, 0)
		checkSubsPending(t, acNewSub, 0)
	}

	checkConnectEvents("dlc", "zzz", "FOO")
	checkConnectEvents("rip", "xxx", "BAR")
}

// https://github.com/nats-io/nats-server/issues/7917
func TestAuthCalloutUserTagsAndName(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		accounts {
			AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO {}
			$SYS { users = [ { user: "admin", pass: "s3cr3t!" } ] }
		}
		authorization {
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth, admin ]
			}
		}
	`

	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)

	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		uc := jwt.NewUserClaims(user)
		uc.Audience = "FOO"
		switch {
		case opts.Username == "dlc" && opts.Password == "zzz":
			uc.Name = "Derek"
			uc.Tags.Add("role:admin", "region:us-east")
		case opts.Username == "rip" && opts.Password == "xxx":
			// No name or tags.
		default:
			m.Respond(serviceResponse(t, user, si.ID, "", "BAD CREDS", 0))
			return
		}
		ujwt, err := uc.Encode(akp)
		require_NoError(t, err)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
	}

	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	snc := ac.Connect(nats.UserInfo("admin", "s3cr3t!"))
	defer snc.Close()

	// Only watch FOO, so the admin's own (async) connect event can't be picked up.
	csub, err := snc.SubscribeSync(fmt.Sprintf(connectEventSubj, "FOO"))
	require_NoError(t, err)
	dsub, err := snc.SubscribeSync(fmt.Sprintf(disconnectEventSubj, "FOO"))
	require_NoError(t, err)
	require_NoError(t, snc.Flush())

	checkTags := func(got jwt.TagList, want []string) {
		t.Helper()
		require_Len(t, len(got), len(want))
		for _, tag := range want {
			require_True(t, got.Contains(tag))
		}
	}

	check := func(user, pass, nameTag string, tags []string) {
		t.Helper()
		nc := ac.Connect(nats.UserInfo(user, pass))

		m, err := csub.NextMsg(time.Second)
		require_NoError(t, err)
		var cm ConnectEventMsg
		require_NoError(t, json.Unmarshal(m.Data, &cm))
		require_Equal(t, cm.Client.Account, "FOO")
		checkTags(cm.Client.Tags, tags)

		cid, err := nc.GetClientID()
		require_NoError(t, err)
		c := ac.srv.getClient(cid)
		require_NotNil(t, c)
		ci := c.getClientInfo(true)
		require_Equal(t, ci.NameTag, nameTag)
		checkTags(ci.Tags, tags)

		nc.Close()

		m, err = dsub.NextMsg(time.Second)
		require_NoError(t, err)
		var dm DisconnectEventMsg
		require_NoError(t, json.Unmarshal(m.Data, &dm))
		require_Equal(t, dm.Client.Account, "FOO")
		checkTags(dm.Client.Tags, tags)
	}

	check("dlc", "zzz", "Derek", []string{"role:admin", "region:us-east"})
	check("rip", "xxx", _EMPTY_, nil)
}

func TestAuthCalloutBadServer(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		accounts {
            AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO {}
		}
		authorization {
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`

	handler := func(m *nats.Msg) {
		user, _, _, _, _ := decodeAuthRequest(t, m.Data)
		skp, err := nkeys.CreateServer()
		require_NoError(t, err)
		spk, err := skp.PublicKey()
		require_NoError(t, err)
		ujwt := createAuthUser(t, user, _EMPTY_, "FOO", "", nil, 0, nil)
		m.Respond(serviceResponse(t, user, spk, ujwt, "", 0))
	}

	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	// This is where the event fires, in this account.
	sub, err := ac.authClient.SubscribeSync(authErrorAccountEventSubj)
	require_NoError(t, err)

	checkAuthErrEvent := func(user, pass, reason string) {
		ac.RequireConnectError(nats.UserInfo(user, pass))

		m, err := sub.NextMsg(time.Second)
		require_NoError(t, err)

		var dm DisconnectEventMsg
		err = json.Unmarshal(m.Data, &dm)
		require_NoError(t, err)

		if !strings.Contains(dm.Reason, reason) {
			t.Fatalf("Expected %q reason, but got %q", reason, dm.Reason)
		}
	}
	checkAuthErrEvent("hello", "world", "response is not for server")
}

func TestAuthCalloutBadUser(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		accounts {
            AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO {}
		}
		authorization {
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`

	handler := func(m *nats.Msg) {
		_, si, _, _, _ := decodeAuthRequest(t, m.Data)
		kp, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
		require_NoError(t, err)
		upk, err := kp.PublicKey()
		require_NoError(t, err)
		ujwt := createAuthUser(t, upk, _EMPTY_, "FOO", "", nil, 0, nil)
		m.Respond(serviceResponse(t, upk, si.ID, ujwt, "", 0))
	}

	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	// This is where the event fires, in this account.
	sub, err := ac.authClient.SubscribeSync(authErrorAccountEventSubj)
	require_NoError(t, err)

	checkAuthErrEvent := func(user, pass, reason string) {
		ac.RequireConnectError(nats.UserInfo(user, pass))

		m, err := sub.NextMsg(time.Second)
		require_NoError(t, err)

		var dm DisconnectEventMsg
		err = json.Unmarshal(m.Data, &dm)
		require_NoError(t, err)

		if !strings.Contains(dm.Reason, reason) {
			t.Fatalf("Expected %q reason, but got %q", reason, dm.Reason)
		}
	}
	checkAuthErrEvent("hello", "world", "auth callout response is not for expected user")
}

func TestAuthCalloutExpiredUser(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		accounts {
            AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO {}
		}
		authorization {
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`

	handler := func(m *nats.Msg) {
		user, si, _, _, _ := decodeAuthRequest(t, m.Data)
		ujwt := createAuthUser(t, user, _EMPTY_, "FOO", "", nil, time.Second*-5, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
	}

	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	// This is where the event fires, in this account.
	sub, err := ac.authClient.SubscribeSync(authErrorAccountEventSubj)
	require_NoError(t, err)

	checkAuthErrEvent := func(user, pass, reason string) {
		ac.RequireConnectError(nats.UserInfo(user, pass))

		m, err := sub.NextMsg(time.Second)
		require_NoError(t, err)

		var dm DisconnectEventMsg
		err = json.Unmarshal(m.Data, &dm)
		require_NoError(t, err)

		if !strings.Contains(dm.Reason, reason) {
			t.Fatalf("Expected %q reason, but got %q", reason, dm.Reason)
		}
	}
	checkAuthErrEvent("hello", "world", "claim is expired")
}

func TestAuthCalloutExpiredResponse(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		accounts {
            AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO {}
		}
		authorization {
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`

	handler := func(m *nats.Msg) {
		user, si, _, _, _ := decodeAuthRequest(t, m.Data)
		ujwt := createAuthUser(t, user, _EMPTY_, "FOO", "", nil, 0, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", time.Second*-5))
	}

	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	// This is where the event fires, in this account.
	sub, err := ac.authClient.SubscribeSync(authErrorAccountEventSubj)
	require_NoError(t, err)

	checkAuthErrEvent := func(user, pass, reason string) {
		ac.RequireConnectError(nats.UserInfo(user, pass))

		m, err := sub.NextMsg(time.Second)
		require_NoError(t, err)

		var dm DisconnectEventMsg
		err = json.Unmarshal(m.Data, &dm)
		require_NoError(t, err)

		if !strings.Contains(dm.Reason, reason) {
			t.Fatalf("Expected %q reason, but got %q", reason, dm.Reason)
		}
	}
	checkAuthErrEvent("hello", "world", "claim is expired")
}

func TestAuthCalloutOperator_AnyAccount(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// A account.
	akp, apk := createKey(t)
	aClaim := jwt.NewAccountClaims(apk)
	aClaim.Name = "A"
	aJwt, err := aClaim.Encode(oKp)
	require_NoError(t, err)

	// B account.
	bkp, bpk := createKey(t)
	bClaim := jwt.NewAccountClaims(bpk)
	bClaim.Name = "B"
	bJwt, err := bClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH callout service account.
	ckp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)

	cpk, err := ckp.PublicKey()
	require_NoError(t, err)

	// The authorized user for the service.
	upub, creds := createAuthServiceUser(t, ckp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(cpk)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	authClaim.Authorization.AllowedAccounts.Add("*")
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	conf := fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
			%s: %s
			%s: %s
			%s: %s
		}
    `, ojwt, spub, cpk, authJwt, apk, aJwt, bpk, bJwt, spub, sysJwt)

	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		if opts.Token == "PutMeInA" {
			ujwt := createAuthUser(t, user, "user_a", apk, "", akp, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else if opts.Token == "PutMeInB" {
			ujwt := createAuthUser(t, user, "user_b", bpk, "", bkp, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else {
			m.Respond(nil)
		}

	}

	ac := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer ac.Cleanup()
	resp, err := ac.authClient.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response := ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)

	// Bearer token etc..
	// This is used by all users, and the customization will be in other connect args.
	// This needs to also be bound to the authorization account.
	creds = createBasicAccountUser(t, ckp)
	defer removeFile(t, creds)

	// We require a token.
	ac.RequireConnectError(nats.UserCredentials(creds))

	// Send correct token. This should switch us to the A account.
	nc := ac.Connect(nats.UserCredentials(creds), nats.Token("PutMeInA"))
	require_NoError(t, err)
	defer nc.Close()

	resp, err = nc.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response = ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)
	userInfo := response.Data.(*UserInfo)
	require_Equal(t, userInfo.Account, apk)

	nc = ac.Connect(nats.UserCredentials(creds), nats.Token("PutMeInB"))
	require_NoError(t, err)
	defer nc.Close()

	resp, err = nc.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response = ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)
	userInfo = response.Data.(*UserInfo)
	require_Equal(t, userInfo.Account, bpk)
}

func TestAuthCalloutWSClientTLSCerts(t *testing.T) {
	conf := `
		server_name: T
		listen: "localhost:-1"

		tls {
			cert_file = "../test/configs/certs/tlsauth/server.pem"
			key_file = "../test/configs/certs/tlsauth/server-key.pem"
			ca_file = "../test/configs/certs/tlsauth/ca.pem"
			verify = true
		}

		websocket: {
			listen: "localhost:-1"
			tls {
				cert_file = "../test/configs/certs/tlsauth/server.pem"
				key_file = "../test/configs/certs/tlsauth/server-key.pem"
				ca_file = "../test/configs/certs/tlsauth/ca.pem"
				verify = true
			}
		}

		accounts {
            AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO {}
		}
		authorization {
			timeout: 1s
			auth_callout {
				# Needs to be a public account nkey, will work for both server config and operator mode.
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`
	handler := func(m *nats.Msg) {
		user, si, ci, _, ctls := decodeAuthRequest(t, m.Data)
		require_Equal(t, si.Name, "T")
		require_Equal(t, ci.Host, "127.0.0.1")
		require_NotEqual(t, ctls, nil)
		// Zero since we are verified and will be under verified chains.
		require_Equal(t, len(ctls.Certs), 0)
		require_Equal(t, len(ctls.VerifiedChains), 1)
		// Since we have a CA.
		require_Equal(t, len(ctls.VerifiedChains[0]), 2)
		blk, _ := pem.Decode([]byte(ctls.VerifiedChains[0][0]))
		cert, err := x509.ParseCertificate(blk.Bytes)
		require_NoError(t, err)
		if strings.HasPrefix(cert.Subject.String(), "CN=example.com") {
			// Override blank name here, server will substitute.
			ujwt := createAuthUser(t, user, "dlc", "FOO", "", nil, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		}
	}

	ac := NewAuthTest(t, conf, handler,
		nats.UserInfo("auth", "pwd"),
		nats.ClientCert("../test/configs/certs/tlsauth/client2.pem", "../test/configs/certs/tlsauth/client2-key.pem"),
		nats.RootCAs("../test/configs/certs/tlsauth/ca.pem"))
	defer ac.Cleanup()

	// Will use client cert to determine user.
	nc := ac.WSConnect(
		nats.ClientCert("../test/configs/certs/tlsauth/client2.pem", "../test/configs/certs/tlsauth/client2-key.pem"),
		nats.RootCAs("../test/configs/certs/tlsauth/ca.pem"),
	)
	defer nc.Close()

	resp, err := nc.Request(userDirectInfoSubj, nil, time.Second)
	require_NoError(t, err)
	response := ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)
	userInfo := response.Data.(*UserInfo)

	require_Equal(t, userInfo.UserID, "dlc")
	require_Equal(t, userInfo.Account, "FOO")
}

// testProxyProtoDialer acts like an L4 proxy doing TLS passthrough: it writes a
// PROXY protocol header on the raw TCP connection, before the client starts
// the TLS handshake and the websocket upgrade.
type testProxyProtoDialer struct {
	header []byte
}

func (d *testProxyProtoDialer) Dial(network, address string) (net.Conn, error) {
	conn, err := net.DialTimeout(network, address, 2*time.Second)
	if err != nil {
		return nil, err
	}
	if len(d.header) > 0 {
		if _, err := conn.Write(d.header); err != nil {
			conn.Close()
			return nil, err
		}
	}
	return conn, nil
}

// Websocket clients with mTLS behind a proxy that sends a PROXY protocol
// header. The auth callout must see the client address from the header in
// client_info.host, and must still get the client certificate. The callout
// uses the address to tell internal services from external devices.
func TestAuthCalloutWSProxyProtoClientInfoHost(t *testing.T) {
	conf := `
		server_name: T
		listen: "localhost:-1"

		tls {
			cert_file = "../test/configs/certs/tlsauth/server.pem"
			key_file = "../test/configs/certs/tlsauth/server-key.pem"
			ca_file = "../test/configs/certs/tlsauth/ca.pem"
			verify = true
		}

		websocket: {
			listen: "localhost:-1"
			proxy_protocol: true
			tls {
				cert_file = "../test/configs/certs/tlsauth/server.pem"
				key_file = "../test/configs/certs/tlsauth/server-key.pem"
				ca_file = "../test/configs/certs/tlsauth/ca.pem"
				verify = true
			}
		}

		accounts {
			AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO {}
		}
		authorization {
			timeout: 1s
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`
	_, internalNet, err := net.ParseCIDR("10.0.0.0/8")
	require_NoError(t, err)

	type calloutReq struct {
		host     string
		verified int
	}
	reqs := make(chan calloutReq, 10)

	handler := func(m *nats.Msg) {
		user, si, ci, _, ctls := decodeAuthRequest(t, m.Data)
		verified := 0
		if ctls != nil {
			verified = len(ctls.VerifiedChains)
		}
		reqs <- calloutReq{host: ci.Host, verified: verified}

		// The decision a callout service would make on the source address.
		name := "factory-device"
		if ip := net.ParseIP(ci.Host); ip != nil && internalNet.Contains(ip) {
			name = "internal-service"
		}
		ujwt := createAuthUser(t, user, name, "FOO", "", nil, 0, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
	}

	ac := NewAuthTest(t, conf, handler,
		nats.UserInfo("auth", "pwd"),
		nats.ClientCert("../test/configs/certs/tlsauth/client2.pem", "../test/configs/certs/tlsauth/client2-key.pem"),
		nats.RootCAs("../test/configs/certs/tlsauth/ca.pem"))
	defer ac.Cleanup()

	for _, test := range []struct {
		name     string
		header   []byte
		wantHost string
		wantUser string
	}{
		{"internal v1", buildProxyV1Header(t, "TCP4", "10.1.2.3", "10.0.0.1", 40000, 443), "10.1.2.3", "internal-service"},
		{"external v2", buildProxyV2Header(t, "203.0.113.50", "10.0.0.1", 40001, 443, proxyProtoFamilyInet), "203.0.113.50", "factory-device"},
		// Proxy not sending the header: the callout sees the peer address.
		{"no header", nil, "127.0.0.1", "factory-device"},
	} {
		t.Run(test.name, func(t *testing.T) {
			nc := ac.WSConnect(
				nats.SetCustomDialer(&testProxyProtoDialer{header: test.header}),
				nats.ClientCert("../test/configs/certs/tlsauth/client2.pem", "../test/configs/certs/tlsauth/client2-key.pem"),
				nats.RootCAs("../test/configs/certs/tlsauth/ca.pem"),
			)
			defer nc.Close()

			select {
			case r := <-reqs:
				t.Logf("callout client_info.host=%q, verified chains=%d", r.host, r.verified)
				require_Equal(t, r.host, test.wantHost)
				// mTLS is still terminated by the server.
				require_Equal(t, r.verified, 1)
			case <-time.After(2 * time.Second):
				t.Fatal("auth callout not invoked")
			}

			resp, err := nc.Request(userDirectInfoSubj, nil, time.Second)
			require_NoError(t, err)
			response := ServerAPIResponse{Data: &UserInfo{}}
			require_NoError(t, json.Unmarshal(resp.Data, &response))
			userInfo := response.Data.(*UserInfo)
			t.Logf("connected as %q in account %q", userInfo.UserID, userInfo.Account)
			require_Equal(t, userInfo.UserID, test.wantUser)
			require_Equal(t, userInfo.Account, "FOO")
		})
	}
}

func testConfClientClose(t *testing.T, respondNil bool) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: ZZ
		accounts {
            AUTH { users [ {user: "auth", password: "pwd"} ] }
		}
		authorization {
			timeout: 1s
			auth_callout {
				# Needs to be a public account nkey, will work for both server config and operator mode.
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`
	handler := func(m *nats.Msg) {
		user, si, _, _, _ := decodeAuthRequest(t, m.Data)
		if respondNil {
			m.Respond(nil)
		} else {
			m.Respond(serviceResponse(t, user, si.ID, "", "not today", 0))
		}
	}

	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()

	// This one will use callout since not defined in server config.
	_, err := at.NewClient(nats.UserInfo("a", "x"))
	require_Error(t, err)
	require_True(t, strings.Contains(strings.ToLower(err.Error()), nats.AUTHORIZATION_ERR))
}

func TestAuthCallout_ClientAuthErrorConf(t *testing.T) {
	testConfClientClose(t, true)
	testConfClientClose(t, false)
}

func testAuthCall_ClientAuthErrorOperatorMode(t *testing.T, respondNil bool) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH service account.
	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)

	apub, err := akp.PublicKey()
	require_NoError(t, err)

	// The authorized user for the service.
	upub, creds := createAuthServiceUser(t, akp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(apub)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	authClaim.Authorization.AllowedAccounts.Add("*")

	// the scope for the bearer token which has no permissions
	sentinelScope, authKP := newScopedRole(t, "sentinel", nil, nil, false)
	sentinelScope.Template.Sub.Deny.Add(">")
	sentinelScope.Template.Pub.Deny.Add(">")
	sentinelScope.Template.Limits.Subs = 0
	sentinelScope.Template.Payload = 0
	authClaim.SigningKeys.AddScopedSigner(sentinelScope)

	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	conf := fmt.Sprintf(`
        listen: 127.0.0.1:-1
        operator: %s
        system_account: %s
        resolver: MEM
        resolver_preload: {
            %s: %s
            %s: %s
        }
    `, ojwt, spub, apub, authJwt, spub, sysJwt)

	handler := func(m *nats.Msg) {
		user, si, _, _, _ := decodeAuthRequest(t, m.Data)
		if respondNil {
			m.Respond(nil)
		} else {
			m.Respond(serviceResponse(t, user, si.ID, "", "not today", 0))
		}
	}

	ac := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer ac.Cleanup()

	// Bearer token - this has no permissions see sentinelScope
	// This is used by all users, and the customization will be in other connect args.
	// This needs to also be bound to the authorization account.
	creds = createScopedUser(t, akp, authKP)
	defer removeFile(t, creds)

	// Send the signing key token. This should switch us to the test account, but the user
	// is signed with the account signing key
	_, err = ac.NewClient(nats.UserCredentials(creds))
	require_Error(t, err)
	require_True(t, strings.Contains(strings.ToLower(err.Error()), nats.AUTHORIZATION_ERR))
}

func TestAuthCallout_ClientAuthErrorOperatorMode(t *testing.T) {
	testAuthCall_ClientAuthErrorOperatorMode(t, true)
	testAuthCall_ClientAuthErrorOperatorMode(t, false)
}

func TestOperatorModeUserRevocation(t *testing.T) {
	skp, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// TEST account.
	tkp, tpub := createKey(t)
	accClaim := jwt.NewAccountClaims(tpub)
	accClaim.Name = "TEST"
	accJwt, err := accClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH service account.
	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)

	apub, err := akp.PublicKey()
	require_NoError(t, err)

	// The authorized user for the service.
	upub, creds := createAuthServiceUser(t, akp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(apub)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	authClaim.Authorization.AllowedAccounts.Add(tpub)
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	jwtDir, err := os.MkdirTemp("", "")
	require_NoError(t, err)
	defer func() {
		_ = os.RemoveAll(jwtDir)
	}()

	conf := fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: {
			type: "full"
			dir: %s
			allow_delete: false
			interval: "2m"
			timeout: "1.9s"
		}
		resolver_preload: {
			%s: %s
			%s: %s
			%s: %s
		}
    `, ojwt, spub, jwtDir, apub, authJwt, tpub, accJwt, spub, sysJwt)

	const token = "--secret--"

	users := make(map[string]string)
	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		if opts.Token == token {
			// must have no limits set
			ujwt := createAuthUser(t, user, "user", tpub, tpub, tkp, 0, &jwt.NewUserClaims(user).UserPermissionLimits)
			users[opts.Name] = ujwt
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else {
			m.Respond(nil)
		}
	}

	ac := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer ac.Cleanup()

	// create a system user
	_, sysCreds := createAuthServiceUser(t, skp)
	defer removeFile(t, sysCreds)
	// connect the system user
	sysNC, err := ac.NewClient(nats.UserCredentials(sysCreds))
	require_NoError(t, err)
	defer sysNC.Close()

	// Bearer token etc..
	// This is used by all users, and the customization will be in other connect args.
	// This needs to also be bound to the authorization account.
	creds = createBasicAccountUser(t, akp)
	defer removeFile(t, creds)

	var fwg sync.WaitGroup

	// connect three clients
	nc := ac.Connect(nats.UserCredentials(creds), nats.Name("first"), nats.Token(token), nats.NoReconnect(), nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
		if err != nil && strings.Contains(err.Error(), "authentication revoked") {
			fwg.Done()
		}
	}))
	fwg.Add(1)

	var swg sync.WaitGroup
	// connect another user
	ncA := ac.Connect(nats.UserCredentials(creds), nats.Token(token), nats.Name("second"), nats.NoReconnect(), nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
		if err != nil && strings.Contains(err.Error(), "authentication revoked") {
			swg.Done()
		}
	}))
	swg.Add(1)

	ncB := ac.Connect(nats.UserCredentials(creds), nats.Token(token), nats.NoReconnect(), nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
		if err != nil && strings.Contains(err.Error(), "authentication revoked") {
			swg.Done()
		}
	}))
	swg.Add(1)

	require_NoError(t, err)

	// revoke the user first - look at the JWT we issued
	uc, err := jwt.DecodeUserClaims(users["first"])
	require_NoError(t, err)
	// revoke the user in account
	accClaim.Revocations = make(map[string]int64)
	accClaim.Revocations.Revoke(uc.Subject, time.Now().Add(time.Minute))
	accJwt, err = accClaim.Encode(oKp)
	require_NoError(t, err)
	// send the update request
	updateAccount(t, sysNC, accJwt)

	// wait for the user to be disconnected with the error we expect
	fwg.Wait()
	require_Equal(t, nc.IsConnected(), false)

	// update the account to remove any revocations
	accClaim.Revocations = make(map[string]int64)
	accJwt, err = accClaim.Encode(oKp)
	require_NoError(t, err)
	updateAccount(t, sysNC, accJwt)
	// we should still be connected on the other 2 clients
	require_Equal(t, ncA.IsConnected(), true)
	require_Equal(t, ncB.IsConnected(), true)

	// update the jwt and revoke all users
	accClaim.Revocations.Revoke(jwt.All, time.Now().Add(time.Minute))
	accJwt, err = accClaim.Encode(oKp)
	require_NoError(t, err)
	updateAccount(t, sysNC, accJwt)

	swg.Wait()
	require_Equal(t, ncA.IsConnected(), false)
	require_Equal(t, ncB.IsConnected(), false)
}

func updateAccount(t *testing.T, sys *nats.Conn, jwtToken string) {
	ac, err := jwt.DecodeAccountClaims(jwtToken)
	require_NoError(t, err)
	r, err := sys.Request(fmt.Sprintf(`$SYS.REQ.ACCOUNT.%s.CLAIMS.UPDATE`, ac.Subject), []byte(jwtToken), time.Second*2)
	require_NoError(t, err)

	type data struct {
		Account string `json:"account"`
		Code    int    `json:"code"`
	}
	type serverResponse struct {
		Data data `json:"data"`
	}

	var response serverResponse
	err = json.Unmarshal(r.Data, &response)
	require_NoError(t, err)
	require_NotNil(t, response.Data)
	require_Equal(t, response.Data.Code, int(200))
}

func TestAuthCalloutLeafNodeAndOperatorMode(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// A account.
	akp, apk := createKey(t)
	aClaim := jwt.NewAccountClaims(apk)
	aClaim.Name = "A"
	aJwt, err := aClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH callout service account.
	ckp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)

	cpk, err := ckp.PublicKey()
	require_NoError(t, err)

	// The authorized user for the service.
	upub, creds := createAuthServiceUser(t, ckp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(cpk)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	authClaim.Authorization.AllowedAccounts.Add("*")
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	conf := fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
			%s: %s
			%s: %s
		}
		leafnodes {
			listen: "127.0.0.1:-1"
		}
    `, ojwt, spub, cpk, authJwt, apk, aJwt, spub, sysJwt)

	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		if (opts.Username == "leaf" && opts.Password == "pwd") || (opts.Token == "token") {
			ujwt := createAuthUser(t, user, "user_a", apk, "", akp, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else {
			m.Respond(nil)
		}
	}

	at := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer at.Cleanup()

	ucreds := createBasicAccountUser(t, ckp)
	defer removeFile(t, ucreds)

	// This should switch us to the A account.
	nc := at.Connect(nats.UserCredentials(ucreds), nats.Token("token"))
	defer nc.Close()

	natsSub(t, nc, "foo", func(m *nats.Msg) {
		m.Respond([]byte("here"))
	})
	natsFlush(t, nc)

	// Create creds for the leaf account.
	lcreds := createBasicAccountLeaf(t, ckp)
	defer removeFile(t, lcreds)

	hopts := at.srv.getOpts()

	for _, test := range []struct {
		name string
		up   string
		ok   bool
	}{
		{"bad token", "tokenx", false},
		{"bad username and password", "leaf:pwdx", false},
		{"token", "token", true},
		{"username and password", "leaf:pwd", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			lconf := createConfFile(t, []byte(fmt.Sprintf(`
				listen: "127.0.0.1:-1"
				server_name: "LEAF"
				leafnodes {
					remotes [
						{
							url: "nats://%s@127.0.0.1:%d"
							credentials: "%s"
						}
					]
				}
			`, test.up, hopts.LeafNode.Port, lcreds)))
			leaf, _ := RunServerWithConfig(lconf)
			defer leaf.Shutdown()

			if !test.ok {
				// Expect failure to connect. Wait a bit before checking.
				time.Sleep(50 * time.Millisecond)
				checkLeafNodeConnectedCount(t, leaf, 0)
				return
			}

			checkLeafNodeConnected(t, leaf)

			checkSubInterest(t, leaf, globalAccountName, "foo", time.Second)

			ncl := natsConnect(t, leaf.ClientURL())
			defer ncl.Close()

			resp, err := ncl.Request("foo", []byte("hello"), time.Second)
			require_NoError(t, err)
			require_Equal(t, string(resp.Data), "here")
		})
	}
}

func TestAuthCalloutLeafNodeAndConfigMode(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		accounts {
			AUTH { users [ {user: "auth", password: "pwd"} ] }
			A {}
		}
		authorization {
			timeout: 1s
			auth_callout {
				# Needs to be a public account nkey, will work for both server config and operator mode.
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
		leafnodes {
			listen: "127.0.0.1:-1"
		}
	`
	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		if (opts.Username == "leaf" && opts.Password == "pwd") || (opts.Token == "token") {
			ujwt := createAuthUser(t, user, _EMPTY_, "A", "", nil, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else {
			m.Respond(nil)
		}
	}

	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()

	// This should switch us to the A account.
	nc := at.Connect(nats.Token("token"))
	defer nc.Close()

	natsSub(t, nc, "foo", func(m *nats.Msg) {
		m.Respond([]byte("here"))
	})
	natsFlush(t, nc)

	hopts := at.srv.getOpts()

	for _, test := range []struct {
		name string
		up   string
		ok   bool
	}{
		{"bad token", "tokenx", false},
		{"bad username and password", "leaf:pwdx", false},
		{"token", "token", true},
		{"username and password", "leaf:pwd", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			lconf := createConfFile(t, []byte(fmt.Sprintf(`
				listen: "127.0.0.1:-1"
				server_name: "LEAF"
				leafnodes {
					remotes [{url: "nats://%s@127.0.0.1:%d"}]
				}
			`, test.up, hopts.LeafNode.Port)))
			leaf, _ := RunServerWithConfig(lconf)
			defer leaf.Shutdown()

			if !test.ok {
				// Expect failure to connect. Wait a bit before checking.
				time.Sleep(50 * time.Millisecond)
				checkLeafNodeConnectedCount(t, leaf, 0)
				return
			}

			checkLeafNodeConnected(t, leaf)

			checkSubInterest(t, leaf, globalAccountName, "foo", time.Second)

			ncl := natsConnect(t, leaf.ClientURL())
			defer ncl.Close()

			resp, err := ncl.Request("foo", []byte("hello"), time.Second)
			require_NoError(t, err)
			require_Equal(t, string(resp.Data), "here")
		})
	}

}

func TestAuthCalloutLeafNodeWSClientTLSCerts(t *testing.T) {
	conf := `
		server_name: HUB
		listen: "127.0.0.1:-1"
		accounts {
			AUTH { users [ {user: "auth", password: "pwd"} ] }
			A {}
		}
		authorization {
			timeout: 1s
			auth_callout {
				# Needs to be a public account nkey, will work for both server config and operator mode.
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
		leafnodes {
			listen: "127.0.0.1:-1"
		}
		websocket: {
			listen: "127.0.0.1:-1"
			tls {
				cert_file = "../test/configs/certs/tlsauth/server.pem"
				key_file = "../test/configs/certs/tlsauth/server-key.pem"
				ca_file = "../test/configs/certs/tlsauth/ca.pem"
				verify = true
			}
		}
	`
	ctlsCh := make(chan *jwt.ClientTLS, 10)
	handler := func(m *nats.Msg) {
		user, si, ci, opts, ctls := decodeAuthRequest(t, m.Data)
		if ci.Kind != "Leafnode" || opts.Username != "leaf" || opts.Password != "pwd" {
			m.Respond(nil)
			return
		}
		ctlsCh <- ctls
		ujwt := createAuthUser(t, user, _EMPTY_, "A", "", nil, 0, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
	}

	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()

	hopts := at.srv.getOpts()
	lconf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: "127.0.0.1:-1"
		server_name: "LEAF"
		leafnodes {
			remotes [{
				url: "wss://leaf:pwd@127.0.0.1:%d"
				tls {
					cert_file: "../test/configs/certs/tlsauth/client2.pem"
					key_file: "../test/configs/certs/tlsauth/client2-key.pem"
					ca_file: "../test/configs/certs/tlsauth/ca.pem"
				}
			}]
		}
	`, hopts.Websocket.Port)))
	lopts := LoadConfig(lconf)
	// The hub's certificate has no IP SAN, so verify it against a DNS name.
	lopts.LeafNode.Remotes[0].TLSConfig.ServerName = "localhost"
	leaf := RunServer(lopts)
	defer leaf.Shutdown()

	var ctls *jwt.ClientTLS
	select {
	case ctls = <-ctlsCh:
	case <-time.After(5 * time.Second):
		t.Fatal("Did not receive auth callout request for websocket leafnode")
	}
	checkLeafNodeConnected(t, leaf)

	require_NotEqual(t, ctls, nil)
	require_NotEqual(t, ctls.Version, _EMPTY_)
	require_NotEqual(t, ctls.Cipher, _EMPTY_)
	// Zero since we are verified and will be under verified chains.
	require_Equal(t, len(ctls.Certs), 0)
	require_Equal(t, len(ctls.VerifiedChains), 1)
	// Since we have a CA.
	require_Equal(t, len(ctls.VerifiedChains[0]), 2)
	blk, _ := pem.Decode([]byte(ctls.VerifiedChains[0][0]))
	cert, err := x509.ParseCertificate(blk.Bytes)
	require_NoError(t, err)
	require_True(t, strings.HasPrefix(cert.Subject.String(), "CN=example.com"))
}

func TestAuthCalloutProxyRequiredInUserNotInAuthJWT(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		accounts {
			AUTH: {
				users: [ { user: auth, password: auth } ]
			}
			APP: {
				users: [
					{ user: user, password: pwd }
					{ user: proxy, password: pwd, proxy_required: true }
				]
			}
			SYS: {}
		}
		system_account: SYS

		authorization {
			timeout: 1s
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [ auth ]
				account: AUTH
			}
		}
	`
	var invoked atomic.Int32
	handler := func(m *nats.Msg) {
		invoked.Add(1)
		user, si, ci, opts, _ := decodeAuthRequest(t, m.Data)
		require_True(t, si.Name == "A")
		require_True(t, ci.Host == "127.0.0.1")
		if opts.Username == "proxy" {
			// If we don't set a ProxyRequired property explicitly here, but the
			// user has it, so it should still be rejected.
			ujwt := createAuthUser(t, user, _EMPTY_, "APP", _EMPTY_, nil, 10*time.Minute, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, _EMPTY_, 0))
		} else {
			m.Respond(nil)
		}
	}
	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "auth"))
	defer at.Cleanup()

	sub, err := at.authClient.SubscribeSync(authErrorAccountEventSubj)
	require_NoError(t, err)

	// It should fail, even if the auth callout does not require proxy in its JWT.
	// In other words, we reject if not proxied and the user config or the auth JWT
	// requires proxy connection.
	at.RequireConnectError(nats.UserInfo("proxy", "pwd"))

	m, err := sub.NextMsg(time.Second)
	require_NoError(t, err)

	var dm DisconnectEventMsg
	err = json.Unmarshal(m.Data, &dm)
	require_NoError(t, err)

	// Convert both reasons to lower case to do the comparison.
	dmr := strings.ToLower(dm.Reason)
	r := strings.ToLower(ErrAuthProxyRequired.Error())
	if !strings.Contains(dmr, r) {
		t.Fatalf("Expected %q reason, but got %q", r, dmr)
	}

	// Auth callout should have been invoked once.
	require_Equal(t, 1, int(invoked.Load()))
}

func TestAuthCalloutOperatorModeMismatchedCalloutCreds(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH callout service account.
	ckp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)
	cpk, err := ckp.PublicKey()
	require_NoError(t, err)

	// The authorized user for the service.
	upub, _ := createAuthServiceUser(t, ckp)

	authClaim := jwt.NewAccountClaims(cpk)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	authClaim.Authorization.AllowedAccounts.Add("*")
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
			%s: %s
		}
    `, ojwt, spub, cpk, authJwt, spub, sysJwt)))

	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()

	// Create mismatched creds for the auth service user:
	// JWT with the auth user's public key, but a different seed.
	ukpBad, _ := nkeys.CreateUser()
	seedBad, _ := ukpBad.Seed()

	uclaim := newJWTTestUserClaims()
	uclaim.Name = "auth-service"
	uclaim.Subject = upub // auth user's public key
	ujwt, err := uclaim.Encode(ckp)
	require_NoError(t, err)
	badCreds := genCredsFile(t, ujwt, seedBad)
	defer removeFile(t, badCreds)

	// Client auth will time out because the callout service didn't connect.
	_, err = nats.Connect(s.ClientURL(), nats.UserCredentials(badCreds), nats.MaxReconnects(0))
	require_Error(t, err)

	// Server should still be running.
	time.Sleep(500 * time.Millisecond)
	require_True(t, s.Running())
}

func TestAuthCalloutOperatorModeResponseIssuerAccountRequiresKnownSigner(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH callout service account with a signing key.
	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)
	apub, err := akp.PublicKey()
	require_NoError(t, err)
	skKp, skPub := createKey(t)

	upub, creds := createAuthServiceUser(t, akp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(apub)
	authClaim.Name = "AUTH"
	authClaim.SigningKeys.Add(skPub)
	authClaim.EnableExternalAuthorization(upub)
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	conf := fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
			%s: %s
		}
	`, ojwt, spub, apub, authJwt, spub, sysJwt)

	const (
		accountToken                   = "--ACCOUNT--"
		signingKeyToken                = "--SK--"
		signingKeyNoIssuerAccountToken = "--SK-NO-ISSUER-ACCOUNT--"
		forgedToken                    = "--FORGED--"
		forgedNoIssuerAccountToken     = "--FORGED-NO-ISSUER-ACCOUNT--"
		wrongAccountToken              = "--WRONG-ACCOUNT--"
	)

	// A key that is neither the AUTH account nor one of its signing keys.
	forgedKp, _ := createKey(t)
	// An account that is not the AUTH account.
	_, otherPub := createKey(t)

	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		ujwt := createAuthUser(t, user, "user", apub, "", akp, 0, nil)
		cr := jwt.NewAuthorizationResponseClaims(user)
		cr.Audience = si.ID
		cr.Jwt = ujwt
		signer := akp
		switch opts.Token {
		case signingKeyToken:
			cr.IssuerAccount = apub
			signer = skKp
		case signingKeyNoIssuerAccountToken:
			// Services built before PQ support sign with a signing key without setting the issuer account.
			signer = skKp
		case forgedToken:
			// Asserts the AUTH account as issuer but is signed by an unknown key.
			cr.IssuerAccount = apub
			signer = forgedKp
		case forgedNoIssuerAccountToken:
			signer = forgedKp
		case wrongAccountToken:
			// Signed by the AUTH account but asserts another account as issuer.
			cr.IssuerAccount = otherPub
		}
		token, err := cr.Encode(signer)
		require_NoError(t, err)
		m.Respond([]byte(token))
	}

	ac := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer ac.Cleanup()

	ucreds := createBasicAccountUser(t, akp)
	defer removeFile(t, ucreds)

	// Responses signed by the account or its signing key are accepted, with or without the issuer account.
	ac.Connect(nats.UserCredentials(ucreds), nats.Token(accountToken)).Close()
	ac.Connect(nats.UserCredentials(ucreds), nats.Token(signingKeyToken)).Close()
	ac.Connect(nats.UserCredentials(ucreds), nats.Token(signingKeyNoIssuerAccountToken)).Close()

	l := &captureWarnLogger{warn: make(chan string, 10)}
	ac.srv.SetLogger(l, false, false)

	for _, test := range []struct {
		token, warn string
	}{
		// A response signed by an unknown key must be rejected, even if it asserts the AUTH account.
		{forgedToken, "signing key is unknown"},
		{forgedNoIssuerAccountToken, "signing key is unknown"},
		// A response asserting another account as issuer must be rejected.
		{wrongAccountToken, fmt.Sprintf("issuer account %q is not the callout account", otherPub)},
	} {
		ac.RequireConnectError(nats.UserCredentials(ucreds), nats.Token(test.token))
		select {
		case w := <-l.warn:
			require_Contains(t, w, test.warn)
		case <-time.After(time.Second):
			t.Fatalf("Expected a warning for %q", test.token)
		}
	}
}

func TestAuthCalloutResponseRequiresConfiguredIssuer(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		authorization {
			users: [ { user: "auth", password: "pwd" } ]
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [ auth ]
			}
		}
	`

	const (
		issuerToken      = "--ISSUER--"
		forgedToken      = "--FORGED--"
		forgedErrorToken = "--FORGED-ERROR--"
	)

	// A key that is not the configured issuer.
	forgedKp, _ := createKey(t)

	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		if opts.Token == issuerToken {
			ujwt := createAuthUser(t, user, _EMPTY_, globalAccountName, "", nil, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
			return
		}
		cr := jwt.NewAuthorizationResponseClaims(user)
		cr.Audience = si.ID
		if opts.Token == forgedErrorToken {
			cr.Error = "denied"
		} else {
			cr.Jwt = createAuthUser(t, user, _EMPTY_, globalAccountName, "", nil, 0, nil)
		}
		token, err := cr.Encode(forgedKp)
		require_NoError(t, err)
		m.Respond([]byte(token))
	}

	ac := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer ac.Cleanup()

	l := &captureWarnLogger{warn: make(chan string, 10)}
	ac.srv.SetLogger(l, false, false)

	// A response signed by the configured issuer is accepted.
	ac.Connect(nats.Token(issuerToken)).Close()

	// A response signed by another key must be rejected, also before processing an error.
	for _, token := range []string{forgedToken, forgedErrorToken} {
		ac.RequireConnectError(nats.Token(token))
		select {
		case w := <-l.warn:
			require_Contains(t, w, "signing key is unknown")
		case <-time.After(time.Second):
			t.Fatalf("Expected a warning for %q", token)
		}
	}
}

func TestAuthCalloutLeafNodeOperatorModeMismatchedCreds(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// A account.
	akp, apk := createKey(t)
	aClaim := jwt.NewAccountClaims(apk)
	aClaim.Name = "A"
	aJwt, err := aClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH callout service account.
	ckp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)
	cpk, err := ckp.PublicKey()
	require_NoError(t, err)

	// The authorized user for the service.
	upub, creds := createAuthServiceUser(t, ckp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(cpk)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	authClaim.Authorization.AllowedAccounts.Add("*")
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	conf := fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
			%s: %s
			%s: %s
		}
		leafnodes {
			listen: "127.0.0.1:-1"
		}
    `, ojwt, spub, cpk, authJwt, apk, aJwt, spub, sysJwt)

	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		if opts.Token == "token" {
			ujwt := createAuthUser(t, user, "user_a", apk, "", akp, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else {
			m.Respond(nil)
		}
	}

	at := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer at.Cleanup()

	// Good leaf node connection.
	lcreds := createBasicAccountLeaf(t, ckp)
	defer removeFile(t, lcreds)

	hopts := at.srv.getOpts()
	lconf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: "127.0.0.1:-1"
		server_name: "LEAF"
		leafnodes {
			remotes [
				{
					url: "nats://token@127.0.0.1:%d"
					credentials: "%s"
				}
			]
		}
	`, hopts.LeafNode.Port, lcreds)))
	leaf, _ := RunServerWithConfig(lconf)
	defer leaf.Shutdown()
	checkLeafNodeConnected(t, leaf)

	// Now create a leaf with mismatched JWT/seed - JWT from one user,
	// seed from another. This should not crash the server.
	ukp1, _ := nkeys.CreateUser()
	seed1, _ := ukp1.Seed()

	ukp2, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, ckp.Algorithm())
	upub2, _ := ukp2.PublicKey()

	// Create JWT for user2 but pair with seed from user1.
	uclaim := newJWTTestUserClaims()
	uclaim.Subject = upub2
	uclaim.Name = "mismatched-leaf"
	ujwt, err := uclaim.Encode(ckp)
	require_NoError(t, err)
	badCreds := genCredsFile(t, ujwt, seed1)
	defer removeFile(t, badCreds)

	lconf2 := createConfFile(t, []byte(fmt.Sprintf(`
		listen: "127.0.0.1:-1"
		server_name: "BAD_LEAF"
		leafnodes {
			remotes [
				{
					url: "nats://token@127.0.0.1:%d"
					credentials: "%s"
				}
			]
		}
	`, hopts.LeafNode.Port, badCreds)))
	leaf2, _ := RunServerWithConfig(lconf2)
	defer leaf2.Shutdown()

	// Bad leaf should fail to connect but NOT crash the server.
	time.Sleep(50 * time.Millisecond)
	checkLeafNodeConnectedCount(t, leaf2, 0)

	// Verify the hub server is still running and healthy.
	checkLeafNodeConnectedCount(t, at.srv, 1)
}

func TestAuthCalloutRegisterWithAccountAfterClose(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: ZZ
		accounts {
			AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO {}
		}
		authorization {
			timeout: 1
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`
	// Track whether the auth callout handler was called and collect the
	// client pointer for manual registration later.
	type calloutInfo struct {
		user      string
		serverID  string
		processed chan struct{}
	}
	var ci calloutInfo
	ci.processed = make(chan struct{})

	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		if opts.Username == "zombie" && opts.Password == "pwd" {
			ci.user = user
			ci.serverID = si.ID
			close(ci.processed)
			// Do NOT respond. Let the auth callout timeout.
			// This simulates the case where the response arrives late.
		} else {
			m.Respond(nil)
		}
	}

	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()
	s := at.srv

	fooAcc, err := s.lookupAccount("FOO")
	require_NoError(t, err)
	require_Equal(t, fooAcc.NumLocalConnections(), 0)
	baseServerClients := s.NumClients()

	// Connect a client that will go through auth callout. The handler will
	// NOT respond, so the callout will timeout and the client will be closed.
	var connectErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, connectErr = nats.Connect(s.ClientURL(),
			nats.UserInfo("zombie", "pwd"),
			nats.Timeout(5*time.Second),
			nats.MaxReconnects(0),
		)
	}()

	// Wait for the auth handler to be invoked (request received).
	<-ci.processed

	// Wait for auth timeout (1s) + closeConnection to complete.
	<-done
	require_Error(t, connectErr)
	require_Equal(t, fooAcc.NumLocalConnections(), 0)
	require_Equal(t, s.NumClients(), baseServerClients)

	// Manually create a client, like auth callout would, so we have a reference to it and can close it.
	globalAcc, err := s.lookupAccount(globalAccountName)
	require_NoError(t, err)
	c := &client{srv: s, kind: CLIENT, acc: globalAcc}
	c.initClient()
	globalAcc.addClient(c)
	c.setNoReconnect()
	c.closeConnection(ClientClosed)

	// Simulate what processReply does after the auth callout response arrives:
	// It calls c.RegisterNkeyUser which calls registerWithAccount(targetAcc).
	// registerWithAccount should not add the client as we've closed it above.
	require_Error(t, c.registerWithAccount(fooAcc), ErrConnectionClosed)
	require_Equal(t, fooAcc.NumLocalConnections(), 0)
}

func TestAuthCalloutZombieInflatesAccountConnections(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: ZZ
		accounts {
			AUTH { users [ {user: "auth", password: "pwd"} ] }
			FOO { limits { max_conn: 5 } }
		}
		authorization {
			timeout: 1
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				account: AUTH
				auth_users: [ auth ]
			}
		}
	`

	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		if opts.Username == "legit" && opts.Password == "pwd" {
			ujwt := createAuthUser(t, user, _EMPTY_, "FOO", "", nil, 0, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
		} else {
			m.Respond(nil)
		}
	}

	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()
	s := at.srv

	globalAcc := s.globalAccount()
	fooAcc, err := s.lookupAccount("FOO")
	require_NoError(t, err)

	fooAcc.mu.RLock()
	mconns := fooAcc.mconns
	fooAcc.mu.RUnlock()
	require_Equal(t, mconns, 5)

	// Step 1: Inject zombie connections into FOO account.
	// This simulates what happens when processReply calls registerWithAccount
	// on a client that has already been through closeConnection.
	for range 3 {
		c := &client{srv: s, kind: CLIENT, acc: globalAcc}
		c.initClient()
		globalAcc.addClient(c)
		c.closeConnection(ClientClosed)
		require_Error(t, c.registerWithAccount(fooAcc), ErrConnectionClosed)
	}
	require_Equal(t, fooAcc.NumLocalConnections(), 0)

	// Step 2: Connect legitimate clients. FOO has max_connections: 5.
	// With 3 zombies, we should only be able to connect 2 real clients
	// before hitting the limit, even though there are 0 real connections.
	for range 5 {
		nc, err := nats.Connect(s.ClientURL(),
			nats.UserInfo("legit", "pwd"),
			nats.MaxReconnects(0),
		)
		require_NoError(t, err)
		//goland:noinspection GoDeferInLoop
		defer nc.Close()
	}
	require_Equal(t, fooAcc.NumLocalConnections(), 5)
}

func TestAuthCalloutOperatorModeMQTTOpaquePasswordUsesDefaultSentinel(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	tkp, tpub := createKey(t)
	accClaim := jwt.NewAccountClaims(tpub)
	accClaim.Name = "TEST"
	accClaim.Limits.JetStreamLimits.Consumer = -1
	accClaim.Limits.JetStreamLimits.Streams = -1
	accClaim.Limits.JetStreamLimits.MemoryStorage = 1024 * 1024
	accClaim.Limits.JetStreamLimits.DiskStorage = 1024 * 1024
	accJwt, err := accClaim.Encode(oKp)
	require_NoError(t, err)

	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)
	apub, err := akp.PublicKey()
	require_NoError(t, err)

	upub, creds := createAuthServiceUser(t, akp)
	defer removeFile(t, creds)

	authClaim := jwt.NewAccountClaims(apub)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	authClaim.Authorization.AllowedAccounts.Add(tpub)
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	defaultSentinel := createBasicAccountBearer(t, akp)
	storeDir := t.TempDir()
	conf := fmt.Sprintf(`
		listen: "127.0.0.1:-1"
		server_name: A
		jetstream: { max_mem_store: 256MB, max_file_store: 1GB, store_dir: %q }
		mqtt { host: "127.0.0.1", port: -1 }
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
			%s: %s
			%s: %s
		}
		default_sentinel: %s
	`, storeDir, ojwt, spub, apub, authJwt, tpub, accJwt, spub, sysJwt, defaultSentinel)

	const opaquePassword = "external-jwt-or-token"
	type seenConnectOptions struct {
		jwt      string
		password string
	}
	seen := make(chan seenConnectOptions, 1)
	handler := func(m *nats.Msg) {
		user, si, _, opts, _ := decodeAuthRequest(t, m.Data)
		select {
		case seen <- seenConnectOptions{jwt: opts.JWT, password: opts.Password}:
		default:
		}
		if opts.JWT != defaultSentinel || opts.Password != opaquePassword {
			m.Respond(nil)
			return
		}
		ujwt := createAuthUser(t, user, "mqtt", tpub, "", tkp, 10*time.Minute, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, "", 0))
	}

	at := NewAuthTest(t, conf, handler, nats.UserCredentials(creds))
	defer at.Cleanup()

	mc, rc := authCalloutMQTTConnect(t, at.srv.getOpts().MQTT.Host, at.srv.getOpts().MQTT.Port, "mqtt-auth-callout", "ignored", opaquePassword)
	defer mc.Close()

	got := require_ChanRead(t, seen, 2*time.Second)
	require_Equal(t, got.jwt, defaultSentinel)
	require_Equal(t, got.password, opaquePassword)
	require_Equal(t, rc, mqttConnAckRCConnectionAccepted)
}

// A rejected auth callout in operator mode must be reported as an
// authentication failure, not misreported as "maximum account active
// connections exceeded".
func TestAuthCalloutOperatorModeRejectionNotReportedAsAccountLimit(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// TEST account, the account the callout would bind users to.
	_, tpub := createKey(t)
	accClaim := jwt.NewAccountClaims(tpub)
	accClaim.Name = "TEST"
	accJwt, err := accClaim.Encode(oKp)
	require_NoError(t, err)

	// AUTH service account.
	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)
	apub, err := akp.PublicKey()
	require_NoError(t, err)

	upub, svcCreds := createAuthServiceUser(t, akp)
	defer removeFile(t, svcCreds)

	authClaim := jwt.NewAccountClaims(apub)
	authClaim.Name = "AUTH"
	authClaim.EnableExternalAuthorization(upub)
	authClaim.Authorization.AllowedAccounts.Add(tpub)
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	conf := fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
			%s: %s
			%s: %s
		}
    `, ojwt, spub, apub, authJwt, tpub, accJwt, spub, sysJwt)

	// The callout service rejects every connection.
	handler := func(m *nats.Msg) {
		m.Respond(nil)
	}

	ac := NewAuthTest(t, conf, handler, nats.UserCredentials(svcCreds))
	defer ac.Cleanup()

	el := &captureErrorLogger{errCh: make(chan string, 10)}
	ac.srv.SetLogger(el, false, false)

	creds := createBasicAccountUser(t, akp)
	defer removeFile(t, creds)

	ac.RequireConnectError(nats.UserCredentials(creds))

	var errs []string
	for done := false; !done; {
		select {
		case e := <-el.errCh:
			errs = append(errs, e)
		case <-time.After(500 * time.Millisecond):
			done = true
		}
	}
	for _, e := range errs {
		if strings.Contains(e, ErrTooManyAccountConnections.Error()) {
			t.Fatalf("auth callout rejection was reported as an account connection limit: %q", e)
		}
	}
	var sawAuthErr bool
	for _, e := range errs {
		if strings.Contains(e, ErrAuthentication.Error()) {
			sawAuthErr = true
		}
	}
	if !sawAuthErr {
		t.Fatalf("expected an authentication error in the server log, got %q", errs)
	}
}

// Requires that a callout user can't see or answer auth callout requests and replies.
func requireAuthCalloutSubjectsDenied(t *testing.T, s *Server, nc *nats.Conn) {
	t.Helper()
	cid, err := nc.GetClientID()
	require_NoError(t, err)
	c := s.getClient(cid)
	require_NotNil(t, c)
	for _, subject := range []string{AuthCalloutSubject, "$SYS._INBOX.abc.def"} {
		c.mu.Lock()
		canPub, canSub := c.pubAllowed(subject), c.canSubscribe(subject)
		c.mu.Unlock()
		require_False(t, canPub)
		require_False(t, canSub)
	}
}

func TestAuthCalloutUserDeniedAuthCalloutSubjects(t *testing.T) {
	// A wildcard subscription must not receive requests or replies while another user logs in.
	requireNoAuthCalloutMsgs := func(t *testing.T, nc *nats.Conn, login func()) {
		t.Helper()
		sub, err := nc.SubscribeSync(">")
		require_NoError(t, err)
		require_NoError(t, nc.Flush())
		login()
		for {
			msg, err := sub.NextMsg(250 * time.Millisecond)
			if err != nil {
				return
			}
			if msg.Subject == AuthCalloutSubject || strings.HasPrefix(msg.Subject, "$SYS._INBOX.") {
				t.Fatalf("Callout user received an auth request or reply on %q", msg.Subject)
			}
		}
	}

	t.Run("auth account", func(t *testing.T) {
		conf := `
			listen: "127.0.0.1:-1"
			authorization {
				timeout: 1s
				users: [ { user: "auth", password: "pwd" } ]
				auth_callout {
					issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
					auth_users: [ auth ]
				}
			}
		`
		handler := func(m *nats.Msg) {
			user, si, _, _, _ := decodeAuthRequest(t, m.Data)
			// No permissions, so the user is allowed everything in the auth account.
			ujwt := createAuthUser(t, user, _EMPTY_, globalAccountName, _EMPTY_, nil, 10*time.Minute, nil)
			m.Respond(serviceResponse(t, user, si.ID, ujwt, _EMPTY_, 0))
		}
		at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
		defer at.Cleanup()

		nc := at.Connect(nats.UserInfo("user", "pwd"))
		requireAuthCalloutSubjectsDenied(t, at.srv, nc)
		requireNoAuthCalloutMsgs(t, nc, func() { at.Connect(nats.UserInfo("other", "pwd")).Close() })
	})

	// Placed by the auth callout of A into B, which has its own auth callout.
	t.Run("other auth account", func(t *testing.T) {
		_, spub := createKey(t)
		sysJwt, err := jwt.NewAccountClaims(spub).Encode(oKp)
		require_NoError(t, err)

		bkp, bpub := createKey(t)
		bSvcPub, bSvcCreds := createAuthServiceUser(t, bkp)
		defer removeFile(t, bSvcCreds)
		bClaim := jwt.NewAccountClaims(bpub)
		bClaim.EnableExternalAuthorization(bSvcPub)
		bClaim.Authorization.AllowedAccounts.Add(bpub)
		bJwt, err := bClaim.Encode(oKp)
		require_NoError(t, err)

		akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
		require_NoError(t, err)
		apub, err := akp.PublicKey()
		require_NoError(t, err)
		aSvcPub, aSvcCreds := createAuthServiceUser(t, akp)
		defer removeFile(t, aSvcCreds)
		aClaim := jwt.NewAccountClaims(apub)
		aClaim.EnableExternalAuthorization(aSvcPub)
		aClaim.Authorization.AllowedAccounts.Add(bpub)
		aJwt, err := aClaim.Encode(oKp)
		require_NoError(t, err)

		conf := fmt.Sprintf(`
			listen: 127.0.0.1:-1
			operator: %s
			system_account: %s
			resolver: MEM
			resolver_preload: { %s: %s, %s: %s, %s: %s }
		`, ojwt, spub, apub, aJwt, bpub, bJwt, spub, sysJwt)

		// Responses are signed by the account of the service, both place users into B.
		respond := func(m *nats.Msg, kp nkeys.KeyPair) {
			user, si, _, _, _ := decodeAuthRequest(t, m.Data)
			cr := jwt.NewAuthorizationResponseClaims(user)
			cr.Audience = si.ID
			cr.Jwt = createAuthUser(t, user, _EMPTY_, bpub, _EMPTY_, bkp, 10*time.Minute, nil)
			token, err := cr.Encode(kp)
			require_NoError(t, err)
			m.Respond([]byte(token))
		}
		at := NewAuthTest(t, conf, func(m *nats.Msg) { respond(m, akp) }, nats.UserCredentials(aSvcCreds))
		defer at.Cleanup()
		bSvc := at.ConnectCallout(nats.UserCredentials(bSvcCreds))
		natsSub(t, bSvc, AuthCalloutSubject, func(m *nats.Msg) { respond(m, bkp) })
		natsFlush(t, bSvc)

		aCreds := createBasicAccountUser(t, akp)
		defer removeFile(t, aCreds)
		nc := at.Connect(nats.UserCredentials(aCreds))
		cid, err := nc.GetClientID()
		require_NoError(t, err)
		require_Equal(t, at.srv.getClient(cid).Account().Name, bpub)
		requireAuthCalloutSubjectsDenied(t, at.srv, nc)

		// A user of B triggers the auth callout of B.
		bCreds := createBasicAccountUser(t, bkp)
		defer removeFile(t, bCreds)
		requireNoAuthCalloutMsgs(t, nc, func() { at.Connect(nats.UserCredentials(bCreds)).Close() })
	})
}

func TestAuthCalloutEmptyAccountDefaultsToGlobalAccount(t *testing.T) {
	opts := DefaultTestOptions
	opts.Port = -1
	opts.Users = []*User{{Username: "auth", Password: "pwd"}}
	// Set up programmatically, so the config parser default doesn't apply.
	opts.AuthCallout = &AuthCallout{
		Issuer:    "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA",
		AuthUsers: []string{"auth"},
	}
	s := RunServer(&opts)
	defer s.Shutdown()
	require_Equal(t, s.getOpts().AuthCallout.Account, globalAccountName)

	ac, err := nats.Connect(s.ClientURL(), nats.UserInfo("auth", "pwd"))
	require_NoError(t, err)
	defer ac.Close()
	_, err = ac.Subscribe(AuthCalloutSubject, func(m *nats.Msg) {
		user, si, _, _, _ := decodeAuthRequest(t, m.Data)
		ujwt := createAuthUser(t, user, _EMPTY_, globalAccountName, _EMPTY_, nil, 10*time.Minute, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, _EMPTY_, 0))
	})
	require_NoError(t, err)
	require_NoError(t, ac.Flush())

	nc, err := nats.Connect(s.ClientURL(), nats.UserInfo("user", "pwd"))
	require_NoError(t, err)
	defer nc.Close()

	cid, err := nc.GetClientID()
	require_NoError(t, err)
	c := s.getClient(cid)
	require_NotNil(t, c)
	c.mu.Lock()
	defer c.mu.Unlock()
	require_False(t, c.pubAllowed(AuthCalloutSubject))
	require_False(t, c.canSubscribe(AuthCalloutSubject))
}

// Starts an operator mode auth callout test, whose auth callout places users in the auth account.
// The returned connect function connects such a user.
func newOperatorModeAuthCalloutTest(t *testing.T, limits *jwt.UserPermissionLimits) (*authTest, *jwt.AccountClaims, func() *nats.Conn) {
	t.Helper()
	_, spub := createKey(t)
	sysJwt, err := jwt.NewAccountClaims(spub).Encode(oKp)
	require_NoError(t, err)

	akp, err := nkeys.FromSeed([]byte(authCalloutIssuerSeed))
	require_NoError(t, err)
	apub, err := akp.PublicKey()
	require_NoError(t, err)
	upub, svcCreds := createAuthServiceUser(t, akp)
	t.Cleanup(func() { removeFile(t, svcCreds) })

	authClaim := jwt.NewAccountClaims(apub)
	authClaim.EnableExternalAuthorization(upub)
	authClaim.Authorization.AllowedAccounts.Add(apub)
	authJwt, err := authClaim.Encode(oKp)
	require_NoError(t, err)

	conf := fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: { %s: %s, %s: %s }
	`, ojwt, spub, apub, authJwt, spub, sysJwt)

	handler := func(m *nats.Msg) {
		user, si, _, _, _ := decodeAuthRequest(t, m.Data)
		ujwt := createAuthUser(t, user, _EMPTY_, apub, _EMPTY_, akp, 10*time.Minute, limits)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, _EMPTY_, 0))
	}
	at := NewAuthTest(t, conf, handler, nats.UserCredentials(svcCreds))
	t.Cleanup(at.Cleanup)

	creds := createBasicAccountUser(t, akp)
	t.Cleanup(func() { removeFile(t, creds) })
	return at, authClaim, func() *nats.Conn { return at.Connect(nats.UserCredentials(creds)) }
}

func TestAuthCalloutDefaultPermissionsUpdateKeepsAuthSubjectDeny(t *testing.T) {
	// No permissions, so the user gets the account's default permissions.
	at, authClaim, connect := newOperatorModeAuthCalloutTest(t, nil)
	nc := connect()
	acc, err := at.srv.LookupAccount(authClaim.Subject)
	require_NoError(t, err)

	// Set and then clear the default permissions.
	for _, perms := range []jwt.Permissions{
		{Pub: jwt.Permission{Allow: jwt.StringList{">"}}, Sub: jwt.Permission{Allow: jwt.StringList{">"}}},
		{},
	} {
		authClaim.DefaultPermissions = perms
		at.srv.UpdateAccountClaims(acc, authClaim)
		requireAuthCalloutSubjectsDenied(t, at.srv, nc)
		// The auth service must still receive requests and reply.
		connect().Close()
	}
}

func requireClientLimits(t *testing.T, s *Server, nc *nats.Conn, mpay, msubs int32) {
	t.Helper()
	cid, err := nc.GetClientID()
	require_NoError(t, err)
	c := s.getClient(cid)
	require_NotNil(t, c)
	c.mu.Lock()
	gotMpay, gotMsubs := atomic.LoadInt32(&c.mpay), c.msubs
	c.mu.Unlock()
	require_Equal(t, gotMpay, mpay)
	require_Equal(t, gotMsubs, msubs)
}

// Config mode is covered by TestAuthCalloutBasics, and scoped signing keys by testAuthCalloutScopedUser.
func TestAuthCalloutUserLimits(t *testing.T) {
	var j jwt.UserPermissionLimits
	j.Payload = 64
	j.Subs = 2
	at, authClaim, connect := newOperatorModeAuthCalloutTest(t, &j)
	nc := connect()
	requireClientLimits(t, at.srv, nc, 64, 2)

	// Limits must be kept when the account limits are applied again.
	acc, err := at.srv.LookupAccount(authClaim.Subject)
	require_NoError(t, err)
	authClaim.Limits.Payload = 128
	at.srv.UpdateAccountClaims(acc, authClaim)
	requireClientLimits(t, at.srv, nc, 64, 2)
}

func TestAuthCalloutOnlyFirstReplyHandled(t *testing.T) {
	conf := `
		listen: "127.0.0.1:-1"
		server_name: A
		authorization {
			timeout: 1s
			users: [ { user: "auth", password: "pwd" } ]
			auth_callout {
				issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
				auth_users: [ auth ]
			}
		}
	`
	handler := func(m *nats.Msg) {
		user, si, _, _, _ := decodeAuthRequest(t, m.Data)
		ujwt := createAuthUser(t, user, _EMPTY_, globalAccountName, _EMPTY_, nil, 10*time.Minute, nil)
		m.Respond(serviceResponse(t, user, si.ID, ujwt, _EMPTY_, 0))
		// Duplicate replies, like a second service would send, must be ignored.
		m.Respond(nil)
		m.Respond(nil)
	}
	at := NewAuthTest(t, conf, handler, nats.UserInfo("auth", "pwd"))
	defer at.Cleanup()

	for i := range 5 {
		nc, err := at.NewClient(nats.UserInfo(fmt.Sprintf("user%d", i), "pwd"))
		require_NoError(t, err)
		// The duplicate rejects must not close the connection.
		time.Sleep(20 * time.Millisecond)
		require_True(t, nc.IsConnected())
		nc.Close()
	}

	// The service's connection must not be blocked by its ignored replies.
	require_NoError(t, at.authClient.FlushTimeout(time.Second))
}

// Connects, authenticates through the auth callout and closes clients from many
// goroutines, each as a user "u<i>" that the callout maps to the account "A<i>".
// The callout service is a set of queue subscribers on one connection, like a
// real service that answers several requests at once. The clients are in memory
// (net.Pipe), so a long run does not use up the ephemeral ports.
func BenchmarkAuthCalloutConnectCloseParallel(b *testing.B) {
	const workers = 16
	for _, accounts := range []int{1, 16} {
		b.Run(fmt.Sprintf("accounts=%d", accounts), func(b *testing.B) {
			var conf strings.Builder
			conf.WriteString(`
				listen: "127.0.0.1:-1"
				server_name: B
				system_account: SYS
				accounts {
					SYS {}
					AUTH { users [ {user: "auth", password: "pwd"} ] }
			`)
			for i := 0; i < accounts; i++ {
				fmt.Fprintf(&conf, "\t\t\t\tA%d {}\n", i)
			}
			conf.WriteString(`
				}
				authorization {
					timeout: 10s
					auth_callout {
						issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
						account: AUTH
						auth_users: [ auth ]
					}
				}
			`)
			s, _ := RunServerWithConfig(createConfFile(b, []byte(conf.String())))
			defer s.Shutdown()

			handler := func(m *nats.Msg) {
				user, si, _, opts, _ := decodeAuthRequest(b, m.Data)
				ujwt := createAuthUser(b, user, _EMPTY_, "A"+strings.TrimPrefix(opts.Username, "u"), _EMPTY_, nil, 0, nil)
				m.Respond(serviceResponse(b, user, si.ID, ujwt, _EMPTY_, 0))
			}
			svc := natsConnect(b, s.ClientURL(), nats.UserInfo("auth", "pwd"))
			defer svc.Close()
			for range workers {
				_, err := svc.QueueSubscribe(AuthCalloutSubject, "auth", handler)
				require_NoError(b, err)
			}
			require_NoError(b, svc.Flush())

			benchConnectClose(b, s, accounts)
		})
	}
}

// BenchmarkAuthCalloutWebSocketBurst models a connection storm: each iteration
// is a burst of `burst` WebSocket clients that all start connecting at the same
// moment, authenticate through the auth callout into named accounts, and close.
// ns/op is the length of one burst. It also reports the median and 99th
// percentile of the time one client spends in nats.Connect (TCP, WebSocket
// upgrade, CONNECT, callout round trip, PONG).
//
// Unlike BenchmarkAuthCalloutConnectCloseParallel, the clients are real TCP
// WebSocket connections, so each connection also takes the server paths of
// createWSClient, not only the CONNECT processing and the callout.
func BenchmarkAuthCalloutWebSocketBurst(b *testing.B) {
	const workers = 16
	for _, accounts := range []int{1, 16} {
		for _, burst := range []int{200, 800} {
			b.Run(fmt.Sprintf("accounts=%d/burst=%d", accounts, burst), func(b *testing.B) {
				var conf strings.Builder
				conf.WriteString(`
					listen: "127.0.0.1:-1"
					server_name: B
					system_account: SYS
					websocket { listen: "127.0.0.1:-1", no_tls: true }
					accounts {
						SYS {}
						AUTH { users [ {user: "auth", password: "pwd"} ] }
				`)
				for i := 0; i < accounts; i++ {
					fmt.Fprintf(&conf, "\t\t\t\t\tA%d {}\n", i)
				}
				conf.WriteString(`
					}
					authorization {
						timeout: 10s
						auth_callout {
							issuer: "ABJHLOVMPA4CI6R5KLNGOB4GSLNIY7IOUPAJC4YFNDLQVIOBYQGUWVLA"
							account: AUTH
							auth_users: [ auth ]
						}
					}
				`)
				s, _ := RunServerWithConfig(createConfFile(b, []byte(conf.String())))
				defer s.Shutdown()

				handler := func(m *nats.Msg) {
					user, si, _, opts, _ := decodeAuthRequest(b, m.Data)
					ujwt := createAuthUser(b, user, _EMPTY_, "A"+strings.TrimPrefix(opts.Username, "u"), _EMPTY_, nil, 0, nil)
					m.Respond(serviceResponse(b, user, si.ID, ujwt, _EMPTY_, 0))
				}
				svc := natsConnect(b, s.ClientURL(), nats.UserInfo("auth", "pwd"))
				defer svc.Close()
				for range workers {
					_, err := svc.QueueSubscribe(AuthCalloutSubject, "auth", handler)
					require_NoError(b, err)
				}
				require_NoError(b, svc.Flush())

				wsURL := fmt.Sprintf("ws://127.0.0.1:%d", s.getOpts().Websocket.Port)
				// Close with a reset instead of a graceful close, so that thousands of
				// short connections do not use up the ephemeral ports in TIME_WAIT.
				dialer := &lingerDialer{}

				var (
					lats   = make([]time.Duration, 0, burst*b.N)
					failed atomic.Int64
				)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					var (
						start = make(chan struct{})
						wg    sync.WaitGroup
						mu    sync.Mutex
						local = make([]time.Duration, 0, burst)
					)
					wg.Add(burst)
					for j := 0; j < burst; j++ {
						go func(user string) {
							defer wg.Done()
							<-start
							t0 := time.Now()
							nc, err := nats.Connect(wsURL,
								nats.UserInfo(user, "p"),
								nats.SetCustomDialer(dialer),
								nats.NoReconnect(),
								nats.Timeout(20*time.Second))
							d := time.Since(t0)
							if err != nil {
								failed.Add(1)
								return
							}
							mu.Lock()
							local = append(local, d)
							mu.Unlock()
							nc.Close()
						}(fmt.Sprintf("u%d", j%accounts))
					}
					b.StartTimer()
					close(start)
					wg.Wait()
					b.StopTimer()
					lats = append(lats, local...)
					// Let the server finish removing the closed clients, so that bursts
					// do not overlap.
					checkFor(b, 20*time.Second, 5*time.Millisecond, func() error {
						if n := s.NumClients(); n != 1 {
							return fmt.Errorf("%d clients still connected", n-1)
						}
						return nil
					})
					b.StartTimer()
				}
				b.StopTimer()
				if f := failed.Load(); f > 0 {
					b.Fatalf("%d of %d connections failed", f, burst*b.N)
				}
				slices.Sort(lats)
				b.ReportMetric(float64(lats[len(lats)/2].Nanoseconds()), "p50-ns/connect")
				b.ReportMetric(float64(lats[len(lats)*99/100].Nanoseconds()), "p99-ns/connect")
			})
		}
	}
}

// lingerDialer dials TCP and makes Close send a reset (SO_LINGER 0).
type lingerDialer struct{}

func (lingerDialer) Dial(network, address string) (net.Conn, error) {
	c, err := net.DialTimeout(network, address, 10*time.Second)
	if err != nil {
		return nil, err
	}
	if tc, ok := c.(*net.TCPConn); ok {
		tc.SetLinger(0)
	}
	return c, nil
}

func TestAuthCalloutPQDualXKeyAndCutover(t *testing.T) {
	opPQ, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	opPQPub, _ := opPQ.PublicKey()
	sysKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	sysPub, _ := sysKP.PublicKey()
	sysID, _ := sysKP.ID()
	oc := jwt.NewOperatorClaims(opPQPub)
	oc.Name = "OP-CALLOUT"
	oc.SystemAccount = sysID
	_, err = oc.Encode(opPQ)
	require_NoError(t, err)
	sysAC := jwt.NewAccountClaims(sysPub)
	sysAC.Name = "SYS"
	sysJWT, err := sysAC.Encode(opPQ)
	require_NoError(t, err)

	// Migrated callout account: immutable sub = A_old, PQ principal = P1, A_old temporarily in SigningKeys, plus PQ SK & scoped SK.
	accOld, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	accOldPub, _ := accOld.PublicKey()
	accP1, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	accP1Pub, _ := accP1.PublicKey()
	accSK, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	accSKPub, _ := accSK.PublicKey()
	accScopedSK, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	accScopedSKPub, _ := accScopedSK.PublicKey()

	// Auth service users: one classical Ed25519 + one PQ ML-DSA-44.
	svcEd, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	svcEdPub, _ := svcEd.PublicKey()
	svcPQ, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgMLDSA44)
	svcPQPub, _ := svcPQ.PublicKey()
	svcPQID, _ := svcPQ.ID()
	svcPQSeed, _ := svcPQ.Seed()

	// Sentinel user for unauthenticated clients to trigger callout.
	sentKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	sentPub, _ := sentKP.PublicKey()
	sentUC := jwt.NewUserClaims(sentPub)
	sentUC.BearerToken = true
	sentUC.IssuerAccount = accOldPub
	sentJWT, err := sentUC.Encode(accSK)
	require_NoError(t, err)

	xwingKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteCurve, nkeys.AlgXWingMLDSA44)
	require_NoError(t, err)
	xwingPub, _ := xwingKP.PublicKey()

	buildAccJWT := func(authUsers []string, xkey string, strict bool) string {
		ac := jwt.NewAccountClaims(accOldPub)
		ac.Name = "CALLOUT"
		ac.PublicKey = accP1Pub
		ac.StrictSigningKeyUsage = strict
		ac.SigningKeys.Add(accSKPub)
		if !strict {
			ac.SigningKeys.Add(accOldPub)
		}
		us := jwt.NewUserScope()
		us.Key = accScopedSKPub
		us.Role = "scoped"
		ac.SigningKeys.AddScopedSigner(us)
		ac.Authorization.AuthUsers.Add(authUsers...)
		ac.Authorization.AllowedAccounts.Add(accOldPub)
		ac.Authorization.XKey = xkey
		tok, err := ac.Encode(opPQ)
		require_NoError(t, err)
		return tok
	}

	mr := &MemAccResolver{}
	require_NoError(t, mr.Store(sysID, sysJWT))
	// Phase A (rolling upgrade): mixed classical + PQ auth_users, no X-Wing XKey -> outbound stays Ed25519!
	require_NoError(t, mr.Store(accOldPub, buildAccJWT([]string{svcEdPub, svcPQID}, "", false)))

	opts := DefaultOptions()
	opts.Port = -1
	opts.TrustedOperators = []*jwt.OperatorClaims{oc}
	opts.AccountResolver = mr
	opts.DefaultSentinel = sentJWT
	s := RunServer(opts)
	defer s.Shutdown()

	// Connect PQ auth service user.
	svcUC := jwt.NewUserClaims(svcPQPub)
	svcUC.IssuerAccount = accOldPub
	svcJWT, err := svcUC.Encode(accSK)
	require_NoError(t, err)
	svcCreds, err := jwt.FormatUserConfigWithKey(svcJWT, svcPQSeed, accSKPub)
	require_NoError(t, err)
	svcCredsFile := filepath.Join(t.TempDir(), "svc.creds")
	require_NoError(t, os.WriteFile(svcCredsFile, svcCreds, 0600))

	ncSvc, err := nats.Connect(s.ClientURL(), pqUserCredentials(t, svcCredsFile))
	require_NoError(t, err)
	defer ncSvc.Close()

	var (
		mu             sync.Mutex
		lastReqAlg     string
		lastReqSubj    string
		respSigner     nkeys.KeyPair = accP1
		respIssAccount string        = accOldPub
		useXWing       bool
	)

	_, err = ncSvc.Subscribe("$SYS.REQ.USER.AUTH", func(m *nats.Msg) {
		mu.Lock()
		signer := respSigner
		issAcc := respIssAccount
		decrypt := useXWing
		mu.Unlock()

		payload := m.Data
		srvXKey := m.Header.Get("Nats-Server-Xkey")
		if decrypt && srvXKey != "" {
			var derr error
			payload, derr = xwingKP.Open(payload, srvXKey)
			if derr != nil {
				t.Errorf("xwing open failed: %v", derr)
				return
			}
		}
		ut, perr := jwt.ParseUnverified(string(payload))
		if perr != nil {
			t.Errorf("parse req failed: %v", perr)
			return
		}
		rc, derr := jwt.DecodeAuthorizationRequestClaims(string(payload))
		if derr != nil {
			t.Errorf("decode req failed: %v", derr)
			return
		}
		mu.Lock()
		lastReqAlg = ut.Algorithm()
		lastReqSubj = rc.Subject
		mu.Unlock()

		uc := jwt.NewUserClaims(rc.UserNkey)
		uc.IssuerAccount = accOldPub
		uJWT, err := uc.Encode(accSK)
		if err != nil {
			t.Errorf("encode user failed: %v", err)
			return
		}
		resp := jwt.NewAuthorizationResponseClaims(rc.UserNkey)
		resp.Audience = rc.Server.ID
		resp.IssuerAccount = issAcc
		resp.Jwt = uJWT
		respTok, err := resp.Encode(signer)
		if err != nil {
			t.Errorf("encode resp failed: %v", err)
			return
		}
		out := []byte(respTok)
		if decrypt && srvXKey != "" {
			out, err = xwingKP.Seal(out, srvXKey)
			if err != nil {
				t.Errorf("xwing seal failed: %v", err)
				return
			}
		}
		_ = m.Respond(out)
	})
	require_NoError(t, err)
	require_NoError(t, ncSvc.Flush())

	// Phase A: outbound request is Ed25519 (subject = A_old), inbound accepts ML-DSA response signed by P1!
	nc1, err := nats.Connect(s.ClientURL(), nats.NoReconnect())
	require_NoError(t, err)
	nc1.Close()
	mu.Lock()
	require_Equal(t, lastReqAlg, jwt.AlgorithmNkey)
	require_Equal(t, lastReqSubj, accOldPub)
	mu.Unlock()

	// Phase A2: inbound also accepts classical Ed25519 response signed by A_old (while in SigningKeys).
	mu.Lock()
	respSigner = accOld
	respIssAccount = ""
	mu.Unlock()
	nc2, err := nats.Connect(s.ClientURL(), nats.NoReconnect())
	require_NoError(t, err)
	nc2.Close()

	// Outer response signed by P1 without IssuerAccount = A_old must be rejected, saying what to set.
	mu.Lock()
	respSigner = accP1
	respIssAccount = ""
	mu.Unlock()
	l := &captureWarnLogger{warn: make(chan string, 10)}
	s.SetLogger(l, false, false)
	ncBad, err := nats.Connect(s.ClientURL(), nats.NoReconnect())
	if ncBad != nil {
		ncBad.Close()
	}
	require_Error(t, err)
	accP1ID, err := accP1.ID()
	require_NoError(t, err)
	select {
	case w := <-l.warn:
		require_Contains(t, w, fmt.Sprintf("signed by %q must set issuer_account to the callout account %q", accP1ID, accOldPub))
	case <-time.After(time.Second):
		t.Fatal("Expected a warning for the missing issuer account")
	}

	// Outer response signed by a scoped UserScope signing key must be rejected.
	mu.Lock()
	respSigner = accScopedSK
	respIssAccount = accOldPub
	mu.Unlock()
	ncScopedBad, err := nats.Connect(s.ClientURL(), nats.NoReconnect())
	if ncScopedBad != nil {
		ncScopedBad.Close()
	}
	require_Error(t, err)

	// Phase B: remove classical Ed25519 auth_user (all AuthUsers now PQ) -> outbound automatically cuts over to ML-DSA!
	acc, err := s.LookupAccount(accOldPub)
	require_NoError(t, err)
	allPQJWT := buildAccJWT([]string{svcPQID}, "", false)
	require_NoError(t, mr.Store(accOldPub, allPQJWT))
	require_NoError(t, s.updateAccountWithClaimJWT(acc, allPQJWT))

	mu.Lock()
	respSigner = accSK
	respIssAccount = accOldPub
	mu.Unlock()
	nc3, err := nats.Connect(s.ClientURL(), nats.NoReconnect())
	require_NoError(t, err)
	nc3.Close()
	mu.Lock()
	require_Equal(t, lastReqAlg, jwt.AlgorithmMLDSA44)
	require_Equal(t, lastReqSubj, accOldPub)
	mu.Unlock()

	// Phase C: mixed AuthUsers + X-Wing XKey -> outbound cuts over to ML-DSA + X-Wing encryption!
	// (X-Wing uses X25519+ChaCha20 internally, so server xkeys are disabled under strict FIPS 140-3.)
	if !fips140.Enabled() {
		xwingJWT := buildAccJWT([]string{svcEdPub, svcPQID}, xwingPub, false)
		require_NoError(t, mr.Store(accOldPub, xwingJWT))
		require_NoError(t, s.updateAccountWithClaimJWT(acc, xwingJWT))

		mu.Lock()
		useXWing = true
		respSigner = accSK
		respIssAccount = accOldPub
		mu.Unlock()
		nc4, err := nats.Connect(s.ClientURL(), nats.NoReconnect())
		require_NoError(t, err)
		nc4.Close()
		mu.Lock()
		require_Equal(t, lastReqAlg, jwt.AlgorithmMLDSA44)
		require_Equal(t, lastReqSubj, accOldPub)
		mu.Unlock()
	}

	// Phase D: Account.StrictSigningKeyUsage = true rejects outer response signed by P1, allows SK!
	strictXKey := xwingPub
	if fips140.Enabled() {
		strictXKey = ""
	}
	strictJWT := buildAccJWT([]string{svcPQID}, strictXKey, true)
	require_NoError(t, mr.Store(accOldPub, strictJWT))
	require_NoError(t, s.updateAccountWithClaimJWT(acc, strictJWT))

	mu.Lock()
	respSigner = accP1
	respIssAccount = accOldPub
	mu.Unlock()
	ncStrictBad, err := nats.Connect(s.ClientURL(), nats.NoReconnect())
	if ncStrictBad != nil {
		ncStrictBad.Close()
	}
	require_Error(t, err)
	mu.Lock()
	respSigner = accSK
	respIssAccount = accOldPub
	mu.Unlock()
	nc5, err := nats.Connect(s.ClientURL(), nats.NoReconnect())
	require_NoError(t, err)
	nc5.Close()
}

func TestAuthCalloutNegativeSignerChecks(t *testing.T) {
	// Operator-mode negative checks for both classical Ed25519 and PQ ML-DSA-44,
	// covering plaintext and encrypted responses:
	// 1. Scoped signing key rejected
	// 2. Account identity key rejected under operator or account StrictSigningKeyUsage
	// 3. Unknown signing key rejected (including when encrypted)
	for _, alg := range []struct {
		name          string
		alg           nkeys.Alg
		xkeyAlg       nkeys.Alg
		encrypted     bool
		accountStrict bool
	}{
		{"ed25519_plain", nkeys.AlgEd25519, nkeys.AlgX25519, false, false},
		{"ed25519_encrypted", nkeys.AlgEd25519, nkeys.AlgX25519, true, false},
		{"mldsa44_plain", nkeys.AlgMLDSA44, nkeys.AlgXWingMLDSA44, false, false},
		{"mldsa44_encrypted", nkeys.AlgMLDSA44, nkeys.AlgXWingMLDSA44, true, false},
		{"ed25519_plain_account_strict", nkeys.AlgEd25519, nkeys.AlgX25519, false, true},
		{"mldsa44_encrypted_account_strict", nkeys.AlgMLDSA44, nkeys.AlgXWingMLDSA44, true, true},
	} {
		t.Run(alg.name, func(t *testing.T) {
			if alg.encrypted && fips140.Enabled() {
				t.Skip("server xkeys are disabled under strict FIPS 140-3")
			}
			opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, alg.alg)
			require_NoError(t, err)
			opPub, _ := opKP.PublicKey()
			opSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, alg.alg)
			require_NoError(t, err)
			opSKPub, _ := opSK.PublicKey()

			sysKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, alg.alg)
			require_NoError(t, err)
			sysPub, _ := sysKP.PublicKey()
			sysID, _ := sysKP.ID()

			oc := jwt.NewOperatorClaims(opPub)
			oc.Name = "OP-STRICT"
			oc.SystemAccount = sysID
			oc.StrictSigningKeyUsage = !alg.accountStrict
			oc.SigningKeys.Add(opSKPub)
			_, err = oc.Encode(opKP)
			require_NoError(t, err)

			sysAC := jwt.NewAccountClaims(sysPub)
			sysAC.Name = "SYS"
			sysJWT, err := sysAC.Encode(opSK)
			require_NoError(t, err)

			accKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, alg.alg)
			require_NoError(t, err)
			accPub, _ := accKP.PublicKey()
			accID, _ := accKP.ID()

			unscopedSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, alg.alg)
			require_NoError(t, err)
			unscopedSKPub, _ := unscopedSK.PublicKey()

			scopedSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, alg.alg)
			require_NoError(t, err)
			scopedSKPub, _ := scopedSK.PublicKey()

			unknownKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, alg.alg)
			require_NoError(t, err)

			svcUser, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, alg.alg)
			require_NoError(t, err)
			svcUserPub, _ := svcUser.PublicKey()
			svcUserID, _ := svcUser.ID()
			svcUserSeed, _ := svcUser.Seed()

			var xkp nkeys.KeyPair
			var xpub string
			if alg.encrypted {
				xkp, err = nkeys.CreatePairWithAlg(nkeys.PrefixByteCurve, alg.xkeyAlg)
				require_NoError(t, err)
				xpub, _ = xkp.PublicKey()
			}

			ac := jwt.NewAccountClaims(accPub)
			ac.Name = "AUTH"
			ac.SigningKeys.Add(unscopedSKPub)
			us := jwt.NewUserScope()
			us.Key = scopedSKPub
			us.Role = "scoped"
			ac.SigningKeys.AddScopedSigner(us)
			ac.Authorization.AuthUsers.Add(svcUserID)
			ac.Authorization.AllowedAccounts.Add(accID)
			ac.Authorization.XKey = xpub
			ac.StrictSigningKeyUsage = alg.accountStrict
			acJWT, err := ac.Encode(opSK)
			require_NoError(t, err)

			// Auth service user must be signed by unscopedSK (since operator has StrictSigningKeyUsage).
			svcUC := jwt.NewUserClaims(svcUserPub)
			svcUC.IssuerAccount = accID
			svcJWT, err := svcUC.Encode(unscopedSK)
			require_NoError(t, err)
			var svcCreds []byte
			if alg.alg.IsPostQuantum() {
				svcCreds, err = jwt.FormatUserConfigWithKey(svcJWT, svcUserSeed, unscopedSKPub)
			} else {
				svcCreds, err = jwt.FormatUserConfig(svcJWT, svcUserSeed)
			}
			require_NoError(t, err)
			svcFile := filepath.Join(t.TempDir(), "svc.creds")
			require_NoError(t, os.WriteFile(svcFile, svcCreds, 0600))

			// Sentinel bearer user.
			sentKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, alg.alg)
			require_NoError(t, err)
			sentPub, _ := sentKP.PublicKey()
			sentUC := jwt.NewUserClaims(sentPub)
			sentUC.BearerToken = true
			sentUC.IssuerAccount = accID
			sentJWT, err := sentUC.Encode(unscopedSK)
			require_NoError(t, err)

			mr := &MemAccResolver{}
			require_NoError(t, mr.Store(sysID, sysJWT))
			require_NoError(t, mr.Store(accID, acJWT))
			opts := DefaultOptions()
			opts.Port = -1
			opts.TrustedOperators = []*jwt.OperatorClaims{oc}
			opts.AccountResolver = mr
			opts.DefaultSentinel = sentJWT
			s := RunServer(opts)
			defer s.Shutdown()

			var svcOpt nats.Option
			if alg.alg.IsPostQuantum() {
				svcOpt = pqUserCredentials(t, svcFile)
			} else {
				svcOpt = nats.UserCredentials(svcFile)
			}
			svcNC, err := nats.Connect(s.ClientURL(), svcOpt)
			require_NoError(t, err)
			defer svcNC.Close()

			var mu sync.Mutex
			var respSigner nkeys.KeyPair = unscopedSK
			var respIssAcc = accID

			_, err = svcNC.Subscribe(AuthCalloutSubject, func(m *nats.Msg) {
				payload := m.Data
				srvXKey := m.Header.Get(AuthRequestXKeyHeader)
				if xkp != nil && srvXKey != "" {
					var decErr error
					payload, decErr = xkp.Open(payload, srvXKey)
					if decErr != nil {
						return
					}
				}
				ut, uerr := jwt.ParseUnverified(string(payload))
				if uerr != nil {
					return
				}
				req, ok := ut.UnverifiedClaims().(*jwt.AuthorizationRequestClaims)
				if !ok {
					return
				}
				uc := jwt.NewUserClaims(req.UserNkey)
				uc.IssuerAccount = accID
				uJWT, uerr := uc.Encode(unscopedSK)
				if uerr != nil {
					return
				}
				mu.Lock()
				signer := respSigner
				issAcc := respIssAcc
				mu.Unlock()
				rc := jwt.NewAuthorizationResponseClaims(req.UserNkey)
				rc.Audience = req.Server.ID
				rc.IssuerAccount = issAcc
				rc.Jwt = uJWT
				rJWT, rerr := rc.Encode(signer)
				if rerr != nil {
					return
				}
				out := []byte(rJWT)
				if xkp != nil && srvXKey != "" {
					out, rerr = xkp.Seal(out, srvXKey)
					if rerr != nil {
						return
					}
				}
				_ = m.Respond(out)
			})
			require_NoError(t, err)
			require_NoError(t, svcNC.Flush())

			// Sanity: valid unscoped signing key succeeds.
			ncOK, err := nats.Connect(s.ClientURL(), nats.NoReconnect())
			require_NoError(t, err)
			ncOK.Close()

			logger := &captureWarnLogger{warn: make(chan string, 100)}
			s.SetLogger(logger, false, false)
			requireRejected := func(signer nkeys.KeyPair, issAcc string) {
				t.Helper()
				mu.Lock()
				respSigner = signer
				respIssAcc = issAcc
				mu.Unlock()
				ncBad, err := nats.Connect(s.ClientURL(), nats.NoReconnect())
				if ncBad != nil {
					ncBad.Close()
				}
				require_Error(t, err)
				for {
					select {
					case w := <-logger.warn:
						if w == "Auth callout signing key is unknown" {
							return
						}
					case <-time.After(time.Second):
						t.Fatal("Expected the auth callout signing key to be rejected as unknown")
					}
				}
			}

			// Case 1: scoped signing key rejected.
			requireRejected(scopedSK, accID)

			// Case 2: account identity key rejected under operator or account StrictSigningKeyUsage.
			requireRejected(accKP, "")

			// Case 3: unknown key rejected (even when encrypted).
			requireRejected(unknownKP, accID)
		})
	}

	// Config-mode encrypted response signed by a key other than configured issuer is rejected.
	t.Run("config_mode_encrypted_wrong_issuer", func(t *testing.T) {
		if fips140.Enabled() {
			t.Skip("server xkeys are disabled under strict FIPS 140-3")
		}
		issuerKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
		require_NoError(t, err)
		issuerPub, _ := issuerKP.PublicKey()
		otherKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
		require_NoError(t, err)
		xkp, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteCurve, nkeys.AlgX25519)
		require_NoError(t, err)
		xpub, _ := xkp.PublicKey()

		conf := createConfFile(t, fmt.Appendf(nil, `
			port: -1
			accounts {
				AUTH: {
					users: [
						{user: auth, password: secret}
					]
				}
				APP: {}
			}
			authorization {
				auth_callout {
					issuer: %s
					auth_users: [auth]
					account: AUTH
					xkey: %s
				}
			}
		`, issuerPub, xpub))
		defer removeFile(t, conf)
		s, _ := RunServerWithConfig(conf)
		defer s.Shutdown()

		svcNC, err := nats.Connect(s.ClientURL(), nats.UserInfo("auth", "secret"))
		require_NoError(t, err)
		defer svcNC.Close()

		var mu sync.Mutex
		var signer nkeys.KeyPair = issuerKP
		_, err = svcNC.Subscribe(AuthCalloutSubject, func(m *nats.Msg) {
			srvXKey := m.Header.Get(AuthRequestXKeyHeader)
			dec, derr := xkp.Open(m.Data, srvXKey)
			if derr != nil {
				return
			}
			ut, uerr := jwt.ParseUnverified(string(dec))
			if uerr != nil {
				return
			}
			req, ok := ut.UnverifiedClaims().(*jwt.AuthorizationRequestClaims)
			if !ok {
				return
			}
			uc := jwt.NewUserClaims(req.UserNkey)
			uc.Audience = "APP"
			uJWT, uerr := uc.Encode(issuerKP)
			if uerr != nil {
				return
			}
			mu.Lock()
			sKP := signer
			mu.Unlock()
			rc := jwt.NewAuthorizationResponseClaims(req.UserNkey)
			rc.Audience = req.Server.ID
			rc.Jwt = uJWT
			rJWT, rerr := rc.Encode(sKP)
			if rerr != nil {
				return
			}
			sealed, serr := xkp.Seal([]byte(rJWT), srvXKey)
			if serr != nil {
				return
			}
			_ = m.Respond(sealed)
		})
		require_NoError(t, err)
		require_NoError(t, svcNC.Flush())

		// Valid issuer succeeds.
		ncOK, err := nats.Connect(s.ClientURL(), nats.UserInfo("bob", "pw"), nats.NoReconnect())
		require_NoError(t, err)
		ncOK.Close()

		// Different account key (other than configured issuer) rejected even when encrypted.
		mu.Lock()
		signer = otherKP
		mu.Unlock()
		ncBad, err := nats.Connect(s.ClientURL(), nats.UserInfo("bob", "pw"), nats.NoReconnect())
		if ncBad != nil {
			ncBad.Close()
		}
		require_Error(t, err)
	})
}

func TestAuthCalloutAltServerIDSystemRequests(t *testing.T) {
	// PQ operator -> server primary ID is ML-DSA-44 (NPQ...).
	// Classical Ed25519 callout account -> server signs callout request with legacy Ed25519 key (N... != s.ID()).
	// Verify $SYS.REQ.SERVER.<req.Server.ID>.IDZ, VARZ, and KICK all work via the alternate server ID.
	opPQ, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	opPQPub, _ := opPQ.PublicKey()

	sysKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	sysPub, _ := sysKP.PublicKey()
	sysID, _ := sysKP.ID()

	oc := jwt.NewOperatorClaims(opPQPub)
	oc.Name = "OP-ALTID"
	oc.SystemAccount = sysID
	_, err = oc.Encode(opPQ)
	require_NoError(t, err)

	sysAC := jwt.NewAccountClaims(sysPub)
	sysAC.Name = "SYS"
	sysJWT, err := sysAC.Encode(opPQ)
	require_NoError(t, err)

	sysUser, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	sysUserPub, _ := sysUser.PublicKey()
	sysUserSeed, _ := sysUser.Seed()
	sysUserJWT, err := jwt.NewUserClaims(sysUserPub).Encode(sysKP)
	require_NoError(t, err)
	sysCreds, err := jwt.FormatUserConfigWithKey(sysUserJWT, sysUserSeed, sysPub)
	require_NoError(t, err)
	sysFile := filepath.Join(t.TempDir(), "sys.creds")
	require_NoError(t, os.WriteFile(sysFile, sysCreds, 0600))

	// Classical Ed25519 callout account.
	accEd, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	accEdPub, _ := accEd.PublicKey()
	svcEd, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	require_NoError(t, err)
	svcEdPub, _ := svcEd.PublicKey()
	svcEdSeed, _ := svcEd.Seed()
	svcEdJWT, err := jwt.NewUserClaims(svcEdPub).Encode(accEd)
	require_NoError(t, err)
	svcEdCreds, err := jwt.FormatUserConfig(svcEdJWT, svcEdSeed)
	require_NoError(t, err)
	svcEdFile := filepath.Join(t.TempDir(), "svc.creds")
	require_NoError(t, os.WriteFile(svcEdFile, svcEdCreds, 0600))

	ac := jwt.NewAccountClaims(accEdPub)
	ac.Name = "AUTH-ED"
	ac.Authorization.AuthUsers.Add(svcEdPub)
	ac.Authorization.AllowedAccounts.Add(accEdPub)
	acJWT, err := ac.Encode(opPQ)
	require_NoError(t, err)

	sentEd, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	require_NoError(t, err)
	sentEdPub, _ := sentEd.PublicKey()
	sentUC := jwt.NewUserClaims(sentEdPub)
	sentUC.BearerToken = true
	sentJWT, err := sentUC.Encode(accEd)
	require_NoError(t, err)

	mr := &MemAccResolver{}
	require_NoError(t, mr.Store(sysID, sysJWT))
	require_NoError(t, mr.Store(accEdPub, acJWT))

	opts := DefaultOptions()
	opts.Port = -1
	opts.TrustedOperators = []*jwt.OperatorClaims{oc}
	opts.AccountResolver = mr
	opts.DefaultSentinel = sentJWT
	s := RunServer(opts)
	defer s.Shutdown()

	svcNC, err := nats.Connect(s.ClientURL(), nats.UserCredentials(svcEdFile))
	require_NoError(t, err)
	defer svcNC.Close()

	var mu sync.Mutex
	var altServerID string
	var clientCID uint64

	_, err = svcNC.Subscribe(AuthCalloutSubject, func(m *nats.Msg) {
		ut, uerr := jwt.ParseUnverified(string(m.Data))
		if uerr != nil {
			return
		}
		req, ok := ut.UnverifiedClaims().(*jwt.AuthorizationRequestClaims)
		if !ok {
			return
		}
		mu.Lock()
		altServerID = req.Server.ID
		clientCID = req.ClientInformation.ID
		mu.Unlock()
		uc := jwt.NewUserClaims(req.UserNkey)
		uJWT, _ := uc.Encode(accEd)
		rc := jwt.NewAuthorizationResponseClaims(req.UserNkey)
		rc.Audience = req.Server.ID
		rc.Jwt = uJWT
		rJWT, _ := rc.Encode(accEd)
		_ = m.Respond([]byte(rJWT))
	})
	require_NoError(t, err)
	require_NoError(t, svcNC.Flush())

	closedCh := make(chan struct{}, 1)
	clientNC, err := nats.Connect(s.ClientURL(), nats.NoReconnect(), nats.ClosedHandler(func(_ *nats.Conn) {
		select {
		case closedCh <- struct{}{}:
		default:
		}
	}))
	require_NoError(t, err)
	defer clientNC.Close()

	mu.Lock()
	gotAltID := altServerID
	gotCID := clientCID
	mu.Unlock()
	require_NotEqual(t, gotAltID, "")
	require_NotEqual(t, gotAltID, s.ID())
	require_True(t, gotCID > 0)

	sysNC, err := nats.Connect(s.ClientURL(), pqUserCredentials(t, sysFile))
	require_NoError(t, err)
	defer sysNC.Close()

	// $SYS.REQ.SERVER.<altID>.IDZ returns this server's canonical ID.
	resp, err := sysNC.Request(fmt.Sprintf("$SYS.REQ.SERVER.%s.IDZ", gotAltID), nil, 2*time.Second)
	require_NoError(t, err)
	var idResp ServerID
	require_NoError(t, json.Unmarshal(resp.Data, &idResp))
	require_Equal(t, idResp.ID, s.ID())

	// $SYS.REQ.SERVER.<altID>.VARZ succeeds.
	resp, err = sysNC.Request(fmt.Sprintf("$SYS.REQ.SERVER.%s.VARZ", gotAltID), nil, 2*time.Second)
	require_NoError(t, err)
	require_Contains(t, string(resp.Data), s.ID())

	// $SYS.REQ.SERVER.<altID>.KICK disconnects the callout-authenticated client by CID.
	kickPayload, err := json.Marshal(&KickClientReq{CID: gotCID})
	require_NoError(t, err)
	_, err = sysNC.Request(fmt.Sprintf("$SYS.REQ.SERVER.%s.KICK", gotAltID), kickPayload, 2*time.Second)
	require_NoError(t, err)

	select {
	case <-closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("Expected client to be disconnected via alternate server ID KICK")
	}
}

func TestAuthCalloutAltServerIDSystemRequestsPQIssuerConfigMode(t *testing.T) {
	// Classical server, ML-DSA-44 config-mode issuer: the request is signed with the server's PQ alt key.
	issuerKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	issuerPub, _ := issuerKP.PublicKey()

	conf := createConfFile(t, fmt.Appendf(nil, `
		port: -1
		system_account: SYS
		accounts {
			AUTH: { users: [{user: auth, password: pwd}] }
			SYS: { users: [{user: sys, password: pwd}] }
		}
		authorization {
			auth_callout {
				issuer: %s
				auth_users: [auth, sys]
				account: AUTH
			}
		}
	`, issuerPub))
	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()
	require_False(t, nkeys.Algorithm(s.ID()).IsPostQuantum())

	authNC, err := nats.Connect(s.ClientURL(), nats.UserInfo("auth", "pwd"))
	require_NoError(t, err)
	defer authNC.Close()

	var mu sync.Mutex
	var altServerID string
	var clientCID uint64
	_, err = authNC.Subscribe(AuthCalloutSubject, func(m *nats.Msg) {
		req, err := jwt.DecodeAuthorizationRequestClaims(string(m.Data))
		if err != nil {
			return
		}
		mu.Lock()
		altServerID = req.Server.ID
		clientCID = req.ClientInformation.ID
		mu.Unlock()
		uc := jwt.NewUserClaims(req.UserNkey)
		uc.Audience = "AUTH"
		uJWT, err := uc.Encode(issuerKP)
		if err != nil {
			return
		}
		rc := jwt.NewAuthorizationResponseClaims(req.UserNkey)
		rc.Audience = req.Server.ID
		rc.Jwt = uJWT
		rJWT, err := rc.Encode(issuerKP)
		if err != nil {
			return
		}
		_ = m.Respond([]byte(rJWT))
	})
	require_NoError(t, err)
	require_NoError(t, authNC.Flush())

	closedCh := make(chan struct{}, 1)
	clientNC, err := nats.Connect(s.ClientURL(), nats.UserInfo("user", "pwd"), nats.NoReconnect(), nats.ClosedHandler(func(_ *nats.Conn) {
		select {
		case closedCh <- struct{}{}:
		default:
		}
	}))
	require_NoError(t, err)
	defer clientNC.Close()

	mu.Lock()
	gotAltID, gotCID := altServerID, clientCID
	mu.Unlock()
	require_NotEqual(t, gotAltID, s.ID())
	require_Equal(t, nkeys.Algorithm(gotAltID), nkeys.AlgMLDSA44)
	require_True(t, gotCID > 0)

	sysNC, err := nats.Connect(s.ClientURL(), nats.UserInfo("sys", "pwd"))
	require_NoError(t, err)
	defer sysNC.Close()

	// $SYS.REQ.SERVER.<altID>.IDZ returns this server's canonical ID.
	resp, err := sysNC.Request(fmt.Sprintf("$SYS.REQ.SERVER.%s.IDZ", gotAltID), nil, 2*time.Second)
	require_NoError(t, err)
	var idResp ServerID
	require_NoError(t, json.Unmarshal(resp.Data, &idResp))
	require_Equal(t, idResp.ID, s.ID())

	// $SYS.REQ.SERVER.<altID>.VARZ succeeds.
	resp, err = sysNC.Request(fmt.Sprintf("$SYS.REQ.SERVER.%s.VARZ", gotAltID), nil, 2*time.Second)
	require_NoError(t, err)
	require_Contains(t, string(resp.Data), s.ID())

	// $SYS.REQ.SERVER.<altID>.KICK disconnects the callout-authenticated client by CID.
	kickPayload, err := json.Marshal(&KickClientReq{CID: gotCID})
	require_NoError(t, err)
	_, err = sysNC.Request(fmt.Sprintf("$SYS.REQ.SERVER.%s.KICK", gotAltID), kickPayload, 2*time.Second)
	require_NoError(t, err)
	select {
	case <-closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("Expected client to be disconnected via alternate server ID KICK")
	}
}

func TestAuthCalloutAltServerIDDroppedWhenPQKeyReplaced(t *testing.T) {
	tmpl := `
		port: -1
		allowed_algorithms: ["ed25519", %q]
		system_account: SYS
		accounts {
			SYS: { users: [{user: sys, password: pwd}] }
		}
	`
	conf := createConfFile(t, fmt.Appendf(nil, tmpl, "ML-DSA-44"))
	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()
	require_False(t, nkeys.Algorithm(s.ID()).IsPostQuantum())

	sysNC, err := nats.Connect(s.ClientURL(), nats.UserInfo("sys", "pwd"))
	require_NoError(t, err)
	defer sysNC.Close()
	idz := func(id string) error {
		_, err := sysNC.Request(fmt.Sprintf("$SYS.REQ.SERVER.%s.IDZ", id), nil, time.Second)
		return err
	}

	_, oldID, err := s.authCalloutSigner(false)
	require_NoError(t, err)
	require_Equal(t, nkeys.Algorithm(oldID), nkeys.AlgMLDSA44)
	require_NoError(t, idz(oldID))

	require_NoError(t, os.WriteFile(conf, fmt.Appendf(nil, tmpl, "ML-DSA-65"), 0600))
	require_NoError(t, s.Reload())
	_, newID, err := s.authCalloutSigner(false)
	require_NoError(t, err)
	require_Equal(t, nkeys.Algorithm(newID), nkeys.AlgMLDSA65)
	require_NoError(t, idz(newID))
	require_Error(t, idz(oldID), nats.ErrNoResponders)

	// A caller that read the replaced key before the reload doesn't subscribe its ID again.
	s.ensureAltServerIDSubscribed(oldID)
	require_Error(t, idz(oldID), nats.ErrNoResponders)
}

func TestAuthCalloutPQServerKeyReplacedKeepsServerID(t *testing.T) {
	tmpl := `
		port: -1
		allowed_algorithms: [%q]
		system_account: SYS
		accounts {
			SYS: { users: [{user: sys, password: pwd}] }
		}
	`
	conf := createConfFile(t, fmt.Appendf(nil, tmpl, "ML-DSA-44"))
	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()
	require_Equal(t, nkeys.Algorithm(s.ID()), nkeys.AlgMLDSA44)

	sysNC, err := nats.Connect(s.ClientURL(), nats.UserInfo("sys", "pwd"))
	require_NoError(t, err)
	defer sysNC.Close()

	// The server's own ML-DSA-44 key is replaced as the callout signer, but its ID keeps addressing the server.
	require_NoError(t, os.WriteFile(conf, fmt.Appendf(nil, tmpl, "ML-DSA-65"), 0600))
	require_NoError(t, s.Reload())
	_, newID, err := s.authCalloutSigner(false)
	require_NoError(t, err)
	require_Equal(t, nkeys.Algorithm(newID), nkeys.AlgMLDSA65)
	for _, id := range []string{s.ID(), newID} {
		_, err = sysNC.Request(fmt.Sprintf("$SYS.REQ.SERVER.%s.IDZ", id), nil, time.Second)
		require_NoError(t, err)
	}
}

func TestAuthCalloutConfigModeIssuerDisallowedByAllowedAlgorithms(t *testing.T) {
	issuerEd, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	issuerEdPub, _ := issuerEd.PublicKey()

	renderConf := func(algsLine string) []byte {
		return fmt.Appendf(nil, `
			port: -1
			%s
			accounts {
				AUTH: {
					users: [{user: auth, password: secret}]
				}
			}
			authorization {
				auth_callout {
					issuer: %s
					auth_users: [auth]
					account: AUTH
				}
			}
		`, algsLine, issuerEdPub)
	}

	// 1. Cold startup with Ed25519 issuer and PQ-only allowed_algorithms must fail.
	confBad := createConfFile(t, renderConf(`allowed_algorithms: ["ML-DSA-44"]`))
	defer removeFile(t, confBad)
	optsBad, err := ProcessConfigFile(confBad)
	require_NoError(t, err)
	sBad, err := NewServer(optsBad)
	if sBad != nil {
		sBad.Shutdown()
	}
	require_Error(t, err)
	require_Contains(t, err.Error(), "auth_callout issuer")

	// 2. Reload tightening allowed_algorithms to ["ML-DSA-44"] while Ed25519 issuer is configured must fail.
	conf := createConfFile(t, renderConf(""))
	defer removeFile(t, conf)
	s, opts := RunServerWithConfig(conf)
	defer s.Shutdown()

	reloadConf := fmt.Sprintf(`
		port: %d
		allowed_algorithms: ["ML-DSA-44"]
		accounts {
			AUTH: {
				users: [{user: auth, password: secret}]
			}
		}
		authorization {
			auth_callout {
				issuer: %s
				auth_users: [auth]
				account: AUTH
			}
		}
	`, opts.Port, issuerEdPub)
	require_NoError(t, os.WriteFile(conf, []byte(reloadConf), 0600))
	err = s.Reload()
	require_Error(t, err)
	require_Contains(t, err.Error(), "auth_callout issuer")
}

func TestAuthCalloutConfigModeXWingXKeyDisallowedByAllowedAlgorithms(t *testing.T) {
	issuerEd, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	issuerEdPub, _ := issuerEd.PublicKey()
	xkp, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteCurve, nkeys.AlgXWingMLDSA44)
	require_NoError(t, err)
	xpub, _ := xkp.PublicKey()

	newServer := func(algs string) (*Server, error) {
		t.Helper()
		conf := createConfFile(t, fmt.Appendf(nil, `
			port: -1
			allowed_algorithms: [%s]
			accounts {
				AUTH: {
					users: [{user: auth, password: secret}]
				}
			}
			authorization {
				auth_callout {
					issuer: %s
					xkey: %s
					auth_users: [auth]
					account: AUTH
				}
			}
		`, algs, issuerEdPub, xpub))
		defer removeFile(t, conf)
		opts, err := ProcessConfigFile(conf)
		require_NoError(t, err)
		s, err := NewServer(opts)
		if s != nil {
			s.Shutdown()
		}
		return s, err
	}

	_, err = newServer(`"ed25519-nkey"`)
	require_Error(t, err)
	require_Contains(t, err.Error(), "auth_callout xkey")

	_, err = newServer(`"ed25519-nkey", "ML-DSA-65"`)
	require_NoError(t, err)
}

func TestAuthCalloutAltServerIDInIDZ(t *testing.T) {
	conf := createConfFile(t, []byte(`
		port: -1
		allowed_algorithms: ["ed25519", "ML-DSA-44"]
		system_account: SYS
		accounts {
			SYS: { users: [{user: sys, password: pwd}] }
		}
	`))
	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()
	require_False(t, nkeys.Algorithm(s.ID()).IsPostQuantum())

	sysNC, err := nats.Connect(s.ClientURL(), nats.UserInfo("sys", "pwd"))
	require_NoError(t, err)
	defer sysNC.Close()
	idz := func() ServerID {
		resp, err := sysNC.Request(fmt.Sprintf("$SYS.REQ.SERVER.%s.IDZ", s.ID()), nil, time.Second)
		require_NoError(t, err)
		var id ServerID
		require_NoError(t, json.Unmarshal(resp.Data, &id))
		return id
	}
	require_Len(t, len(idz().AltIDs), 0)

	_, altID, err := s.authCalloutSigner(false)
	require_NoError(t, err)
	require_NotEqual(t, altID, s.ID())
	id := idz()
	require_Equal(t, id.ID, s.ID())
	require_Len(t, len(id.AltIDs), 1)
	require_Equal(t, id.AltIDs[0], altID)
}
