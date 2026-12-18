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
	"bufio"
	"crypto/fips140"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

var (
	// This matches ./configs/nkeys_jwts/test.seed
	oSeed = []byte("SOAFYNORQLQFJYBYNUGC5D7SH2MXMUX5BFEWWGHN3EK4VGG5TPT5DZP7QU")
	// This matches ./configs/nkeys/op.jwt
	ojwt = "eyJ0eXAiOiJqd3QiLCJhbGciOiJlZDI1NTE5In0.eyJhdWQiOiJURVNUUyIsImV4cCI6MTg1OTEyMTI3NSwianRpIjoiWE5MWjZYWVBIVE1ESlFSTlFPSFVPSlFHV0NVN01JNVc1SlhDWk5YQllVS0VRVzY3STI1USIsImlhdCI6MTU0Mzc2MTI3NSwiaXNzIjoiT0NBVDMzTVRWVTJWVU9JTUdOR1VOWEo2NkFIMlJMU0RBRjNNVUJDWUFZNVFNSUw2NU5RTTZYUUciLCJuYW1lIjoiU3luYWRpYSBDb21tdW5pY2F0aW9ucyBJbmMuIiwibmJmIjoxNTQzNzYxMjc1LCJzdWIiOiJPQ0FUMzNNVFZVMlZVT0lNR05HVU5YSjY2QUgyUkxTREFGM01VQkNZQVk1UU1JTDY1TlFNNlhRRyIsInR5cGUiOiJvcGVyYXRvciIsIm5hdHMiOnsic2lnbmluZ19rZXlzIjpbIk9EU0tSN01ZRlFaNU1NQUo2RlBNRUVUQ1RFM1JJSE9GTFRZUEpSTUFWVk40T0xWMllZQU1IQ0FDIiwiT0RTS0FDU1JCV1A1MzdEWkRSVko2NTdKT0lHT1BPUTZLRzdUNEhONk9LNEY2SUVDR1hEQUhOUDIiLCJPRFNLSTM2TFpCNDRPWTVJVkNSNlA1MkZaSlpZTVlXWlZXTlVEVExFWjVUSzJQTjNPRU1SVEFCUiJdfX0.hyfz6E39BMUh0GLzovFfk3wT4OfualftjdJ_eYkLfPvu5tZubYQ_Pn9oFYGCV_6yKy3KMGhWGUCyCdHaPhalBw"
	oKp  nkeys.KeyPair
)

func init() {
	var err error
	oKp, err = nkeys.FromSeed(oSeed)
	if err != nil {
		panic(fmt.Sprintf("Parsing oSeed failed with: %v", err))
	}
}

func chanRecv(t *testing.T, recvChan <-chan struct{}, limit time.Duration) {
	t.Helper()
	select {
	case <-recvChan:
	case <-time.After(limit):
		t.Fatal("Should have received from channel")
	}
}

func opTrustBasicSetup() *Server {
	kp, _ := nkeys.FromSeed(oSeed)
	pub, _ := kp.PublicKey()
	opts := defaultServerOptions
	opts.TrustedKeys = []string{pub}
	s, c, _, _ := rawSetup(opts)
	c.close()
	return s
}

func buildMemAccResolver(s *Server) {
	mr := &MemAccResolver{}
	s.SetAccountResolver(mr)
}

func addAccountToMemResolver(s *Server, pub, jwtclaim string) {
	s.AccountResolver().Store(pub, jwtclaim)
}

func createClient(t *testing.T, s *Server, akp nkeys.KeyPair) (*testAsyncClient, *bufio.Reader, string) {
	return createClientWithIssuer(t, s, akp, "")
}

func createClientWithIssuer(t *testing.T, s *Server, akp nkeys.KeyPair, optIssuerAccount string) (*testAsyncClient, *bufio.Reader, string) {
	t.Helper()
	nkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, akp.Algorithm())
	pub, _ := nkp.PublicKey()
	nuc := jwt.NewUserClaims(pub)
	if optIssuerAccount != "" {
		nuc.IssuerAccount = optIssuerAccount
	}
	ujwt, err := nuc.Encode(akp)
	if err != nil {
		t.Fatalf("Error generating user JWT: %v", err)
	}
	c, cr, l := newClientForServer(s)

	// Sign Nonce
	var info nonceInfo
	json.Unmarshal([]byte(l[5:]), &info)
	sigraw, _ := nkp.Sign([]byte(info.Nonce))
	sig := base64.RawURLEncoding.EncodeToString(sigraw)

	cs := fmt.Sprintf("CONNECT {\"jwt\":%q,\"sig\":\"%s\"}\r\nPING\r\n", ujwt, sig)
	return c, cr, cs
}

func setupJWTTestWithClaims(t *testing.T, nac *jwt.AccountClaims, nuc *jwt.UserClaims, expected string) (*Server, nkeys.KeyPair, *testAsyncClient, *bufio.Reader) {
	t.Helper()

	akp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, oKp.Algorithm())
	apub, _ := akp.PublicKey()
	if nac == nil {
		nac = jwt.NewAccountClaims(apub)
	} else {
		nac.Subject = apub
	}
	ajwt, err := nac.Encode(oKp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	nkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, akp.Algorithm())
	pub, _ := nkp.PublicKey()
	if nuc == nil {
		nuc = jwt.NewUserClaims(pub)
	} else {
		nuc.Subject = pub
	}
	jwt, err := nuc.Encode(akp)
	if err != nil {
		t.Fatalf("Error generating user JWT: %v", err)
	}

	s := opTrustBasicSetup()
	buildMemAccResolver(s)
	addAccountToMemResolver(s, apub, ajwt)

	c, cr, l := newClientForServer(s)

	// Sign Nonce
	var info nonceInfo
	json.Unmarshal([]byte(l[5:]), &info)
	sigraw, _ := nkp.Sign([]byte(info.Nonce))
	sig := base64.RawURLEncoding.EncodeToString(sigraw)

	// PING needed to flush the +OK/-ERR to us.
	cs := fmt.Sprintf("CONNECT {\"jwt\":%q,\"sig\":\"%s\",\"verbose\":true,\"pedantic\":true}\r\nPING\r\n", jwt, sig)
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		c.parse([]byte(cs))
		wg.Done()
	}()
	l, _ = cr.ReadString('\n')
	if !strings.HasPrefix(l, expected) {
		t.Fatalf("Expected %q, got %q", expected, l)
	}
	wg.Wait()

	return s, akp, c, cr
}

func setupJWTTestWitAccountClaims(t *testing.T, nac *jwt.AccountClaims, expected string) (*Server, nkeys.KeyPair, *testAsyncClient, *bufio.Reader) {
	t.Helper()
	return setupJWTTestWithClaims(t, nac, nil, expected)
}

// This is used in test to create account claims and pass it
// to setupJWTTestWitAccountClaims.
func newJWTTestAccountClaims() *jwt.AccountClaims {
	// We call NewAccountClaims() because it sets some defaults.
	// However, this call needs a subject, but the real subject will
	// be set in setupJWTTestWitAccountClaims(). Use some temporary one
	// here.
	return jwt.NewAccountClaims("temp")
}

func setupJWTTestWithUserClaims(t *testing.T, nuc *jwt.UserClaims, expected string) (*Server, *testAsyncClient, *bufio.Reader) {
	t.Helper()
	s, _, c, cr := setupJWTTestWithClaims(t, nil, nuc, expected)
	return s, c, cr
}

// This is used in test to create user claims and pass it
// to setupJWTTestWithUserClaims.
func newJWTTestUserClaims() *jwt.UserClaims {
	// As of now, tests could simply do &jwt.UserClaims{}, but in
	// case some defaults are later added, we call NewUserClaims().
	// However, this call needs a subject, but the real subject will
	// be set in setupJWTTestWithUserClaims(). Use some temporary one
	// here.
	return jwt.NewUserClaims("temp")
}

func TestJWTUser(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()

	// Check to make sure we would have an authTimer
	if !s.info.AuthRequired {
		t.Fatalf("Expect the server to require auth")
	}

	c, cr, _ := newClientForServer(s)
	defer c.close()

	// Don't send jwt field, should fail.
	c.parseAsync("CONNECT {\"verbose\":true,\"pedantic\":true}\r\nPING\r\n")
	l, _ := cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR ") {
		t.Fatalf("Expected an error")
	}

	okp, _ := nkeys.FromSeed(oSeed)

	// Create an account that will be expired.
	akp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	apub, _ := akp.PublicKey()
	nac := jwt.NewAccountClaims(apub)
	ajwt, err := nac.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	c, cr, cs := createClient(t, s, akp)
	defer c.close()

	// PING needed to flush the +OK/-ERR to us.
	// This should fail too since no account resolver is defined.
	c.parseAsync(cs)
	l, _ = cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR ") {
		t.Fatalf("Expected an error")
	}

	// Ok now let's walk through and make sure all is good.
	// We will set the account resolver by hand to a memory resolver.
	buildMemAccResolver(s)
	addAccountToMemResolver(s, apub, ajwt)

	c, cr, cs = createClient(t, s, akp)
	defer c.close()

	c.parseAsync(cs)
	l, _ = cr.ReadString('\n')
	if !strings.HasPrefix(l, "PONG") {
		t.Fatalf("Expected a PONG, got %q", l)
	}
}

func TestJWTUserBadTrusted(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()

	// Check to make sure we would have an authTimer
	if !s.info.AuthRequired {
		t.Fatalf("Expect the server to require auth")
	}
	// Now place bad trusted key
	s.mu.Lock()
	s.trustedKeys = []string{"bad"}
	s.trustedKeyMap = nil
	s.mu.Unlock()

	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	// Create an account that will be expired.
	akp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	apub, _ := akp.PublicKey()
	nac := jwt.NewAccountClaims(apub)
	ajwt, err := nac.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, apub, ajwt)

	c, cr, cs := createClient(t, s, akp)
	defer c.close()
	c.parseAsync(cs)
	l, _ := cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR ") {
		t.Fatalf("Expected an error")
	}
}

// Test that if a user tries to connect with an expired user JWT we do the right thing.
func TestJWTUserExpired(t *testing.T) {
	nuc := newJWTTestUserClaims()
	nuc.IssuedAt = time.Now().Add(-10 * time.Second).Unix()
	nuc.Expires = time.Now().Add(-2 * time.Second).Unix()
	s, c, _ := setupJWTTestWithUserClaims(t, nuc, "-ERR ")
	c.close()
	s.Shutdown()
}

func TestJWTUserExpiresAfterConnect(t *testing.T) {
	nuc := newJWTTestUserClaims()
	now := time.Now()
	nuc.IssuedAt = now.Unix()
	// JWT expirations have one-second resolution. Leave a full second for setup.
	nuc.Expires = now.Unix() + 2
	s, c, cr := setupJWTTestWithUserClaims(t, nuc, "+OK")
	defer s.Shutdown()
	defer c.close()
	l, err := cr.ReadString('\n')
	if err != nil {
		t.Fatalf("Received %v", err)
	}
	if !strings.HasPrefix(l, "PONG") {
		t.Fatalf("Expected a PONG, got %q", l)
	}

	// Expect an expiration error
	l, err = cr.ReadString('\n')
	if err != nil {
		t.Fatalf("Received %v", err)
	}
	if !strings.HasPrefix(l, "-ERR ") {
		t.Fatalf("Expected an error")
	}
	if !strings.Contains(l, "Expired") {
		t.Fatalf("Expected 'Expired' to be in the error")
	}
}

func TestJWTUserPermissionClaims(t *testing.T) {
	nuc := newJWTTestUserClaims()
	nuc.Permissions.Pub.Allow.Add("foo")
	nuc.Permissions.Pub.Allow.Add("bar")
	nuc.Permissions.Pub.Deny.Add("baz")
	nuc.Permissions.Sub.Allow.Add("foo")
	nuc.Permissions.Sub.Allow.Add("bar")
	nuc.Permissions.Sub.Deny.Add("baz")

	s, c, _ := setupJWTTestWithUserClaims(t, nuc, "+OK")
	defer s.Shutdown()
	defer c.close()

	// Now check client to make sure permissions transferred.
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.perms == nil {
		t.Fatalf("Expected client permissions to be set")
	}

	if lpa := c.perms.pub.allow.Count(); lpa != 2 {
		t.Fatalf("Expected 2 publish allow subjects, got %d", lpa)
	}
	if lpd := c.perms.pub.deny.Count(); lpd != 1 {
		t.Fatalf("Expected 1 publish deny subjects, got %d", lpd)
	}
	if lsa := c.perms.sub.allow.Count(); lsa != 2 {
		t.Fatalf("Expected 2 subscribe allow subjects, got %d", lsa)
	}
	if lsd := c.perms.sub.deny.Count(); lsd != 1 {
		t.Fatalf("Expected 1 subscribe deny subjects, got %d", lsd)
	}
}

func TestJWTAccountDefaultPermissionsUpdateRefreshesClients(t *testing.T) {
	nac := newJWTTestAccountClaims()
	nac.DefaultPermissions.Pub.Allow.Add("foo")
	nac.DefaultPermissions.Sub.Allow.Add("foo")

	s, _, c, cr := setupJWTTestWitAccountClaims(t, nac, "+OK")
	defer s.Shutdown()
	defer c.close()

	if l, _ := cr.ReadString('\n'); !strings.HasPrefix(l, "PONG") {
		t.Fatalf("Expected PONG, got %q", l)
	}

	c.mu.Lock()
	acc := c.acc
	require_True(t, c.pubAllowedFullCheck("foo", true, true))
	require_True(t, c.canSubscribe("foo"))
	c.mu.Unlock()
	require_NotNil(t, acc)

	c.parseAsync("SUB foo 1\r\nPING\r\n")
	if l, _ := cr.ReadString('\n'); !strings.HasPrefix(l, "+OK") {
		t.Fatalf("Expected subscription to be accepted, got %q", l)
	}
	if l, _ := cr.ReadString('\n'); !strings.HasPrefix(l, "PONG") {
		t.Fatalf("Expected PONG, got %q", l)
	}

	nac = jwt.NewAccountClaims(acc.Name)
	nac.DefaultPermissions.Pub.Allow.Add("bar")
	nac.DefaultPermissions.Sub.Allow.Add("bar")
	ajwt, err := nac.Encode(oKp)
	require_NoError(t, err)

	addAccountToMemResolver(s, acc.Name, ajwt)
	s.UpdateAccountClaims(acc, nac)

	c.mu.Lock()
	require_False(t, c.pubAllowedFullCheck("foo", true, true))
	require_True(t, c.pubAllowedFullCheck("bar", true, true))
	require_False(t, c.canSubscribe("foo"))
	require_True(t, c.canSubscribe("bar"))
	_, ok := c.subs["1"]
	c.mu.Unlock()
	require_False(t, ok)

	line, _ := cr.ReadString('\n')
	require_Contains(t, line, `Permissions Violation for Subscription to "foo"`)

	c.parseAsync("PUB foo 0\r\n\r\n")
	line, _ = cr.ReadString('\n')
	require_Contains(t, line, `Permissions Violation for Publish to "foo"`)
}

func TestJWTAccountDefaultPermissionsUpdateKeepsExplicitUserPermissions(t *testing.T) {
	nac := newJWTTestAccountClaims()
	nac.DefaultPermissions.Pub.Allow.Add("foo")
	nac.DefaultPermissions.Sub.Allow.Add("foo")

	nuc := newJWTTestUserClaims()
	nuc.Permissions.Pub.Allow.Add("baz")
	nuc.Permissions.Sub.Allow.Add("baz")

	s, _, c, cr := setupJWTTestWithClaims(t, nac, nuc, "+OK")
	defer s.Shutdown()
	defer c.close()

	if l, _ := cr.ReadString('\n'); !strings.HasPrefix(l, "PONG") {
		t.Fatalf("Expected PONG, got %q", l)
	}

	c.mu.Lock()
	acc := c.acc
	require_True(t, c.pubAllowedFullCheck("baz", true, true))
	require_False(t, c.pubAllowedFullCheck("foo", true, true))
	require_True(t, c.canSubscribe("baz"))
	require_False(t, c.canSubscribe("foo"))
	c.mu.Unlock()
	require_NotNil(t, acc)

	nac = jwt.NewAccountClaims(acc.Name)
	nac.DefaultPermissions.Pub.Allow.Add("bar")
	nac.DefaultPermissions.Sub.Allow.Add("bar")
	ajwt, err := nac.Encode(oKp)
	require_NoError(t, err)

	addAccountToMemResolver(s, acc.Name, ajwt)
	s.UpdateAccountClaims(acc, nac)

	c.mu.Lock()
	require_True(t, c.pubAllowedFullCheck("baz", true, true))
	require_False(t, c.pubAllowedFullCheck("bar", true, true))
	require_True(t, c.canSubscribe("baz"))
	require_False(t, c.canSubscribe("bar"))
	c.mu.Unlock()
}

func TestJWTUserResponsePermissionClaims(t *testing.T) {
	nuc := newJWTTestUserClaims()
	nuc.Permissions.Resp = &jwt.ResponsePermission{
		MaxMsgs: 22,
		Expires: 100 * time.Millisecond,
	}
	s, c, _ := setupJWTTestWithUserClaims(t, nuc, "+OK")
	defer s.Shutdown()
	defer c.close()

	// Now check client to make sure permissions transferred.
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.perms == nil {
		t.Fatalf("Expected client permissions to be set")
	}
	if c.perms.pub.allow == nil {
		t.Fatalf("Expected client perms for pub allow to be non-nil")
	}
	if lpa := c.perms.pub.allow.Count(); lpa != 0 {
		t.Fatalf("Expected 0 publish allow subjects, got %d", lpa)
	}
	if c.perms.resp == nil {
		t.Fatalf("Expected client perms for response permissions to be non-nil")
	}
	if c.perms.resp.MaxMsgs != nuc.Permissions.Resp.MaxMsgs {
		t.Fatalf("Expected client perms for response permissions MaxMsgs to be same as jwt: %d vs %d",
			c.perms.resp.MaxMsgs, nuc.Permissions.Resp.MaxMsgs)
	}
	if c.perms.resp.Expires != nuc.Permissions.Resp.Expires {
		t.Fatalf("Expected client perms for response permissions Expires to be same as jwt: %v vs %v",
			c.perms.resp.Expires, nuc.Permissions.Resp.Expires)
	}
}

func TestJWTUserResponsePermissionClaimsDefaultValues(t *testing.T) {
	nuc := newJWTTestUserClaims()
	nuc.Permissions.Resp = &jwt.ResponsePermission{}
	s, c, _ := setupJWTTestWithUserClaims(t, nuc, "+OK")
	defer s.Shutdown()
	defer c.close()

	// Now check client to make sure permissions transferred
	// and defaults are set.
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.perms == nil {
		t.Fatalf("Expected client permissions to be set")
	}
	if c.perms.pub.allow == nil {
		t.Fatalf("Expected client perms for pub allow to be non-nil")
	}
	if lpa := c.perms.pub.allow.Count(); lpa != 0 {
		t.Fatalf("Expected 0 publish allow subjects, got %d", lpa)
	}
	if c.perms.resp == nil {
		t.Fatalf("Expected client perms for response permissions to be non-nil")
	}
	if c.perms.resp.MaxMsgs != DEFAULT_ALLOW_RESPONSE_MAX_MSGS {
		t.Fatalf("Expected client perms for response permissions MaxMsgs to be default %v, got %v",
			DEFAULT_ALLOW_RESPONSE_MAX_MSGS, c.perms.resp.MaxMsgs)
	}
	if c.perms.resp.Expires != DEFAULT_ALLOW_RESPONSE_EXPIRATION {
		t.Fatalf("Expected client perms for response permissions Expires to be default %v, got %v",
			DEFAULT_ALLOW_RESPONSE_EXPIRATION, c.perms.resp.Expires)
	}
}

func TestJWTUserResponsePermissionClaimsNegativeValues(t *testing.T) {
	nuc := newJWTTestUserClaims()
	nuc.Permissions.Resp = &jwt.ResponsePermission{
		MaxMsgs: -1,
		Expires: -1 * time.Second,
	}
	s, c, _ := setupJWTTestWithUserClaims(t, nuc, "+OK")
	defer s.Shutdown()
	defer c.close()

	// Now check client to make sure permissions transferred
	// and negative values are transferred.
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.perms == nil {
		t.Fatalf("Expected client permissions to be set")
	}
	if c.perms.pub.allow == nil {
		t.Fatalf("Expected client perms for pub allow to be non-nil")
	}
	if lpa := c.perms.pub.allow.Count(); lpa != 0 {
		t.Fatalf("Expected 0 publish allow subjects, got %d", lpa)
	}
	if c.perms.resp == nil {
		t.Fatalf("Expected client perms for response permissions to be non-nil")
	}
	if c.perms.resp.MaxMsgs != -1 {
		t.Fatalf("Expected client perms for response permissions MaxMsgs to be %v, got %v",
			-1, c.perms.resp.MaxMsgs)
	}
	if c.perms.resp.Expires != -1*time.Second {
		t.Fatalf("Expected client perms for response permissions Expires to be %v, got %v",
			-1*time.Second, c.perms.resp.Expires)
	}
}

func TestJWTAccountExpired(t *testing.T) {
	nac := newJWTTestAccountClaims()
	nac.IssuedAt = time.Now().Add(-10 * time.Second).Unix()
	nac.Expires = time.Now().Add(-2 * time.Second).Unix()
	s, _, c, _ := setupJWTTestWitAccountClaims(t, nac, "-ERR ")
	defer s.Shutdown()
	defer c.close()
}

func TestJWTAccountExpiresAfterConnect(t *testing.T) {
	nac := newJWTTestAccountClaims()
	now := time.Now()
	nac.IssuedAt = now.Add(-10 * time.Second).Unix()
	nac.Expires = now.Round(time.Second).Add(time.Second).Unix()
	s, akp, c, cr := setupJWTTestWitAccountClaims(t, nac, "+OK")
	defer s.Shutdown()
	defer c.close()

	apub, _ := akp.PublicKey()
	acc, err := s.LookupAccount(apub)
	if acc == nil || err != nil {
		t.Fatalf("Expected to retrieve the account")
	}

	if l, _ := cr.ReadString('\n'); !strings.HasPrefix(l, "PONG") {
		t.Fatalf("Expected PONG, got %q", l)
	}

	// Wait for the account to be expired.
	checkFor(t, 3*time.Second, 100*time.Millisecond, func() error {
		if acc.IsExpired() {
			return nil
		}
		return fmt.Errorf("Account not expired yet")
	})

	l, _ := cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR ") {
		t.Fatalf("Expected an error, got %q", l)
	}
	if !strings.Contains(l, "Expired") {
		t.Fatalf("Expected 'Expired' to be in the error")
	}

	// Now make sure that accounts that have expired return an error.
	c, cr, cs := createClient(t, s, akp)
	defer c.close()
	c.parseAsync(cs)
	l, _ = cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR ") {
		t.Fatalf("Expected an error")
	}
}

func TestJWTAccountRenew(t *testing.T) {
	nac := newJWTTestAccountClaims()
	// Create an account that has expired.
	nac.IssuedAt = time.Now().Add(-10 * time.Second).Unix()
	nac.Expires = time.Now().Add(-2 * time.Second).Unix()
	// Expect an error
	s, akp, c, _ := setupJWTTestWitAccountClaims(t, nac, "-ERR ")
	defer s.Shutdown()
	defer c.close()

	okp, _ := nkeys.FromSeed(oSeed)
	apub, _ := akp.PublicKey()

	// Now update with new expiration
	nac.IssuedAt = time.Now().Unix()
	nac.Expires = time.Now().Add(5 * time.Second).Unix()
	ajwt, err := nac.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	// Update the account
	addAccountToMemResolver(s, apub, ajwt)
	acc, _ := s.LookupAccount(apub)
	if acc == nil {
		t.Fatalf("Expected to retrieve the account")
	}
	s.UpdateAccountClaims(acc, nac)

	// Now make sure we can connect.
	c, cr, cs := createClient(t, s, akp)
	defer c.close()
	c.parseAsync(cs)
	if l, _ := cr.ReadString('\n'); !strings.HasPrefix(l, "PONG") {
		t.Fatalf("Expected a PONG, got: %q", l)
	}
}

func TestJWTAccountRenewFromResolver(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	akp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	apub, _ := akp.PublicKey()
	nac := jwt.NewAccountClaims(apub)
	nac.IssuedAt = time.Now().Add(-10 * time.Second).Unix()
	nac.Expires = time.Now().Add(time.Second).Unix()
	ajwt, err := nac.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	addAccountToMemResolver(s, apub, ajwt)
	// Force it to be loaded by the server and start the expiration timer.
	acc, _ := s.LookupAccount(apub)
	if acc == nil {
		t.Fatalf("Could not retrieve account for %q", apub)
	}

	// Create a new user
	c, cr, cs := createClient(t, s, akp)
	defer c.close()
	// Wait for expiration.
	time.Sleep(1250 * time.Millisecond)

	c.parseAsync(cs)
	l, _ := cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR ") {
		t.Fatalf("Expected an error")
	}

	// Now update with new expiration
	nac.IssuedAt = time.Now().Unix()
	nac.Expires = time.Now().Add(5 * time.Second).Unix()
	ajwt, err = nac.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	// Update the account
	addAccountToMemResolver(s, apub, ajwt)
	// Make sure the too quick update suppression does not bite us.
	acc.mu.Lock()
	acc.updated = time.Now().UTC().Add(-1 * time.Hour)
	acc.mu.Unlock()

	// Do not update the account directly. The resolver should
	// happen automatically.

	// Now make sure we can connect.
	c, cr, cs = createClient(t, s, akp)
	defer c.close()
	c.parseAsync(cs)
	l, _ = cr.ReadString('\n')
	if !strings.HasPrefix(l, "PONG") {
		t.Fatalf("Expected a PONG, got: %q", l)
	}
}

func TestJWTAccountBasicImportExport(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	// Create accounts and imports/exports.
	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)

	// Now create Exports.
	streamExport := &jwt.Export{Subject: "foo", Type: jwt.Stream}
	streamExport2 := &jwt.Export{Subject: "private", Type: jwt.Stream, TokenReq: true}
	serviceExport := &jwt.Export{Subject: "req.echo", Type: jwt.Service, TokenReq: true}
	serviceExport2 := &jwt.Export{Subject: "req.add", Type: jwt.Service, TokenReq: true}

	fooAC.Exports.Add(streamExport, streamExport2, serviceExport, serviceExport2)
	fooJWT, err := fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	addAccountToMemResolver(s, fooPub, fooJWT)

	acc, _ := s.LookupAccount(fooPub)
	if acc == nil {
		t.Fatalf("Expected to retrieve the account")
	}

	// Check to make sure exports transferred over.
	if les := len(acc.exports.streams); les != 2 {
		t.Fatalf("Expected exports streams len of 2, got %d", les)
	}
	if les := len(acc.exports.services); les != 2 {
		t.Fatalf("Expected exports services len of 2, got %d", les)
	}
	_, ok := acc.exports.streams["foo"]
	if !ok {
		t.Fatalf("Expected to map a stream export")
	}
	se, ok := acc.exports.services["req.echo"]
	if !ok || se == nil {
		t.Fatalf("Expected to map a service export")
	}
	if !se.tokenReq {
		t.Fatalf("Expected the service export to require tokens")
	}

	barKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	barPub, _ := barKP.PublicKey()
	barAC := jwt.NewAccountClaims(barPub)

	streamImport := &jwt.Import{Account: fooPub, Subject: "foo", To: "import.foo", Type: jwt.Stream}
	serviceImport := &jwt.Import{Account: fooPub, Subject: "req.echo", Type: jwt.Service}
	barAC.Imports.Add(streamImport, serviceImport)
	barJWT, err := barAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, barPub, barJWT)

	acc, _ = s.LookupAccount(barPub)
	if acc == nil {
		t.Fatalf("Expected to retrieve the account")
	}
	if les := len(acc.imports.streams); les != 1 {
		t.Fatalf("Expected imports streams len of 1, got %d", les)
	}
	// Our service import should have failed without a token.
	if les := len(acc.imports.services); les != 0 {
		t.Fatalf("Expected imports services len of 0, got %d", les)
	}

	// Now add in a bad activation token.
	barAC = jwt.NewAccountClaims(barPub)
	serviceImport = &jwt.Import{Account: fooPub, Subject: "req.echo", Token: "not a token", Type: jwt.Service}
	barAC.Imports.Add(serviceImport)
	barJWT, err = barAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, barPub, barJWT)

	s.UpdateAccountClaims(acc, barAC)

	// Our service import should have failed with a bad token.
	if les := len(acc.imports.services); les != 0 {
		t.Fatalf("Expected imports services len of 0, got %d", les)
	}

	// Now make a correct one.
	barAC = jwt.NewAccountClaims(barPub)
	serviceImport = &jwt.Import{Account: fooPub, Subject: "req.echo", Type: jwt.Service}

	activation := jwt.NewActivationClaims(barPub)
	activation.ImportSubject = "req.echo"
	activation.ImportType = jwt.Service
	actJWT, err := activation.Encode(fooKP)
	if err != nil {
		t.Fatalf("Error generating activation token: %v", err)
	}
	serviceImport.Token = actJWT
	barAC.Imports.Add(serviceImport)
	barJWT, err = barAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	vr := jwt.ValidationResults{}
	barAC.Validate(&vr)
	if vr.IsBlocking(true) {
		t.Fatalf("Error generating account JWT: %v", vr)
	}

	addAccountToMemResolver(s, barPub, barJWT)
	s.UpdateAccountClaims(acc, barAC)
	// Our service import should have succeeded.
	if les := len(acc.imports.services); les != 1 {
		t.Fatalf("Expected imports services len of 1, got %d", les)
	}

	// Now streams
	barAC = jwt.NewAccountClaims(barPub)
	streamImport = &jwt.Import{Account: fooPub, Subject: "private", To: "import.private", Type: jwt.Stream}

	barAC.Imports.Add(streamImport)
	barJWT, err = barAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, barPub, barJWT)
	s.UpdateAccountClaims(acc, barAC)
	// Our stream import should have not succeeded.
	if les := len(acc.imports.streams); les != 0 {
		t.Fatalf("Expected imports services len of 0, got %d", les)
	}

	// Now add in activation.
	barAC = jwt.NewAccountClaims(barPub)
	streamImport = &jwt.Import{Account: fooPub, Subject: "private", To: "import.private", Type: jwt.Stream}

	activation = jwt.NewActivationClaims(barPub)
	activation.ImportSubject = "private"
	activation.ImportType = jwt.Stream
	actJWT, err = activation.Encode(fooKP)
	if err != nil {
		t.Fatalf("Error generating activation token: %v", err)
	}
	streamImport.Token = actJWT
	barAC.Imports.Add(streamImport)
	barJWT, err = barAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, barPub, barJWT)
	s.UpdateAccountClaims(acc, barAC)
	// Our stream import should have not succeeded.
	if les := len(acc.imports.streams); les != 1 {
		t.Fatalf("Expected imports services len of 1, got %d", les)
	}
}

func TestJWTAccountExportWithResponseType(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	// Create accounts and imports/exports.
	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)

	// Now create Exports.
	serviceStreamExport := &jwt.Export{Subject: "test.stream", Type: jwt.Service, ResponseType: jwt.ResponseTypeStream, TokenReq: false}
	serviceChunkExport := &jwt.Export{Subject: "test.chunk", Type: jwt.Service, ResponseType: jwt.ResponseTypeChunked, TokenReq: false}
	serviceSingletonExport := &jwt.Export{Subject: "test.single", Type: jwt.Service, ResponseType: jwt.ResponseTypeSingleton, TokenReq: true}
	serviceDefExport := &jwt.Export{Subject: "test.def", Type: jwt.Service, TokenReq: true}
	serviceOldExport := &jwt.Export{Subject: "test.old", Type: jwt.Service, TokenReq: false}

	fooAC.Exports.Add(serviceStreamExport, serviceSingletonExport, serviceChunkExport, serviceDefExport, serviceOldExport)
	fooJWT, err := fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	addAccountToMemResolver(s, fooPub, fooJWT)

	fooAcc, _ := s.LookupAccount(fooPub)
	if fooAcc == nil {
		t.Fatalf("Expected to retrieve the account")
	}

	services := fooAcc.exports.services

	if len(services) != 5 {
		t.Fatalf("Expected 4 services")
	}

	se, ok := services["test.stream"]
	if !ok || se == nil {
		t.Fatalf("Expected to map a service export")
	}
	if se.tokenReq {
		t.Fatalf("Expected the service export to not require tokens")
	}
	if se.respType != Streamed {
		t.Fatalf("Expected the service export to respond with a stream")
	}

	se, ok = services["test.chunk"]
	if !ok || se == nil {
		t.Fatalf("Expected to map a service export")
	}
	if se.tokenReq {
		t.Fatalf("Expected the service export to not require tokens")
	}
	if se.respType != Chunked {
		t.Fatalf("Expected the service export to respond with a stream")
	}

	se, ok = services["test.def"]
	if !ok || se == nil {
		t.Fatalf("Expected to map a service export")
	}
	if !se.tokenReq {
		t.Fatalf("Expected the service export to not require tokens")
	}
	if se.respType != Singleton {
		t.Fatalf("Expected the service export to respond with a stream")
	}

	se, ok = services["test.single"]
	if !ok || se == nil {
		t.Fatalf("Expected to map a service export")
	}
	if !se.tokenReq {
		t.Fatalf("Expected the service export to not require tokens")
	}
	if se.respType != Singleton {
		t.Fatalf("Expected the service export to respond with a stream")
	}

	se, ok = services["test.old"]
	if !ok || se == nil || len(se.approved) > 0 {
		t.Fatalf("Service with a singleton response and no tokens should not be nil and have no approvals")
	}
}

func expectPong(t *testing.T, cr *bufio.Reader) {
	t.Helper()
	l, _ := cr.ReadString('\n')
	if !strings.HasPrefix(l, "PONG") {
		t.Fatalf("Expected a PONG, got %q", l)
	}
}

func expectMsg(t *testing.T, cr *bufio.Reader, sub, payload string) {
	t.Helper()
	l, _ := cr.ReadString('\n')
	expected := "MSG " + sub
	if !strings.HasPrefix(l, expected) {
		t.Fatalf("Expected %q, got %q", expected, l)
	}
	l, _ = cr.ReadString('\n')
	if l != payload+"\r\n" {
		t.Fatalf("Expected %q, got %q", payload, l)
	}
	expectPong(t, cr)
}

func TestJWTAccountImportExportUpdates(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	// Create accounts and imports/exports.
	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)
	streamExport := &jwt.Export{Subject: "foo", Type: jwt.Stream}

	fooAC.Exports.Add(streamExport)
	fooJWT, err := fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, fooPub, fooJWT)

	barKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	barPub, _ := barKP.PublicKey()
	barAC := jwt.NewAccountClaims(barPub)
	streamImport := &jwt.Import{Account: fooPub, Subject: "foo", To: "import", Type: jwt.Stream}

	barAC.Imports.Add(streamImport)
	barJWT, err := barAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, barPub, barJWT)

	// Create a client.
	c, cr, cs := createClient(t, s, barKP)
	defer c.close()

	c.parseAsync(cs)
	expectPong(t, cr)

	c.parseAsync("SUB import.foo 1\r\nPING\r\n")
	expectPong(t, cr)

	checkShadow := func(expected int) {
		t.Helper()
		c.mu.Lock()
		defer c.mu.Unlock()
		sub := c.subs["1"]
		if ls := len(sub.shadow); ls != expected {
			t.Fatalf("Expected shadows to be %d, got %d", expected, ls)
		}
	}

	// We created a SUB on foo which should create a shadow subscription.
	checkShadow(1)

	// Now update bar and remove the import which should make the shadow go away.
	barAC = jwt.NewAccountClaims(barPub)
	barJWT, _ = barAC.Encode(okp)
	addAccountToMemResolver(s, barPub, barJWT)
	acc, _ := s.LookupAccount(barPub)
	s.UpdateAccountClaims(acc, barAC)

	checkShadow(0)

	// Now add it back and make sure the shadow comes back.
	streamImport = &jwt.Import{Account: string(fooPub), Subject: "foo", To: "import", Type: jwt.Stream}
	barAC.Imports.Add(streamImport)
	barJWT, _ = barAC.Encode(okp)
	addAccountToMemResolver(s, barPub, barJWT)
	s.UpdateAccountClaims(acc, barAC)

	checkShadow(1)

	// Now change export and make sure it goes away as well. So no exports anymore.
	fooAC = jwt.NewAccountClaims(fooPub)
	fooJWT, _ = fooAC.Encode(okp)
	addAccountToMemResolver(s, fooPub, fooJWT)
	acc, _ = s.LookupAccount(fooPub)
	s.UpdateAccountClaims(acc, fooAC)
	checkShadow(0)

	// Now add it in but with permission required.
	streamExport = &jwt.Export{Subject: "foo", Type: jwt.Stream, TokenReq: true}
	fooAC.Exports.Add(streamExport)
	fooJWT, _ = fooAC.Encode(okp)
	addAccountToMemResolver(s, fooPub, fooJWT)
	s.UpdateAccountClaims(acc, fooAC)

	checkShadow(0)

	// Now put it back as normal.
	fooAC = jwt.NewAccountClaims(fooPub)
	streamExport = &jwt.Export{Subject: "foo", Type: jwt.Stream}
	fooAC.Exports.Add(streamExport)
	fooJWT, _ = fooAC.Encode(okp)
	addAccountToMemResolver(s, fooPub, fooJWT)
	s.UpdateAccountClaims(acc, fooAC)

	checkShadow(1)
}

func TestJWTAccountImportActivationExpires(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	// Create accounts and imports/exports.
	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)
	streamExport := &jwt.Export{Subject: "foo", Type: jwt.Stream, TokenReq: true}
	fooAC.Exports.Add(streamExport)

	fooJWT, err := fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	addAccountToMemResolver(s, fooPub, fooJWT)
	acc, _ := s.LookupAccount(fooPub)
	if acc == nil {
		t.Fatalf("Expected to retrieve the account")
	}

	barKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	barPub, _ := barKP.PublicKey()
	barAC := jwt.NewAccountClaims(barPub)
	streamImport := &jwt.Import{Account: fooPub, Subject: "foo", To: "import.", Type: jwt.Stream}

	activation := jwt.NewActivationClaims(barPub)
	activation.ImportSubject = "foo"
	activation.ImportType = jwt.Stream
	now := time.Now()
	activation.IssuedAt = now.Add(-10 * time.Second).Unix()
	// These are second resolution. So round up before adding a second.
	activation.Expires = now.Round(time.Second).Add(time.Second).Unix()
	actJWT, err := activation.Encode(fooKP)
	if err != nil {
		t.Fatalf("Error generating activation token: %v", err)
	}
	streamImport.Token = actJWT
	barAC.Imports.Add(streamImport)
	barJWT, err := barAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, barPub, barJWT)
	if acc, _ := s.LookupAccount(barPub); acc == nil {
		t.Fatalf("Expected to retrieve the account")
	}

	// Create a client.
	c, cr, cs := createClient(t, s, barKP)
	defer c.close()

	c.parseAsync(cs)
	expectPong(t, cr)

	c.parseAsync("SUB import.foo 1\r\nPING\r\n")
	expectPong(t, cr)

	checkShadow := func(t *testing.T, expected int) {
		t.Helper()
		checkFor(t, 3*time.Second, 15*time.Millisecond, func() error {
			c.mu.Lock()
			defer c.mu.Unlock()
			sub := c.subs["1"]
			if ls := len(sub.shadow); ls != expected {
				return fmt.Errorf("Expected shadows to be %d, got %d", expected, ls)
			}
			return nil
		})
	}

	// We created a SUB on foo which should create a shadow subscription.
	checkShadow(t, 1)

	time.Sleep(1250 * time.Millisecond)

	// Should have expired and been removed.
	checkShadow(t, 0)
}

func TestJWTAccountLimitsSubs(t *testing.T) {
	fooAC := newJWTTestAccountClaims()
	fooAC.Limits.Subs = 10
	s, fooKP, c, _ := setupJWTTestWitAccountClaims(t, fooAC, "+OK")
	defer s.Shutdown()
	defer c.close()

	okp, _ := nkeys.FromSeed(oSeed)
	fooPub, _ := fooKP.PublicKey()

	// Create a client.
	c, cr, cs := createClient(t, s, fooKP)
	defer c.close()

	c.parseAsync(cs)
	expectPong(t, cr)

	// Check to make sure we have the limit set.
	// Account first
	fooAcc, _ := s.LookupAccount(fooPub)
	fooAcc.mu.RLock()
	if fooAcc.msubs != 10 {
		fooAcc.mu.RUnlock()
		t.Fatalf("Expected account to have msubs of 10, got %d", fooAcc.msubs)
	}
	fooAcc.mu.RUnlock()
	// Now test that the client has limits too.
	c.mu.Lock()
	if c.msubs != 10 {
		c.mu.Unlock()
		t.Fatalf("Expected client msubs to be 10, got %d", c.msubs)
	}
	c.mu.Unlock()

	// Now make sure its enforced.
	/// These should all work ok.
	for i := 0; i < 10; i++ {
		c.parseAsync(fmt.Sprintf("SUB foo %d\r\nPING\r\n", i))
		expectPong(t, cr)
	}

	// This one should fail.
	c.parseAsync("SUB foo 22\r\n")
	l, _ := cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR") {
		t.Fatalf("Expected an ERR, got: %v", l)
	}
	if !strings.Contains(l, "maximum subscriptions exceeded") {
		t.Fatalf("Expected an ERR for max subscriptions exceeded, got: %v", l)
	}

	// Now update the claims and expect if max is lower to be disconnected.
	fooAC.Limits.Subs = 5
	fooJWT, err := fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, fooPub, fooJWT)
	s.UpdateAccountClaims(fooAcc, fooAC)
	l, _ = cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR") {
		t.Fatalf("Expected an ERR, got: %v", l)
	}
	if !strings.Contains(l, "maximum subscriptions exceeded") {
		t.Fatalf("Expected an ERR for max subscriptions exceeded, got: %v", l)
	}
}

func TestJWTAccountLimitsSubsButServerOverrides(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	// override with server setting of 2.
	opts := s.getOpts()
	opts.MaxSubs = 2

	okp, _ := nkeys.FromSeed(oSeed)

	// Create accounts and imports/exports.
	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)
	fooAC.Limits.Subs = 10
	fooJWT, err := fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, fooPub, fooJWT)
	fooAcc, _ := s.LookupAccount(fooPub)
	fooAcc.mu.RLock()
	if fooAcc.msubs != 10 {
		fooAcc.mu.RUnlock()
		t.Fatalf("Expected account to have msubs of 10, got %d", fooAcc.msubs)
	}
	fooAcc.mu.RUnlock()

	// Create a client.
	c, cr, cs := createClient(t, s, fooKP)
	defer c.close()

	c.parseAsync(cs)
	expectPong(t, cr)

	c.parseAsync("SUB foo 1\r\nSUB bar 2\r\nSUB baz 3\r\nPING\r\n")
	l, _ := cr.ReadString('\n')

	if !strings.HasPrefix(l, "-ERR ") {
		t.Fatalf("Expected an error")
	}
	if !strings.Contains(l, "maximum subscriptions exceeded") {
		t.Fatalf("Expected an ERR for max subscriptions exceeded, got: %v", l)
	}
	// Read last PONG so does not hold up test.
	cr.ReadString('\n')
}

func TestJWTAccountLimitsMaxPayload(t *testing.T) {
	fooAC := newJWTTestAccountClaims()
	fooAC.Limits.Payload = 8
	s, fooKP, c, _ := setupJWTTestWitAccountClaims(t, fooAC, "+OK")
	defer s.Shutdown()
	defer c.close()

	fooPub, _ := fooKP.PublicKey()

	// Create a client.
	c, cr, cs := createClient(t, s, fooKP)
	defer c.close()

	c.parseAsync(cs)
	expectPong(t, cr)

	// Check to make sure we have the limit set.
	// Account first
	fooAcc, _ := s.LookupAccount(fooPub)
	fooAcc.mu.RLock()
	if fooAcc.mpay != 8 {
		fooAcc.mu.RUnlock()
		t.Fatalf("Expected account to have mpay of 8, got %d", fooAcc.mpay)
	}
	fooAcc.mu.RUnlock()
	// Now test that the client has limits too.
	c.mu.Lock()
	if c.mpay != 8 {
		c.mu.Unlock()
		t.Fatalf("Expected client to have mpay of 10, got %d", c.mpay)
	}
	c.mu.Unlock()

	c.parseAsync("PUB foo 4\r\nXXXX\r\nPING\r\n")
	expectPong(t, cr)

	c.parseAsync("PUB foo 10\r\nXXXXXXXXXX\r\nPING\r\n")
	l, _ := cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR ") {
		t.Fatalf("Expected an error")
	}
	if !strings.Contains(l, "Maximum Payload") {
		t.Fatalf("Expected an ERR for max payload violation, got: %v", l)
	}
}

func TestJWTAccountLimitsMaxPayloadButServerOverrides(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	// override with server setting of 4.
	opts := s.getOpts()
	opts.MaxPayload = 4

	okp, _ := nkeys.FromSeed(oSeed)

	// Create accounts and imports/exports.
	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)
	fooAC.Limits.Payload = 8
	fooJWT, err := fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, fooPub, fooJWT)

	// Create a client.
	c, cr, cs := createClient(t, s, fooKP)
	defer c.close()

	c.parseAsync(cs)
	expectPong(t, cr)

	c.parseAsync("PUB foo 6\r\nXXXXXX\r\nPING\r\n")
	l, _ := cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR ") {
		t.Fatalf("Expected an error")
	}
	if !strings.Contains(l, "Maximum Payload") {
		t.Fatalf("Expected an ERR for max payload violation, got: %v", l)
	}
}

func TestJWTAccountLimitsMaxConns(t *testing.T) {
	fooAC := newJWTTestAccountClaims()
	fooAC.Limits.Conn = 8
	s, fooKP, c, _ := setupJWTTestWitAccountClaims(t, fooAC, "+OK")
	defer s.Shutdown()
	defer c.close()

	newClient := func(expPre string) *testAsyncClient {
		t.Helper()
		// Create a client.
		c, cr, cs := createClient(t, s, fooKP)
		c.parseAsync(cs)
		l, _ := cr.ReadString('\n')
		if !strings.HasPrefix(l, expPre) {
			t.Fatalf("Expected a response starting with %q, got %q", expPre, l)
		}
		return c
	}

	// A connection is created in setupJWTTestWitAccountClaims(), so limit
	// to 7 here (8 total).
	for i := 0; i < 7; i++ {
		c := newClient("PONG")
		defer c.close()
	}
	// Now this one should fail.
	c = newClient("-ERR ")
	c.close()
}

// This will test that we can switch from a public export to a private
// one and back with export claims to make sure the claim update mechanism
// is working properly.
func TestJWTAccountServiceImportAuthSwitch(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	// Create accounts and imports/exports.
	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)
	serviceExport := &jwt.Export{Subject: "ngs.usage.*", Type: jwt.Service}
	fooAC.Exports.Add(serviceExport)
	fooJWT, err := fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, fooPub, fooJWT)

	barKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	barPub, _ := barKP.PublicKey()
	barAC := jwt.NewAccountClaims(barPub)
	serviceImport := &jwt.Import{Account: fooPub, Subject: "ngs.usage", To: "ngs.usage.DEREK", Type: jwt.Service}
	barAC.Imports.Add(serviceImport)
	barJWT, err := barAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, barPub, barJWT)

	// Create a client that will send the request
	ca, cra, csa := createClient(t, s, barKP)
	defer ca.close()
	ca.parseAsync(csa)
	expectPong(t, cra)

	// Create the client that will respond to the requests.
	cb, crb, csb := createClient(t, s, fooKP)
	defer cb.close()
	cb.parseAsync(csb)
	expectPong(t, crb)

	// Create Subscriber.
	cb.parseAsync("SUB ngs.usage.* 1\r\nPING\r\n")
	expectPong(t, crb)

	// Send Request
	ca.parseAsync("PUB ngs.usage 2\r\nhi\r\nPING\r\n")
	expectPong(t, cra)

	// We should receive the request mapped into our account. PING needed to flush.
	cb.parseAsync("PING\r\n")
	expectMsg(t, crb, "ngs.usage.DEREK", "hi")

	// Now update to make the export private.
	fooACPrivate := jwt.NewAccountClaims(fooPub)
	serviceExport = &jwt.Export{Subject: "ngs.usage.*", Type: jwt.Service, TokenReq: true}
	fooACPrivate.Exports.Add(serviceExport)
	fooJWTPrivate, err := fooACPrivate.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, fooPub, fooJWTPrivate)
	acc, _ := s.LookupAccount(fooPub)
	s.UpdateAccountClaims(acc, fooACPrivate)

	// Send Another Request
	ca.parseAsync("PUB ngs.usage 2\r\nhi\r\nPING\r\n")
	expectPong(t, cra)

	// We should not receive the request this time.
	cb.parseAsync("PING\r\n")
	expectPong(t, crb)

	// Now put it back again to public and make sure it works again.
	addAccountToMemResolver(s, fooPub, fooJWT)
	s.UpdateAccountClaims(acc, fooAC)

	// Send Request
	ca.parseAsync("PUB ngs.usage 2\r\nhi\r\nPING\r\n")
	expectPong(t, cra)

	// We should receive the request mapped into our account. PING needed to flush.
	cb.parseAsync("PING\r\n")
	expectMsg(t, crb, "ngs.usage.DEREK", "hi")
}

func TestJWTAccountServiceImportExpires(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	// Create accounts and imports/exports.
	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)
	serviceExport := &jwt.Export{Subject: "foo", Type: jwt.Service}

	fooAC.Exports.Add(serviceExport)
	fooJWT, err := fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, fooPub, fooJWT)

	barKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	barPub, _ := barKP.PublicKey()
	barAC := jwt.NewAccountClaims(barPub)
	serviceImport := &jwt.Import{Account: fooPub, Subject: "foo", Type: jwt.Service}

	barAC.Imports.Add(serviceImport)
	barJWT, err := barAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, barPub, barJWT)

	// Create a client that will send the request
	ca, cra, csa := createClient(t, s, barKP)
	defer ca.close()
	ca.parseAsync(csa)
	expectPong(t, cra)

	// Create the client that will respond to the requests.
	cb, crb, csb := createClient(t, s, fooKP)
	defer cb.close()
	cb.parseAsync(csb)
	expectPong(t, crb)

	// Create Subscriber.
	cb.parseAsync("SUB foo 1\r\nPING\r\n")
	expectPong(t, crb)

	// Send Request
	ca.parseAsync("PUB foo 2\r\nhi\r\nPING\r\n")
	expectPong(t, cra)

	// We should receive the request. PING needed to flush.
	cb.parseAsync("PING\r\n")
	expectMsg(t, crb, "foo", "hi")

	// Now update the exported service to require auth.
	fooAC = jwt.NewAccountClaims(fooPub)
	serviceExport = &jwt.Export{Subject: "foo", Type: jwt.Service, TokenReq: true}

	fooAC.Exports.Add(serviceExport)
	fooJWT, err = fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, fooPub, fooJWT)
	acc, _ := s.LookupAccount(fooPub)
	s.UpdateAccountClaims(acc, fooAC)

	// Send Another Request
	ca.parseAsync("PUB foo 2\r\nhi\r\nPING\r\n")
	expectPong(t, cra)

	// We should not receive the request this time.
	cb.parseAsync("PING\r\n")
	expectPong(t, crb)

	// Now get an activation token such that it will work, but will expire.
	barAC = jwt.NewAccountClaims(barPub)
	serviceImport = &jwt.Import{Account: fooPub, Subject: "foo", Type: jwt.Service}

	now := time.Now()
	activation := jwt.NewActivationClaims(barPub)
	activation.ImportSubject = "foo"
	activation.ImportType = jwt.Service
	activation.IssuedAt = now.Add(-10 * time.Second).Unix()
	activation.Expires = now.Add(time.Second).Round(time.Second).Unix()
	actJWT, err := activation.Encode(fooKP)
	if err != nil {
		t.Fatalf("Error generating activation token: %v", err)
	}
	serviceImport.Token = actJWT

	barAC.Imports.Add(serviceImport)
	barJWT, err = barAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, barPub, barJWT)
	acc, _ = s.LookupAccount(barPub)
	s.UpdateAccountClaims(acc, barAC)

	// Now it should work again.
	// Send Another Request
	ca.parseAsync("PUB foo 3\r\nhi2\r\nPING\r\n")
	expectPong(t, cra)

	// We should receive the request. PING needed to flush.
	cb.parseAsync("PING\r\n")
	expectMsg(t, crb, "foo", "hi2")

	// Now wait for it to expire, then retry.
	waitTime := time.Duration(activation.Expires-time.Now().Unix()) * time.Second
	time.Sleep(waitTime + 250*time.Millisecond)

	// Send Another Request
	ca.parseAsync("PUB foo 3\r\nhi3\r\nPING\r\n")
	expectPong(t, cra)

	// We should NOT receive the request. PING needed to flush.
	cb.parseAsync("PING\r\n")
	expectPong(t, crb)
}

func TestJWTAccountURLResolver(t *testing.T) {
	for _, test := range []struct {
		name   string
		useTLS bool
	}{
		{"plain", false},
		{"tls", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			kp, _ := nkeys.FromSeed(oSeed)
			akp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
			apub, _ := akp.PublicKey()
			nac := jwt.NewAccountClaims(apub)
			ajwt, err := nac.Encode(kp)
			if err != nil {
				t.Fatalf("Error generating account JWT: %v", err)
			}

			hf := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Write([]byte(ajwt))
			})
			var ts *httptest.Server
			if test.useTLS {
				tc := &TLSConfigOpts{
					CertFile: "../test/configs/certs/server-cert.pem",
					KeyFile:  "../test/configs/certs/server-key.pem",
					CaFile:   "../test/configs/certs/ca.pem",
				}
				tlsConfig, err := GenTLSConfig(tc)
				if err != nil {
					t.Fatalf("Error generating tls config: %v", err)
				}
				ts = httptest.NewUnstartedServer(hf)
				ts.TLS = tlsConfig
				ts.StartTLS()
			} else {
				ts = httptest.NewServer(hf)
			}
			defer ts.Close()

			confTemplate := `
				operator: %s
				listen: 127.0.0.1:-1
				resolver: URL("%s/ngs/v1/accounts/jwt/")
				resolver_tls {
					cert_file: "../test/configs/certs/client-cert.pem"
					key_file: "../test/configs/certs/client-key.pem"
					ca_file: "../test/configs/certs/ca.pem"
				}
			`
			conf := createConfFile(t, []byte(fmt.Sprintf(confTemplate, ojwt, ts.URL)))

			s, opts := RunServerWithConfig(conf)
			pub, _ := kp.PublicKey()
			opts.TrustedKeys = []string{pub}
			defer s.Shutdown()

			acc, _ := s.LookupAccount(apub)
			if acc == nil {
				t.Fatalf("Expected to receive an account")
			}
			if acc.Name != apub {
				t.Fatalf("Account name did not match claim key")
			}
		})
	}
}

func TestJWTAccountURLResolverTimeout(t *testing.T) {
	kp, _ := nkeys.FromSeed(oSeed)
	akp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	apub, _ := akp.PublicKey()
	nac := jwt.NewAccountClaims(apub)
	ajwt, err := nac.Encode(kp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	basePath := "/ngs/v1/accounts/jwt/"

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == basePath {
			w.Write([]byte("ok"))
			return
		}
		// Purposely be slow on account lookup.
		time.Sleep(200 * time.Millisecond)
		w.Write([]byte(ajwt))
	}))
	defer ts.Close()

	confTemplate := `
		listen: 127.0.0.1:-1
		resolver: URL("%s%s")
    `
	conf := createConfFile(t, []byte(fmt.Sprintf(confTemplate, ts.URL, basePath)))

	s, opts := RunServerWithConfig(conf)
	pub, _ := kp.PublicKey()
	opts.TrustedKeys = []string{pub}
	defer s.Shutdown()

	// Lower default timeout to speed-up test
	s.AccountResolver().(*URLAccResolver).c.Timeout = 50 * time.Millisecond

	acc, _ := s.LookupAccount(apub)
	if acc != nil {
		t.Fatalf("Expected to not receive an account due to timeout")
	}
}

func TestJWTAccountURLResolverNoFetchOnReload(t *testing.T) {
	kp, _ := nkeys.FromSeed(oSeed)
	akp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	apub, _ := akp.PublicKey()
	nac := jwt.NewAccountClaims(apub)
	ajwt, err := nac.Encode(kp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(ajwt))
	}))
	defer ts.Close()

	confTemplate := `
		operator: %s
		listen: 127.0.0.1:-1
		resolver: URL("%s/ngs/v1/accounts/jwt/")
    `
	conf := createConfFile(t, []byte(fmt.Sprintf(confTemplate, ojwt, ts.URL)))

	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()

	acc, _ := s.LookupAccount(apub)
	if acc == nil {
		t.Fatalf("Expected to receive an account")
	}

	// Reload would produce a DATA race during the DeepEqual check for the account resolver,
	// so close the current one and we will create a new one that keeps track of fetch calls.
	ts.Close()

	fetch := int32(0)
	ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&fetch, 1)
		w.Write([]byte(ajwt))
	}))
	defer ts.Close()

	changeCurrentConfigContentWithNewContent(t, conf, []byte(fmt.Sprintf(confTemplate, ojwt, ts.URL)))

	if err := s.Reload(); err != nil {
		t.Fatalf("Error on reload: %v", err)
	}
	if atomic.LoadInt32(&fetch) != 0 {
		t.Fatalf("Fetch invoked during reload")
	}

	// Now stop the resolver and make sure that on startup, we report URL resolver failure
	s.Shutdown()
	s = nil
	ts.Close()

	opts := LoadConfig(conf)
	if s, err := NewServer(opts); err == nil || !strings.Contains(err.Error(), "could not fetch") {
		if s != nil {
			s.Shutdown()
		}
		t.Fatalf("Expected error regarding account resolver, got %v", err)
	}
}

func TestJWTAccountURLResolverFetchFailureInServer1(t *testing.T) {
	const subj = "test"
	const crossAccSubj = "test"
	// Create Exporting Account
	expkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	exppub, _ := expkp.PublicKey()
	expac := jwt.NewAccountClaims(exppub)
	expac.Exports.Add(&jwt.Export{
		Subject: crossAccSubj,
		Type:    jwt.Stream,
	})
	expjwt, err := expac.Encode(oKp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	// Create importing Account
	impkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	imppub, _ := impkp.PublicKey()
	impac := jwt.NewAccountClaims(imppub)
	impac.Imports.Add(&jwt.Import{
		Account: exppub,
		Subject: crossAccSubj,
		Type:    jwt.Stream,
	})
	impjwt, err := impac.Encode(oKp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	// Simulate an account server that drops the first request to exppub
	chanImpA := make(chan struct{}, 10)
	defer close(chanImpA)
	chanExpS := make(chan struct{}, 10)
	defer close(chanExpS)
	chanExpF := make(chan struct{}, 1)
	defer close(chanExpF)
	failureCnt := int32(0)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/A/" {
			// Server startup
			w.Write(nil)
			chanImpA <- struct{}{}
		} else if r.URL.Path == "/A/"+imppub {
			w.Write([]byte(impjwt))
			chanImpA <- struct{}{}
		} else if r.URL.Path == "/A/"+exppub {
			if atomic.AddInt32(&failureCnt, 1) <= 1 {
				// skip the write to simulate the failure
				chanExpF <- struct{}{}
			} else {
				w.Write([]byte(expjwt))
				chanExpS <- struct{}{}
			}
		} else {
			t.Fatal("not expected")
		}
	}))
	defer ts.Close()
	// Create server
	confA := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		resolver: URL("%s/A/")
    `, ojwt, ts.URL)))
	sA := RunServer(LoadConfig(confA))
	defer sA.Shutdown()
	// server observed one fetch on startup
	chanRecv(t, chanImpA, 10*time.Second)
	// Create first client
	ncA := natsConnect(t, sA.ClientURL(), createUserCreds(t, nil, impkp))
	defer ncA.Close()
	// create a test subscription
	subA, err := ncA.SubscribeSync(subj)
	if err != nil {
		t.Fatalf("Expected no error during subscribe: %v", err)
	}
	defer subA.Unsubscribe()
	// Connect of client triggered a fetch of both accounts
	// the fetch for the imported account will fail
	chanRecv(t, chanImpA, 10*time.Second)
	chanRecv(t, chanExpF, 10*time.Second)
	// create second client for user exporting
	ncB := natsConnect(t, sA.ClientURL(), createUserCreds(t, nil, expkp))
	defer ncB.Close()
	chanRecv(t, chanExpS, 10*time.Second)
	// Connect of client triggered another fetch, this time passing
	checkSubInterest(t, sA, imppub, subj, 10*time.Second)
	checkSubInterest(t, sA, exppub, crossAccSubj, 10*time.Second) // Will fail as a result of this issue
}

func TestJWTAccountURLResolverFetchFailurePushReorder(t *testing.T) {
	const subj = "test"
	const crossAccSubj = "test"
	// Create System Account
	syskp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	syspub, _ := syskp.PublicKey()
	sysAc := jwt.NewAccountClaims(syspub)
	sysjwt, err := sysAc.Encode(oKp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	// Create Exporting Account
	expkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	exppub, _ := expkp.PublicKey()
	expac := jwt.NewAccountClaims(exppub)
	expjwt1, err := expac.Encode(oKp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	expac.Exports.Add(&jwt.Export{
		Subject: crossAccSubj,
		Type:    jwt.Stream,
	})
	expjwt2, err := expac.Encode(oKp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	// Create importing Account
	impkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	imppub, _ := impkp.PublicKey()
	impac := jwt.NewAccountClaims(imppub)
	impac.Imports.Add(&jwt.Import{
		Account: exppub,
		Subject: crossAccSubj,
		Type:    jwt.Stream,
	})
	impjwt, err := impac.Encode(oKp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	// Simulate an account server that does not serve the updated jwt for exppub
	chanImpA := make(chan struct{}, 10)
	defer close(chanImpA)
	chanExpS := make(chan struct{}, 10)
	defer close(chanExpS)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/A/" {
			// Server startup
			w.Write(nil)
			chanImpA <- struct{}{}
		} else if r.URL.Path == "/A/"+imppub {
			w.Write([]byte(impjwt))
			chanImpA <- struct{}{}
		} else if r.URL.Path == "/A/"+exppub {
			// respond with jwt that does not have the export
			// this simulates an ordering issue
			w.Write([]byte(expjwt1))
			chanExpS <- struct{}{}
		} else if r.URL.Path == "/A/"+syspub {
			w.Write([]byte(sysjwt))
		} else {
			t.Fatal("not expected")
		}
	}))
	defer ts.Close()
	confA := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		resolver: URL("%s/A/")
		system_account: %s
    `, ojwt, ts.URL, syspub)))
	sA := RunServer(LoadConfig(confA))
	defer sA.Shutdown()
	// server observed one fetch on startup
	chanRecv(t, chanImpA, 10*time.Second)
	// Create first client
	ncA := natsConnect(t, sA.ClientURL(), createUserCreds(t, nil, impkp))
	defer ncA.Close()
	// create a test subscription
	subA, err := ncA.SubscribeSync(subj)
	if err != nil {
		t.Fatalf("Expected no error during subscribe: %v", err)
	}
	defer subA.Unsubscribe()
	// Connect of client triggered a fetch of both accounts
	// the fetch for the imported account will fail
	chanRecv(t, chanImpA, 10*time.Second)
	chanRecv(t, chanExpS, 10*time.Second)
	// create second client for user exporting
	ncB := natsConnect(t, sA.ClientURL(), createUserCreds(t, nil, expkp))
	defer ncB.Close()
	// update expjwt2, this will correct the import issue
	sysc := natsConnect(t, sA.ClientURL(), createUserCreds(t, nil, syskp))
	defer sysc.Close()
	natsPub(t, sysc, fmt.Sprintf(accUpdateEventSubjNew, exppub), []byte(expjwt2))
	sysc.Flush()
	// updating expjwt should cause this to pass
	checkSubInterest(t, sA, imppub, subj, 10*time.Second)
	checkSubInterest(t, sA, exppub, crossAccSubj, 10*time.Second) // Will fail as a result of this issue
}

type captureDebugLogger struct {
	DummyLogger
	dbgCh chan string
}

func (l *captureDebugLogger) Debugf(format string, v ...any) {
	select {
	case l.dbgCh <- fmt.Sprintf(format, v...):
	default:
	}
}

func TestJWTAccountURLResolverPermanentFetchFailure(t *testing.T) {
	const crossAccSubj = "test"
	expkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	exppub, _ := expkp.PublicKey()
	impkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	imppub, _ := impkp.PublicKey()
	// Create System Account
	syskp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	syspub, _ := syskp.PublicKey()
	sysAc := jwt.NewAccountClaims(syspub)
	sysjwt, err := sysAc.Encode(oKp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	// Create 2 Accounts. Each importing from the other, but NO matching export
	expac := jwt.NewAccountClaims(exppub)
	expac.Imports.Add(&jwt.Import{
		Account: imppub,
		Subject: crossAccSubj,
		Type:    jwt.Stream,
	})
	expjwt, err := expac.Encode(oKp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	// Create importing Account
	impac := jwt.NewAccountClaims(imppub)
	impac.Imports.Add(&jwt.Import{
		Account: exppub,
		Subject: crossAccSubj,
		Type:    jwt.Stream,
	})
	impjwt, err := impac.Encode(oKp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	// Simulate an account server that does not serve the updated jwt for exppub
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/A/" {
			// Server startup
			w.Write(nil)
		} else if r.URL.Path == "/A/"+imppub {
			w.Write([]byte(impjwt))
		} else if r.URL.Path == "/A/"+exppub {
			w.Write([]byte(expjwt))
		} else if r.URL.Path == "/A/"+syspub {
			w.Write([]byte(sysjwt))
		} else {
			t.Fatal("not expected")
		}
	}))
	defer ts.Close()
	confA := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		resolver: URL("%s/A/")
		system_account: %s
    `, ojwt, ts.URL, syspub)))
	o := LoadConfig(confA)
	sA := RunServer(o)
	defer sA.Shutdown()
	l := &captureErrorLogger{errCh: make(chan string, 100)} // has enough space to not block
	sA.SetLogger(l, false, false)
	// Create clients
	ncA := natsConnect(t, sA.ClientURL(), createUserCreds(t, nil, impkp))
	defer ncA.Close()
	ncB := natsConnect(t, sA.ClientURL(), createUserCreds(t, nil, expkp))
	defer ncB.Close()
	sysc := natsConnect(t, sA.ClientURL(), createUserCreds(t, nil, syskp))
	defer sysc.Close()
	// push accounts
	natsPub(t, sysc, fmt.Sprintf(accUpdateEventSubjNew, imppub), []byte(impjwt))
	natsPub(t, sysc, fmt.Sprintf(accUpdateEventSubjOld, exppub), []byte(expjwt))
	sysc.Flush()
	importErrCnt := 0
	tmr := time.NewTimer(500 * time.Millisecond)
	defer tmr.Stop()
	for {
		select {
		case line := <-l.errCh:
			if strings.HasPrefix(line, "Error adding stream import") {
				importErrCnt++
			}
		case <-tmr.C:
			// connecting and updating, each cause 3 errors (2 + 1 on iteration) + 1 extra fetch
			if importErrCnt != 7 {
				t.Fatalf("Expected 7 import errors, got %d", importErrCnt)
			}
			return
		}
	}
}

func TestJWTAccountURLResolverFetchFailureInCluster(t *testing.T) {
	assertChanLen := func(x int, chans ...chan struct{}) {
		t.Helper()
		for _, c := range chans {
			if len(c) != x {
				t.Fatalf("length of channel is not %d", x)
			}
		}
	}
	const subj = ">"
	const crossAccSubj = "test"
	// Create Exporting Account
	expkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	exppub, _ := expkp.PublicKey()
	expac := jwt.NewAccountClaims(exppub)
	expac.Exports.Add(&jwt.Export{
		Subject: crossAccSubj,
		Type:    jwt.Stream,
	})
	expjwt, err := expac.Encode(oKp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	// Create importing Account
	impkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	imppub, _ := impkp.PublicKey()
	impac := jwt.NewAccountClaims(imppub)
	impac.Imports.Add(&jwt.Import{
		Account: exppub,
		Subject: crossAccSubj,
		Type:    jwt.Stream,
	})
	impac.Exports.Add(&jwt.Export{
		Subject: "srvc",
		Type:    jwt.Service,
	})
	impjwt, err := impac.Encode(oKp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	// Create User
	nkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	uSeed, _ := nkp.Seed()
	upub, _ := nkp.PublicKey()
	nuc := newJWTTestUserClaims()
	nuc.Subject = upub
	uJwt, err := nuc.Encode(impkp)
	if err != nil {
		t.Fatalf("Error generating user JWT: %v", err)
	}
	creds := genCredsFile(t, uJwt, uSeed)
	// Simulate an account server that drops the first request to /B/acc
	chanImpA := make(chan struct{}, 4)
	defer close(chanImpA)
	chanImpB := make(chan struct{}, 4)
	defer close(chanImpB)
	chanExpA := make(chan struct{}, 4)
	defer close(chanExpA)
	chanExpB := make(chan struct{}, 4)
	defer close(chanExpB)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/A/" {
			// Server A startup
			w.Write(nil)
			chanImpA <- struct{}{}
		} else if r.URL.Path == "/B/" {
			// Server B startup
			w.Write(nil)
			chanImpB <- struct{}{}
		} else if r.URL.Path == "/A/"+imppub {
			// First Client connecting to Server A
			w.Write([]byte(impjwt))
			chanImpA <- struct{}{}
		} else if r.URL.Path == "/B/"+imppub {
			// Second Client connecting to Server B
			w.Write([]byte(impjwt))
			chanImpB <- struct{}{}
		} else if r.URL.Path == "/A/"+exppub {
			// First Client connecting to Server A
			w.Write([]byte(expjwt))
			chanExpA <- struct{}{}
		} else if r.URL.Path == "/B/"+exppub {
			// Second Client connecting to Server B
			w.Write([]byte(expjwt))
			chanExpB <- struct{}{}
		} else {
			t.Fatal("not expected")
		}
	}))
	defer ts.Close()
	// Create seed server A
	confA := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		resolver: URL("%s/A/")
		cluster {
			name: clust
			no_advertise: true
			listen: 127.0.0.1:-1
		}
    `, ojwt, ts.URL)))
	sA := RunServer(LoadConfig(confA))
	defer sA.Shutdown()
	// Create Server B (using no_advertise to prevent failover)
	confB := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		resolver: URL("%s/B/")
		cluster {
			name: clust
			no_advertise: true
			listen: 127.0.0.1:-1
			routes [
				nats-route://127.0.0.1:%d
			]
		}
    `, ojwt, ts.URL, sA.opts.Cluster.Port)))
	sB := RunServer(LoadConfig(confB))
	defer sB.Shutdown()
	// startup cluster
	checkClusterFormed(t, sA, sB)
	// Both server observed one fetch on startup
	chanRecv(t, chanImpA, 10*time.Second)
	chanRecv(t, chanImpB, 10*time.Second)
	assertChanLen(0, chanImpA, chanImpB, chanExpA, chanExpB)
	// Create first client, directly connects to A
	urlA := fmt.Sprintf("nats://%s:%d", sA.opts.Host, sA.opts.Port)
	ncA, err := nats.Connect(urlA, nats.UserCredentials(creds),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				t.Fatal("error not expected in this test", err)
			}
		}),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			t.Fatal("error not expected in this test", err)
		}),
	)
	if err != nil {
		t.Fatalf("Expected to connect, got %v %s", err, urlA)
	}
	defer ncA.Close()
	// create a test subscription
	subA, err := ncA.SubscribeSync(subj)
	if err != nil {
		t.Fatalf("Expected no error during subscribe: %v", err)
	}
	defer subA.Unsubscribe()
	// Connect of client triggered a fetch by Server A
	chanRecv(t, chanImpA, 10*time.Second)
	chanRecv(t, chanExpA, 10*time.Second)
	assertChanLen(0, chanImpA, chanImpB, chanExpA, chanExpB)
	//time.Sleep(10 * time.Second)
	// create second client, directly connect to B
	urlB := fmt.Sprintf("nats://%s:%d", sB.opts.Host, sB.opts.Port)
	ncB, err := nats.Connect(urlB, nats.UserCredentials(creds), nats.NoReconnect())
	if err != nil {
		t.Fatalf("Expected to connect, got %v %s", err, urlB)
	}
	defer ncB.Close()
	// Connect of client triggered a fetch by Server B
	chanRecv(t, chanImpB, 10*time.Second)
	chanRecv(t, chanExpB, 10*time.Second)
	assertChanLen(0, chanImpA, chanImpB, chanExpA, chanExpB)
	checkClusterFormed(t, sA, sB)
	// the route subscription was lost due to the failed fetch
	// Now we test if some recover mechanism is in play
	checkSubInterest(t, sB, imppub, subj, 10*time.Second)         // Will fail as a result of this issue
	checkSubInterest(t, sB, exppub, crossAccSubj, 10*time.Second) // Will fail as a result of this issue
	if err := ncB.Publish(subj, []byte("msg")); err != nil {
		t.Fatalf("Expected to publish %v", err)
	}
	// expect the message from B to flow to A
	if m, err := subA.NextMsg(10 * time.Second); err != nil {
		t.Fatalf("Expected to receive a message %v", err)
	} else if string(m.Data) != "msg" {
		t.Fatalf("Expected to receive 'msg', got: %s", string(m.Data))
	}
	assertChanLen(0, chanImpA, chanImpB, chanExpA, chanExpB)
}

func TestJWTAccountURLResolverReturnDifferentOperator(t *testing.T) {
	// Create a valid chain of op/acc/usr using a different operator
	// This is so we can test if the server rejects this chain.
	// Create Operator
	op, _ := nkeys.CreateOperator()
	// Create Account, this account is the one returned by the resolver
	akp, _ := nkeys.CreateAccount()
	apub, _ := akp.PublicKey()
	aid, _ := akp.ID()
	nac := jwt.NewAccountClaims(apub)
	ajwt, err := nac.Encode(op)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	// Create User
	nkp, _ := nkeys.CreateUser()
	uSeed, _ := nkp.Seed()
	upub, _ := nkp.PublicKey()
	nuc := newJWTTestUserClaims()
	nuc.Subject = upub
	uJwt, err := nuc.Encode(akp)
	if err != nil {
		t.Fatalf("Error generating user JWT: %v", err)
	}
	creds := genCredsFile(t, uJwt, uSeed)
	// Simulate an account server that was hijacked/mis configured
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(ajwt))
	}))
	defer ts.Close()
	// Create Server
	confA := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		resolver: URL("%s/A/")
    `, ojwt, ts.URL)))
	sA, _ := RunServerWithConfig(confA)
	defer sA.Shutdown()
	// Create first client, directly connects to A
	urlA := fmt.Sprintf("nats://%s:%d", sA.opts.Host, sA.opts.Port)
	if _, err := nats.Connect(urlA, nats.UserCredentials(creds),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				t.Fatal("error not expected in this test", err)
			}
		}),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			t.Fatal("error not expected in this test", err)
		}),
	); err == nil {
		t.Fatal("Expected connect to fail")
	}
	// Test if the server has the account in memory. (shouldn't)
	if v, ok := sA.accounts.Load(aid); ok {
		t.Fatalf("Expected account to NOT be in memory: %v", v.(*Account))
	}
}

func TestJWTUserSigningKey(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()

	// Check to make sure we would have an authTimer
	if !s.info.AuthRequired {
		t.Fatalf("Expect the server to require auth")
	}

	c, cr, _ := newClientForServer(s)
	defer c.close()
	// Don't send jwt field, should fail.
	c.parseAsync("CONNECT {\"verbose\":true,\"pedantic\":true}\r\nPING\r\n")
	l, _ := cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR ") {
		t.Fatalf("Expected an error")
	}

	okp, _ := nkeys.FromSeed(oSeed)

	// Create an account
	akp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	apub, _ := akp.PublicKey()

	// Create a signing key for the account
	askp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	aspub, _ := askp.PublicKey()

	nac := jwt.NewAccountClaims(apub)
	ajwt, err := nac.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	// Create a client with the account signing key
	c, cr, cs := createClientWithIssuer(t, s, askp, apub)
	defer c.close()

	// PING needed to flush the +OK/-ERR to us.
	// This should fail too since no account resolver is defined.
	c.parseAsync(cs)
	l, _ = cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR ") {
		t.Fatalf("Expected an error")
	}

	// Ok now let's walk through and make sure all is good.
	// We will set the account resolver by hand to a memory resolver.
	buildMemAccResolver(s)
	addAccountToMemResolver(s, apub, ajwt)

	// Create a client with a signing key
	c, cr, cs = createClientWithIssuer(t, s, askp, apub)
	defer c.close()
	// should fail because the signing key is not known
	c.parseAsync(cs)
	l, _ = cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR ") {
		t.Fatalf("Expected an error: %v", l)
	}

	// add a signing key
	nac.SigningKeys.Add(aspub)
	// update the memory resolver
	acc, _ := s.LookupAccount(apub)
	s.UpdateAccountClaims(acc, nac)

	// Create a client with a signing key
	c, cr, cs = createClientWithIssuer(t, s, askp, apub)
	defer c.close()

	// expect this to work
	c.parseAsync(cs)
	l, _ = cr.ReadString('\n')
	if !strings.HasPrefix(l, "PONG") {
		t.Fatalf("Expected a PONG, got %q", l)
	}

	isClosed := func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.isClosed()
	}

	if isClosed() {
		t.Fatal("expected client to be alive")
	}
	// remove the signing key should bounce client
	nac.SigningKeys = nil
	acc, _ = s.LookupAccount(apub)
	s.UpdateAccountClaims(acc, nac)

	if !isClosed() {
		t.Fatal("expected client to be gone")
	}
}

func TestJWTAccountClaimsRefreshSkipsReplacedClaims(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	akp, _ := nkeys.CreateAccount()
	apub, _ := akp.PublicKey()
	ac := jwt.NewAccountClaims(apub)
	snapshotJWT, err := ac.Encode(oKp)
	require_NoError(t, err)
	addAccountToMemResolver(s, apub, snapshotJWT)
	acc, err := s.LookupAccount(apub)
	require_NoError(t, err)
	snapshot, _, err := s.verifyAccountClaims(snapshotJWT)
	require_NoError(t, err)

	// A claim update lands after a reload took its snapshot.
	ac.Exports.Add(&jwt.Export{Subject: "foo", Type: jwt.Stream})
	newerJWT, err := ac.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, s.updateAccountWithClaimJWT(acc, newerJWT))

	// Reapplying the snapshot must not roll the update back.
	require_NoError(t, s.updateAccountClaimsWithRefresh(acc, snapshot, snapshotJWT, false, true))
	acc.mu.RLock()
	claimJWT, exports := acc.claimJWT, len(acc.exports.streams)
	acc.mu.RUnlock()
	require_Equal(t, claimJWT, newerJWT)
	require_Len(t, exports, 1)
}

// Blocks each Fetch of the gated account until it is released, in the order of the calls.
type gatedFetchAccResolver struct {
	AccountResolver
	mu      sync.Mutex
	acc     string
	gated   bool
	gates   []chan struct{}
	blocked chan struct{}
}

func (r *gatedFetchAccResolver) Fetch(name string) (string, error) {
	r.mu.Lock()
	if r.gated && name == r.acc {
		gate := make(chan struct{})
		r.gates = append(r.gates, gate)
		r.mu.Unlock()
		r.blocked <- struct{}{}
		<-gate
	} else {
		r.mu.Unlock()
	}
	return r.AccountResolver.Fetch(name)
}

func (r *gatedFetchAccResolver) release(call int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	close(r.gates[call])
}

func TestJWTAccountClaimsRefreshOverlapsClaimsUpdate(t *testing.T) {
	for _, test := range []struct {
		name            string
		snapshotBefore  bool // the reload took its snapshot before the update started
		updateEndsFirst bool
	}{
		{name: "snapshot before update", snapshotBefore: true},
		{name: "snapshot during update, update ends first", updateEndsFirst: true},
		{name: "snapshot during update, reload ends first"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, missingAcc, _ := NewJwtAccountClaim("missing")
			resolver := &gatedFetchAccResolver{AccountResolver: &MemAccResolver{}, acc: missingAcc, blocked: make(chan struct{}, 2)}
			opPub, err := oKp.PublicKey()
			require_NoError(t, err)
			opts := DefaultOptions()
			opts.TrustedKeys = []string{opPub}
			opts.AccountResolver = resolver
			s := RunServer(opts)
			defer s.Shutdown()

			skp, err := nkeys.CreateAccount()
			require_NoError(t, err)
			skPub, err := skp.PublicKey()
			require_NoError(t, err)

			// The import from the missing account is where a claims update blocks.
			_, apub, ac := NewJwtAccountClaim("acc")
			ac.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "foo.>", Account: missingAcc})
			ac.SigningKeys.Add(skPub)
			snapshotJWT, err := ac.Encode(oKp)
			require_NoError(t, err)
			require_NoError(t, resolver.Store(apub, snapshotJWT))
			acc, err := s.LookupAccount(apub)
			require_NoError(t, err)

			// The update removes the signing key, then blocks while it resolves the import.
			ac.SigningKeys = jwt.SigningKeys{}
			newerJWT, err := ac.Encode(oKp)
			require_NoError(t, err)
			resolver.mu.Lock()
			resolver.gated = true
			resolver.mu.Unlock()
			updated := make(chan error, 1)
			go func() { updated <- s.updateAccountWithClaimJWT(acc, newerJWT) }()
			<-resolver.blocked

			// A reload reapplies the claims it found, unless they were replaced since.
			claimJWT := snapshotJWT
			if !test.snapshotBefore {
				acc.mu.RLock()
				claimJWT = acc.claimJWT
				acc.mu.RUnlock()
				require_Equal(t, claimJWT, newerJWT)
			}
			snapshot, _, err := s.verifyAccountClaims(claimJWT)
			require_NoError(t, err)
			reloaded := make(chan error, 1)
			go func() { reloaded <- s.updateAccountClaimsWithRefresh(acc, snapshot, claimJWT, false, true) }()

			if test.snapshotBefore {
				select {
				case err := <-reloaded:
					require_NoError(t, err)
				case <-resolver.blocked:
					t.Fatal("reload reapplied the replaced claims")
				}
				resolver.release(0)
				require_NoError(t, <-updated)
			} else {
				<-resolver.blocked
				if test.updateEndsFirst {
					resolver.release(0)
					require_NoError(t, <-updated)
					resolver.release(1)
					require_NoError(t, <-reloaded)
				} else {
					resolver.release(1)
					require_NoError(t, <-reloaded)
					resolver.release(0)
					require_NoError(t, <-updated)
				}
			}

			acc.mu.RLock()
			claimJWT = acc.claimJWT
			_, signerValid := acc.hasIssuerNoLock(skPub)
			acc.mu.RUnlock()
			require_Equal(t, claimJWT, newerJWT)
			require_False(t, signerValid)
		})
	}
}

func TestJWTSignerRecheckFailsOnAnySignerChange(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	akp, _ := nkeys.CreateAccount()
	apub, _ := akp.PublicKey()
	sk1, _ := nkeys.CreateAccount()
	sk1Pub, _ := sk1.PublicKey()
	sk2, _ := nkeys.CreateAccount()
	sk2Pub, _ := sk2.PublicKey()

	ac := jwt.NewAccountClaims(apub)
	ac.SigningKeys.Add(sk1Pub)
	ajwt, err := ac.Encode(oKp)
	require_NoError(t, err)
	addAccountToMemResolver(s, apub, ajwt)
	acc, err := s.LookupAccount(apub)
	require_NoError(t, err)

	_, ok, gen := acc.hasIssuerWithGen(sk1Pub)
	require_True(t, ok)

	// A claims update that keeps the signers keeps an in-flight check valid.
	ac.Name = "renamed"
	s.UpdateAccountClaims(acc, ac)
	require_True(t, acc.signersUnchangedSince(gen))

	// Adding a signer fails it, even for a signer that is still valid.
	ac.SigningKeys.Add(sk2Pub)
	s.UpdateAccountClaims(acc, ac)
	_, ok = acc.hasIssuer(sk1Pub)
	require_True(t, ok)
	require_False(t, acc.signersUnchangedSince(gen))

	// And so does changing the scope of a signer.
	_, _, gen = acc.hasIssuerWithGen(sk1Pub)
	scope := jwt.NewUserScope()
	scope.Key = sk1Pub
	ac.SigningKeys.AddScopedSigner(scope)
	s.UpdateAccountClaims(acc, ac)
	require_False(t, acc.signersUnchangedSince(gen))
}

func TestJWTAccountImportSignerRemoved(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	// Exporter keys
	srvKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	srvPK, _ := srvKP.PublicKey()
	srvSignerKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	srvSignerPK, _ := srvSignerKP.PublicKey()

	// Importer keys
	clientKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	clientPK, _ := clientKP.PublicKey()

	createSrvJwt := func(signingKeys ...string) (string, *jwt.AccountClaims) {
		ac := jwt.NewAccountClaims(srvPK)
		ac.SigningKeys.Add(signingKeys...)
		ac.Exports.Add(&jwt.Export{Subject: "foo", Type: jwt.Service, TokenReq: true})
		ac.Exports.Add(&jwt.Export{Subject: "bar", Type: jwt.Stream, TokenReq: true})
		token, err := ac.Encode(okp)
		if err != nil {
			t.Fatalf("Error generating exporter JWT: %v", err)
		}
		return token, ac
	}

	createImportToken := func(sub string, kind jwt.ExportType) string {
		actC := jwt.NewActivationClaims(clientPK)
		actC.IssuerAccount = srvPK
		actC.ImportType = kind
		actC.ImportSubject = jwt.Subject(sub)
		token, err := actC.Encode(srvSignerKP)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}

	createClientJwt := func() string {
		ac := jwt.NewAccountClaims(clientPK)
		ac.Imports.Add(&jwt.Import{Account: srvPK, Subject: "foo", Type: jwt.Service, Token: createImportToken("foo", jwt.Service)})
		ac.Imports.Add(&jwt.Import{Account: srvPK, Subject: "bar", Type: jwt.Stream, Token: createImportToken("bar", jwt.Stream)})
		token, err := ac.Encode(okp)
		if err != nil {
			t.Fatalf("Error generating importer JWT: %v", err)
		}
		return token
	}

	srvJWT, _ := createSrvJwt(srvSignerPK)
	addAccountToMemResolver(s, srvPK, srvJWT)

	clientJWT := createClientJwt()
	addAccountToMemResolver(s, clientPK, clientJWT)

	// Create a client that will send the request
	client, clientReader, clientCS := createClient(t, s, clientKP)
	defer client.close()
	client.parseAsync(clientCS)
	expectPong(t, clientReader)

	checkShadow := func(expected int) {
		t.Helper()
		client.mu.Lock()
		defer client.mu.Unlock()
		sub := client.subs["1"]
		count := 0
		if sub != nil {
			count = len(sub.shadow)
		}
		if count != expected {
			t.Fatalf("Expected shadows to be %d, got %d", expected, count)
		}
	}

	checkShadow(0)
	// Create the client that will respond to the requests.
	srv, srvReader, srvCS := createClient(t, s, srvKP)
	defer srv.close()
	srv.parseAsync(srvCS)
	expectPong(t, srvReader)

	// Create Subscriber.
	srv.parseAsync("SUB foo 1\r\nPING\r\n")
	expectPong(t, srvReader)

	// Send Request
	client.parseAsync("PUB foo 2\r\nhi\r\nPING\r\n")
	expectPong(t, clientReader)

	// We should receive the request. PING needed to flush.
	srv.parseAsync("PING\r\n")
	expectMsg(t, srvReader, "foo", "hi")

	client.parseAsync("SUB bar 1\r\nPING\r\n")
	expectPong(t, clientReader)
	checkShadow(1)

	srv.parseAsync("PUB bar 2\r\nhi\r\nPING\r\n")
	expectPong(t, srvReader)

	// We should receive from stream. PING needed to flush.
	client.parseAsync("PING\r\n")
	expectMsg(t, clientReader, "bar", "hi")

	// Now update the exported service no signer
	srvJWT, srvAC := createSrvJwt()
	addAccountToMemResolver(s, srvPK, srvJWT)
	acc, _ := s.LookupAccount(srvPK)
	s.UpdateAccountClaims(acc, srvAC)

	// Send Another Request
	client.parseAsync("PUB foo 2\r\nhi\r\nPING\r\n")
	expectPong(t, clientReader)

	// We should not receive the request this time.
	srv.parseAsync("PING\r\n")
	expectPong(t, srvReader)

	// Publish on the stream
	srv.parseAsync("PUB bar 2\r\nhi\r\nPING\r\n")
	expectPong(t, srvReader)

	// We should not receive from the stream this time
	client.parseAsync("PING\r\n")
	expectPong(t, clientReader)
	checkShadow(0)
}

// An importing account that gets a new activation token after the exporter
// dropped the key that signed its old one must get its stream import back.
// The exporter's update marks the import invalid and drops the shadow
// subscriptions. The importer's update brings an import for the same account
// and subjects, so it must not be taken as unchanged.
func TestJWTAccountImportSignerReplacedThenReissued(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	srvKP, _ := nkeys.CreateAccount()
	srvPK, _ := srvKP.PublicKey()
	oldSignerKP, _ := nkeys.CreateAccount()
	oldSignerPK, _ := oldSignerKP.PublicKey()
	newSignerKP, _ := nkeys.CreateAccount()
	newSignerPK, _ := newSignerKP.PublicKey()

	clientKP, _ := nkeys.CreateAccount()
	clientPK, _ := clientKP.PublicKey()

	createSrvJwt := func(signingKey string) (string, *jwt.AccountClaims) {
		ac := jwt.NewAccountClaims(srvPK)
		ac.SigningKeys.Add(signingKey)
		ac.Exports.Add(&jwt.Export{Subject: "bar", Type: jwt.Stream, TokenReq: true})
		token, err := ac.Encode(okp)
		require_NoError(t, err)
		return token, ac
	}
	createClientJwt := func(signer nkeys.KeyPair) (string, *jwt.AccountClaims) {
		actC := jwt.NewActivationClaims(clientPK)
		actC.IssuerAccount = srvPK
		actC.ImportType = jwt.Stream
		actC.ImportSubject = "bar"
		act, err := actC.Encode(signer)
		require_NoError(t, err)
		ac := jwt.NewAccountClaims(clientPK)
		ac.Imports.Add(&jwt.Import{Account: srvPK, Subject: "bar", Type: jwt.Stream, Token: act})
		token, err := ac.Encode(okp)
		require_NoError(t, err)
		return token, ac
	}

	srvJWT, _ := createSrvJwt(oldSignerPK)
	addAccountToMemResolver(s, srvPK, srvJWT)
	clientJWT, _ := createClientJwt(oldSignerKP)
	addAccountToMemResolver(s, clientPK, clientJWT)

	client, clientReader, clientCS := createClient(t, s, clientKP)
	defer client.close()
	client.parseAsync(clientCS)
	expectPong(t, clientReader)
	srv, srvReader, srvCS := createClient(t, s, srvKP)
	defer srv.close()
	srv.parseAsync(srvCS)
	expectPong(t, srvReader)

	checkShadow := func(expected int) {
		t.Helper()
		client.mu.Lock()
		defer client.mu.Unlock()
		count := 0
		if sub := client.subs["1"]; sub != nil {
			count = len(sub.shadow)
		}
		if count != expected {
			t.Fatalf("Expected shadows to be %d, got %d", expected, count)
		}
	}
	// Publishes on the stream and checks whether the importer receives it.
	checkStream := func(want bool) {
		t.Helper()
		srv.parseAsync("PUB bar 2\r\nhi\r\nPING\r\n")
		expectPong(t, srvReader)
		client.parseAsync("PING\r\n")
		if want {
			expectMsg(t, clientReader, "bar", "hi")
		} else {
			expectPong(t, clientReader)
		}
	}

	client.parseAsync("SUB bar 1\r\nPING\r\n")
	expectPong(t, clientReader)
	checkShadow(1)
	checkStream(true)

	// The exporter replaces the key that signed the activation token.
	srvJWT, srvAC := createSrvJwt(newSignerPK)
	addAccountToMemResolver(s, srvPK, srvJWT)
	srvAcc, err := s.LookupAccount(srvPK)
	require_NoError(t, err)
	s.UpdateAccountClaims(srvAcc, srvAC)
	checkShadow(0)
	checkStream(false)

	// The importer gets a token signed by the new key.
	clientJWT, clientAC := createClientJwt(newSignerKP)
	addAccountToMemResolver(s, clientPK, clientJWT)
	clientAcc, err := s.LookupAccount(clientPK)
	require_NoError(t, err)
	s.UpdateAccountClaims(clientAcc, clientAC)
	checkShadow(1)
	checkStream(true)
}

func TestJWTAccountImportSignerDeadlock(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	// Exporter keys
	srvKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	srvPK, _ := srvKP.PublicKey()
	srvSignerKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	srvSignerPK, _ := srvSignerKP.PublicKey()

	// Importer keys
	clientKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	clientPK, _ := clientKP.PublicKey()

	createSrvJwt := func(signingKeys ...string) (string, *jwt.AccountClaims) {
		ac := jwt.NewAccountClaims(srvPK)
		ac.SigningKeys.Add(signingKeys...)
		ac.Exports.Add(&jwt.Export{Subject: "foo", Type: jwt.Service, TokenReq: true})
		ac.Exports.Add(&jwt.Export{Subject: "bar", Type: jwt.Stream, TokenReq: true})
		token, err := ac.Encode(okp)
		if err != nil {
			t.Fatalf("Error generating exporter JWT: %v", err)
		}
		return token, ac
	}

	createImportToken := func(sub string, kind jwt.ExportType) string {
		actC := jwt.NewActivationClaims(clientPK)
		actC.IssuerAccount = srvPK
		actC.ImportType = kind
		actC.ImportSubject = jwt.Subject(sub)
		token, err := actC.Encode(srvSignerKP)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}

	createClientJwt := func() string {
		ac := jwt.NewAccountClaims(clientPK)
		ac.Imports.Add(&jwt.Import{Account: srvPK, Subject: "foo", Type: jwt.Service, Token: createImportToken("foo", jwt.Service)})
		ac.Imports.Add(&jwt.Import{Account: srvPK, Subject: "bar", Type: jwt.Stream, Token: createImportToken("bar", jwt.Stream)})
		token, err := ac.Encode(okp)
		if err != nil {
			t.Fatalf("Error generating importer JWT: %v", err)
		}
		return token
	}

	srvJWT, _ := createSrvJwt(srvSignerPK)
	addAccountToMemResolver(s, srvPK, srvJWT)

	clientJWT := createClientJwt()
	addAccountToMemResolver(s, clientPK, clientJWT)

	acc, _ := s.LookupAccount(srvPK)
	// Have a go routine that constantly gets/releases the acc's write lock.
	// There was a bug that could cause AddServiceImportWithClaim to deadlock.
	ch := make(chan bool, 1)
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ch:
				return
			default:
				acc.mu.Lock()
				acc.mu.Unlock()
				time.Sleep(time.Millisecond)
			}
		}
	}()

	// Create a client that will send the request
	client, clientReader, clientCS := createClient(t, s, clientKP)
	defer client.close()
	client.parseAsync(clientCS)
	expectPong(t, clientReader)

	close(ch)
	wg.Wait()
}

func TestJWTAccountImportWrongIssuerAccount(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	l := &captureErrorLogger{errCh: make(chan string, 2)}
	s.SetLogger(l, false, false)

	okp, _ := nkeys.FromSeed(oSeed)

	// Exporter keys
	srvKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	srvPK, _ := srvKP.PublicKey()
	srvSignerKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	srvSignerPK, _ := srvSignerKP.PublicKey()

	// Importer keys
	clientKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	clientPK, _ := clientKP.PublicKey()

	createSrvJwt := func(signingKeys ...string) (string, *jwt.AccountClaims) {
		ac := jwt.NewAccountClaims(srvPK)
		ac.SigningKeys.Add(signingKeys...)
		ac.Exports.Add(&jwt.Export{Subject: "foo", Type: jwt.Service, TokenReq: true})
		ac.Exports.Add(&jwt.Export{Subject: "bar", Type: jwt.Stream, TokenReq: true})
		token, err := ac.Encode(okp)
		if err != nil {
			t.Fatalf("Error generating exporter JWT: %v", err)
		}
		return token, ac
	}

	createImportToken := func(sub string, kind jwt.ExportType) string {
		actC := jwt.NewActivationClaims(clientPK)
		// Reference ourselves, which is wrong.
		actC.IssuerAccount = clientPK
		actC.ImportType = kind
		actC.ImportSubject = jwt.Subject(sub)
		token, err := actC.Encode(srvSignerKP)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}

	createClientJwt := func() string {
		ac := jwt.NewAccountClaims(clientPK)
		ac.Imports.Add(&jwt.Import{Account: srvPK, Subject: "foo", Type: jwt.Service, Token: createImportToken("foo", jwt.Service)})
		ac.Imports.Add(&jwt.Import{Account: srvPK, Subject: "bar", Type: jwt.Stream, Token: createImportToken("bar", jwt.Stream)})
		token, err := ac.Encode(okp)
		if err != nil {
			t.Fatalf("Error generating importer JWT: %v", err)
		}
		return token
	}

	srvJWT, _ := createSrvJwt(srvSignerPK)
	addAccountToMemResolver(s, srvPK, srvJWT)

	clientJWT := createClientJwt()
	addAccountToMemResolver(s, clientPK, clientJWT)

	// Create a client that will send the request
	client, clientReader, clientCS := createClient(t, s, clientKP)
	defer client.close()
	client.parseAsync(clientCS)
	if l, _, err := clientReader.ReadLine(); err != nil {
		t.Fatalf("Expected no Error, got: %v", err)
	} else if !strings.Contains(string(l), "-ERR 'Authorization Violation'") {
		t.Fatalf("Expected Error, got: %v", l)
	}
}

func TestJWTUserRevokedOnAccountUpdate(t *testing.T) {
	nac := newJWTTestAccountClaims()
	s, akp, c, cr := setupJWTTestWitAccountClaims(t, nac, "+OK")
	defer s.Shutdown()
	defer c.close()

	expectPong(t, cr)

	okp, _ := nkeys.FromSeed(oSeed)
	apub, _ := akp.PublicKey()

	c.mu.Lock()
	pub := c.user.Nkey
	c.mu.Unlock()

	// Now revoke the user.
	nac.Revoke(pub)

	ajwt, err := nac.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	// Update the account on the server.
	addAccountToMemResolver(s, apub, ajwt)
	acc, err := s.LookupAccount(apub)
	if err != nil {
		t.Fatalf("Error looking up the account: %v", err)
	}

	// This is simulating a system update for the account claims.
	go s.updateAccountWithClaimJWT(acc, ajwt)

	l, _ := cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR ") {
		t.Fatalf("Expected an error")
	}
	if !strings.Contains(l, "Revoked") {
		t.Fatalf("Expected 'Revoked' to be in the error")
	}
}

func TestJWTUserRevoked(t *testing.T) {
	okp, _ := nkeys.FromSeed(oSeed)

	// Create a new user that we will make sure has been revoked.
	nkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	pub, _ := nkp.PublicKey()
	nuc := jwt.NewUserClaims(pub)

	akp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	apub, _ := akp.PublicKey()
	nac := jwt.NewAccountClaims(apub)
	// Revoke the user right away.
	nac.Revoke(pub)
	ajwt, err := nac.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	// Sign for the user.
	jwt, err := nuc.Encode(akp)
	if err != nil {
		t.Fatalf("Error generating user JWT: %v", err)
	}

	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)
	addAccountToMemResolver(s, apub, ajwt)

	c, cr, l := newClientForServer(s)
	defer c.close()

	// Sign Nonce
	var info nonceInfo
	json.Unmarshal([]byte(l[5:]), &info)
	sigraw, _ := nkp.Sign([]byte(info.Nonce))
	sig := base64.RawURLEncoding.EncodeToString(sigraw)

	// PING needed to flush the +OK/-ERR to us.
	cs := fmt.Sprintf("CONNECT {\"jwt\":%q,\"sig\":\"%s\"}\r\nPING\r\n", jwt, sig)

	c.parseAsync(cs)

	l, _ = cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR ") {
		t.Fatalf("Expected an error")
	}
	if !strings.Contains(l, "Authorization") {
		t.Fatalf("Expected 'Revoked' to be in the error")
	}
}

// Test that an account update that revokes an import authorization cancels the import.
func TestJWTImportTokenRevokedAfter(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	// Create accounts and imports/exports.
	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)

	// Now create Exports.
	export := &jwt.Export{Subject: "foo.private", Type: jwt.Stream, TokenReq: true}

	fooAC.Exports.Add(export)
	fooJWT, err := fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	addAccountToMemResolver(s, fooPub, fooJWT)

	barKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	barPub, _ := barKP.PublicKey()
	barAC := jwt.NewAccountClaims(barPub)
	simport := &jwt.Import{Account: fooPub, Subject: "foo.private", Type: jwt.Stream}

	activation := jwt.NewActivationClaims(barPub)
	activation.ImportSubject = "foo.private"
	activation.ImportType = jwt.Stream
	actJWT, err := activation.Encode(fooKP)
	if err != nil {
		t.Fatalf("Error generating activation token: %v", err)
	}

	simport.Token = actJWT
	barAC.Imports.Add(simport)
	barJWT, err := barAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, barPub, barJWT)

	// Now revoke the export.
	decoded, _ := jwt.DecodeActivationClaims(actJWT)
	export.Revoke(decoded.Subject)

	fooJWT, err = fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	addAccountToMemResolver(s, fooPub, fooJWT)

	fooAcc, _ := s.LookupAccount(fooPub)
	if fooAcc == nil {
		t.Fatalf("Expected to retrieve the account")
	}

	// Now lookup bar account and make sure it was revoked.
	acc, _ := s.LookupAccount(barPub)
	if acc == nil {
		t.Fatalf("Expected to retrieve the account")
	}
	if les := len(acc.imports.streams); les != 0 {
		t.Fatalf("Expected imports streams len of 0, got %d", les)
	}
}

// Test that an account update that revokes an import authorization cancels the import.
func TestJWTImportTokenRevokedBefore(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	// Create accounts and imports/exports.
	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)

	// Now create Exports.
	export := &jwt.Export{Subject: "foo.private", Type: jwt.Stream, TokenReq: true}

	fooAC.Exports.Add(export)

	// Import account
	barKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	barPub, _ := barKP.PublicKey()
	barAC := jwt.NewAccountClaims(barPub)
	simport := &jwt.Import{Account: fooPub, Subject: "foo.private", Type: jwt.Stream}

	activation := jwt.NewActivationClaims(barPub)
	activation.ImportSubject = "foo.private"
	activation.ImportType = jwt.Stream
	actJWT, err := activation.Encode(fooKP)
	if err != nil {
		t.Fatalf("Error generating activation token: %v", err)
	}

	simport.Token = actJWT
	barAC.Imports.Add(simport)

	// Now revoke the export.
	decoded, _ := jwt.DecodeActivationClaims(actJWT)
	export.Revoke(decoded.Subject)

	fooJWT, err := fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	addAccountToMemResolver(s, fooPub, fooJWT)

	barJWT, err := barAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, barPub, barJWT)

	fooAcc, _ := s.LookupAccount(fooPub)
	if fooAcc == nil {
		t.Fatalf("Expected to retrieve the account")
	}

	// Now lookup bar account and make sure it was revoked.
	acc, _ := s.LookupAccount(barPub)
	if acc == nil {
		t.Fatalf("Expected to retrieve the account")
	}
	if les := len(acc.imports.streams); les != 0 {
		t.Fatalf("Expected imports streams len of 0, got %d", les)
	}
}

func TestJWTCircularAccountServiceImport(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	// Create accounts
	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)

	barKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	barPub, _ := barKP.PublicKey()
	barAC := jwt.NewAccountClaims(barPub)

	// Create service export/import for account foo
	serviceExport := &jwt.Export{Subject: "foo", Type: jwt.Service, TokenReq: true}
	serviceImport := &jwt.Import{Account: barPub, Subject: "bar", Type: jwt.Service}

	fooAC.Exports.Add(serviceExport)
	fooAC.Imports.Add(serviceImport)
	fooJWT, err := fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	addAccountToMemResolver(s, fooPub, fooJWT)

	// Create service export/import for account bar
	serviceExport = &jwt.Export{Subject: "bar", Type: jwt.Service, TokenReq: true}
	serviceImport = &jwt.Import{Account: fooPub, Subject: "foo", Type: jwt.Service}

	barAC.Exports.Add(serviceExport)
	barAC.Imports.Add(serviceImport)
	barJWT, err := barAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	addAccountToMemResolver(s, barPub, barJWT)

	c, cr, cs := createClient(t, s, fooKP)
	defer c.close()

	c.parseAsync(cs)
	expectPong(t, cr)

	c.parseAsync("SUB foo 1\r\nPING\r\n")
	expectPong(t, cr)
}

// This test ensures that connected clients are properly evicted
// (no deadlock) if the max conns of an account has been lowered
// and the account is being updated (following expiration during
// a lookup).
func TestJWTAccountLimitsMaxConnsAfterExpired(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	// Create accounts and imports/exports.
	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)
	fooAC.Limits.Conn = 10
	fooJWT, err := fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, fooPub, fooJWT)

	newClient := func(expPre string) *testAsyncClient {
		t.Helper()
		// Create a client.
		c, cr, cs := createClient(t, s, fooKP)
		c.parseAsync(cs)
		l, _ := cr.ReadString('\n')
		if !strings.HasPrefix(l, expPre) {
			t.Fatalf("Expected a response starting with %q, got %q", expPre, l)
		}
		go func() {
			for {
				if _, _, err := cr.ReadLine(); err != nil {
					return
				}
			}
		}()
		return c
	}

	for i := 0; i < 4; i++ {
		c := newClient("PONG")
		defer c.close()
	}

	// We will simulate that the account has expired. When
	// a new client will connect, the server will do a lookup
	// and find the account expired, which then will cause
	// a fetch and a rebuild of the account. Since max conns
	// is now lower, some clients should have been removed.
	acc, _ := s.LookupAccount(fooPub)
	acc.mu.Lock()
	acc.expired.Store(true)
	acc.updated = time.Now().UTC().Add(-2 * time.Second) // work around updating to quickly
	acc.mu.Unlock()

	// Now update with new expiration and max connections lowered to 2
	fooAC.Limits.Conn = 2
	fooJWT, err = fooAC.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}
	addAccountToMemResolver(s, fooPub, fooJWT)

	// Cause the lookup that will detect that account was expired
	// and rebuild it, and kick clients out.
	c := newClient("-ERR ")
	defer c.close()

	acc, _ = s.LookupAccount(fooPub)
	checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
		acc.mu.RLock()
		numClients := len(acc.clients)
		acc.mu.RUnlock()
		if numClients != 2 {
			return fmt.Errorf("Should have 2 clients, got %v", numClients)
		}
		return nil
	})
}

func TestJWTBearerToken(t *testing.T) {
	okp, _ := nkeys.FromSeed(oSeed)
	akp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	apub, _ := akp.PublicKey()
	nac := jwt.NewAccountClaims(apub)
	ajwt, err := nac.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	nkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	pub, _ := nkp.PublicKey()
	nuc := newJWTTestUserClaims()
	nuc.Subject = pub
	// Set bearer token.
	nuc.BearerToken = true
	jwt, err := nuc.Encode(akp)
	if err != nil {
		t.Fatalf("Error generating user JWT: %v", err)
	}

	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)
	addAccountToMemResolver(s, apub, ajwt)

	c, cr, _ := newClientForServer(s)
	defer c.close()

	// Skip nonce signature...

	// PING needed to flush the +OK/-ERR to us.
	cs := fmt.Sprintf("CONNECT {\"jwt\":%q,\"verbose\":true,\"pedantic\":true}\r\nPING\r\n", jwt)
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		c.parse([]byte(cs))
		wg.Done()
	}()
	l, _ := cr.ReadString('\n')
	if !strings.HasPrefix(l, "+OK") {
		t.Fatalf("Expected +OK, got %s", l)
	}
	wg.Wait()
}

func TestJWTBearerWithIssuerSameAsAccountToken(t *testing.T) {
	okp, _ := nkeys.FromSeed(oSeed)
	akp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	apub, _ := akp.PublicKey()
	nac := jwt.NewAccountClaims(apub)
	ajwt, err := nac.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	nkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	pub, _ := nkp.PublicKey()
	nuc := newJWTTestUserClaims()
	// we are setting the issuer account here to trigger verification
	// of the issuer - the account has no signing keys, but the issuer
	// account is set to the public key of the account which should be OK.
	nuc.IssuerAccount = apub
	nuc.Subject = pub
	// Set bearer token.
	nuc.BearerToken = true
	jwt, err := nuc.Encode(akp)
	if err != nil {
		t.Fatalf("Error generating user JWT: %v", err)
	}

	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)
	addAccountToMemResolver(s, apub, ajwt)

	c, cr, _ := newClientForServer(s)
	defer c.close()

	// Skip nonce signature...

	// PING needed to flush the +OK/-ERR to us.
	cs := fmt.Sprintf("CONNECT {\"jwt\":%q,\"verbose\":true,\"pedantic\":true}\r\nPING\r\n", jwt)
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		c.parse([]byte(cs))
		wg.Done()
	}()
	l, _ := cr.ReadString('\n')
	if !strings.HasPrefix(l, "+OK") {
		t.Fatalf("Expected +OK, got %s", l)
	}
	wg.Wait()
}

func TestJWTBearerWithBadIssuerToken(t *testing.T) {
	okp, _ := nkeys.FromSeed(oSeed)
	akp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	apub, _ := akp.PublicKey()
	nac := jwt.NewAccountClaims(apub)
	ajwt, err := nac.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	nkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	pub, _ := nkp.PublicKey()
	nuc := newJWTTestUserClaims()
	bakp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	bapub, _ := bakp.PublicKey()
	nuc.IssuerAccount = bapub
	nuc.Subject = pub
	// Set bearer token.
	nuc.BearerToken = true
	jwt, err := nuc.Encode(akp)
	if err != nil {
		t.Fatalf("Error generating user JWT: %v", err)
	}

	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)
	addAccountToMemResolver(s, apub, ajwt)

	c, cr, _ := newClientForServer(s)
	defer c.close()

	// Skip nonce signature...

	// PING needed to flush the +OK/-ERR to us.
	cs := fmt.Sprintf("CONNECT {\"jwt\":%q,\"verbose\":true,\"pedantic\":true}\r\nPING\r\n", jwt)
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		c.parse([]byte(cs))
		wg.Done()
	}()
	l, _ := cr.ReadString('\n')
	if !strings.HasPrefix(l, "-ERR") {
		t.Fatalf("Expected -ERR, got %s", l)
	}
	wg.Wait()
}

func TestJWTExpiredUserCredentialsRenewal(t *testing.T) {
	createTmpFile := func(t *testing.T, content []byte) string {
		t.Helper()
		conf := createTempFile(t, _EMPTY_)
		fName := conf.Name()
		conf.Close()
		if err := os.WriteFile(fName, content, 0666); err != nil {
			t.Fatalf("Error writing conf file: %v", err)
		}
		return fName
	}
	waitTime := func(ch chan bool, timeout time.Duration) error {
		select {
		case <-ch:
			return nil
		case <-time.After(timeout):
		}
		return errors.New("timeout")
	}

	okp, _ := nkeys.FromSeed(oSeed)
	akp, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	if err != nil {
		t.Fatalf("Error generating account")
	}
	aPub, _ := akp.PublicKey()
	nac := jwt.NewAccountClaims(aPub)
	aJwt, err := nac.Encode(okp)
	if err != nil {
		t.Fatalf("Error generating account JWT: %v", err)
	}

	kp, _ := nkeys.FromSeed(oSeed)
	oPub, _ := kp.PublicKey()
	opts := defaultServerOptions
	opts.TrustedKeys = []string{oPub}
	s := RunServer(&opts)
	if s == nil {
		t.Fatal("Server did not start")
	}
	defer s.Shutdown()
	buildMemAccResolver(s)
	addAccountToMemResolver(s, aPub, aJwt)

	nkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	pub, _ := nkp.PublicKey()
	uSeed, _ := nkp.Seed()
	nuc := newJWTTestUserClaims()
	nuc.Subject = pub
	nuc.Expires = time.Now().Add(time.Second).Unix()
	uJwt, err := nuc.Encode(akp)
	if err != nil {
		t.Fatalf("Error generating user JWT: %v", err)
	}

	creds, err := jwt.FormatUserConfig(uJwt, uSeed)
	if err != nil {
		t.Fatalf("Error encoding credentials: %v", err)
	}
	chainedFile := createTmpFile(t, creds)

	rch := make(chan bool)

	url := fmt.Sprintf("nats://%s:%d", s.opts.Host, s.opts.Port)
	nc, err := nats.Connect(url,
		nats.UserCredentials(chainedFile),
		nats.ReconnectWait(25*time.Millisecond),
		nats.ReconnectJitter(0, 0),
		nats.MaxReconnects(2),
		nats.ErrorHandler(noOpErrHandler),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			rch <- true
		}),
	)
	if err != nil {
		t.Fatalf("Expected to connect, got %v %s", err, url)
	}
	defer nc.Close()

	// Place new credentials underneath.
	nuc.Expires = time.Now().Add(30 * time.Second).Unix()
	uJwt, err = nuc.Encode(akp)
	if err != nil {
		t.Fatalf("Error encoding user jwt: %v", err)
	}
	creds, err = jwt.FormatUserConfig(uJwt, uSeed)
	if err != nil {
		t.Fatalf("Error encoding credentials: %v", err)
	}
	if err := os.WriteFile(chainedFile, creds, 0666); err != nil {
		t.Fatalf("Error writing conf file: %v", err)
	}

	// Make sure we get disconnected and reconnected first.
	if err := waitTime(rch, 2*time.Second); err != nil {
		t.Fatal("Should have reconnected.")
	}

	// We should not have been closed.
	if nc.IsClosed() {
		t.Fatal("Got disconnected when we should have reconnected.")
	}

	// Check that we clear the lastErr that can cause the disconnect.
	// Our reconnect CB will happen before the clear. So check after a bit.
	time.Sleep(50 * time.Millisecond)
	if nc.LastError() != nil {
		t.Fatalf("Expected lastErr to be cleared, got %q", nc.LastError())
	}
}

func updateJwt(t *testing.T, url string, creds string, jwt string, respCnt int) int {
	t.Helper()
	require_NextMsg := func(sub *nats.Subscription) bool {
		t.Helper()
		msg := natsNexMsg(t, sub, time.Second)
		content := make(map[string]any)
		json.Unmarshal(msg.Data, &content)
		if _, ok := content["data"]; ok {
			return true
		}
		return false
	}
	c := natsConnect(t, url, pqUserCredentials(t, creds),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				t.Fatal("error not expected in this test", err)
			}
		}),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			t.Fatal("error not expected in this test", err)
		}),
	)
	defer c.Close()
	resp := c.NewRespInbox()
	sub := natsSubSync(t, c, resp)
	err := sub.AutoUnsubscribe(respCnt)
	require_NoError(t, err)
	require_NoError(t, c.PublishRequest(accClaimsReqSubj, resp, []byte(jwt)))
	passCnt := 0
	for i := 0; i < respCnt; i++ {
		if require_NextMsg(sub) {
			passCnt++
		}
	}
	return passCnt
}

func require_JWTAbsent(t *testing.T, dir string, pub string) {
	t.Helper()
	_, err := os.Stat(filepath.Join(dir, pub+".jwt"))
	require_Error(t, err)
	require_True(t, os.IsNotExist(err))
}

func require_JWTPresent(t *testing.T, dir string, pub string) {
	t.Helper()
	_, err := os.Stat(filepath.Join(dir, pub+".jwt"))
	require_NoError(t, err)
}

func require_JWTEqual(t *testing.T, dir string, pub string, jwt string) {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(dir, pub+".jwt"))
	require_NoError(t, err)
	require_Equal(t, string(content), jwt)
}

func createTempFile(t testing.TB, prefix string) *os.File {
	t.Helper()
	tempDir := t.TempDir()
	f, err := os.CreateTemp(tempDir, prefix)
	require_NoError(t, err)
	return f
}

func removeDir(t testing.TB, dir string) {
	t.Helper()
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
}

func removeFile(t testing.TB, p string) {
	t.Helper()
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
}

func writeJWT(t *testing.T, dir string, pub string, jwt string) {
	t.Helper()
	err := os.WriteFile(filepath.Join(dir, pub+".jwt"), []byte(jwt), 0644)
	require_NoError(t, err)
}

func TestJWTAccountNATSResolverFetch(t *testing.T) {
	origEventsHBInterval := eventsHBInterval
	eventsHBInterval = 50 * time.Millisecond // speed up eventing
	defer func() { eventsHBInterval = origEventsHBInterval }()
	require_NoLocalOrRemoteConnections := func(account string, srvs ...*Server) {
		t.Helper()
		for _, srv := range srvs {
			if acc, ok := srv.accounts.Load(account); ok {
				checkAccClientsCount(t, acc.(*Account), 0)
			}
		}
	}
	// After each connection check, require_XConnection and connect assures that
	// listed server have no connections for the account used
	require_1Connection := func(url, creds, acc string, srvs ...*Server) {
		t.Helper()
		func() {
			t.Helper()
			c := natsConnect(t, url, nats.UserCredentials(creds))
			defer c.Close()
			if _, err := nats.Connect(url, nats.UserCredentials(creds)); err == nil {
				t.Fatal("Second connection was supposed to fail due to limits")
			} else if !strings.Contains(err.Error(), ErrTooManyAccountConnections.Error()) {
				t.Fatal("Second connection was supposed to fail with too many conns")
			}
		}()
		require_NoLocalOrRemoteConnections(acc, srvs...)
	}
	require_2Connection := func(url, creds, acc string, srvs ...*Server) {
		t.Helper()
		func() {
			t.Helper()
			c1 := natsConnect(t, url, nats.UserCredentials(creds))
			defer c1.Close()
			c2 := natsConnect(t, url, nats.UserCredentials(creds))
			defer c2.Close()
			if _, err := nats.Connect(url, nats.UserCredentials(creds)); err == nil {
				t.Fatal("Third connection was supposed to fail due to limits")
			} else if !strings.Contains(err.Error(), ErrTooManyAccountConnections.Error()) {
				t.Fatal("Third connection was supposed to fail with too many conns")
			}
		}()
		require_NoLocalOrRemoteConnections(acc, srvs...)
	}
	connect := func(url string, credsfile string, acc string, srvs ...*Server) {
		t.Helper()
		nc := natsConnect(t, url, nats.UserCredentials(credsfile), nats.Timeout(5*time.Second))
		nc.Close()
		require_NoLocalOrRemoteConnections(acc, srvs...)
	}
	createAccountAndUser := func(limit bool, done chan struct{}, pubKey, jwt1, jwt2, creds *string) {
		t.Helper()
		kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
		*pubKey, _ = kp.PublicKey()
		claim := jwt.NewAccountClaims(*pubKey)
		if limit {
			claim.Limits.Conn = 1
		}
		var err error
		*jwt1, err = claim.Encode(oKp)
		require_NoError(t, err)
		// need to assure that create time differs (resolution is sec)
		time.Sleep(time.Millisecond * 1100)
		// create updated claim allowing more connections
		if limit {
			claim.Limits.Conn = 2
		}
		*jwt2, err = claim.Encode(oKp)
		require_NoError(t, err)
		ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
		seed, _ := ukp.Seed()
		upub, _ := ukp.PublicKey()
		uclaim := newJWTTestUserClaims()
		uclaim.Subject = upub
		ujwt, err := uclaim.Encode(kp)
		require_NoError(t, err)
		*creds = genCredsFile(t, ujwt, seed)
		done <- struct{}{}
	}
	// Create Accounts and corresponding user creds. Do so concurrently to speed up the test
	doneChan := make(chan struct{}, 5)
	defer close(doneChan)
	var syspub, sysjwt, dummy1, sysCreds string
	go createAccountAndUser(false, doneChan, &syspub, &sysjwt, &dummy1, &sysCreds)
	var apub, ajwt1, ajwt2, aCreds string
	go createAccountAndUser(true, doneChan, &apub, &ajwt1, &ajwt2, &aCreds)
	var bpub, bjwt1, bjwt2, bCreds string
	go createAccountAndUser(true, doneChan, &bpub, &bjwt1, &bjwt2, &bCreds)
	var cpub, cjwt1, cjwt2, cCreds string
	go createAccountAndUser(true, doneChan, &cpub, &cjwt1, &cjwt2, &cCreds)
	var dpub, djwt1, dummy2, dCreds string // extra user used later in the test in order to test limits
	go createAccountAndUser(true, doneChan, &dpub, &djwt1, &dummy2, &dCreds)
	for i := 0; i < cap(doneChan); i++ {
		<-doneChan
	}
	// Create one directory for each server
	dirA := t.TempDir()
	dirB := t.TempDir()
	dirC := t.TempDir()
	// simulate a restart of the server by storing files in them
	// Server A/B will completely sync, so after startup each server
	// will contain the union off all stored/configured jwt
	// Server C will send out lookup requests for jwt it does not store itself
	writeJWT(t, dirA, apub, ajwt1)
	writeJWT(t, dirB, bpub, bjwt1)
	writeJWT(t, dirC, cpub, cjwt1)
	// Create seed server A (using no_advertise to prevent fail over)
	confA := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		server_name: srv-A
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
			interval: "200ms"
			limit: 4
		}
		resolver_preload: {
			%s: %s
		}
		cluster {
			name: clust
			listen: 127.0.0.1:-1
			no_advertise: true
		}
    `, ojwt, syspub, dirA, cpub, cjwt1)))
	sA, _ := RunServerWithConfig(confA)
	defer sA.Shutdown()
	// during startup resolver_preload causes the directory to contain data
	require_JWTPresent(t, dirA, cpub)
	// Create Server B (using no_advertise to prevent fail over)
	confB := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		server_name: srv-B
		operator: %s
		system_account: %s
		resolver: {
			type: full

			dir: '%s'
			interval: "200ms"
			limit: 4
		}
		cluster {
			name: clust
			listen: 127.0.0.1:-1
			no_advertise: true
			routes [
				nats-route://127.0.0.1:%d
			]
		}
    `, ojwt, syspub, dirB, sA.opts.Cluster.Port)))
	sB, _ := RunServerWithConfig(confB)
	defer sB.Shutdown()
	// Create Server C (using no_advertise to prevent fail over)
	fmtC := `
		listen: 127.0.0.1:-1
		server_name: srv-C
		operator: %s
		system_account: %s
		resolver: {
			type: cache
			dir: '%s'
			ttl: "%dms"
			limit: 4
		}
		cluster {
			name: clust
			listen: 127.0.0.1:-1
			no_advertise: true
			routes [
				nats-route://127.0.0.1:%d
			]
		}
    `
	confClongTTL := createConfFile(t, []byte(fmt.Sprintf(fmtC, ojwt, syspub, dirC, 10000, sA.opts.Cluster.Port)))
	confCshortTTL := createConfFile(t, []byte(fmt.Sprintf(fmtC, ojwt, syspub, dirC, 1000, sA.opts.Cluster.Port)))
	sC, _ := RunServerWithConfig(confClongTTL) // use long ttl to assure it is not kicking
	defer sC.Shutdown()
	// startup cluster
	checkClusterFormed(t, sA, sB, sC)
	time.Sleep(500 * time.Millisecond) // wait for the protocol to converge
	// Check all accounts
	require_JWTPresent(t, dirA, apub) // was already present on startup
	require_JWTPresent(t, dirB, apub) // was copied from server A
	require_JWTAbsent(t, dirC, apub)
	require_JWTPresent(t, dirA, bpub) // was copied from server B
	require_JWTPresent(t, dirB, bpub) // was already present on startup
	require_JWTAbsent(t, dirC, bpub)
	require_JWTPresent(t, dirA, cpub) // was present in preload
	require_JWTPresent(t, dirB, cpub) // was copied from server A
	require_JWTPresent(t, dirC, cpub) // was already present on startup
	// This is to test that connecting to it still works
	require_JWTAbsent(t, dirA, syspub)
	require_JWTAbsent(t, dirB, syspub)
	require_JWTAbsent(t, dirC, syspub)
	// system account client can connect to every server
	connect(sA.ClientURL(), sysCreds, "")
	connect(sB.ClientURL(), sysCreds, "")
	connect(sC.ClientURL(), sysCreds, "")
	checkClusterFormed(t, sA, sB, sC)
	// upload system account and require a response from each server
	passCnt := updateJwt(t, sA.ClientURL(), sysCreds, sysjwt, 3)
	require_True(t, passCnt == 3)
	require_JWTPresent(t, dirA, syspub) // was just received
	require_JWTPresent(t, dirB, syspub) // was just received
	require_JWTPresent(t, dirC, syspub) // was just received
	// Only files missing are in C, which is only caching
	connect(sC.ClientURL(), aCreds, apub, sA, sB, sC)
	connect(sC.ClientURL(), bCreds, bpub, sA, sB, sC)
	require_JWTPresent(t, dirC, apub) // was looked up form A or B
	require_JWTPresent(t, dirC, bpub) // was looked up from A or B
	// Check limits and update jwt B connecting to server A
	for port, v := range map[string]struct{ pub, jwt, creds string }{
		sB.ClientURL(): {bpub, bjwt2, bCreds},
		sC.ClientURL(): {cpub, cjwt2, cCreds},
	} {
		require_1Connection(sA.ClientURL(), v.creds, v.pub, sA, sB, sC)
		require_1Connection(sB.ClientURL(), v.creds, v.pub, sA, sB, sC)
		require_1Connection(sC.ClientURL(), v.creds, v.pub, sA, sB, sC)
		passCnt := updateJwt(t, port, sysCreds, v.jwt, 3)
		require_True(t, passCnt == 3)
		require_2Connection(sA.ClientURL(), v.creds, v.pub, sA, sB, sC)
		require_2Connection(sB.ClientURL(), v.creds, v.pub, sA, sB, sC)
		require_2Connection(sC.ClientURL(), v.creds, v.pub, sA, sB, sC)
		require_JWTEqual(t, dirA, v.pub, v.jwt)
		require_JWTEqual(t, dirB, v.pub, v.jwt)
		require_JWTEqual(t, dirC, v.pub, v.jwt)
	}
	// Simulates A having missed an update
	// shutting B down as it has it will directly connect to A and connect right away
	sB.Shutdown()
	writeJWT(t, dirB, apub, ajwt2) // this will be copied to server A
	sB, _ = RunServerWithConfig(confB)
	defer sB.Shutdown()
	checkClusterFormed(t, sA, sB, sC)
	time.Sleep(500 * time.Millisecond) // wait for the protocol to converge
	// Restart server C. this is a workaround to force C to do a lookup in the absence of account cleanup
	sC.Shutdown()
	sC, _ = RunServerWithConfig(confClongTTL) //TODO remove this once we clean up accounts
	defer sC.Shutdown()
	require_JWTEqual(t, dirA, apub, ajwt2) // was copied from server B
	require_JWTEqual(t, dirB, apub, ajwt2) // was restarted with this
	require_JWTEqual(t, dirC, apub, ajwt1) // still contains old cached value
	require_2Connection(sA.ClientURL(), aCreds, apub, sA, sB, sC)
	require_2Connection(sB.ClientURL(), aCreds, apub, sA, sB, sC)
	require_1Connection(sC.ClientURL(), aCreds, apub, sA, sB, sC)
	// Restart server C. this is a workaround to force C to do a lookup in the absence of account cleanup
	sC.Shutdown()
	sC, _ = RunServerWithConfig(confCshortTTL) //TODO remove this once we clean up accounts
	defer sC.Shutdown()
	require_JWTEqual(t, dirC, apub, ajwt1) // still contains old cached value
	checkClusterFormed(t, sA, sB, sC)
	// Force next connect to do a lookup exceeds ttl
	fname := filepath.Join(dirC, apub+".jwt")
	checkFor(t, 2*time.Second, 100*time.Millisecond, func() error {
		_, err := os.Stat(fname)
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("File not removed in time")
	})
	connect(sC.ClientURL(), aCreds, apub, sA, sB, sC) // When lookup happens
	require_JWTEqual(t, dirC, apub, ajwt2)            // was looked up form A or B
	require_2Connection(sC.ClientURL(), aCreds, apub, sA, sB, sC)
	// Test exceeding limit. For the exclusive directory resolver, limit is a stop gap measure.
	// It is not expected to be hit. When hit the administrator is supposed to take action.
	passCnt = updateJwt(t, sA.ClientURL(), sysCreds, djwt1, 3)
	require_True(t, passCnt == 1) // Only Server C updated
	for _, srv := range []*Server{sA, sB, sC} {
		if a, ok := srv.accounts.Load(syspub); ok {
			acc := a.(*Account)
			checkFor(t, time.Second, 20*time.Millisecond, func() error {
				acc.mu.Lock()
				defer acc.mu.Unlock()
				if acc.ctmr != nil {
					return fmt.Errorf("Timer still exists")
				}
				return nil
			})
		}
	}
}

func TestJWTAccountNATSResolverCrossClusterFetch(t *testing.T) {
	connect := func(url string, credsfile string) {
		t.Helper()
		nc := natsConnect(t, url, nats.UserCredentials(credsfile))
		nc.Close()
	}
	createAccountAndUser := func(done chan struct{}, pubKey, jwt1, jwt2, creds *string) {
		t.Helper()
		kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
		*pubKey, _ = kp.PublicKey()
		claim := jwt.NewAccountClaims(*pubKey)
		var err error
		*jwt1, err = claim.Encode(oKp)
		require_NoError(t, err)
		// need to assure that create time differs (resolution is sec)
		time.Sleep(time.Millisecond * 1100)
		// create updated claim
		claim.Tags.Add("tag")
		*jwt2, err = claim.Encode(oKp)
		require_NoError(t, err)
		ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
		seed, _ := ukp.Seed()
		upub, _ := ukp.PublicKey()
		uclaim := newJWTTestUserClaims()
		uclaim.Subject = upub
		ujwt, err := uclaim.Encode(kp)
		require_NoError(t, err)
		*creds = genCredsFile(t, ujwt, seed)
		done <- struct{}{}
	}
	// Create Accounts and corresponding user creds. Do so concurrently to speed up the test
	doneChan := make(chan struct{}, 3)
	defer close(doneChan)
	var syspub, sysjwt, dummy1, sysCreds string
	go createAccountAndUser(doneChan, &syspub, &sysjwt, &dummy1, &sysCreds)
	var apub, ajwt1, ajwt2, aCreds string
	go createAccountAndUser(doneChan, &apub, &ajwt1, &ajwt2, &aCreds)
	var bpub, bjwt1, bjwt2, bCreds string
	go createAccountAndUser(doneChan, &bpub, &bjwt1, &bjwt2, &bCreds)
	for i := 0; i < cap(doneChan); i++ {
		<-doneChan
	}
	// Create one directory for each server
	dirAA := t.TempDir()
	dirAB := t.TempDir()
	dirBA := t.TempDir()
	dirBB := t.TempDir()
	// simulate a restart of the server by storing files in them
	// The long sync interval keeps sync from copying them, so other servers must fetch them.
	writeJWT(t, dirAA, apub, ajwt1)
	writeJWT(t, dirBA, bpub, bjwt1)
	// Create seed server A (using no_advertise to prevent fail over)
	confAA := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		server_name: srv-A-A
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
			interval: "1h"
		}
		gateway: {
			name: "clust-A"
			listen: 127.0.0.1:-1
		}
		cluster {
			name: clust-A
			listen: 127.0.0.1:-1
			no_advertise: true
		}
       `, ojwt, syspub, dirAA)))
	sAA, _ := RunServerWithConfig(confAA)
	defer sAA.Shutdown()
	// Create Server B (using no_advertise to prevent fail over)
	confAB := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		server_name: srv-A-B
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
			interval: "1h"
		}
		gateway: {
			name: "clust-A"
			listen: 127.0.0.1:-1
		}
		cluster {
			name: clust-A
			listen: 127.0.0.1:-1
			no_advertise: true
			routes [
				nats-route://127.0.0.1:%d
			]
		}
       `, ojwt, syspub, dirAB, sAA.opts.Cluster.Port)))
	sAB, _ := RunServerWithConfig(confAB)
	defer sAB.Shutdown()
	// Create Server C (using no_advertise to prevent fail over)
	confBA := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		server_name: srv-B-A
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
			interval: "1h"
		}
		gateway: {
			name: "clust-B"
			listen: 127.0.0.1:-1
			gateways: [
				{name: "clust-A", url: "nats://127.0.0.1:%d"},
			]
		}
		cluster {
			name: clust-B
			listen: 127.0.0.1:-1
			no_advertise: true
		}
       `, ojwt, syspub, dirBA, sAA.opts.Gateway.Port)))
	sBA, _ := RunServerWithConfig(confBA)
	defer sBA.Shutdown()
	// Create Server BA (using no_advertise to prevent fail over)
	confBB := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		server_name: srv-B-B
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
			interval: "1h"
		}
		cluster {
			name: clust-B
			listen: 127.0.0.1:-1
			no_advertise: true
			routes [
				nats-route://127.0.0.1:%d
			]
		}
		gateway: {
			name: "clust-B"
			listen: 127.0.0.1:-1
			gateways: [
				{name: "clust-A", url: "nats://127.0.0.1:%d"},
			]
		}
       `, ojwt, syspub, dirBB, sBA.opts.Cluster.Port, sAA.opts.Cluster.Port)))
	sBB, _ := RunServerWithConfig(confBB)
	defer sBB.Shutdown()
	// Assert topology
	checkClusterFormed(t, sAA, sAB)
	checkClusterFormed(t, sBA, sBB)
	waitForOutboundGateways(t, sAA, 1, 5*time.Second)
	waitForOutboundGateways(t, sAB, 1, 5*time.Second)
	waitForOutboundGateways(t, sBA, 1, 5*time.Second)
	waitForOutboundGateways(t, sBB, 1, 5*time.Second)
	time.Sleep(500 * time.Millisecond)                 // wait for the protocol to converge
	updateJwt(t, sAA.ClientURL(), sysCreds, sysjwt, 4) // update system account jwt on all server
	require_JWTEqual(t, dirAA, syspub, sysjwt)         // assure this update made it to every server
	require_JWTEqual(t, dirAB, syspub, sysjwt)         // assure this update made it to every server
	require_JWTEqual(t, dirBA, syspub, sysjwt)         // assure this update made it to every server
	require_JWTEqual(t, dirBB, syspub, sysjwt)         // assure this update made it to every server
	require_JWTAbsent(t, dirAA, bpub)                  // assure that jwt are not synced across cluster
	require_JWTAbsent(t, dirAB, bpub)                  // assure that jwt are not synced across cluster
	require_JWTAbsent(t, dirBA, apub)                  // assure that jwt are not synced across cluster
	require_JWTAbsent(t, dirBB, apub)                  // assure that jwt are not synced across cluster
	connect(sAA.ClientURL(), aCreds)                   // connect to cluster where jwt was initially stored
	connect(sAB.ClientURL(), aCreds)                   // connect to cluster where jwt was initially stored
	connect(sBA.ClientURL(), bCreds)                   // connect to cluster where jwt was initially stored
	connect(sBB.ClientURL(), bCreds)                   // connect to cluster where jwt was initially stored
	time.Sleep(500 * time.Millisecond)                 // wait for the protocol to (NOT) converge
	require_JWTAbsent(t, dirAA, bpub)                  // assure that jwt are still not synced across cluster
	require_JWTAbsent(t, dirAB, bpub)                  // assure that jwt are still not synced across cluster
	require_JWTAbsent(t, dirBA, apub)                  // assure that jwt are still not synced across cluster
	require_JWTAbsent(t, dirBB, apub)                  // assure that jwt are still not synced across cluster
	// We have verified that account B does not exist in cluster A, neither does account A in cluster B
	// Despite that clients from account B can connect to server A, same for account A in cluster B
	connect(sAA.ClientURL(), bCreds)                  // connect to cluster where jwt was not initially stored
	connect(sAB.ClientURL(), bCreds)                  // connect to cluster where jwt was not initially stored
	connect(sBA.ClientURL(), aCreds)                  // connect to cluster where jwt was not initially stored
	connect(sBB.ClientURL(), aCreds)                  // connect to cluster where jwt was not initially stored
	require_JWTEqual(t, dirAA, bpub, bjwt1)           // assure that now jwt used in connect is stored
	require_JWTEqual(t, dirAB, bpub, bjwt1)           // assure that now jwt used in connect is stored
	require_JWTEqual(t, dirBA, apub, ajwt1)           // assure that now jwt used in connect is stored
	require_JWTEqual(t, dirBB, apub, ajwt1)           // assure that now jwt used in connect is stored
	updateJwt(t, sAA.ClientURL(), sysCreds, bjwt2, 4) // update bjwt, expect updates from everywhere
	updateJwt(t, sBA.ClientURL(), sysCreds, ajwt2, 4) // update ajwt, expect updates from everywhere
	require_JWTEqual(t, dirAA, bpub, bjwt2)           // assure that jwt got updated accordingly
	require_JWTEqual(t, dirAB, bpub, bjwt2)           // assure that jwt got updated accordingly
	require_JWTEqual(t, dirBA, apub, ajwt2)           // assure that jwt got updated accordingly
	require_JWTEqual(t, dirBB, apub, ajwt2)           // assure that jwt got updated accordingly
}

func TestJWTAccountNATSResolverSyncAllRemoteClusters(t *testing.T) {
	_, syspub := createKey(t)
	sysJwt := encodeClaim(t, jwt.NewAccountClaims(syspub), syspub)
	_, accPub := createKey(t)
	accClaim := jwt.NewAccountClaims(accPub)
	accJwt1 := encodeClaim(t, accClaim, accPub)
	// JWTs are issued with second precision.
	time.Sleep(1100 * time.Millisecond)
	accClaim.Tags.Add("updated")
	accJwt2 := encodeClaim(t, accClaim, accPub)

	dirA, dirB, dirC := t.TempDir(), t.TempDir(), t.TempDir()
	for _, dir := range []string{dirA, dirB, dirC} {
		writeJWT(t, dir, syspub, sysJwt)
		writeJWT(t, dir, accPub, accJwt1)
	}
	conf := func(name, dir, gateways string) string {
		return createConfFile(t, []byte(fmt.Sprintf(`
			listen: 127.0.0.1:-1
			server_name: %s
			operator: %s
			system_account: %s
			resolver: {
				type: full
				dir: '%s'
				allow_delete: true
				interval: "200ms"
			}
			gateway {
				name: %s
				listen: 127.0.0.1:-1
				%s
			}
		`, name, ojwt, syspub, dir, name, gateways)))
	}
	sA, _ := RunServerWithConfig(conf("A", dirA, _EMPTY_))
	defer sA.Shutdown()
	gateways := fmt.Sprintf(`gateways: [{name: "A", url: "nats://127.0.0.1:%d"}]`, sA.GatewayAddr().Port)
	sB, _ := RunServerWithConfig(conf("B", dirB, gateways))
	defer sB.Shutdown()
	sC, _ := RunServerWithConfig(conf("C", dirC, gateways))
	defer sC.Shutdown()
	for _, s := range []*Server{sA, sB, sC} {
		waitForOutboundGateways(t, s, 2, 5*time.Second)
	}

	// Make A and B the nearest to each other, after the first RTTs are measured.
	for _, s := range []*Server{sA, sB} {
		var gwcs []*client
		s.getOutboundGatewayConnections(&gwcs)
		checkFor(t, 5*time.Second, 50*time.Millisecond, func() error {
			for _, gwc := range gwcs {
				gwc.mu.Lock()
				rtt := gwc.rtt
				gwc.mu.Unlock()
				if rtt == 0 {
					return errors.New("RTT not measured yet")
				}
			}
			return nil
		})
		gwcC := s.getOutboundGatewayConnection("C")
		gwcC.mu.Lock()
		gwcC.rtt = 10 * time.Second
		gwcC.mu.Unlock()
		s.gateway.orderOutboundConnections()
	}

	// Only C gets the newer JWT. A and B must still ask C, not just each other.
	require_NoError(t, sC.AccountResolver().Store(accPub, accJwt2))
	checkFor(t, 10*time.Second, 100*time.Millisecond, func() error {
		for _, dir := range []string{dirA, dirB} {
			if content, err := os.ReadFile(filepath.Join(dir, accPub+fileExtension)); err != nil {
				return err
			} else if string(content) != accJwt2 {
				return errors.New("account JWT not updated yet")
			}
		}
		return nil
	})

	// Only C gets the delete. A and B must apply it from C's tombstone.
	oPub, err := oKp.PublicKey()
	require_NoError(t, err)
	delClaim := jwt.NewGenericClaims(oPub)
	delClaim.Data["accounts"] = []string{accPub}
	delJwt, err := delClaim.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, sC.AccountResolver().(*DirAccResolver).DirJWTStore.deleteWithProof(accPub, delClaim.IssuedAt, nil, delJwt))
	checkFor(t, 10*time.Second, 100*time.Millisecond, func() error {
		for _, dir := range []string{dirA, dirB} {
			if _, err := os.Stat(filepath.Join(dir, accPub+fileExtension)); err == nil {
				return errors.New("account JWT not deleted yet")
			}
		}
		return nil
	})
}

func newTimeRange(start time.Time, dur time.Duration) jwt.TimeRange {
	return jwt.TimeRange{Start: start.Format("15:04:05"), End: start.Add(dur).Format("15:04:05")}
}

func createUserWithLimit(t *testing.T, accKp nkeys.KeyPair, expiration time.Time, limits func(*jwt.UserPermissionLimits)) string {
	t.Helper()
	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, accKp.Algorithm())
	seed, _ := ukp.Seed()
	upub, _ := ukp.PublicKey()
	uclaim := jwt.NewUserClaims(upub)
	if limits != nil {
		limits(&uclaim.UserPermissionLimits)
	}
	if !expiration.IsZero() {
		uclaim.Expires = expiration.Unix()
	}
	vr := jwt.ValidationResults{}
	uclaim.Validate(&vr)
	require_Len(t, len(vr.Errors()), 0)
	ujwt, err := uclaim.Encode(accKp)
	require_NoError(t, err)
	return genCredsFile(t, ujwt, seed)
}

func TestJWTUserLimits(t *testing.T) {
	// helper for time
	inAnHour := time.Now().Add(time.Hour)
	inTwoHours := time.Now().Add(2 * time.Hour)
	doNotExpire := time.Now().AddDate(1, 0, 0)
	// create account
	kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	aPub, _ := kp.PublicKey()
	claim := jwt.NewAccountClaims(aPub)
	aJwt, err := claim.Encode(oKp)
	require_NoError(t, err)
	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
		}
    `, ojwt, aPub, aJwt)))
	sA, _ := RunServerWithConfig(conf)
	defer sA.Shutdown()
	for _, v := range []struct {
		pass bool
		f    func(*jwt.UserPermissionLimits)
	}{
		{true, nil},
		{false, func(j *jwt.UserPermissionLimits) { j.Src.Set("8.8.8.8/8") }},
		{true, func(j *jwt.UserPermissionLimits) { j.Src.Set("8.8.8.8/0") }},
		{true, func(j *jwt.UserPermissionLimits) { j.Src.Set("127.0.0.1/8") }},
		{true, func(j *jwt.UserPermissionLimits) { j.Src.Set("8.8.8.8/8,127.0.0.1/8") }},
		{false, func(j *jwt.UserPermissionLimits) { j.Src.Set("8.8.8.8/8,9.9.9.9/8") }},
		{true, func(j *jwt.UserPermissionLimits) { j.Times = append(j.Times, newTimeRange(time.Now(), time.Hour)) }},
		{false, func(j *jwt.UserPermissionLimits) {
			j.Times = append(j.Times, newTimeRange(time.Now().Add(time.Hour), time.Hour))
		}},
		{true, func(j *jwt.UserPermissionLimits) {
			j.Times = append(j.Times, newTimeRange(inAnHour, time.Hour), newTimeRange(time.Now(), time.Hour))
		}}, // last one is within range
		{false, func(j *jwt.UserPermissionLimits) {
			j.Times = append(j.Times, newTimeRange(inAnHour, time.Hour), newTimeRange(inTwoHours, time.Hour))
		}}, // out of range
		{false, func(j *jwt.UserPermissionLimits) {
			j.Times = append(j.Times, newTimeRange(inAnHour, 3*time.Hour), newTimeRange(inTwoHours, 2*time.Hour))
		}}, // overlapping [a[]b] out of range*/
		{false, func(j *jwt.UserPermissionLimits) {
			j.Times = append(j.Times, newTimeRange(inAnHour, 3*time.Hour), newTimeRange(inTwoHours, time.Hour))
		}}, // overlapping [a[b]] out of range
		// next day tests where end < begin
		{true, func(j *jwt.UserPermissionLimits) { j.Times = append(j.Times, newTimeRange(time.Now(), 25*time.Hour)) }},
		{true, func(j *jwt.UserPermissionLimits) { j.Times = append(j.Times, newTimeRange(time.Now(), -time.Hour)) }},
	} {
		t.Run("", func(t *testing.T) {
			creds := createUserWithLimit(t, kp, doNotExpire, v.f)
			if c, err := nats.Connect(sA.ClientURL(), nats.UserCredentials(creds)); err == nil {
				c.Close()
				if !v.pass {
					t.Fatalf("Expected failure got none")
				}
			} else if v.pass {
				t.Fatalf("Expected success got %v", err)
			} else if !strings.Contains(err.Error(), "Authorization Violation") {
				t.Fatalf("Expected error other than %v", err)
			}
		})
	}
}

func TestJWTTimeExpiration(t *testing.T) {
	validFor := 1500 * time.Millisecond
	validRange := 500 * time.Millisecond
	doNotExpire := time.Now().AddDate(1, 0, 0)
	// create account
	kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	aPub, _ := kp.PublicKey()
	claim := jwt.NewAccountClaims(aPub)
	aJwt, err := claim.Encode(oKp)
	require_NoError(t, err)
	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
		}
    `, ojwt, aPub, aJwt)))
	sA, _ := RunServerWithConfig(conf)
	defer sA.Shutdown()
	for _, l := range []string{"", "Europe/Berlin", "America/New_York"} {
		t.Run("simple expiration "+l, func(t *testing.T) {
			start := time.Now()
			creds := createUserWithLimit(t, kp, doNotExpire, func(j *jwt.UserPermissionLimits) {
				if l == _EMPTY_ {
					j.Times = []jwt.TimeRange{newTimeRange(start, validFor)}
				} else {
					loc, err := time.LoadLocation(l)
					require_NoError(t, err)
					j.Times = []jwt.TimeRange{newTimeRange(start.In(loc), validFor)}
					j.Locale = l
				}
			})
			disconnectChan := make(chan struct{})
			defer close(disconnectChan)
			errChan := make(chan struct{})
			defer close(errChan)
			c := natsConnect(t, sA.ClientURL(),
				nats.UserCredentials(creds),
				nats.DisconnectErrHandler(func(conn *nats.Conn, err error) {
					if err != io.EOF {
						return
					}
					disconnectChan <- struct{}{}
				}),
				nats.ErrorHandler(func(conn *nats.Conn, s *nats.Subscription, err error) {
					if err != nats.ErrAuthExpired {
						return
					}
					now := time.Now()
					stop := start.Add(validFor)
					// assure event happens within a second of stop
					if stop.Add(-validRange).Before(stop) && now.Before(stop.Add(validRange)) {
						errChan <- struct{}{}
					}
				}))
			defer c.Close()
			chanRecv(t, errChan, 10*time.Second)
			chanRecv(t, disconnectChan, 10*time.Second)
			require_True(t, c.IsReconnecting())
			require_False(t, c.IsConnected())
		})
	}
	t.Run("double expiration", func(t *testing.T) {
		start1 := time.Now()
		start2 := start1.Add(2 * validFor)
		creds := createUserWithLimit(t, kp, doNotExpire, func(j *jwt.UserPermissionLimits) {
			j.Times = []jwt.TimeRange{newTimeRange(start1, validFor), newTimeRange(start2, validFor)}
		})
		errChan := make(chan struct{})
		defer close(errChan)
		reConnectChan := make(chan struct{})
		defer close(reConnectChan)
		c := natsConnect(t, sA.ClientURL(),
			nats.UserCredentials(creds),
			nats.ReconnectHandler(func(conn *nats.Conn) {
				reConnectChan <- struct{}{}
			}),
			nats.ErrorHandler(func(conn *nats.Conn, s *nats.Subscription, err error) {
				if err != nats.ErrAuthExpired {
					return
				}
				now := time.Now()
				stop := start1.Add(validFor)
				// assure event happens within a second of stop
				if stop.Add(-validRange).Before(stop) && now.Before(stop.Add(validRange)) {
					errChan <- struct{}{}
					return
				}
				stop = start2.Add(validFor)
				// assure event happens within a second of stop
				if stop.Add(-validRange).Before(stop) && now.Before(stop.Add(validRange)) {
					errChan <- struct{}{}
				}
			}))
		defer c.Close()
		chanRecv(t, errChan, 10*time.Second)
		chanRecv(t, reConnectChan, 10*time.Second)
		require_False(t, c.IsReconnecting())
		require_True(t, c.IsConnected())
		chanRecv(t, errChan, 10*time.Second)
	})
	t.Run("lower jwt expiration overwrites time", func(t *testing.T) {
		start := time.Now()
		creds := createUserWithLimit(t, kp, start.Add(validFor), func(j *jwt.UserPermissionLimits) { j.Times = []jwt.TimeRange{newTimeRange(start, 2*validFor)} })
		disconnectChan := make(chan struct{})
		defer close(disconnectChan)
		errChan := make(chan struct{})
		defer close(errChan)
		c := natsConnect(t, sA.ClientURL(),
			nats.UserCredentials(creds),
			nats.DisconnectErrHandler(func(conn *nats.Conn, err error) {
				if err != io.EOF {
					return
				}
				disconnectChan <- struct{}{}
			}),
			nats.ErrorHandler(func(conn *nats.Conn, s *nats.Subscription, err error) {
				if err != nats.ErrAuthExpired {
					return
				}
				now := time.Now()
				stop := start.Add(validFor)
				// assure event happens within a second of stop
				if stop.Add(-validRange).Before(stop) && now.Before(stop.Add(validRange)) {
					errChan <- struct{}{}
				}
			}))
		defer c.Close()
		chanRecv(t, errChan, 10*time.Second)
		chanRecv(t, disconnectChan, 10*time.Second)
		require_True(t, c.IsReconnecting())
		require_False(t, c.IsConnected())
	})
}

func TestJWTValidateTimesAt(t *testing.T) {
	at := func(h, m, s int) time.Time {
		Y, M, D := time.Now().Date()
		return time.Date(Y, M, D, h, m, s, 0, time.UTC)
	}
	for _, tc := range []struct {
		name       string
		now        time.Time
		timeRanges []jwt.TimeRange
		allowed    bool
		remaining  time.Duration
	}{
		{
			name:       "inside window",
			now:        at(14, 30, 0),
			timeRanges: []jwt.TimeRange{{Start: "09:00:00", End: "17:00:00"}},
			allowed:    true,
			remaining:  2*time.Hour + 30*time.Minute,
		},
		{
			name:       "before window",
			now:        at(8, 0, 0),
			timeRanges: []jwt.TimeRange{{Start: "09:00:00", End: "17:00:00"}},
			allowed:    false,
			remaining:  time.Duration(0),
		},
		{
			name:       "after window",
			now:        at(18, 0, 0),
			timeRanges: []jwt.TimeRange{{Start: "09:00:00", End: "17:00:00"}},
			allowed:    false,
			remaining:  time.Duration(0),
		},
		{
			name:       "cross midnight inside window before midnight",
			now:        at(23, 30, 0),
			timeRanges: []jwt.TimeRange{{Start: "22:00:00", End: "06:00:00"}},
			allowed:    true,
			remaining:  6*time.Hour + 30*time.Minute,
		},
		{
			name:       "cross midnight inside window after midnight",
			now:        at(5, 0, 0),
			timeRanges: []jwt.TimeRange{{Start: "22:00:00", End: "06:00:00"}},
			allowed:    true,
			remaining:  1 * time.Hour,
		},
		{
			name:       "cross midnight before window",
			now:        at(21, 0, 0),
			timeRanges: []jwt.TimeRange{{Start: "22:00:00", End: "06:00:00"}},
			allowed:    false,
			remaining:  time.Duration(0),
		},
		{
			name:       "cross midnight after window",
			now:        at(7, 0, 0),
			timeRanges: []jwt.TimeRange{{Start: "22:00:00", End: "06:00:00"}},
			allowed:    false,
			remaining:  time.Duration(0),
		},
		{
			name: "overlap after midnight",
			now:  at(1, 0, 0),
			timeRanges: []jwt.TimeRange{
				{Start: "22:00:00", End: "06:00:00"},
				{Start: "00:00:00", End: "08:00:00"},
			},
			allowed:   true,
			remaining: 7 * time.Hour,
		},
		{
			name: "overlap after midnight reversed order",
			now:  at(1, 0, 0),
			timeRanges: []jwt.TimeRange{
				{Start: "00:00:00", End: "08:00:00"},
				{Start: "22:00:00", End: "06:00:00"},
			},
			allowed:   true,
			remaining: 7 * time.Hour,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claims := newJWTTestUserClaims()
			claims.Locale = "UTC"
			claims.Times = tc.timeRanges
			allowed, remaining := validateTimesAt(claims, tc.now)

			require_Equal(t, allowed, tc.allowed)
			require_Equal(t, remaining, tc.remaining)
		})
	}
}

func NewJwtAccountClaim(name string) (nkeys.KeyPair, string, *jwt.AccountClaims) {
	sysKp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	sysPub, _ := sysKp.PublicKey()
	claim := jwt.NewAccountClaims(sysPub)
	claim.Name = name
	return sysKp, sysPub, claim
}

func TestJWTSysImportForDifferentAccount(t *testing.T) {
	_, sysPub, sysClaim := NewJwtAccountClaim("SYS")
	sysClaim.Exports.Add(&jwt.Export{
		Type:    jwt.Service,
		Subject: "$SYS.REQ.ACCOUNT.*.INFO",
	})
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// create account
	aKp, aPub, claim := NewJwtAccountClaim("A")
	claim.Imports.Add(&jwt.Import{
		Type:         jwt.Service,
		Subject:      "$SYS.REQ.ACCOUNT.*.INFO",
		LocalSubject: "COMMON.ADVISORY.SYS.REQ.ACCOUNT.*.INFO",
		Account:      sysPub,
	})
	aJwt, err := claim.Encode(oKp)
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
    `, ojwt, sysPub, sysPub, sysJwt, aPub, aJwt)))
	sA, _ := RunServerWithConfig(conf)
	defer sA.Shutdown()

	nc := natsConnect(t, sA.ClientURL(), createUserCreds(t, nil, aKp))
	defer nc.Close()
	// user for account a requests for a different account, the system account
	m, err := nc.Request(fmt.Sprintf("COMMON.ADVISORY.SYS.REQ.ACCOUNT.%s.INFO", sysPub), nil, time.Second)
	require_NoError(t, err)
	resp := &ServerAPIResponse{}
	require_NoError(t, json.Unmarshal(m.Data, resp))
	require_True(t, resp.Error == nil)
}

func TestJWTSysImportFromNothing(t *testing.T) {
	_, sysPub, sysClaim := NewJwtAccountClaim("SYS")
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// create account
	aKp, aPub, claim := NewJwtAccountClaim("A")
	claim.Imports.Add(&jwt.Import{
		Type: jwt.Service,
		// fails as it's not for own account, but system account
		Subject:      jwt.Subject(fmt.Sprintf("$SYS.REQ.ACCOUNT.%s.CONNZ", sysPub)),
		LocalSubject: "fail1",
		Account:      sysPub,
	})
	claim.Imports.Add(&jwt.Import{
		Type: jwt.Service,
		// fails as it's not for own account but all accounts
		Subject:      "$SYS.REQ.ACCOUNT.*.CONNZ",
		LocalSubject: "fail2.*",
		Account:      sysPub,
	})
	claim.Imports.Add(&jwt.Import{
		Type:         jwt.Service,
		Subject:      jwt.Subject(fmt.Sprintf("$SYS.REQ.ACCOUNT.%s.CONNZ", aPub)),
		LocalSubject: "pass",
		Account:      sysPub,
	})
	aJwt, err := claim.Encode(oKp)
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
    `, ojwt, sysPub, sysPub, sysJwt, aPub, aJwt)))
	sA, _ := RunServerWithConfig(conf)
	defer sA.Shutdown()

	nc := natsConnect(t, sA.ClientURL(), createUserCreds(t, nil, aKp))
	defer nc.Close()
	// user for account a requests for a different account, the system account
	_, err = nc.Request("pass", nil, time.Second)
	require_NoError(t, err)
	// default import
	_, err = nc.Request("$SYS.REQ.ACCOUNT.PING.CONNZ", nil, time.Second)
	require_NoError(t, err)
	_, err = nc.Request("fail1", nil, time.Second)
	require_Error(t, err)
	require_Contains(t, err.Error(), "no responders")
	// fails even for own account, as the import itself is bad
	_, err = nc.Request("fail2."+aPub, nil, time.Second)
	require_Error(t, err)
	require_Contains(t, err.Error(), "no responders")
}

func TestJWTSysImportOverwritePublic(t *testing.T) {
	_, sysPub, sysClaim := NewJwtAccountClaim("SYS")
	// this changes the export permissions to allow for requests for every account
	sysClaim.Exports.Add(&jwt.Export{
		Type:    jwt.Service,
		Subject: "$SYS.REQ.ACCOUNT.*.>",
	})
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// create account
	aKp, aPub, claim := NewJwtAccountClaim("A")
	claim.Imports.Add(&jwt.Import{
		Type:         jwt.Service,
		Subject:      jwt.Subject(fmt.Sprintf("$SYS.REQ.ACCOUNT.%s.CONNZ", sysPub)),
		LocalSubject: "pass1",
		Account:      sysPub,
	})
	claim.Imports.Add(&jwt.Import{
		Type:         jwt.Service,
		Subject:      jwt.Subject(fmt.Sprintf("$SYS.REQ.ACCOUNT.%s.CONNZ", aPub)),
		LocalSubject: "pass2",
		Account:      sysPub,
	})
	claim.Imports.Add(&jwt.Import{
		Type:         jwt.Service,
		Subject:      "$SYS.REQ.ACCOUNT.*.CONNZ",
		LocalSubject: "pass3.*",
		Account:      sysPub,
	})
	aJwt, err := claim.Encode(oKp)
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
    `, ojwt, sysPub, sysPub, sysJwt, aPub, aJwt)))
	sA, _ := RunServerWithConfig(conf)
	defer sA.Shutdown()

	nc := natsConnect(t, sA.ClientURL(), createUserCreds(t, nil, aKp))
	defer nc.Close()
	// user for account a requests for a different account, the system account
	_, err = nc.Request("pass1", nil, time.Second)
	require_NoError(t, err)
	_, err = nc.Request("pass2", nil, time.Second)
	require_NoError(t, err)
	_, err = nc.Request("pass3."+sysPub, nil, time.Second)
	require_NoError(t, err)
	_, err = nc.Request("pass3."+aPub, nil, time.Second)
	require_NoError(t, err)
	_, err = nc.Request("pass3.PING", nil, time.Second)
	require_NoError(t, err)
}

func TestJWTSysImportOverwriteToken(t *testing.T) {
	_, sysPub, sysClaim := NewJwtAccountClaim("SYS")
	// this changes the export permissions in a way that the internal imports can't satisfy
	sysClaim.Exports.Add(&jwt.Export{
		Type:     jwt.Service,
		Subject:  "$SYS.REQ.>",
		TokenReq: true,
	})

	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	// create account
	aKp, aPub, claim := NewJwtAccountClaim("A")
	aJwt, err := claim.Encode(oKp)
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
    `, ojwt, sysPub, sysPub, sysJwt, aPub, aJwt)))
	sA, _ := RunServerWithConfig(conf)
	defer sA.Shutdown()

	nc := natsConnect(t, sA.ClientURL(), createUserCreds(t, nil, aKp))
	defer nc.Close()
	// make sure the internal import still got added
	_, err = nc.Request("$SYS.REQ.ACCOUNT.PING.CONNZ", nil, time.Second)
	require_NoError(t, err)
}

func TestJWTLimits(t *testing.T) {
	doNotExpire := time.Now().AddDate(1, 0, 0)
	// create account
	kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	aPub, _ := kp.PublicKey()
	claim := jwt.NewAccountClaims(aPub)
	aJwt, err := claim.Encode(oKp)
	require_NoError(t, err)
	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
		}
    `, ojwt, aPub, aJwt)))
	sA, _ := RunServerWithConfig(conf)
	defer sA.Shutdown()
	errChan := make(chan struct{})
	defer close(errChan)
	t.Run("subs", func(t *testing.T) {
		creds := createUserWithLimit(t, kp, doNotExpire, func(j *jwt.UserPermissionLimits) { j.Subs = 1 })
		c := natsConnect(t, sA.ClientURL(), nats.UserCredentials(creds),
			nats.ErrorHandler(func(conn *nats.Conn, s *nats.Subscription, err error) {
				if e := conn.LastError(); e != nil && strings.Contains(e.Error(), "maximum subscriptions exceeded") {
					errChan <- struct{}{}
				}
			}),
		)
		defer c.Close()
		if _, err := c.Subscribe("foo", func(msg *nats.Msg) {}); err != nil {
			t.Fatalf("couldn't subscribe: %v", err)
		}
		if _, err = c.Subscribe("bar", func(msg *nats.Msg) {}); err != nil {
			t.Fatalf("expected error got: %v", err)
		}
		chanRecv(t, errChan, time.Second)
	})
	t.Run("payload", func(t *testing.T) {
		creds := createUserWithLimit(t, kp, doNotExpire, func(j *jwt.UserPermissionLimits) { j.Payload = 5 })
		c := natsConnect(t, sA.ClientURL(), nats.UserCredentials(creds))
		defer c.Close()
		if err := c.Flush(); err != nil {
			t.Fatalf("flush failed %v", err)
		}
		if err := c.Publish("foo", []byte("world")); err != nil {
			t.Fatalf("couldn't publish: %v", err)
		}
		if err := c.Publish("foo", []byte("worldX")); err != nats.ErrMaxPayload {
			t.Fatalf("couldn't publish: %v", err)
		}
	})
}

func TestJWTTemplates(t *testing.T) {
	kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	aPub, _ := kp.PublicKey()
	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	upub, _ := ukp.PublicKey()
	uclaim := newJWTTestUserClaims()
	uclaim.Name = "myname"
	uclaim.Subject = upub
	uclaim.SetScoped(true)
	uclaim.IssuerAccount = aPub
	uclaim.Tags.Add("foo:foo1")
	uclaim.Tags.Add("foo:foo2")
	uclaim.Tags.Add("bar:bar1")
	uclaim.Tags.Add("bar:bar2")
	uclaim.Tags.Add("bar:bar3")

	lim := jwt.UserPermissionLimits{}
	lim.Pub.Allow.Add("{{tag(foo)}}.none.{{tag(bar)}}")
	lim.Pub.Deny.Add("{{tag(foo)}}.{{account-tag(acc)}}")
	lim.Sub.Allow.Add("{{tag(NOT_THERE)}}") // expect to not emit this
	lim.Sub.Deny.Add("foo.{{name()}}.{{subject()}}.{{account-name()}}.{{account-subject()}}.bar")
	acc := &Account{nameTag: "accname", tags: []string{"acc:acc1", "acc:acc2"}}

	resLim, err := processUserPermissionsTemplate(lim, uclaim, acc)
	require_NoError(t, err)

	test := func(expectedSubjects []string, res jwt.StringList) {
		t.Helper()
		require_True(t, len(res) == len(expectedSubjects))
		for _, expetedSubj := range expectedSubjects {
			require_True(t, res.Contains(expetedSubj))
		}
	}

	test(resLim.Pub.Allow, []string{"foo1.none.bar1", "foo1.none.bar2", "foo1.none.bar3",
		"foo2.none.bar1", "foo2.none.bar2", "foo2.none.bar3"})

	test(resLim.Pub.Deny, []string{"foo1.acc1", "foo1.acc2", "foo2.acc1", "foo2.acc2"})

	require_True(t, len(resLim.Sub.Allow) == 0)
	require_True(t, len(resLim.Sub.Deny) == 2)
	require_Contains(t, resLim.Sub.Deny[0], fmt.Sprintf("foo.myname.%s.accname.%s.bar", upub, aPub))
	// added in to compensate for sub allow not resolving
	require_Contains(t, resLim.Sub.Deny[1], ">")

	lim.Pub.Deny.Add("{{tag(NOT_THERE)}}")
	_, err = processUserPermissionsTemplate(lim, uclaim, acc)
	require_Error(t, err)
	require_Contains(t, err.Error(), "generated invalid subject")
}

func TestJWTInLineTemplates(t *testing.T) {
	kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	aPub, _ := kp.PublicKey()
	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	upub, _ := ukp.PublicKey()
	uclaim := newJWTTestUserClaims()
	uclaim.Name = "myname"
	uclaim.Subject = upub
	uclaim.SetScoped(true)
	uclaim.IssuerAccount = aPub
	uclaim.Tags.Add("bucket:a")

	lim := jwt.UserPermissionLimits{}
	lim.Pub.Allow.Add("$JS.API.STREAM.INFO.KV_{{tag(bucket)}}")
	acc := &Account{nameTag: "accname", tags: []string{"acc:acc1", "acc:acc2"}}

	resLim, err := processUserPermissionsTemplate(lim, uclaim, acc)
	require_NoError(t, err)

	test := func(expectedSubjects []string, res jwt.StringList) {
		t.Helper()
		require_True(t, len(res) == len(expectedSubjects))
		for _, expetedSubj := range expectedSubjects {
			require_True(t, res.Contains(expetedSubj))
		}
	}

	test(resLim.Pub.Allow, []string{"$JS.API.STREAM.INFO.KV_a"})
}

func TestJWTTemplateGoodTagAfterBadTag(t *testing.T) {
	kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	aPub, _ := kp.PublicKey()
	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	upub, _ := ukp.PublicKey()
	uclaim := newJWTTestUserClaims()
	uclaim.Name = "myname"
	uclaim.Subject = upub
	uclaim.SetScoped(true)
	uclaim.IssuerAccount = aPub
	uclaim.Tags.Add("foo:foo1")

	lim := jwt.UserPermissionLimits{}
	lim.Pub.Deny.Add("{{tag(NOT_THERE)}}.{{tag(foo)}}")
	acc := &Account{nameTag: "accname", tags: []string{"acc:acc1", "acc:acc2"}}

	_, err := processUserPermissionsTemplate(lim, uclaim, acc)
	require_Error(t, err)
	require_Contains(t, err.Error(), "generated invalid subject")
}

func TestJWTLimitsTemplate(t *testing.T) {
	kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	aPub, _ := kp.PublicKey()
	claim := jwt.NewAccountClaims(aPub)
	aSignScopedKp, aSignScopedPub := createKey(t)
	signer := jwt.NewUserScope()
	signer.Key = aSignScopedPub
	signer.Template.Pub.Deny.Add("denied")
	signer.Template.Pub.Allow.Add("foo.{{name()}}")
	signer.Template.Sub.Allow.Add("foo.{{name()}}")
	claim.SigningKeys.AddScopedSigner(signer)
	aJwt, err := claim.Encode(oKp)
	require_NoError(t, err)
	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
		}
    `, ojwt, aPub, aJwt)))
	sA, _ := RunServerWithConfig(conf)
	defer sA.Shutdown()
	errChan := make(chan struct{})
	defer close(errChan)

	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	seed, _ := ukp.Seed()
	upub, _ := ukp.PublicKey()
	uclaim := newJWTTestUserClaims()
	uclaim.Name = "myname"
	uclaim.Subject = upub
	uclaim.SetScoped(true)
	uclaim.IssuerAccount = aPub

	ujwt, err := uclaim.Encode(aSignScopedKp)
	require_NoError(t, err)
	creds := genCredsFile(t, ujwt, seed)

	t.Run("pass", func(t *testing.T) {
		c := natsConnect(t, sA.ClientURL(), nats.UserCredentials(creds))
		defer c.Close()
		sub, err := c.SubscribeSync("foo.myname")
		require_NoError(t, err)
		require_NoError(t, c.Flush())
		require_NoError(t, c.Publish("foo.myname", nil))
		_, err = sub.NextMsg(time.Second)
		require_NoError(t, err)
	})
	t.Run("fail", func(t *testing.T) {
		c := natsConnect(t, sA.ClientURL(), nats.UserCredentials(creds),
			nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
				if strings.Contains(err.Error(), `Permissions Violation for Publish to "foo.othername"`) {
					errChan <- struct{}{}
				}
			}))
		defer c.Close()
		require_NoError(t, c.Publish("foo.othername", nil))
		select {
		case <-errChan:
		case <-time.After(time.Second * 2):
			require_True(t, false)
		}
	})
}

func TestJWTScopedSigningKeyTemplateProxyRequired(t *testing.T) {
	kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	aPub, _ := kp.PublicKey()
	claim := jwt.NewAccountClaims(aPub)
	aSignScopedKp, aSignScopedPub := createKey(t)
	signer := jwt.NewUserScope()
	signer.Key = aSignScopedPub
	signer.Template.ProxyRequired = true
	claim.SigningKeys.AddScopedSigner(signer)
	aJwt, err := claim.Encode(oKp)
	require_NoError(t, err)
	conf := createConfFile(t, fmt.Appendf(nil, `
		listen: 127.0.0.1:-1
		operator: %s
		resolver: MEM
		resolver_preload: {
			%s: %s
		}
    `, ojwt, aPub, aJwt))
	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()

	l := &captureProxyRequiredLogger{ch: make(chan string, 1)}
	s.SetLogger(l, true, false)

	// The user JWT itself doesn't require a proxy, only the scoped template does.
	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	seed, _ := ukp.Seed()
	upub, _ := ukp.PublicKey()
	uclaim := jwt.NewUserClaims(upub)
	uclaim.SetScoped(true)
	uclaim.IssuerAccount = aPub
	require_False(t, uclaim.ProxyRequired)
	ujwt, err := uclaim.Encode(aSignScopedKp)
	require_NoError(t, err)
	creds := genCredsFile(t, ujwt, seed)

	_, err = nats.Connect(s.ClientURL(), nats.UserCredentials(creds))
	require_True(t, errors.Is(err, nats.ErrAuthorization))
	select {
	case <-l.ch:
	case <-time.After(time.Second):
		t.Fatal("Expected proxy required error")
	}
}

func TestJWTNoOperatorMode(t *testing.T) {
	for _, login := range []bool{true, false} {
		t.Run("", func(t *testing.T) {
			opts := DefaultOptions()
			if login {
				opts.Users = append(opts.Users, &User{Username: "u", Password: "pwd"})
			}
			sA := RunServer(opts)
			defer sA.Shutdown()
			kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
			creds := createUserWithLimit(t, kp, time.Now().Add(time.Hour), nil)
			url := sA.ClientURL()
			if login {
				url = fmt.Sprintf("nats://u:pwd@%s:%d", sA.opts.Host, sA.opts.Port)
			}
			c := natsConnect(t, url, nats.UserCredentials(creds))
			defer c.Close()
			sA.mu.Lock()
			defer sA.mu.Unlock()
			if len(sA.clients) != 1 {
				t.Fatalf("Expected exactly one client")
			}
			for _, v := range sA.clients {
				if v.opts.JWT != "" {
					t.Fatalf("Expected no jwt %v", v.opts.JWT)
				}
			}
		})
	}
}

func TestJWTUserRevocation(t *testing.T) {
	test := func(all bool) {
		createAccountAndUser := func(done chan struct{}, pubKey, jwt1, jwt2, creds1, creds2 *string) {
			t.Helper()
			kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
			*pubKey, _ = kp.PublicKey()
			claim := jwt.NewAccountClaims(*pubKey)
			var err error
			*jwt1, err = claim.Encode(oKp)
			require_NoError(t, err)

			ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
			seed, _ := ukp.Seed()
			upub, _ := ukp.PublicKey()
			uclaim := newJWTTestUserClaims()
			uclaim.Subject = upub

			ujwt1, err := uclaim.Encode(kp)
			require_NoError(t, err)
			*creds1 = genCredsFile(t, ujwt1, seed)

			// create updated claim need to assure that issue time differs
			if all {
				claim.Revoke(jwt.All) // revokes all jwt from now on
			} else {
				claim.Revoke(upub) // revokes this jwt from now on
			}
			time.Sleep(time.Millisecond * 1100)
			*jwt2, err = claim.Encode(oKp)
			require_NoError(t, err)

			ujwt2, err := uclaim.Encode(kp)
			require_NoError(t, err)
			*creds2 = genCredsFile(t, ujwt2, seed)

			done <- struct{}{}
		}
		// Create Accounts and corresponding revoked and non revoked user creds. Do so concurrently to speed up the test
		doneChan := make(chan struct{}, 2)
		defer close(doneChan)
		var syspub, sysjwt, dummy1, sysCreds, dummyCreds string
		go createAccountAndUser(doneChan, &syspub, &sysjwt, &dummy1, &sysCreds, &dummyCreds)
		var apub, ajwt1, ajwt2, aCreds1, aCreds2 string
		go createAccountAndUser(doneChan, &apub, &ajwt1, &ajwt2, &aCreds1, &aCreds2)
		for i := 0; i < cap(doneChan); i++ {
			<-doneChan
		}
		dirSrv := t.TempDir()
		conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
		}
    `, ojwt, syspub, dirSrv)))
		srv, _ := RunServerWithConfig(conf)
		defer srv.Shutdown()
		updateJwt(t, srv.ClientURL(), sysCreds, sysjwt, 1) // update system account jwt
		updateJwt(t, srv.ClientURL(), sysCreds, ajwt1, 1)  // set account jwt without revocation
		ncSys := natsConnect(t, srv.ClientURL(), nats.UserCredentials(sysCreds), nats.Name("conn name"))
		defer ncSys.Close()
		ncChan := make(chan *nats.Msg, 10)
		defer close(ncChan)
		sub, _ := ncSys.ChanSubscribe(fmt.Sprintf(disconnectEventSubj, apub), ncChan) // observe disconnect message
		defer sub.Unsubscribe()
		// use credentials that will be revoked ans assure that the connection will be disconnected
		nc := natsConnect(t, srv.ClientURL(), nats.UserCredentials(aCreds1),
			nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
				if err != nil && strings.Contains(err.Error(), "authentication revoked") {
					doneChan <- struct{}{}
				}
			}),
		)
		defer nc.Close()
		// update account jwt to contain revocation
		if updateJwt(t, srv.ClientURL(), sysCreds, ajwt2, 1) != 1 {
			t.Fatalf("Expected jwt update to pass")
		}
		// assure that nc got disconnected due to the revocation
		select {
		case <-doneChan:
		case <-time.After(time.Second):
			t.Fatalf("Expected connection to have failed")
		}
		m := <-ncChan
		require_Len(t, strings.Count(string(m.Data), apub), 3)
		require_True(t, strings.Contains(string(m.Data), `"jwt":"eyJ0`))
		// try again with old credentials. Expected to fail
		if nc1, err := nats.Connect(srv.ClientURL(), nats.UserCredentials(aCreds1)); err == nil {
			nc1.Close()
			t.Fatalf("Expected revoked credentials to fail")
		}
		// Assure new creds pass
		nc2 := natsConnect(t, srv.ClientURL(), nats.UserCredentials(aCreds2))
		defer nc2.Close()
	}
	t.Run("specific-key", func(t *testing.T) {
		test(false)
	})
	t.Run("all-key", func(t *testing.T) {
		test(true)
	})
}

func TestJWTActivationRevocation(t *testing.T) {
	test := func(all bool) {
		sysKp, syspub := createKey(t)
		sysJwt := encodeClaim(t, jwt.NewAccountClaims(syspub), syspub)
		sysCreds := newUser(t, sysKp)

		aExpKp, aExpPub := createKey(t)
		aExpClaim := jwt.NewAccountClaims(aExpPub)
		aExpClaim.Name = "Export"
		aExpClaim.Exports.Add(&jwt.Export{
			Subject:  "foo",
			Type:     jwt.Stream,
			TokenReq: true,
		})
		// Revoke an account that doesn't import, which must not affect the importer.
		_, otherPub := createKey(t)
		aExpClaim.Exports[0].RevokeAt(otherPub, time.Now())
		aExp1Jwt := encodeClaim(t, aExpClaim, aExpPub)
		aExpCreds := newUser(t, aExpKp)

		aExpClaim.Tags.Add("unrelated")
		aExp2Jwt := encodeClaim(t, aExpClaim, aExpPub)

		aImpKp, aImpPub := createKey(t)

		ac := &jwt.ActivationClaims{}
		ac.Subject = aImpPub
		ac.ImportSubject = "foo"
		ac.ImportType = jwt.Stream
		token, err := ac.Encode(aExpKp)
		require_NoError(t, err)

		revPubKey := aImpPub
		if all {
			revPubKey = jwt.All
		}

		aExpClaim.Exports[0].RevokeAt(revPubKey, time.Now())
		aExp3Jwt := encodeClaim(t, aExpClaim, aExpPub)

		aExpClaim.Exports[0].ClearRevocation(revPubKey)
		aExp4Jwt := encodeClaim(t, aExpClaim, aExpPub)

		aImpClaim := jwt.NewAccountClaims(aImpPub)
		aImpClaim.Name = "Import"
		aImpClaim.Imports.Add(&jwt.Import{
			Subject: "foo",
			Type:    jwt.Stream,
			Account: aExpPub,
			Token:   token,
		})
		aImpJwt := encodeClaim(t, aImpClaim, aImpPub)
		aImpCreds := newUser(t, aImpKp)

		dirSrv := t.TempDir()
		conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
		}
    `, ojwt, syspub, dirSrv)))

		t.Run("token-expired-on-connect", func(t *testing.T) {
			srv, _ := RunServerWithConfig(conf)
			defer srv.Shutdown()
			defer removeDir(t, dirSrv) // clean jwt directory

			updateJwt(t, srv.ClientURL(), sysCreds, sysJwt, 1)   // update system account jwt
			updateJwt(t, srv.ClientURL(), sysCreds, aExp3Jwt, 1) // set account jwt with revocation
			updateJwt(t, srv.ClientURL(), sysCreds, aImpJwt, 1)

			ncExp1 := natsConnect(t, srv.ClientURL(), nats.UserCredentials(aExpCreds))
			defer ncExp1.Close()

			ncImp := natsConnect(t, srv.ClientURL(), nats.UserCredentials(aImpCreds))
			defer ncImp.Close()

			sub, err := ncImp.SubscribeSync("foo")
			require_NoError(t, err)
			require_NoError(t, ncImp.Flush())
			require_NoError(t, ncExp1.Publish("foo", []byte("1")))
			_, err = sub.NextMsg(time.Second)
			require_Error(t, err)
			require_Equal(t, err.Error(), "nats: timeout")
		})

		t.Run("token-expired-on-update", func(t *testing.T) {
			srv, _ := RunServerWithConfig(conf)
			defer srv.Shutdown()
			defer removeDir(t, dirSrv) // clean jwt directory

			updateJwt(t, srv.ClientURL(), sysCreds, sysJwt, 1)   // update system account jwt
			updateJwt(t, srv.ClientURL(), sysCreds, aExp1Jwt, 1) // set account jwt with unrelated revocation
			updateJwt(t, srv.ClientURL(), sysCreds, aImpJwt, 1)

			ncExp1 := natsConnect(t, srv.ClientURL(), nats.UserCredentials(aExpCreds))
			defer ncExp1.Close()

			ncImp := natsConnect(t, srv.ClientURL(), nats.UserCredentials(aImpCreds))
			defer ncImp.Close()

			sub, err := ncImp.SubscribeSync("foo")
			require_NoError(t, err)
			require_NoError(t, ncImp.Flush())
			require_NoError(t, ncExp1.Publish("foo", []byte("1")))
			m1, err := sub.NextMsg(time.Second)
			require_NoError(t, err)
			require_Equal(t, string(m1.Data), "1")

			// The import adds a shadow subscription to the exporting account.
			aExp, err := srv.LookupAccount(aExpPub)
			require_NoError(t, err)
			r := aExp.sl.Match("foo")
			require_Len(t, len(r.psubs), 1)
			shadow := r.psubs[0]

			updateJwt(t, srv.ClientURL(), sysCreds, aExp2Jwt, 1) // set account jwt with unchanged revocations

			require_NoError(t, ncExp1.Publish("foo", []byte("2")))
			m2, err := sub.NextMsg(time.Second)
			require_NoError(t, err)
			require_Equal(t, string(m2.Data), "2")
			// Re-checking the import would have replaced the shadow subscription.
			r = aExp.sl.Match("foo")
			require_Len(t, len(r.psubs), 1)
			require_Equal(t, r.psubs[0], shadow)

			updateJwt(t, srv.ClientURL(), sysCreds, aExp3Jwt, 1) // set account jwt with revocation

			require_NoError(t, ncExp1.Publish("foo", []byte("3")))
			_, err = sub.NextMsg(time.Second)
			require_Error(t, err)
			require_Equal(t, err.Error(), "nats: timeout")

			updateJwt(t, srv.ClientURL(), sysCreds, aExp4Jwt, 1) // set account with revocation cleared

			require_NoError(t, ncExp1.Publish("foo", []byte("4")))
			m3, err := sub.NextMsg(time.Second)
			require_NoError(t, err)
			require_Equal(t, string(m3.Data), "4")
		})
	}
	t.Run("specific-key", func(t *testing.T) {
		test(false)
	})
	t.Run("all-key", func(t *testing.T) {
		test(true)
	})
}

func TestJWTAccountFetchTimeout(t *testing.T) {
	createAccountAndUser := func(pubKey, jwt1, creds1 *string) {
		t.Helper()
		kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
		*pubKey, _ = kp.PublicKey()
		claim := jwt.NewAccountClaims(*pubKey)
		var err error
		*jwt1, err = claim.Encode(oKp)
		require_NoError(t, err)
		ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
		seed, _ := ukp.Seed()
		upub, _ := ukp.PublicKey()
		uclaim := newJWTTestUserClaims()
		uclaim.Subject = upub
		ujwt1, err := uclaim.Encode(kp)
		require_NoError(t, err)
		*creds1 = genCredsFile(t, ujwt1, seed)
	}
	for _, cfg := range []string{
		`type: full`,
		`type: cache`,
	} {
		t.Run("", func(t *testing.T) {
			var syspub, sysjwt, sysCreds string
			createAccountAndUser(&syspub, &sysjwt, &sysCreds)
			var apub, ajwt1, aCreds1 string
			createAccountAndUser(&apub, &ajwt1, &aCreds1)
			dirSrv := t.TempDir()
			conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: {
			%s
			timeout: "100ms"
			dir: '%s'
		}
    `, ojwt, syspub, cfg, dirSrv)))
			srv, _ := RunServerWithConfig(conf)
			defer srv.Shutdown()
			updateJwt(t, srv.ClientURL(), sysCreds, sysjwt, 1) // update system account jwt
			start := time.Now()
			nc, err := nats.Connect(srv.ClientURL(), nats.UserCredentials(aCreds1))
			if err == nil {
				t.Fatal("expected an error, got none")
			} else if !strings.Contains(err.Error(), "Authorization Violation") {
				t.Fatalf("expected an authorization violation, got: %v", err)
			}
			if time.Since(start) > 300*time.Millisecond {
				t.Fatal("expected timeout earlier")
			}
			defer nc.Close()
		})
	}
}

func TestJWTAccountOps(t *testing.T) {
	op, _ := nkeys.CreateOperator()
	opPk, _ := op.PublicKey()
	sk, _ := nkeys.CreateOperator()
	skPk, _ := sk.PublicKey()
	opClaim := jwt.NewOperatorClaims(opPk)
	opClaim.SigningKeys.Add(skPk)
	opJwt, err := opClaim.Encode(op)
	require_NoError(t, err)
	createAccountAndUser := func(pubKey, jwt1, creds1 *string) {
		t.Helper()
		kp, _ := nkeys.CreateAccount()
		*pubKey, _ = kp.PublicKey()
		claim := jwt.NewAccountClaims(*pubKey)
		var err error
		*jwt1, err = claim.Encode(sk)
		require_NoError(t, err)

		ukp, _ := nkeys.CreateUser()
		seed, _ := ukp.Seed()
		upub, _ := ukp.PublicKey()
		uclaim := newJWTTestUserClaims()
		uclaim.Subject = upub

		ujwt1, err := uclaim.Encode(kp)
		require_NoError(t, err)
		*creds1 = genCredsFile(t, ujwt1, seed)
	}
	generateRequest := func(accs []string, kp nkeys.KeyPair) []byte {
		t.Helper()
		opk, _ := kp.PublicKey()
		c := jwt.NewGenericClaims(opk)
		c.Data["accounts"] = accs
		cJwt, err := c.Encode(kp)
		if err != nil {
			t.Fatalf("Expected no error %v", err)
		}
		return []byte(cJwt)
	}
	for _, cfg := range []string{
		`type: full
 		allow_delete: true`,
		`type: cache`,
	} {
		t.Run("", func(t *testing.T) {
			var syspub, sysjwt, sysCreds string
			createAccountAndUser(&syspub, &sysjwt, &sysCreds)
			var apub, ajwt1, aCreds1 string
			createAccountAndUser(&apub, &ajwt1, &aCreds1)
			sysid := canonicalKeyID(syspub)
			dirSrv := t.TempDir()
			conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: {
			%s
			dir: '%s'
		}
		resolver_preload: {
			%s: %s
		}
    `, opJwt, sysid, cfg, dirSrv, sysid, sysjwt)))
			disconnectErrChan := make(chan struct{}, 1)
			defer close(disconnectErrChan)
			srv, _ := RunServerWithConfig(conf)
			defer srv.Shutdown()
			updateJwt(t, srv.ClientURL(), sysCreds, sysjwt, 1) // update system account jwt
			// push jwt (for full resolver)
			updateJwt(t, srv.ClientURL(), sysCreds, ajwt1, 1) // set jwt
			nc := natsConnect(t, srv.ClientURL(), pqUserCredentials(t, sysCreds))
			defer nc.Close()
			// simulate nas resolver in case of a lookup request (cache)
			aid := canonicalKeyID(apub)
			nc.Subscribe(fmt.Sprintf(accLookupReqSubj, aid), func(msg *nats.Msg) {
				msg.Respond([]byte(ajwt1))
			})
			// connect so there is a reason to cache the request and so disconnect can be observed
			ncA := natsConnect(t, srv.ClientURL(), pqUserCredentials(t, aCreds1), nats.NoReconnect(),
				nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
					if err != nil && strings.Contains(err.Error(), "account authentication expired") {
						disconnectErrChan <- struct{}{}
					}
				}))
			defer ncA.Close()
			resp, err := nc.Request(accListReqSubj, nil, time.Second)
			require_NoError(t, err)
			require_True(t, strings.Contains(string(resp.Data), aid))
			require_True(t, strings.Contains(string(resp.Data), sysid))
			// delete nothing
			resp, err = nc.Request(accDeleteReqSubj, generateRequest([]string{}, op), time.Second)
			require_NoError(t, err)
			require_True(t, strings.Contains(string(resp.Data), `"message":"deleted 0 accounts"`))
			// issue delete, twice to also delete a non existing account
			// also switch which key used to sign the request
			for i := 0; i < 2; i++ {
				resp, err = nc.Request(accDeleteReqSubj, generateRequest([]string{aid}, sk), time.Second)
				require_NoError(t, err)
				require_True(t, strings.Contains(string(resp.Data), `"message":"deleted 1 accounts"`))
				resp, err = nc.Request(accListReqSubj, nil, time.Second)
				require_False(t, strings.Contains(string(resp.Data), aid))
				require_True(t, strings.Contains(string(resp.Data), sysid))
				require_NoError(t, err)
				if i > 0 {
					continue
				}
				select {
				case <-disconnectErrChan:
				case <-time.After(time.Second):
					t.Fatal("Callback not executed")
				}
			}
		})
	}
}

func createKey(t *testing.T) (nkeys.KeyPair, string) {
	t.Helper()
	kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, oKp.Algorithm())
	syspub, _ := kp.PublicKey()
	return kp, syspub
}

func encodeClaim(t *testing.T, claim *jwt.AccountClaims, _ string) string {
	t.Helper()
	theJWT, err := claim.Encode(oKp)
	require_NoError(t, err)
	return theJWT
}

// returns user creds
func newUserEx(t *testing.T, accKp nkeys.KeyPair, scoped bool, issuerAccount string) string {
	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, accKp.Algorithm())
	seed, _ := ukp.Seed()
	upub, _ := ukp.PublicKey()
	uclaim := jwt.NewUserClaims(upub)
	uclaim.SetScoped(scoped)
	if issuerAccount != _EMPTY_ {
		uclaim.IssuerAccount = issuerAccount
	}
	ujwt, err := uclaim.Encode(accKp)
	require_NoError(t, err)
	return genCredsFile(t, ujwt, seed)
}

// returns user creds
func newUser(t *testing.T, accKp nkeys.KeyPair) string {
	return newUserEx(t, accKp, false, "")
}

func TestJWTHeader(t *testing.T) {
	sysKp, syspub := createKey(t)
	sysJwt := encodeClaim(t, jwt.NewAccountClaims(syspub), syspub)
	sysCreds := newUser(t, sysKp)

	test := func(share bool) {
		aExpKp, aExpPub := createKey(t)
		aExpClaim := jwt.NewAccountClaims(aExpPub)
		aExpClaim.Exports.Add(&jwt.Export{
			Name:     "test",
			Subject:  "srvc",
			Type:     jwt.Service,
			TokenReq: false,
			Latency: &jwt.ServiceLatency{
				Sampling: jwt.Headers,
				Results:  "res",
			},
		})
		aExpJwt := encodeClaim(t, aExpClaim, aExpPub)
		aExpCreds := newUser(t, aExpKp)

		aImpKp, aImpPub := createKey(t)
		aImpClaim := jwt.NewAccountClaims(aImpPub)
		aImpClaim.Imports.Add(&jwt.Import{
			Name:    "test",
			Subject: "srvc",
			Account: aExpPub,
			Type:    jwt.Service,
			Share:   share,
		})
		aImpJwt := encodeClaim(t, aImpClaim, aImpPub)
		aImpCreds := newUser(t, aImpKp)

		dirSrv := t.TempDir()
		conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
		}
    `, ojwt, syspub, dirSrv)))
		srv, _ := RunServerWithConfig(conf)
		defer srv.Shutdown()
		updateJwt(t, srv.ClientURL(), sysCreds, sysJwt, 1) // update system account jwt
		updateJwt(t, srv.ClientURL(), sysCreds, aExpJwt, 1)
		updateJwt(t, srv.ClientURL(), sysCreds, aImpJwt, 1)

		expNc := natsConnect(t, srv.ClientURL(), nats.UserCredentials(aExpCreds))
		defer expNc.Close()
		resChan := make(chan *nats.Msg, 1)
		expNc.ChanSubscribe("res", resChan)
		sub, err := expNc.Subscribe("srvc", func(msg *nats.Msg) {
			msg.Respond(nil)
		})
		require_NoError(t, err)
		defer sub.Unsubscribe()

		impNc := natsConnect(t, srv.ClientURL(), nats.UserCredentials(aImpCreds))
		defer impNc.Close()
		// send request w/o header
		_, err = impNc.Request("srvc", []byte("msg1"), time.Second)
		require_NoError(t, err)
		require_True(t, len(resChan) == 0)

		_, err = impNc.RequestMsg(&nats.Msg{
			Subject: "srvc", Data: []byte("msg2"), Header: nats.Header{
				"X-B3-Sampled": []string{"1"},
				"Share":        []string{"Me"}}}, time.Second)
		require_NoError(t, err)
		select {
		case <-time.After(time.Second):
			t.Fatalf("should have received a response")
		case m := <-resChan:
			obj := map[string]any{}
			err = json.Unmarshal(m.Data, &obj)
			require_NoError(t, err)
			// test if shared is honored
			reqInfo := obj["requestor"].(map[string]any)
			// fields always set
			require_True(t, reqInfo["acc"] != nil)
			require_True(t, reqInfo["rtt"] != nil)

			// fields only set when shared
			_, ok1 := reqInfo["lang"]
			_, ok2 := reqInfo["ver"]
			_, ok3 := reqInfo["host"]
			_, ok4 := reqInfo["start"]
			if !share {
				ok1 = !ok1
				ok2 = !ok2
				ok3 = !ok3
				ok4 = !ok4
			}
			require_True(t, ok1)
			require_True(t, ok2)
			require_True(t, ok3)
			require_True(t, ok4)

		}
		require_True(t, len(resChan) == 0)
	}
	test(true)
	test(false)
}

func TestJWTAccountImportsWithWildcardSupport(t *testing.T) {
	test := func(aExpPub, aExpJwt, aExpCreds, aImpPub, aImpJwt, aImpCreds string, jsEnabled bool, exSubExpect, exPub, imReq, imSubExpect string) {
		t.Helper()

		var jsSetting string
		if jsEnabled {
			jsSetting = "jetstream: {max_mem_store: 10Mb, max_file_store: 10Mb}"
		}

		_, aSysPub := createKey(t)
		aSysClaim := jwt.NewAccountClaims(aSysPub)
		aSysJwt := encodeClaim(t, aSysClaim, aSysPub)
		cf := createConfFile(t, []byte(fmt.Sprintf(`
		port: -1
		operator = %s
		resolver = MEMORY
		resolver_preload = {
			%s : "%s"
			%s : "%s"
			%s : "%s"
		}
		system_account: %s
		%s
		`, ojwt, aExpPub, aExpJwt, aImpPub, aImpJwt, aSysPub, aSysJwt, aSysPub, jsSetting)))

		s, opts := RunServerWithConfig(cf)
		defer s.Shutdown()

		ncExp := natsConnect(t, fmt.Sprintf("nats://%s:%d", opts.Host, opts.Port), nats.UserCredentials(aExpCreds))
		defer ncExp.Close()

		ncImp := natsConnect(t, fmt.Sprintf("nats://%s:%d", opts.Host, opts.Port), nats.UserCredentials(aImpCreds))
		defer ncImp.Close()

		// Create subscriber for the service endpoint in foo.
		_, err := ncExp.Subscribe(exSubExpect, func(m *nats.Msg) {
			m.Respond([]byte("yes!"))
		})
		require_NoError(t, err)
		ncExp.Flush()

		// Now test service import.
		if resp, err := ncImp.Request(imReq, []byte("yes?"), time.Second); err != nil {
			t.Fatalf("Expected a response to request %s got: %v", imReq, err)
		} else if string(resp.Data) != "yes!" {
			t.Fatalf("Expected a response of %q, got %q", "yes!", resp.Data)
		}
		subBar, err := ncImp.SubscribeSync(imSubExpect)
		require_NoError(t, err)
		ncImp.Flush()

		ncExp.Publish(exPub, []byte("event!"))

		if m, err := subBar.NextMsg(time.Second); err != nil {
			t.Fatalf("Expected a stream message got %v", err)
		} else if string(m.Data) != "event!" {
			t.Fatalf("Expected a response of %q, got %q", "event!", m.Data)
		}
	}
	createExporter := func() (string, string, string) {
		t.Helper()
		aExpKp, aExpPub := createKey(t)
		aExpClaim := jwt.NewAccountClaims(aExpPub)
		aExpClaim.Name = "Export"
		aExpClaim.Exports.Add(&jwt.Export{
			Subject: "$request.*.$in.*.>",
			Type:    jwt.Service,
		}, &jwt.Export{
			Subject: "$events.*.$in.*.>",
			Type:    jwt.Stream,
		})
		aExpJwt := encodeClaim(t, aExpClaim, aExpPub)
		aExpCreds := newUser(t, aExpKp)
		return aExpPub, aExpJwt, aExpCreds
	}
	t.Run("To", func(t *testing.T) {
		aExpPub, aExpJwt, aExpCreds := createExporter()
		aImpKp, aImpPub := createKey(t)
		aImpClaim := jwt.NewAccountClaims(aImpPub)
		aImpClaim.Name = "Import"
		aImpClaim.Imports.Add(&jwt.Import{
			Subject: "my.request.*.*.>",
			Type:    jwt.Service,
			To:      "$request.*.$in.*.>", // services have local and remote switched between Subject and To
			Account: aExpPub,
		}, &jwt.Import{
			Subject: "$events.*.$in.*.>",
			Type:    jwt.Stream,
			To:      "prefix",
			Account: aExpPub,
		})
		aImpJwt := encodeClaim(t, aImpClaim, aImpPub)
		aImpCreds := newUser(t, aImpKp)
		test(aExpPub, aExpJwt, aExpCreds, aImpPub, aImpJwt, aImpCreds, false,
			"$request.1.$in.2.bar", "$events.1.$in.2.bar",
			"my.request.1.2.bar", "prefix.$events.1.$in.2.bar")
	})
	t.Run("LocalSubject-No-Reorder", func(t *testing.T) {
		aExpPub, aExpJwt, aExpCreds := createExporter()
		aImpKp, aImpPub := createKey(t)
		aImpClaim := jwt.NewAccountClaims(aImpPub)
		aImpClaim.Name = "Import"
		aImpClaim.Imports.Add(&jwt.Import{
			Subject:      "$request.*.$in.*.>",
			Type:         jwt.Service,
			LocalSubject: "my.request.*.*.>",
			Account:      aExpPub,
		}, &jwt.Import{
			Subject:      "$events.*.$in.*.>",
			Type:         jwt.Stream,
			LocalSubject: "my.events.*.*.>",
			Account:      aExpPub,
		})
		aImpJwt := encodeClaim(t, aImpClaim, aImpPub)
		aImpCreds := newUser(t, aImpKp)
		test(aExpPub, aExpJwt, aExpCreds, aImpPub, aImpJwt, aImpCreds, false,
			"$request.1.$in.2.bar", "$events.1.$in.2.bar",
			"my.request.1.2.bar", "my.events.1.2.bar")
	})
	t.Run("LocalSubject-Reorder", func(t *testing.T) {
		for _, jsEnabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%t", jsEnabled), func(t *testing.T) {
				aExpPub, aExpJwt, aExpCreds := createExporter()
				aImpKp, aImpPub := createKey(t)
				aImpClaim := jwt.NewAccountClaims(aImpPub)
				aImpClaim.Name = "Import"
				aImpClaim.Imports.Add(&jwt.Import{
					Subject:      "$request.*.$in.*.>",
					Type:         jwt.Service,
					LocalSubject: "my.request.$2.$1.>",
					Account:      aExpPub,
				}, &jwt.Import{
					Subject:      "$events.*.$in.*.>",
					Type:         jwt.Stream,
					LocalSubject: "my.events.$2.$1.>",
					Account:      aExpPub,
				})
				aImpJwt := encodeClaim(t, aImpClaim, aImpPub)
				aImpCreds := newUser(t, aImpKp)
				test(aExpPub, aExpJwt, aExpCreds, aImpPub, aImpJwt, aImpCreds, jsEnabled,
					"$request.2.$in.1.bar", "$events.1.$in.2.bar",
					"my.request.1.2.bar", "my.events.2.1.bar")
			})
		}
	})
}

func TestJWTAccountTokenImportMisuse(t *testing.T) {
	sysKp, syspub := createKey(t)
	sysJwt := encodeClaim(t, jwt.NewAccountClaims(syspub), syspub)
	sysCreds := newUser(t, sysKp)

	aExpKp, aExpPub := createKey(t)
	aExpClaim := jwt.NewAccountClaims(aExpPub)
	aExpClaim.Name = "Export"
	aExpClaim.Exports.Add(&jwt.Export{
		Subject:  "$events.*.$in.*.>",
		Type:     jwt.Stream,
		TokenReq: true,
	}, &jwt.Export{
		Subject:  "foo",
		Type:     jwt.Stream,
		TokenReq: true,
	})
	aExpJwt := encodeClaim(t, aExpClaim, aExpPub)

	createImportingAccountClaim := func(aImpKp nkeys.KeyPair, aExpPub string, ac *jwt.ActivationClaims) (string, string) {
		t.Helper()
		token, err := ac.Encode(aExpKp)
		require_NoError(t, err)

		aImpPub, err := aImpKp.PublicKey()
		require_NoError(t, err)
		aImpClaim := jwt.NewAccountClaims(aImpPub)
		aImpClaim.Name = "Import"
		aImpClaim.Imports.Add(&jwt.Import{
			Subject: "$events.*.$in.*.>",
			Type:    jwt.Stream,
			Account: aExpPub,
			Token:   token,
		})
		aImpJwt := encodeClaim(t, aImpClaim, aImpPub)
		aImpCreds := newUser(t, aImpKp)
		return aImpJwt, aImpCreds
	}

	testConnect := func(aExpPub, aExpJwt, aImpPub, aImpJwt, aImpCreds string) {
		t.Helper()
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/A/" {
				// Server startup
				w.Write(nil)
			} else if r.URL.Path == "/A/"+aExpPub {
				w.Write([]byte(aExpJwt))
			} else if r.URL.Path == "/A/"+aImpPub {
				w.Write([]byte(aImpJwt))
			} else {
				t.Fatal("not expected")
			}
		}))
		defer ts.Close()
		cf := createConfFile(t, []byte(fmt.Sprintf(`
			listen: 127.0.0.1:-1
			operator: %s
			resolver: URL("%s/A/")
		`, ojwt, ts.URL)))

		s, opts := RunServerWithConfig(cf)
		defer s.Shutdown()

		ncImp, err := nats.Connect(fmt.Sprintf("nats://%s:%d", opts.Host, opts.Port), nats.UserCredentials(aImpCreds))
		require_Error(t, err) // misuse needs to result in an error
		defer ncImp.Close()
	}

	testNatsResolver := func(aImpJwt string) {
		t.Helper()
		dirSrv := t.TempDir()
		cf := createConfFile(t, []byte(fmt.Sprintf(`
			listen: 127.0.0.1:-1
			operator: %s
			system_account: %s
			resolver: {
				type: full
				dir: '%s'
			}
		`, ojwt, syspub, dirSrv)))

		s, _ := RunServerWithConfig(cf)
		defer s.Shutdown()

		require_True(t, updateJwt(t, s.ClientURL(), sysCreds, sysJwt, 1) == 1)
		require_True(t, updateJwt(t, s.ClientURL(), sysCreds, aExpJwt, 1) == 1)
		require_True(t, updateJwt(t, s.ClientURL(), sysCreds, aImpJwt, 1) == 0) // assure this did not succeed
	}

	t.Run("wrong-account", func(t *testing.T) {
		aImpKp, aImpPub := createKey(t)
		ac := &jwt.ActivationClaims{}
		_, ac.Subject = createKey(t) // on purpose issue this token for another account
		ac.ImportSubject = "$events.*.$in.*.>"
		ac.ImportType = jwt.Stream

		aImpJwt, aImpCreds := createImportingAccountClaim(aImpKp, aExpPub, ac)
		testConnect(aExpPub, aExpJwt, aImpPub, aImpJwt, aImpCreds)
		testNatsResolver(aImpJwt)
	})

	t.Run("different-subject", func(t *testing.T) {
		aImpKp, aImpPub := createKey(t)
		ac := &jwt.ActivationClaims{}
		ac.Subject = aImpPub
		ac.ImportSubject = "foo" // on purpose use a subject from another export
		ac.ImportType = jwt.Stream

		aImpJwt, aImpCreds := createImportingAccountClaim(aImpKp, aExpPub, ac)
		testConnect(aExpPub, aExpJwt, aImpPub, aImpJwt, aImpCreds)
		testNatsResolver(aImpJwt)
	})

	t.Run("non-existing-subject", func(t *testing.T) {
		aImpKp, aImpPub := createKey(t)
		ac := &jwt.ActivationClaims{}
		ac.Subject = aImpPub
		ac.ImportSubject = "does-not-exist-or-from-different-export" // on purpose use a non exported subject
		ac.ImportType = jwt.Stream

		aImpJwt, aImpCreds := createImportingAccountClaim(aImpKp, aExpPub, ac)
		testConnect(aExpPub, aExpJwt, aImpPub, aImpJwt, aImpCreds)
		testNatsResolver(aImpJwt)
	})
}

func TestJWTResponseThreshold(t *testing.T) {
	respThresh := 20 * time.Millisecond
	aExpKp, aExpPub := createKey(t)
	aExpClaim := jwt.NewAccountClaims(aExpPub)
	aExpClaim.Name = "Export"
	aExpClaim.Exports.Add(&jwt.Export{
		Subject:           "srvc",
		Type:              jwt.Service,
		ResponseThreshold: respThresh,
	})
	aExpJwt := encodeClaim(t, aExpClaim, aExpPub)
	aExpCreds := newUser(t, aExpKp)

	aImpKp, aImpPub := createKey(t)
	aImpClaim := jwt.NewAccountClaims(aImpPub)
	aImpClaim.Name = "Import"
	aImpClaim.Imports.Add(&jwt.Import{
		Subject: "srvc",
		Type:    jwt.Service,
		Account: aExpPub,
	})
	aImpJwt := encodeClaim(t, aImpClaim, aImpPub)
	aImpCreds := newUser(t, aImpKp)

	cf := createConfFile(t, []byte(fmt.Sprintf(`
		port: -1
		operator = %s
		resolver = MEMORY
		resolver_preload = {
			%s : "%s"
			%s : "%s"
		}
		`, ojwt, aExpPub, aExpJwt, aImpPub, aImpJwt)))

	s, opts := RunServerWithConfig(cf)
	defer s.Shutdown()

	ncExp := natsConnect(t, fmt.Sprintf("nats://%s:%d", opts.Host, opts.Port), nats.UserCredentials(aExpCreds))
	defer ncExp.Close()

	ncImp := natsConnect(t, fmt.Sprintf("nats://%s:%d", opts.Host, opts.Port), nats.UserCredentials(aImpCreds))
	defer ncImp.Close()

	delayChan := make(chan time.Duration, 1)

	// Create subscriber for the service endpoint in foo.
	_, err := ncExp.Subscribe("srvc", func(m *nats.Msg) {
		time.Sleep(<-delayChan)
		m.Respond([]byte("yes!"))
	})
	require_NoError(t, err)
	ncExp.Flush()

	t.Run("No-Timeout", func(t *testing.T) {
		delayChan <- respThresh / 2
		if resp, err := ncImp.Request("srvc", []byte("yes?"), 4*respThresh); err != nil {
			t.Fatalf("Expected a response to request srvc got: %v", err)
		} else if string(resp.Data) != "yes!" {
			t.Fatalf("Expected a response of %q, got %q", "yes!", resp.Data)
		}
	})
	t.Run("Timeout", func(t *testing.T) {
		delayChan <- 2 * respThresh
		if _, err := ncImp.Request("srvc", []byte("yes?"), 4*respThresh); err == nil || err != nats.ErrTimeout {
			t.Fatalf("Expected a timeout")
		}
	})
}

func TestJWTJetStreamTiers(t *testing.T) {
	sysKp, syspub := createKey(t)
	sysJwt := encodeClaim(t, jwt.NewAccountClaims(syspub), syspub)
	sysCreds := newUser(t, sysKp)

	accKp, accPub := createKey(t)
	accClaim := jwt.NewAccountClaims(accPub)
	accClaim.Name = "acc"
	accClaim.Limits.JetStreamTieredLimits["R1"] = jwt.JetStreamLimits{
		DiskStorage: 1100, MemoryStorage: 0, Consumer: 2, Streams: 2}
	accJwt1 := encodeClaim(t, accClaim, accPub)
	accCreds := newUser(t, accKp)

	start := time.Now()

	storeDir := t.TempDir()

	dirSrv := t.TempDir()
	cf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		server_name: s1
		jetstream: {max_mem_store: 256MB, max_file_store: 2GB, store_dir: '%s'}
		leaf {
			listen: 127.0.0.1:-1
		}
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
		}
	`, storeDir, ojwt, syspub, dirSrv)))

	s, _ := RunServerWithConfig(cf)
	defer s.Shutdown()

	updateJwt(t, s.ClientURL(), sysCreds, sysJwt, 1)
	updateJwt(t, s.ClientURL(), sysCreds, accJwt1, 1)

	nc := natsConnect(t, s.ClientURL(), nats.UserCredentials(accCreds))
	defer nc.Close()

	js, err := nc.JetStream()
	require_NoError(t, err)

	// Test tiers up to stream limits
	_, err = js.AddStream(&nats.StreamConfig{Name: "testR1-1", Replicas: 1, Subjects: []string{"testR1-1"}})
	require_NoError(t, err)
	_, err = js.AddStream(&nats.StreamConfig{Name: "testR1-2", Replicas: 1, Subjects: []string{"testR1-2"}})
	require_NoError(t, err)

	// Test exceeding tiered stream limit
	_, err = js.AddStream(&nats.StreamConfig{Name: "testR1-3", Replicas: 1, Subjects: []string{"testR1-3"}})
	require_Error(t, err)
	require_Equal(t, err.Error(), "nats: maximum number of streams reached")

	// Test tiers up to consumer limits
	_, err = js.AddConsumer("testR1-1", &nats.ConsumerConfig{Durable: "dur1", AckPolicy: nats.AckExplicitPolicy})
	require_NoError(t, err)
	_, err = js.AddConsumer("testR1-1", &nats.ConsumerConfig{Durable: "dur3", AckPolicy: nats.AckExplicitPolicy})
	require_NoError(t, err)

	// test exceeding tiered consumer limits
	_, err = js.AddConsumer("testR1-1", &nats.ConsumerConfig{Durable: "dur4", AckPolicy: nats.AckExplicitPolicy})
	require_Error(t, err)
	require_Equal(t, err.Error(), "nats: maximum consumers limit reached")
	_, err = js.AddConsumer("testR1-1", &nats.ConsumerConfig{Durable: "dur5", AckPolicy: nats.AckExplicitPolicy})
	require_Error(t, err)
	require_Equal(t, err.Error(), "nats: maximum consumers limit reached")

	// test tiered storage limit
	msg := [512]byte{}
	_, err = js.Publish("testR1-1", msg[:])
	require_NoError(t, err)
	_, err = js.Publish("testR1-2", msg[:])
	require_NoError(t, err)

	ainfo, err := js.AccountInfo()
	require_NoError(t, err)
	require_Equal(t, ainfo.Tiers["R1"].Store, 1100)

	// test exceeding tiered storage limit
	_, err = js.Publish("testR1-1", []byte("1"))
	require_Error(t, err)
	require_Equal(t, err.Error(), "nats: resource limits exceeded for account")

	// Check that storage has not increased after the rejected publish.
	ainfo, err = js.AccountInfo()
	require_NoError(t, err)
	require_Equal(t, ainfo.Tiers["R1"].Store, 1100)

	time.Sleep(time.Second - time.Since(start)) // make sure the time stamp changes
	accClaim.Limits.JetStreamTieredLimits["R1"] = jwt.JetStreamLimits{
		DiskStorage: 1650, MemoryStorage: 0, Consumer: 1, Streams: 3}
	accJwt2 := encodeClaim(t, accClaim, accPub)
	updateJwt(t, s.ClientURL(), sysCreds, accJwt2, 1)

	// test same sequence as before, add stream, fail add stream, add consumer, fail add consumer, publish, fail publish
	_, err = js.AddStream(&nats.StreamConfig{Name: "testR1-3", Replicas: 1, Subjects: []string{"testR1-3"}})
	require_NoError(t, err)
	_, err = js.AddStream(&nats.StreamConfig{Name: "testR1-4", Replicas: 1, Subjects: []string{"testR1-4"}})
	require_Error(t, err)
	require_Equal(t, err.Error(), "nats: maximum number of streams reached")
	_, err = js.AddConsumer("testR1-3", &nats.ConsumerConfig{Durable: "dur6", AckPolicy: nats.AckExplicitPolicy})
	require_NoError(t, err)
	_, err = js.AddConsumer("testR1-3", &nats.ConsumerConfig{Durable: "dur7", AckPolicy: nats.AckExplicitPolicy})
	require_Error(t, err)
	require_Equal(t, err.Error(), "nats: maximum consumers limit reached")

	// At this point it will be exactly at the DiskStorage limit so it should not fail.
	_, err = js.Publish("testR1-3", msg[:])
	require_NoError(t, err)
	ainfo, err = js.AccountInfo()
	require_NoError(t, err)
	require_Equal(t, ainfo.Tiers["R1"].Store, 1650)

	_, err = js.Publish("testR1-3", []byte("1"))
	require_Error(t, err)
	require_Equal(t, err.Error(), "nats: resource limits exceeded for account")

	// Should remain at the same usage.
	ainfo, err = js.AccountInfo()
	require_NoError(t, err)
	require_Equal(t, ainfo.Tiers["R1"].Store, 1650)
}

func TestJWTJetStreamMaxAckPending(t *testing.T) {
	sysKp, syspub := createKey(t)
	sysJwt := encodeClaim(t, jwt.NewAccountClaims(syspub), syspub)
	sysCreds := newUser(t, sysKp)

	accKp, accPub := createKey(t)
	accClaim := jwt.NewAccountClaims(accPub)
	accClaim.Name = "acc"
	accClaim.Limits.JetStreamTieredLimits["R1"] = jwt.JetStreamLimits{
		DiskStorage: jwt.NoLimit, MemoryStorage: jwt.NoLimit,
		Consumer: jwt.NoLimit, Streams: jwt.NoLimit, MaxAckPending: int64(1000),
	}
	accJwt1 := encodeClaim(t, accClaim, accPub)
	accCreds := newUser(t, accKp)

	start := time.Now()

	storeDir := t.TempDir()

	dirSrv := t.TempDir()
	cf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		server_name: s1
		jetstream: {max_mem_store: 256MB, max_file_store: 2GB, store_dir: '%s'}
		leaf {
			listen: 127.0.0.1:-1
		}
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
		}
	`, storeDir, ojwt, syspub, dirSrv)))

	s, _ := RunServerWithConfig(cf)
	defer s.Shutdown()

	updateJwt(t, s.ClientURL(), sysCreds, sysJwt, 1)
	updateJwt(t, s.ClientURL(), sysCreds, accJwt1, 1)

	nc := natsConnect(t, s.ClientURL(), nats.UserCredentials(accCreds))
	defer nc.Close()

	js, err := nc.JetStream()
	require_NoError(t, err)

	_, err = js.AddStream(&nats.StreamConfig{Name: "foo", Replicas: 1})
	require_NoError(t, err)

	_, err = js.AddConsumer("foo", &nats.ConsumerConfig{
		Durable: "dur1", AckPolicy: nats.AckAllPolicy, MaxAckPending: 2000})
	require_Error(t, err)
	require_Equal(t, err.Error(), "nats: consumer max ack pending exceeds system limit of 1000")

	ci, err := js.AddConsumer("foo", &nats.ConsumerConfig{
		Durable: "dur2", AckPolicy: nats.AckAllPolicy, MaxAckPending: 500})
	require_NoError(t, err)
	require_True(t, ci.Config.MaxAckPending == 500)

	_, err = js.UpdateConsumer("foo", &nats.ConsumerConfig{
		Durable: "dur2", AckPolicy: nats.AckAllPolicy, MaxAckPending: 2000})
	require_Error(t, err)
	require_Equal(t, err.Error(), "nats: consumer max ack pending exceeds system limit of 1000")

	time.Sleep(time.Second - time.Since(start)) // make sure the time stamp changes
	accClaim.Limits.JetStreamTieredLimits["R1"] = jwt.JetStreamLimits{
		DiskStorage: jwt.NoLimit, MemoryStorage: jwt.NoLimit, Consumer: jwt.NoLimit,
		Streams: jwt.NoLimit, MaxAckPending: int64(2000)}
	accJwt2 := encodeClaim(t, accClaim, accPub)
	updateJwt(t, s.ClientURL(), sysCreds, accJwt2, 1)

	ci, err = js.UpdateConsumer("foo", &nats.ConsumerConfig{
		Durable: "dur2", AckPolicy: nats.AckAllPolicy, MaxAckPending: 2000})
	require_NoError(t, err)
	require_True(t, ci.Config.MaxAckPending == 2000)
}

func TestJWTJetStreamMaxStore(t *testing.T) {
	sysKp, syspub := createKey(t)
	sysJwt := encodeClaim(t, jwt.NewAccountClaims(syspub), syspub)
	sysCreds := newUser(t, sysKp)

	accKp, accPub := createKey(t)
	accClaim := jwt.NewAccountClaims(accPub)
	accClaim.Name = "acc"
	accClaim.Limits.JetStreamTieredLimits["R1"] = jwt.JetStreamLimits{
		DiskStorage: 1024, MemoryStorage: jwt.NoLimit,
		Consumer: jwt.NoLimit, Streams: jwt.NoLimit,
		DiskMaxStreamBytes: 1024, MaxBytesRequired: false,
	}
	accJwt1 := encodeClaim(t, accClaim, accPub)
	accCreds := newUser(t, accKp)

	start := time.Now()

	storeDir := t.TempDir()

	dirSrv := t.TempDir()
	cf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		server_name: s1
		jetstream: {max_mem_store: 256MB, max_file_store: 2GB, store_dir: '%s'}
		leaf {
			listen: 127.0.0.1:-1
		}
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
		}
	`, storeDir, ojwt, syspub, dirSrv)))

	s, _ := RunServerWithConfig(cf)
	defer s.Shutdown()

	updateJwt(t, s.ClientURL(), sysCreds, sysJwt, 1)
	updateJwt(t, s.ClientURL(), sysCreds, accJwt1, 1)

	nc := natsConnect(t, s.ClientURL(), nats.UserCredentials(accCreds))
	defer nc.Close()

	js, err := nc.JetStream()
	require_NoError(t, err)

	_, err = js.AddStream(&nats.StreamConfig{Name: "foo", Replicas: 1, MaxBytes: 2048})
	require_Error(t, err, NewJSStorageResourcesExceededError())
	_, err = js.AddStream(&nats.StreamConfig{Name: "foo", Replicas: 1, MaxBytes: 1024})
	require_NoError(t, err)

	msg := [900]byte{}
	_, err = js.Publish("foo", msg[:])
	require_NoError(t, err)
	_, err = js.Publish("foo", msg[:]) // exceeds storage limit
	require_Error(t, err)
	require_Equal(t, err.Error(), "nats: resource limits exceeded for account")

	time.Sleep(time.Second - time.Since(start)) // make sure the time stamp changes
	accClaim.Limits.JetStreamTieredLimits["R1"] = jwt.JetStreamLimits{
		DiskStorage: 3072, MemoryStorage: jwt.NoLimit, Consumer: jwt.NoLimit, Streams: jwt.NoLimit,
		DiskMaxStreamBytes: 2048, MaxBytesRequired: true}
	accJwt2 := encodeClaim(t, accClaim, accPub)
	updateJwt(t, s.ClientURL(), sysCreds, accJwt2, 1)

	_, err = js.AddStream(&nats.StreamConfig{Name: "bar", Replicas: 1, MaxBytes: 3000})
	require_Error(t, err, NewJSStorageResourcesExceededError())
	_, err = js.AddStream(&nats.StreamConfig{Name: "bar", Replicas: 1, MaxBytes: 2048})
	require_NoError(t, err)

	ainfo, err := js.AccountInfo()
	require_NoError(t, err)
	require_Equal(t, ainfo.Tiers["R1"].Store, 933)

	// This should be exactly at the limit of the account.
	_, err = js.Publish("foo", []byte(strings.Repeat("A", 991)))
	require_NoError(t, err)
	ainfo, err = js.AccountInfo()
	require_NoError(t, err)
	require_Equal(t, ainfo.Tiers["R1"].Store, 1024)
	_, err = js.Publish("bar", []byte(strings.Repeat("A", 2015)))
	require_NoError(t, err)
	ainfo, err = js.AccountInfo()
	require_NoError(t, err)
	require_Equal(t, ainfo.Tiers["R1"].Store, 3072)

	// Exceed storage limit.
	_, err = js.Publish("bar", []byte("1"))
	require_Error(t, err)
	require_Equal(t, err.Error(), "nats: resource limits exceeded for account")

	// Confirm no changes after rejected publish.
	ainfo, err = js.AccountInfo()
	require_NoError(t, err)
	require_Equal(t, ainfo.Tiers["R1"].Store, 3072)

	// test disabling max bytes required
	_, err = js.UpdateStream(&nats.StreamConfig{Name: "bar", Replicas: 1})
	require_Error(t, err)
	require_Equal(t, err.Error(), "nats: account requires a stream config to have max bytes set")
}

func TestJWTQueuePermissions(t *testing.T) {
	aExpKp, aExpPub := createKey(t)
	aExpClaim := jwt.NewAccountClaims(aExpPub)
	aExpJwt := encodeClaim(t, aExpClaim, aExpPub)
	newUser := func(t *testing.T, permType string) string {
		ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
		seed, _ := ukp.Seed()
		upub, _ := ukp.PublicKey()
		uclaim := newJWTTestUserClaims()
		uclaim.Subject = upub
		switch permType {
		case "allow":
			uclaim.Permissions.Sub.Allow.Add("foo.> *.dev")
		case "deny":
			uclaim.Permissions.Sub.Deny.Add("foo.> *.dev")
		}
		ujwt, err := uclaim.Encode(aExpKp)
		require_NoError(t, err)
		return genCredsFile(t, ujwt, seed)
	}
	confFileName := createConfFile(t, []byte(fmt.Sprintf(`
		port: -1
		operator = %s
		resolver = MEMORY
		resolver_preload = {
			%s : %s
		}`, ojwt, aExpPub, aExpJwt)))
	opts, err := ProcessConfigFile(confFileName)
	if err != nil {
		t.Fatalf("Received unexpected error %s", err)
	}
	opts.NoLog, opts.NoSigs = true, true
	errChan := make(chan error, 1)
	defer close(errChan)
	s := RunServer(opts)
	defer s.Shutdown()

	for _, test := range []struct {
		permType    string
		queue       string
		errExpected bool
	}{
		{"allow", "queue.dev", false},
		{"allow", "", true},
		{"allow", "bad", true},
		{"deny", "", false},
		{"deny", "queue.dev", true},
	} {
		t.Run(test.permType+test.queue, func(t *testing.T) {
			usrCreds := newUser(t, test.permType)
			nc, err := nats.Connect(fmt.Sprintf("nats://127.0.0.1:%d", opts.Port),
				nats.ErrorHandler(func(conn *nats.Conn, s *nats.Subscription, err error) {
					errChan <- err
				}),
				nats.UserCredentials(usrCreds))
			if err != nil {
				t.Fatalf("No error expected: %v", err)
			}
			defer nc.Close()
			if test.queue == "" {
				if _, err := nc.Subscribe("foo.bar", func(msg *nats.Msg) {}); err != nil {
					t.Fatalf("no error expected: %v", err)
				}
			} else {
				if _, err := nc.QueueSubscribe("foo.bar", test.queue, func(msg *nats.Msg) {}); err != nil {
					t.Fatalf("no error expected: %v", err)
				}
			}
			nc.Flush()
			select {
			case err := <-errChan:
				if !test.errExpected {
					t.Fatalf("Expected no error, got %v", err)
				}
				if !strings.Contains(err.Error(), `Permissions Violation for Subscription to "foo.bar"`) {
					t.Fatalf("error %v", err)
				}
			case <-time.After(150 * time.Millisecond):
				if test.errExpected {
					t.Fatal("Expected an error")
				}
			}
		})

	}
}

func TestJWTScopedSigningKeys(t *testing.T) {
	sysKp, syspub := createKey(t)
	sysJwt := encodeClaim(t, jwt.NewAccountClaims(syspub), syspub)
	sysCreds := newUser(t, sysKp)

	_, aExpPub := createKey(t)
	accClaim := jwt.NewAccountClaims(aExpPub)
	accClaim.Name = "acc"

	aSignNonScopedKp, aSignNonScopedPub := createKey(t)
	accClaim.SigningKeys.Add(aSignNonScopedPub)

	aSignScopedKp, aSignScopedPub := createKey(t)
	signer := jwt.NewUserScope()
	signer.Key = aSignScopedPub
	signer.Template.Pub.Deny.Add("denied")
	signer.Template.Payload = 5
	signer.Template.AllowedConnectionTypes.Add(jwt.ConnectionTypeStandard)
	accClaim.SigningKeys.AddScopedSigner(signer)
	accJwt := encodeClaim(t, accClaim, aExpPub)

	aNonScopedCreds := newUserEx(t, aSignNonScopedKp, false, aExpPub)
	aBadScopedCreds := newUserEx(t, aSignScopedKp, false, aExpPub)
	aScopedCreds := newUserEx(t, aSignScopedKp, true, aExpPub)

	dirSrv := t.TempDir()
	cf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
		}
		websocket {
			listen: 127.0.0.1:-1
			no_tls: true
		}
    `, ojwt, syspub, dirSrv)))
	s, opts := RunServerWithConfig(cf)
	defer s.Shutdown()

	url := fmt.Sprintf("nats://%s:%d", opts.Host, opts.Port)
	wsUrl := fmt.Sprintf("ws://%s:%d", opts.Websocket.Host, opts.Websocket.Port)
	errChan := make(chan error, 1)
	defer close(errChan)
	awaitError := func(expected bool) {
		t.Helper()
		select {
		case err := <-errChan:
			if !expected {
				t.Fatalf("Expected no error, got %v", err)
			}
		case <-time.After(150 * time.Millisecond):
			if expected {
				t.Fatal("Expected an error")
			}
		}
	}
	errHdlr := nats.ErrorHandler(func(conn *nats.Conn, s *nats.Subscription, err error) {
		errChan <- err
	})
	if updateJwt(t, url, sysCreds, sysJwt, 1) != 1 {
		t.Error("Expected update to pass")
	} else if updateJwt(t, url, sysCreds, accJwt, 1) != 1 {
		t.Error("Expected update to pass")
	}
	t.Run("bad-scoped-signing-key", func(t *testing.T) {
		_, err := nats.Connect(url, nats.UserCredentials(aBadScopedCreds))
		require_Error(t, err)
	})
	t.Run("regular-signing-key", func(t *testing.T) {
		nc := natsConnect(t, url, nats.UserCredentials(aNonScopedCreds), errHdlr)
		defer nc.Close()
		nc.Flush()
		err := nc.Publish("denied", nil)
		require_NoError(t, err)
		nc.Flush()
		awaitError(false)
	})
	t.Run("scoped-signing-key-client-side", func(t *testing.T) {
		nc := natsConnect(t, url, nats.UserCredentials(aScopedCreds), errHdlr)
		defer nc.Close()
		nc.Flush()
		err := nc.Publish("too-long", []byte("way.too.long.for.payload.limit"))
		require_Error(t, err)
		require_True(t, strings.Contains(err.Error(), ErrMaxPayload.Error()))
	})
	t.Run("scoped-signing-key-server-side", func(t *testing.T) {
		nc := natsConnect(t, url, nats.UserCredentials(aScopedCreds), errHdlr)
		defer nc.Close()
		nc.Flush()
		err := nc.Publish("denied", nil)
		require_NoError(t, err)
		nc.Flush()
		awaitError(true)
	})
	t.Run("scoped-signing-key-allowed-conn-types", func(t *testing.T) {
		_, err := nats.Connect(wsUrl, nats.UserCredentials(aScopedCreds))
		require_Error(t, err)
	})
	t.Run("scoped-signing-key-reload", func(t *testing.T) {
		reconChan := make(chan struct{}, 1)
		defer close(reconChan)
		msgChan := make(chan *nats.Msg, 2)
		defer close(msgChan)
		nc := natsConnect(t, url, nats.UserCredentials(aScopedCreds), errHdlr,
			nats.DisconnectErrHandler(func(conn *nats.Conn, err error) {
				if err != nil {
					errChan <- err
				}
			}),
			nats.ReconnectHandler(func(conn *nats.Conn) {
				reconChan <- struct{}{}
			}),
			nats.ReconnectWait(100*time.Millisecond),
		)
		defer nc.Close()
		_, err := nc.ChanSubscribe("denied", msgChan)
		require_NoError(t, err)
		nc.Flush()
		err = nc.Publish("denied", nil)
		require_NoError(t, err)
		awaitError(true)
		require_Len(t, len(msgChan), 0)
		// Alter scoped permissions and update
		signer.Template.Payload = -1
		signer.Template.Pub.Deny.Remove("denied")
		signer.Template.AllowedConnectionTypes.Add(jwt.ConnectionTypeWebsocket)
		accClaim.SigningKeys.AddScopedSigner(signer)
		accUpdatedJwt := encodeClaim(t, accClaim, aExpPub)
		if updateJwt(t, url, sysCreds, accUpdatedJwt, 1) != 1 {
			t.Error("Expected update to pass")
		}
		// disconnect triggered by update
		awaitError(true)
		<-reconChan
		nc.Flush()
		err = nc.Publish("denied", []byte("way.too.long.for.old.payload.limit"))
		require_NoError(t, err)
		awaitError(false)
		msg := <-msgChan
		require_Equal(t, string(msg.Data), "way.too.long.for.old.payload.limit")
		require_Len(t, len(msgChan), 0)
		nc.Close()
		nc, err = nats.Connect(wsUrl, nats.UserCredentials(aScopedCreds))
		require_NoError(t, err)
		nc.Flush()
		defer nc.Close()
	})
	require_Len(t, len(errChan), 0)
}

func TestJWTStrictSigningKeys(t *testing.T) {
	newAccount := func(opKp nkeys.KeyPair) (nkeys.KeyPair, nkeys.KeyPair, string, *jwt.AccountClaims, string) {
		accId, err := nkeys.CreateAccount()
		require_NoError(t, err)
		accIdPub, err := accId.PublicKey()
		require_NoError(t, err)

		accSig, err := nkeys.CreateAccount()
		require_NoError(t, err)
		accSigPub, err := accSig.PublicKey()
		require_NoError(t, err)

		aClaim := jwt.NewAccountClaims(accIdPub)
		aClaim.SigningKeys.Add(accSigPub)
		theJwt, err := aClaim.Encode(opKp)
		require_NoError(t, err)
		return accId, accSig, accIdPub, aClaim, theJwt
	}

	opId, err := nkeys.CreateOperator()
	require_NoError(t, err)
	opIdPub, err := opId.PublicKey()
	require_NoError(t, err)

	opSig, err := nkeys.CreateOperator()
	require_NoError(t, err)
	opSigPub, err := opSig.PublicKey()
	require_NoError(t, err)

	aBadBadKp, aBadGoodKp, aBadPub, _, aBadJwt := newAccount(opId)
	aGoodBadKp, aGoodGoodKp, aGoodPub, _, aGoodJwt := newAccount(opSig)
	_, aSysKp, aSysPub, _, aSysJwt := newAccount(opSig)

	oClaim := jwt.NewOperatorClaims(opIdPub)
	oClaim.StrictSigningKeyUsage = true
	oClaim.SigningKeys.Add(opSigPub)
	oClaim.SystemAccount = aSysPub
	oJwt, err := oClaim.Encode(opId)
	require_NoError(t, err)

	uBadBadCreds := newUserEx(t, aBadBadKp, false, aBadPub)
	uBadGoodCreds := newUserEx(t, aBadGoodKp, false, aBadPub)
	uGoodBadCreds := newUserEx(t, aGoodBadKp, false, aGoodPub)
	uGoodGoodCreds := newUserEx(t, aGoodGoodKp, false, aGoodPub)
	uSysCreds := newUserEx(t, aSysKp, false, aSysPub)

	connectTest := func(url string) {
		for _, test := range []struct {
			creds string
			fail  bool
		}{
			{uBadBadCreds, true},
			{uBadGoodCreds, true},
			{uGoodBadCreds, true},
			{uGoodGoodCreds, false},
		} {
			nc, err := nats.Connect(url, pqUserCredentials(t, test.creds))
			nc.Close()
			if test.fail {
				require_Error(t, err)
			} else {
				require_NoError(t, err)
			}
		}
	}

	t.Run("resolver", func(t *testing.T) {
		dirSrv := t.TempDir()
		cf := createConfFile(t, []byte(fmt.Sprintf(`
		port: -1
		operator = %s
		resolver: {
			type: full
			dir: '%s'
		}
		resolver_preload = {
			%s : "%s"
		}
		`, oJwt, dirSrv, aSysPub, aSysJwt)))
		s, _ := RunServerWithConfig(cf)
		defer s.Shutdown()
		url := s.ClientURL()
		if updateJwt(t, url, uSysCreds, aBadJwt, 1) != 0 {
			t.Fatal("Expected negative response")
		}
		if updateJwt(t, url, uSysCreds, aGoodJwt, 1) != 1 {
			t.Fatal("Expected positive response")
		}
		connectTest(url)
	})

	t.Run("mem-resolver", func(t *testing.T) {
		cf := createConfFile(t, []byte(fmt.Sprintf(`
		port: -1
		operator = %s
		resolver: MEMORY
		resolver_preload = {
			%s : "%s"
			%s : "%s"
			%s : "%s"
		}
		`, oJwt, aSysPub, aSysJwt, aBadPub, aBadJwt, aGoodPub, aGoodJwt)))
		s, _ := RunServerWithConfig(cf)
		defer s.Shutdown()
		connectTest(s.ClientURL())
	})
}

func TestJWTMultipleOperatorResolverTrust(t *testing.T) {
	// Empty-resolver bootstrap with only op.SystemAccount (no resolver_preload)
	// requires a self-contained Ed25519 system account ID because PQ account IDs
	// are hashes that require a preloaded account JWT or full public key in config.
	sysKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	sysPub, err := sysKP.PublicKey()
	require_NoError(t, err)
	sysID, err := sysKP.ID()
	require_NoError(t, err)

	op1, err := nkeys.CreateOperator()
	require_NoError(t, err)
	op1Pub, err := op1.PublicKey()
	require_NoError(t, err)
	op1ID, err := op1.ID()
	require_NoError(t, err)
	op1Claim := jwt.NewOperatorClaims(op1Pub)
	op1JWT, err := op1Claim.Encode(op1)
	require_NoError(t, err)

	op2, err := nkeys.CreateOperator()
	require_NoError(t, err)
	op2Pub, err := op2.PublicKey()
	require_NoError(t, err)
	op2SigningKey, err := nkeys.CreateOperator()
	require_NoError(t, err)
	op2SigningKeyPub, err := op2SigningKey.PublicKey()
	require_NoError(t, err)
	op2SigningKeyID, err := op2SigningKey.ID()
	require_NoError(t, err)
	op2Claim := jwt.NewOperatorClaims(op2Pub)
	op2Claim.SystemAccount = sysPub
	op2Claim.StrictSigningKeyUsage = true
	op2Claim.SigningKeys.Add(op2SigningKeyPub)
	op2JWT, err := op2Claim.Encode(op2)
	require_NoError(t, err)
	require_Equal(t, getSystemAccountIssuer([]*jwt.OperatorClaims{op1Claim, op2Claim}, sysID), op2SigningKeyID)

	// A strict operator without signing keys cannot issue an account JWT. Verify
	// that issuer selection falls through to a usable operator instead.
	strictWithoutSigningKeys := jwt.NewOperatorClaims(op2Pub)
	strictWithoutSigningKeys.StrictSigningKeyUsage = true
	require_Equal(t, getSystemAccountIssuer([]*jwt.OperatorClaims{strictWithoutSigningKeys, op1Claim}, sysID), op1ID)

	sysSK, err := nkeys.CreateAccount()
	require_NoError(t, err)
	sysSKPub, err := sysSK.PublicKey()
	require_NoError(t, err)
	sysClaim := jwt.NewAccountClaims(sysPub)
	sysClaim.Name = "SYS"
	sysClaim.SigningKeys.Add(sysSKPub)
	sysJWT, err := sysClaim.Encode(op2SigningKey)
	require_NoError(t, err)
	sysCreds := newUserEx(t, sysSK, false, sysID)

	// The second operator names the system account. Verify that it is inferred and
	// can bootstrap a full resolver with SYS preloaded without an explicit system_account.
	dir := t.TempDir()
	conf := createConfFile(t, fmt.Appendf(nil, `
		listen: 127.0.0.1:-1
		operator: [%s, %s]
		resolver: {
			type: full
			dir: '%s'
			allow_delete: true
		}
		resolver_preload: {
			%s: %s
		}
	`, op1JWT, op2JWT, dir, sysID, sysJWT))
	s, opts := RunServerWithConfig(conf)
	defer s.Shutdown()
	require_Equal(t, opts.SystemAccount, sysID)
	require_Equal(t, s.SystemAccount().Issuer, op2SigningKeyID)

	// A signing key belonging to the strict second operator is trusted for pushes.
	accountKP, err := nkeys.CreateAccount()
	require_NoError(t, err)
	accountPub, err := accountKP.PublicKey()
	require_NoError(t, err)
	accountID, err := accountKP.ID()
	require_NoError(t, err)
	accountClaim := jwt.NewAccountClaims(accountPub)
	accountJWT, err := accountClaim.Encode(op2SigningKey)
	require_NoError(t, err)
	require_Equal(t, updateJwt(t, s.ClientURL(), sysCreds, accountJWT, 1), 1)

	// An unrelated operator must not be able to replace the stored account JWT.
	untrustedOperator, err := nkeys.CreateOperator()
	require_NoError(t, err)
	untrustedClaim := jwt.NewAccountClaims(accountPub)
	untrustedClaim.IssuedAt = time.Now().Add(time.Second).Unix()
	untrustedJWT, err := untrustedClaim.Encode(untrustedOperator)
	require_NoError(t, err)
	require_Equal(t, updateJwt(t, s.ClientURL(), sysCreds, untrustedJWT, 1), 0)
	storedJWT, err := s.AccountResolver().(*DirAccResolver).LoadAcc(accountID)
	require_NoError(t, err)
	require_Equal(t, storedJWT, accountJWT)

	// The second operator's signing key is also trusted for account deletion.
	nc := natsConnect(t, s.ClientURL(), pqUserCredentials(t, sysCreds))
	defer nc.Close()
	deleteClaim := jwt.NewGenericClaims(op2SigningKeyID)
	deleteClaim.Data["accounts"] = []string{accountID}
	deleteJWT, err := deleteClaim.Encode(op2SigningKey)
	require_NoError(t, err)
	resp, err := nc.Request(accDeleteReqSubj, []byte(deleteJWT), time.Second)
	require_NoError(t, err)
	require_Contains(t, string(resp.Data), "deleted 1 accounts")
}

func TestJWTAccountProtectedImport(t *testing.T) {
	srvFmt := `
		port: -1
		operator = %s
		resolver: MEMORY
		resolver_preload = {
			%s : "%s"
			%s : "%s"
		} `
	setupAccounts := func(pass bool) (nkeys.KeyPair, string, string, string, nkeys.KeyPair, string, string, string, string) {
		// Create accounts and imports/exports.
		exportKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
		exportPub, _ := exportKP.PublicKey()
		exportAC := jwt.NewAccountClaims(exportPub)
		exportAC.Exports.Add(&jwt.Export{Subject: "service.*", Type: jwt.Service, AccountTokenPosition: 2})
		exportAC.Exports.Add(&jwt.Export{Subject: "stream.*", Type: jwt.Stream, AccountTokenPosition: 2})
		exportJWT, err := exportAC.Encode(oKp)
		require_NoError(t, err)
		// create alternative exporter jwt without account token pos set
		exportAC.Exports = jwt.Exports{}
		exportAC.Exports.Add(&jwt.Export{Subject: "service.*", Type: jwt.Service})
		exportAC.Exports.Add(&jwt.Export{Subject: "stream.*", Type: jwt.Stream})
		exportJWTNoPos, err := exportAC.Encode(oKp)
		require_NoError(t, err)

		importKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
		importPub, _ := importKP.PublicKey()
		importAc := jwt.NewAccountClaims(importPub)
		srvcSub, strmSub := "service.foo", "stream.foo"
		if pass {
			srvcSub = fmt.Sprintf("service.%s", importPub)
			strmSub = fmt.Sprintf("stream.%s", importPub)
		}
		importAc.Imports.Add(&jwt.Import{Account: exportPub, Subject: jwt.Subject(srvcSub), Type: jwt.Service})
		importAc.Imports.Add(&jwt.Import{Account: exportPub, Subject: jwt.Subject(strmSub), Type: jwt.Stream})
		importJWT, err := importAc.Encode(oKp)
		require_NoError(t, err)

		return exportKP, exportPub, exportJWT, exportJWTNoPos, importKP, importPub, importJWT, srvcSub, strmSub
	}
	t.Run("pass", func(t *testing.T) {
		exportKp, exportPub, exportJWT, _, importKp, importPub, importJWT, srvcSub, strmSub := setupAccounts(true)
		cf := createConfFile(t, []byte(fmt.Sprintf(srvFmt, ojwt, exportPub, exportJWT, importPub, importJWT)))
		s, _ := RunServerWithConfig(cf)
		defer s.Shutdown()
		ncExp := natsConnect(t, s.ClientURL(), createUserCreds(t, s, exportKp))
		defer ncExp.Close()
		ncImp := natsConnect(t, s.ClientURL(), createUserCreds(t, s, importKp))
		defer ncImp.Close()
		t.Run("service", func(t *testing.T) {
			sub, err := ncExp.Subscribe("service.*", func(msg *nats.Msg) {
				msg.Respond([]byte("world"))
			})
			defer sub.Unsubscribe()
			require_NoError(t, err)
			ncExp.Flush()
			msg, err := ncImp.Request(srvcSub, []byte("hello"), time.Second)
			require_NoError(t, err)
			require_Equal(t, string(msg.Data), "world")
		})
		t.Run("stream", func(t *testing.T) {
			msgChan := make(chan *nats.Msg, 4)
			defer close(msgChan)
			sub, err := ncImp.ChanSubscribe(strmSub, msgChan)
			defer sub.Unsubscribe()
			require_NoError(t, err)
			ncImp.Flush()
			err = ncExp.Publish("stream.foo", []byte("hello"))
			require_NoError(t, err)
			err = ncExp.Publish(strmSub, []byte("hello"))
			require_NoError(t, err)
			msg := <-msgChan
			require_Equal(t, string(msg.Data), "hello")
			require_True(t, len(msgChan) == 0)
		})
	})
	t.Run("fail", func(t *testing.T) {
		exportKp, exportPub, exportJWT, _, importKp, importPub, importJWT, srvcSub, strmSub := setupAccounts(false)
		cf := createConfFile(t, []byte(fmt.Sprintf(srvFmt, ojwt, exportPub, exportJWT, importPub, importJWT)))
		s, _ := RunServerWithConfig(cf)
		defer s.Shutdown()
		ncExp := natsConnect(t, s.ClientURL(), createUserCreds(t, s, exportKp))
		defer ncExp.Close()
		ncImp := natsConnect(t, s.ClientURL(), createUserCreds(t, s, importKp))
		defer ncImp.Close()
		t.Run("service", func(t *testing.T) {
			sub, err := ncExp.Subscribe("service.*", func(msg *nats.Msg) {
				msg.Respond([]byte("world"))
			})
			defer sub.Unsubscribe()
			require_NoError(t, err)
			ncExp.Flush()
			_, err = ncImp.Request(srvcSub, []byte("hello"), time.Second)
			require_Error(t, err)
			require_Contains(t, err.Error(), "no responders available for request")
		})
		t.Run("stream", func(t *testing.T) {
			msgChan := make(chan *nats.Msg, 4)
			defer close(msgChan)
			_, err := ncImp.ChanSubscribe(strmSub, msgChan)
			require_NoError(t, err)
			ncImp.Flush()
			err = ncExp.Publish("stream.foo", []byte("hello"))
			require_NoError(t, err)
			err = ncExp.Publish(strmSub, []byte("hello"))
			require_NoError(t, err)
			select {
			case <-msgChan:
				t.Fatal("did not expect a message")
			case <-time.After(250 * time.Millisecond):
			}
			require_True(t, len(msgChan) == 0)
		})
	})
	t.Run("reload-off-2-on", func(t *testing.T) {
		exportKp, exportPub, exportJWTOn, exportJWTOff, importKp, _, importJWT, srvcSub, strmSub := setupAccounts(false)
		dirSrv := t.TempDir()
		// set up system account. Relying bootstrapping system account to not create JWT
		sysAcc, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
		require_NoError(t, err)
		sysPub, err := sysAcc.PublicKey()
		require_NoError(t, err)
		sysUsrCreds := newUserEx(t, sysAcc, false, sysPub)
		cf := createConfFile(t, []byte(fmt.Sprintf(`
		port: -1
		operator = %s
		system_account = %s
		resolver: {
			type: full
			dir: '%s'
		}`, ojwt, sysPub, dirSrv)))
		s, _ := RunServerWithConfig(cf)
		defer s.Shutdown()
		updateJwt(t, s.ClientURL(), sysUsrCreds, importJWT, 1)
		updateJwt(t, s.ClientURL(), sysUsrCreds, exportJWTOff, 1)
		ncExp := natsConnect(t, s.ClientURL(), createUserCreds(t, s, exportKp))
		defer ncExp.Close()
		ncImp := natsConnect(t, s.ClientURL(), createUserCreds(t, s, importKp))
		defer ncImp.Close()
		msgChan := make(chan *nats.Msg, 4)
		defer close(msgChan)
		// ensure service passes
		subSrvc, err := ncExp.Subscribe("service.*", func(msg *nats.Msg) {
			msg.Respond([]byte("world"))
		})
		defer subSrvc.Unsubscribe()
		require_NoError(t, err)
		ncExp.Flush()
		respMst, err := ncImp.Request(srvcSub, []byte("hello"), time.Second)
		require_NoError(t, err)
		require_Equal(t, string(respMst.Data), "world")
		// ensure stream passes
		subStrm, err := ncImp.ChanSubscribe(strmSub, msgChan)
		defer subStrm.Unsubscribe()
		require_NoError(t, err)
		ncImp.Flush()
		err = ncExp.Publish(strmSub, []byte("hello"))
		require_NoError(t, err)
		msg := <-msgChan
		require_Equal(t, string(msg.Data), "hello")
		require_True(t, len(msgChan) == 0)

		updateJwt(t, s.ClientURL(), sysUsrCreds, exportJWTOn, 1)

		// ensure service fails
		_, err = ncImp.Request(srvcSub, []byte("hello"), time.Second)
		require_Error(t, err, nats.ErrNoResponders)
		s.AccountResolver().Store(exportPub, exportJWTOn)
		// ensure stream fails
		err = ncExp.Publish(strmSub, []byte("hello"))
		require_NoError(t, err)
		select {
		case <-msgChan:
			t.Fatal("did not expect a message")
		case <-time.After(250 * time.Millisecond):
		}
		require_True(t, len(msgChan) == 0)
	})
}

// Headers are ignored in claims update, but passing them should not cause error.
func TestJWTClaimsUpdateWithHeaders(t *testing.T) {
	skp, spub := createKey(t)
	newUser(t, skp)

	sclaim := jwt.NewAccountClaims(spub)
	encodeClaim(t, sclaim, spub)

	akp, apub := createKey(t)
	newUser(t, akp)
	claim := jwt.NewAccountClaims(apub)
	jwtClaim := encodeClaim(t, claim, apub)

	dirSrv := t.TempDir()

	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
			allow_delete: true
		}
    `, ojwt, spub, dirSrv)))

	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()

	type zapi struct {
		Server *ServerInfo
		Data   *Connz
		Error  *ApiError
	}

	sc := natsConnect(t, s.ClientURL(), createUserCreds(t, s, skp))
	defer sc.Close()
	// Pass claims update with headers.
	msg := &nats.Msg{
		Subject: "$SYS.REQ.CLAIMS.UPDATE",
		Data:    []byte(jwtClaim),
		Header:  map[string][]string{"key": {"value"}},
	}
	resp, err := sc.RequestMsg(msg, time.Second)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	var cz zapi
	if err := json.Unmarshal(resp.Data, &cz); err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if cz.Error != nil {
		t.Fatalf("Unexpected error: %+v", cz.Error)
	}

	// Pass claims delete with headers.
	opk, err := oKp.PublicKey()
	require_NoError(t, err)
	c := jwt.NewGenericClaims(opk)
	c.Data["accounts"] = []string{apub}
	djwt, err := c.Encode(oKp)
	require_NoError(t, err)
	msg.Subject = "$SYS.REQ.CLAIMS.DELETE"
	msg.Data = []byte(djwt)
	resp, err = sc.RequestMsg(msg, time.Second)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	cz = zapi{}
	if err := json.Unmarshal(resp.Data, &cz); err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if cz.Error != nil {
		t.Fatalf("Unexpected error: %+v", cz.Error)
	}
}

func TestJWTMappings(t *testing.T) {
	sysKp, syspub := createKey(t)
	sysJwt := encodeClaim(t, jwt.NewAccountClaims(syspub), syspub)
	sysCreds := newUser(t, sysKp)

	// create two jwt, one with and one without mapping
	aKp, aPub := createKey(t)
	aClaim := jwt.NewAccountClaims(aPub)
	aJwtNoM := encodeClaim(t, aClaim, aPub)
	aClaim.AddMapping("foo1", jwt.WeightedMapping{Subject: "bar1"})
	aJwtMap1 := encodeClaim(t, aClaim, aPub)

	aClaim.Mappings = map[jwt.Subject][]jwt.WeightedMapping{}
	aClaim.AddMapping("foo2", jwt.WeightedMapping{Subject: "bar2"})
	aJwtMap2 := encodeClaim(t, aClaim, aPub)

	dirSrv := t.TempDir()
	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
		}
    `, ojwt, syspub, dirSrv)))
	srv, _ := RunServerWithConfig(conf)
	defer srv.Shutdown()
	updateJwt(t, srv.ClientURL(), sysCreds, sysJwt, 1) // update system account jwt

	test := func(pub, sub string, fail bool) {
		t.Helper()
		nc := natsConnect(t, srv.ClientURL(), createUserCreds(t, srv, aKp))
		defer nc.Close()
		s, err := nc.SubscribeSync(sub)
		require_NoError(t, err)
		nc.Flush()
		err = nc.Publish(pub, nil)
		require_NoError(t, err)
		_, err = s.NextMsg(500 * time.Millisecond)
		switch {
		case fail && err == nil:
			t.Fatal("expected error, got none")
		case !fail && err != nil:
			t.Fatalf("expected no error, got %v", err)
		}
	}

	// turn mappings on
	require_Len(t, 1, updateJwt(t, srv.ClientURL(), sysCreds, aJwtMap1, 1))
	test("foo1", "bar1", false)
	// alter mappings
	require_Len(t, 1, updateJwt(t, srv.ClientURL(), sysCreds, aJwtMap2, 1))
	test("foo1", "bar1", true)
	test("foo2", "bar2", false)
	// turn mappings off
	require_Len(t, 1, updateJwt(t, srv.ClientURL(), sysCreds, aJwtNoM, 1))
	test("foo2", "bar2", true)
}

func TestClaimValidateRejectsBadMappings(t *testing.T) {
	_, aPub := createKey(t)

	t.Run("duplicate destination", func(t *testing.T) {
		claim := jwt.NewAccountClaims(aPub)
		claim.Mappings = map[jwt.Subject][]jwt.WeightedMapping{
			"foo": {
				{Subject: "dup", Weight: 50},
				{Subject: "dup", Weight: 50},
			},
		}
		err := claimValidate(claim)
		require_Error(t, err)
		require_True(t, strings.Contains(err.Error(), "duplicate entry"))
	})

	t.Run("invalid transform token", func(t *testing.T) {
		claim := jwt.NewAccountClaims(aPub)
		claim.Mappings = map[jwt.Subject][]jwt.WeightedMapping{
			"foo.*": {{Subject: "bar.$2"}},
		}
		err := claimValidate(claim)
		require_Error(t, err)
	})

	// Empty dest short-circuits ValidateMapping/NewSubjectTransform; src must
	// still be rejected to match AddWeightedMappings' IsValidSubject(src).
	t.Run("invalid src with empty dest", func(t *testing.T) {
		claim := jwt.NewAccountClaims(aPub)
		claim.Mappings = map[jwt.Subject][]jwt.WeightedMapping{
			"foo..bar": {{Subject: ""}},
		}
		err := claimValidate(claim)
		require_Error(t, err)
		require_True(t, strings.Contains(err.Error(), "foo..bar"))
	})

	t.Run("valid mapping still accepted", func(t *testing.T) {
		claim := jwt.NewAccountClaims(aPub)
		claim.AddMapping("foo", jwt.WeightedMapping{Subject: "bar"})
		require_NoError(t, claimValidate(claim))
	})
}

func TestJWTMappingsRejectInvalidAndPreserveExisting(t *testing.T) {
	sysKp, syspub := createKey(t)
	sysJwt := encodeClaim(t, jwt.NewAccountClaims(syspub), syspub)
	sysCreds := newUser(t, sysKp)

	aKp, aPub := createKey(t)
	aClaim := jwt.NewAccountClaims(aPub)
	aClaim.AddMapping("foo", jwt.WeightedMapping{Subject: "bar1"})
	aJwtGood := encodeClaim(t, aClaim, aPub)

	// Duplicate destination: jwt.Validate allows this, AddWeightedMappings does not.
	aClaim.Mappings = map[jwt.Subject][]jwt.WeightedMapping{
		"foo": {
			{Subject: "dup", Weight: 50},
			{Subject: "dup", Weight: 50},
		},
	}
	aJwtDup := encodeClaim(t, aClaim, aPub)

	// Invalid transform token $2 with only one wildcard capture.
	aClaim.Mappings = map[jwt.Subject][]jwt.WeightedMapping{
		"foo.*": {{Subject: "bar.$2"}},
	}
	aJwtBadTransform := encodeClaim(t, aClaim, aPub)

	dirSrv := t.TempDir()
	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
		}
    `, ojwt, syspub, dirSrv)))
	srv, _ := RunServerWithConfig(conf)
	defer srv.Shutdown()
	updateJwt(t, srv.ClientURL(), sysCreds, sysJwt, 1)

	require_Len(t, 1, updateJwt(t, srv.ClientURL(), sysCreds, aJwtGood, 1))

	// Bad pushes must fail validation (passCnt == 0) and leave foo->bar1 intact.
	require_Len(t, 0, updateJwt(t, srv.ClientURL(), sysCreds, aJwtDup, 1))
	require_Len(t, 0, updateJwt(t, srv.ClientURL(), sysCreds, aJwtBadTransform, 1))

	nc := natsConnect(t, srv.ClientURL(), createUserCreds(t, srv, aKp))
	defer nc.Close()
	sub, err := nc.SubscribeSync("bar1")
	require_NoError(t, err)
	require_NoError(t, nc.Flush())
	require_NoError(t, nc.Publish("foo", nil))
	_, err = sub.NextMsg(500 * time.Millisecond)
	require_NoError(t, err)
}

func TestJWTOperatorPinnedAccounts(t *testing.T) {
	kps, pubs, jwts := [4]nkeys.KeyPair{}, [4]string{}, [4]string{}
	for i := 0; i < 4; i++ {
		kps[i], pubs[i] = createKey(t)
		jwts[i] = encodeClaim(t, jwt.NewAccountClaims(pubs[i]), pubs[i])
	}
	// create system account user credentials, index 0 is handled as system account
	newUser(t, kps[0])

	cfgCommon := fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: {
			%s:%s
			%s:%s
			%s:%s
			%s:%s
		}`, ojwt, pubs[0], pubs[0], jwts[0], pubs[1], jwts[1], pubs[2], jwts[2], pubs[3], jwts[3])
	cfgFmt := cfgCommon + `
		resolver_pinned_accounts: [%s, %s]
	`
	conf := createConfFile(t, []byte(fmt.Sprintf(cfgFmt, pubs[1], pubs[2])))
	srv, _ := RunServerWithConfig(conf)
	defer srv.Shutdown()

	connectPass := func(keys ...nkeys.KeyPair) {
		for _, kp := range keys {
			nc, err := nats.Connect(srv.ClientURL(), createUserCreds(t, srv, kp))
			require_NoError(t, err)
			defer nc.Close()
		}
	}
	var pinnedFail uint64
	connectFail := func(key nkeys.KeyPair) {
		_, err := nats.Connect(srv.ClientURL(), createUserCreds(t, srv, key))
		require_Error(t, err)
		require_Contains(t, err.Error(), "Authorization Violation")
		v, err := srv.Varz(&VarzOptions{})
		require_NoError(t, err)
		require_True(t, pinnedFail+1 == v.PinnedAccountFail)
		pinnedFail = v.PinnedAccountFail
	}

	connectPass(kps[0], kps[1], kps[2]) // make sure user from accounts listed and system account (index 0) work
	connectFail(kps[3])                 // make sure the other user does not work
	// reload and test again
	reloadUpdateConfig(t, srv, conf, fmt.Sprintf(cfgFmt, pubs[2], pubs[3]))
	connectPass(kps[0], kps[2], kps[3]) // make sure user from accounts listed and system account (index 0) work
	connectFail(kps[1])                 // make sure the other user does not work
	// completely disable and test again
	reloadUpdateConfig(t, srv, conf, cfgCommon)
	connectPass(kps[0], kps[1], kps[2], kps[3]) // make sure every account and system account (index 0) can connect
	// re-enable and test again
	reloadUpdateConfig(t, srv, conf, fmt.Sprintf(cfgFmt, pubs[2], pubs[3]))
	connectPass(kps[0], kps[2], kps[3]) // make sure user from accounts listed and system account (index 0) work
	connectFail(kps[1])                 // make sure the other user does not work
}

func TestJWTNoSystemAccountButNatsResolver(t *testing.T) {
	dirSrv := t.TempDir()
	for _, resType := range []string{"full", "cache"} {
		t.Run(resType, func(t *testing.T) {
			conf := createConfFile(t, []byte(fmt.Sprintf(`
			listen: 127.0.0.1:-1
			operator: %s
			resolver: {
				type: %s
				dir: '%s'
			}`, ojwt, resType, dirSrv)))
			opts := LoadConfig(conf)
			s, err := NewServer(opts)
			// Since the server cannot be stopped, since it did not start,
			// let's manually close the account resolver to avoid leaking go routines.
			opts.AccountResolver.Close()
			s.Shutdown()
			require_Error(t, err)
			require_Contains(t, err.Error(), "the system account needs to be specified in configuration or the operator jwt")
		})
	}
}

func TestJWTAccountConnzAccessAfterClaimUpdate(t *testing.T) {
	skp, spub := createKey(t)
	newUser(t, skp)

	sclaim := jwt.NewAccountClaims(spub)
	sclaim.AddMapping("foo.bar", jwt.WeightedMapping{Subject: "foo.baz"})
	sjwt := encodeClaim(t, sclaim, spub)

	// create two jwt, one with and one without mapping
	akp, apub := createKey(t)
	newUser(t, akp)
	claim := jwt.NewAccountClaims(apub)
	jwt1 := encodeClaim(t, claim, apub)
	claim.AddMapping("foo.bar", jwt.WeightedMapping{Subject: "foo.baz"})
	jwt2 := encodeClaim(t, claim, apub)

	dirSrv := t.TempDir()

	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
		}
    `, ojwt, spub, dirSrv)))

	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()

	type zapi struct {
		Server *ServerInfo
		Data   *Connz
		Error  *ApiError
	}

	updateJWT := func(jwt string) {
		t.Helper()
		sc := natsConnect(t, s.ClientURL(), createUserCreds(t, s, skp))
		defer sc.Close()
		resp, err := sc.Request("$SYS.REQ.CLAIMS.UPDATE", []byte(jwt), time.Second)
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		var cz zapi
		if err := json.Unmarshal(resp.Data, &cz); err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		if cz.Error != nil {
			t.Fatalf("Unexpected error: %+v", cz.Error)
		}
	}

	updateJWT(jwt1)

	nc := natsConnect(t, s.ClientURL(), createUserCreds(t, s, akp))
	defer nc.Close()

	doRequest := func() {
		t.Helper()
		resp, err := nc.Request("$SYS.REQ.SERVER.PING.CONNZ", nil, time.Second)
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		var cz zapi
		if err := json.Unmarshal(resp.Data, &cz); err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		if cz.Error != nil {
			t.Fatalf("Unexpected error: %+v", cz.Error)
		}
	}

	doRequest()
	updateJWT(jwt2)
	// If we accidentally wipe the system import this will fail with no responders.
	doRequest()
	// Now test updating system account.
	updateJWT(sjwt)
	// If export was wiped this would fail with timeout.
	doRequest()
}

func TestJWTAccountWeightedMappingInSuperCluster(t *testing.T) {
	skp, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "SYS"
	sysCreds := newUser(t, skp)

	akp, apub := createKey(t)
	aUsr := createUserCreds(t, nil, akp)
	claim := jwt.NewAccountClaims(apub)
	aJwtMap := encodeClaim(t, claim, apub)

	// We are using the createJetStreamSuperClusterWithTemplateAndModHook()
	// helper, but this test is not about JetStream...
	tmpl := `
		listen: 127.0.0.1:-1
		server_name: %s
		jetstream: {max_mem_store: 256MB, max_file_store: 2GB, store_dir: '%s'}
		cluster {
			name: %s
			listen: 127.0.0.1:%d
			routes = [%s]
		}
    `

	sc := createJetStreamSuperClusterWithTemplateAndModHook(t, tmpl, 3, 3,
		func(serverName, clusterName, storeDir, conf string) string {
			dirSrv := t.TempDir()
			return fmt.Sprintf(`%s
				operator: %s
				system_account: %s
				resolver: {
					type: full
					dir: '%s'
				}
			`, conf, ojwt, spub, dirSrv)
		}, nil)
	defer sc.shutdown()

	// Update from C2
	require_Len(t, 1, updateJwt(t, sc.clusterForName("C2").randomServer().ClientURL(), sysCreds, aJwtMap, 1))

	// We will connect our services in the C3 cluster.
	nc1 := natsConnect(t, sc.clusterForName("C3").randomServer().ClientURL(), aUsr)
	defer nc1.Close()
	nc2 := natsConnect(t, sc.clusterForName("C3").randomServer().ClientURL(), aUsr)
	defer nc2.Close()

	natsSub(t, nc1, "foo", func(m *nats.Msg) {
		m.Respond([]byte("foo"))
	})
	natsSub(t, nc1, "bar.v1", func(m *nats.Msg) {
		m.Respond([]byte("v1"))
	})
	natsSub(t, nc2, "bar.v2", func(m *nats.Msg) {
		m.Respond([]byte("v2"))
	})
	natsFlush(t, nc1)
	natsFlush(t, nc2)

	// Now we will update the account to add weighted subject mapping
	claim.Mappings = map[jwt.Subject][]jwt.WeightedMapping{}
	// Start with foo->bar.v2 at 40%, the server will auto-add foo->foo at 60%.
	wm := []jwt.WeightedMapping{{Subject: "bar.v2", Weight: 40}}
	claim.AddMapping("foo", wm...)
	aJwtMap = encodeClaim(t, claim, apub)

	// We will update from C2
	require_Len(t, 1, updateJwt(t, sc.clusterForName("C2").randomServer().ClientURL(), sysCreds, aJwtMap, 1))

	time.Sleep(time.Second)

	// And we will publish from C1
	nc := natsConnect(t, sc.clusterForName("C1").randomServer().ClientURL(), aUsr)
	defer nc.Close()

	var foo, v1, v2 int
	pubAndCount := func() {
		for i := 0; i < 1000; i++ {
			msg, err := nc.Request("foo", []byte("req"), 500*time.Millisecond)
			if err != nil {
				continue
			}
			switch string(msg.Data) {
			case "foo":
				foo++
			case "v1":
				v1++
			case "v2":
				v2++
			}
		}
	}
	pubAndCount()
	if foo < 550 || foo > 650 {
		t.Fatalf("Expected foo to receive 60%%, got %v/1000", foo)
	}
	if v1 != 0 {
		t.Fatalf("Expected v1 to receive no message, got %v/1000", v1)
	}
	if v2 < 350 || v2 > 450 {
		t.Fatalf("Expected v2 to receive 40%%, got %v/1000", v2)
	}

	// Now send a new update with foo-> bar.v2(40) and bar.v1(60).
	// The auto-add of "foo" should no longer be used by the server.
	wm = []jwt.WeightedMapping{
		{Subject: "bar.v2", Weight: 40},
		{Subject: "bar.v1", Weight: 60},
	}
	claim.AddMapping("foo", wm...)
	aJwtMap = encodeClaim(t, claim, apub)

	// We will update from C2
	require_Len(t, 1, updateJwt(t, sc.clusterForName("C2").randomServer().ClientURL(), sysCreds, aJwtMap, 1))

	time.Sleep(time.Second)

	foo, v1, v2 = 0, 0, 0
	pubAndCount()
	if foo != 0 {
		t.Fatalf("Expected foo to receive no message, got %v/1000", foo)
	}
	if v1 < 550 || v1 > 650 {
		t.Fatalf("Expected v1 to receive 60%%, got %v/1000", v1)
	}
	if v2 < 350 || v2 > 450 {
		t.Fatalf("Expected v2 to receive 40%%, got %v/1000", v2)
	}
}

func TestJWTServerOperatorModeNoAuthRequired(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	akp, apub := createKey(t)
	accClaim := jwt.NewAccountClaims(apub)
	accClaim.Name = "TEST"
	accJwt, err := accClaim.Encode(oKp)
	require_NoError(t, err)

	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	seed, _ := ukp.Seed()
	upub, _ := ukp.PublicKey()
	nuc := jwt.NewUserClaims(upub)
	ujwt, err := nuc.Encode(akp)
	require_NoError(t, err)
	creds := genCredsFile(t, ujwt, seed)

	dirSrv := t.TempDir()

	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		server_name: srv-A
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
			interval: "200ms"
			limit: 4
		}
		resolver_preload: {
			%s: %s
			%s: %s
		}
    `, ojwt, spub, dirSrv, spub, sysJwt, apub, accJwt)))

	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()

	nc := natsConnect(t, s.ClientURL(), nats.UserCredentials(creds))
	defer nc.Close()

	require_True(t, nc.AuthRequired())
}

func TestJWTServerOperatorModeUserInfoExpiration(t *testing.T) {
	_, spub := createKey(t)
	sysClaim := jwt.NewAccountClaims(spub)
	sysClaim.Name = "$SYS"
	sysJwt, err := sysClaim.Encode(oKp)
	require_NoError(t, err)

	akp, apub := createKey(t)
	accClaim := jwt.NewAccountClaims(apub)
	accClaim.Name = "TEST"
	accJwt, err := accClaim.Encode(oKp)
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
			`, ojwt, spub, apub, accJwt, spub, sysJwt)))
	defer removeFile(t, conf)

	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()

	expires := time.Now().Add(time.Minute)
	creds := createUserWithLimit(t, akp, expires, func(j *jwt.UserPermissionLimits) {})

	nc := natsConnect(t, s.ClientURL(), nats.UserCredentials(creds))
	defer nc.Close()

	resp, err := nc.Request("$SYS.REQ.USER.INFO", nil, time.Second)
	require_NoError(t, err)
	now := time.Now()

	response := ServerAPIResponse{Data: &UserInfo{}}
	err = json.Unmarshal(resp.Data, &response)
	require_NoError(t, err)

	userInfo := response.Data.(*UserInfo)
	require_True(t, userInfo.Expires != 0)

	// We need to round the expiration time to the second because the server
	// will truncate the expiration time to the second.
	expiresDurRounded := expires.Sub(now).Truncate(time.Second)

	// Checking range to avoid flaky tests where the expiration time is
	// off by a couple of seconds.
	require_True(t, expiresDurRounded >= userInfo.Expires-2*time.Second && expiresDurRounded <= userInfo.Expires+2*time.Second)
}

// A claims update with an older JWT of an account must not replace the stored
// JWT. It would bring back a signing key that the operator removed.
func TestJWTAccountNATSResolverRefusesOlderClaimUpdate(t *testing.T) {
	newAccount := func() (nkeys.KeyPair, string) {
		kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
		pub, _ := kp.PublicKey()
		return kp, pub
	}
	sysKp, syspub := newAccount()
	sysjwt, err := jwt.NewAccountClaims(syspub).Encode(oKp)
	require_NoError(t, err)
	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	useed, _ := ukp.Seed()
	upub, _ := ukp.PublicKey()
	uclaim := newJWTTestUserClaims()
	uclaim.Subject = upub
	ujwt, err := uclaim.Encode(sysKp)
	require_NoError(t, err)
	sysCreds := genCredsFile(t, ujwt, useed)

	// The older JWT lists a signing key. The newer JWT does not.
	_, apub := newAccount()
	_, skpub := newAccount()
	claim := jwt.NewAccountClaims(apub)
	claim.SigningKeys.Add(skpub)
	olderJWT, err := claim.Encode(oKp)
	require_NoError(t, err)
	for time.Now().Unix() <= claim.IssuedAt {
		time.Sleep(50 * time.Millisecond)
	}
	claim.SigningKeys.Remove(skpub)
	newerJWT, err := claim.Encode(oKp)
	require_NoError(t, err)

	for _, resolverType := range []string{"full", "cache"} {
		t.Run(resolverType, func(t *testing.T) {
			dir := t.TempDir()
			conf := createConfFile(t, []byte(fmt.Sprintf(`
				listen: 127.0.0.1:-1
				operator: %s
				system_account: %s
				resolver: {
					type: %s
					dir: '%s'
				}
				resolver_preload: {
					%s: %s
					%s: %s
				}
			`, ojwt, syspub, resolverType, dir, syspub, sysjwt, apub, olderJWT)))
			s, _ := RunServerWithConfig(conf)
			defer s.Shutdown()

			hasSigningKey := func() bool {
				t.Helper()
				acc, err := s.LookupAccount(apub)
				require_NoError(t, err)
				_, ok := acc.hasIssuer(skpub)
				return ok
			}
			require_True(t, hasSigningKey())

			require_Equal(t, updateJwt(t, s.ClientURL(), sysCreds, newerJWT, 1), 1)
			require_JWTEqual(t, dir, apub, newerJWT)
			require_False(t, hasSigningKey())

			// The older JWT is refused, and the signing key stays removed.
			require_Equal(t, updateJwt(t, s.ClientURL(), sysCreds, olderJWT, 1), 0)
			require_JWTEqual(t, dir, apub, newerJWT)
			require_False(t, hasSigningKey())

			// The same JWT again is not an error.
			require_Equal(t, updateJwt(t, s.ClientURL(), sysCreds, newerJWT, 1), 1)
			require_JWTEqual(t, dir, apub, newerJWT)
		})
	}
}

func TestJWTAccountNATSResolverWrongCreds(t *testing.T) {
	require_NoLocalOrRemoteConnections := func(account string, srvs ...*Server) {
		t.Helper()
		for _, srv := range srvs {
			if acc, ok := srv.accounts.Load(account); ok {
				checkAccClientsCount(t, acc.(*Account), 0)
			}
		}
	}
	connect := func(url string, credsfile string, acc string, srvs ...*Server) {
		t.Helper()
		nc := natsConnect(t, url, nats.UserCredentials(credsfile), nats.Timeout(5*time.Second))
		nc.Close()
		require_NoLocalOrRemoteConnections(acc, srvs...)
	}
	createAccountAndUser := func(pubKey, jwt1, jwt2, creds *string) {
		t.Helper()
		kp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
		*pubKey, _ = kp.PublicKey()
		claim := jwt.NewAccountClaims(*pubKey)
		var err error
		*jwt1, err = claim.Encode(oKp)
		require_NoError(t, err)
		*jwt2, err = claim.Encode(oKp)
		require_NoError(t, err)
		ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
		seed, _ := ukp.Seed()
		upub, _ := ukp.PublicKey()
		uclaim := newJWTTestUserClaims()
		uclaim.Subject = upub
		ujwt, err := uclaim.Encode(kp)
		require_NoError(t, err)
		*creds = genCredsFile(t, ujwt, seed)
	}
	// Create Accounts and corresponding user creds.
	var syspub, sysjwt, dummy1, sysCreds string
	createAccountAndUser(&syspub, &sysjwt, &dummy1, &sysCreds)

	var apub, ajwt1, ajwt2, aCreds string
	createAccountAndUser(&apub, &ajwt1, &ajwt2, &aCreds)

	var bpub, bjwt1, bjwt2, bCreds string
	createAccountAndUser(&bpub, &bjwt1, &bjwt2, &bCreds)

	// The one that is going to be missing.
	var cpub, cjwt1, cjwt2, cCreds string
	createAccountAndUser(&cpub, &cjwt1, &cjwt2, &cCreds)
	// Create one directory for each server
	dirA := t.TempDir()
	dirB := t.TempDir()
	dirC := t.TempDir()

	// Store accounts on servers A and B, then let C sync on its own.
	writeJWT(t, dirA, apub, ajwt1)
	writeJWT(t, dirB, bpub, bjwt1)

	/////////////////////////////////////////
	//                                     //
	//   Server A: has creds from client A //
	//                                     //
	/////////////////////////////////////////
	confA := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		server_name: srv-A
		operator: %s
		system_account: %s
                debug: true
		resolver: {
			type: full
			dir: '%s'
			allow_delete: true
			timeout: "1.5s"
			interval: "200ms"
		}
		resolver_preload: {
			%s: %s
		}
		cluster {
			name: clust
			listen: 127.0.0.1:-1
			no_advertise: true
		}
       `, ojwt, syspub, dirA, apub, ajwt1)))
	sA, _ := RunServerWithConfig(confA)
	defer sA.Shutdown()
	require_JWTPresent(t, dirA, apub)

	/////////////////////////////////////////
	//                                     //
	//   Server B: has creds from client B //
	//                                     //
	/////////////////////////////////////////
	confB := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		server_name: srv-B
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
			allow_delete: true
			timeout: "1.5s"
			interval: "200ms"
		}
		cluster {
			name: clust
			listen: 127.0.0.1:-1
			no_advertise: true
			routes [
				nats-route://127.0.0.1:%d
			]
		}
        `, ojwt, syspub, dirB, sA.opts.Cluster.Port)))
	sB, _ := RunServerWithConfig(confB)
	defer sB.Shutdown()

	/////////////////////////////////////////
	//                                     //
	//   Server C: has no creds            //
	//                                     //
	/////////////////////////////////////////
	fmtC := `
		listen: 127.0.0.1:-1
		server_name: srv-C
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
			allow_delete: true
			timeout: "1.5s"
			interval: "200ms"
		}
		cluster {
			name: clust
			listen: 127.0.0.1:-1
			no_advertise: true
			routes [
				nats-route://127.0.0.1:%d
			]
		}
    `
	confClongTTL := createConfFile(t, []byte(fmt.Sprintf(fmtC, ojwt, syspub, dirC, sA.opts.Cluster.Port)))
	sC, _ := RunServerWithConfig(confClongTTL) // use long ttl to assure it is not kicking
	defer sC.Shutdown()

	// startup cluster
	checkClusterFormed(t, sA, sB, sC)
	time.Sleep(1 * time.Second) // wait for the protocol to converge
	// // Check all accounts
	require_JWTPresent(t, dirA, apub) // was already present on startup
	require_JWTPresent(t, dirB, apub) // was copied from server A
	require_JWTPresent(t, dirA, bpub) // was copied from server B
	require_JWTPresent(t, dirB, bpub) // was already present on startup

	// There should be no state about the missing account.
	require_JWTAbsent(t, dirA, cpub)
	require_JWTAbsent(t, dirB, cpub)
	require_JWTAbsent(t, dirC, cpub)

	// system account client can connect to every server
	connect(sA.ClientURL(), sysCreds, "")
	connect(sB.ClientURL(), sysCreds, "")
	connect(sC.ClientURL(), sysCreds, "")

	// A and B clients can connect to any server.
	connect(sA.ClientURL(), aCreds, "")
	connect(sB.ClientURL(), aCreds, "")
	connect(sC.ClientURL(), aCreds, "")
	connect(sA.ClientURL(), bCreds, "")
	connect(sB.ClientURL(), bCreds, "")
	connect(sC.ClientURL(), bCreds, "")

	// Check that trying to connect with bad credentials should not hang until the fetch timeout
	// and instead return a faster response when an account is not found.
	_, err := nats.Connect(sC.ClientURL(), nats.UserCredentials(cCreds), nats.Timeout(500*time.Second))
	if err != nil && !errors.Is(err, nats.ErrAuthorization) {
		t.Fatalf("Expected auth error: %v", err)
	}
}

// Issue 5480: https://github.com/nats-io/nats-server/issues/5480
func TestJWTImportsOnServerRestartAndClientsReconnect(t *testing.T) {
	type namedCreds struct {
		name  string
		creds nats.Option
	}
	preload := make(map[string]string)
	users := make(map[string]*namedCreds)

	// sys account
	_, sysAcc, sysAccClaim := NewJwtAccountClaim("sys")
	sysAccJWT, err := sysAccClaim.Encode(oKp)
	require_NoError(t, err)
	preload[sysAcc] = sysAccJWT

	// main account, other accounts will import from this.
	mainAccKP, mainAcc, mainAccClaim := NewJwtAccountClaim("main")
	mainAccClaim.Exports.Add(&jwt.Export{
		Type:    jwt.Stream,
		Subject: "city.>",
	})

	// main account user
	mainUserClaim := jwt.NewUserClaims("publisher")
	mainUserClaim.Permissions = jwt.Permissions{
		Pub: jwt.Permission{
			Allow: []string{"city.>"},
		},
	}
	mainCreds := createUserCredsEx(t, mainUserClaim, mainAccKP)

	// The main account will be importing from all other accounts.
	maxAccounts := 100
	for i := range maxAccounts {
		name := fmt.Sprintf("secondary-%d", i)
		accKP, acc, accClaim := NewJwtAccountClaim(name)

		accClaim.Exports.Add(&jwt.Export{
			Type:    jwt.Stream,
			Subject: "internal.*",
		})
		accClaim.Imports.Add(&jwt.Import{
			Type:    jwt.Stream,
			Subject: jwt.Subject(fmt.Sprintf("city.%d-1.*", i)),
			Account: mainAcc,
		})

		// main account imports from the secondary accounts
		mainAccClaim.Imports.Add(&jwt.Import{
			Type:    jwt.Stream,
			Subject: jwt.Subject(fmt.Sprintf("internal.%d", i)),
			Account: acc,
		})

		accJWT, err := accClaim.Encode(oKp)
		require_NoError(t, err)
		preload[acc] = accJWT

		userClaim := jwt.NewUserClaims("subscriber")
		userClaim.Permissions = jwt.Permissions{
			Sub: jwt.Permission{
				Allow: []string{"city.>", "internal.*"},
			},
			Pub: jwt.Permission{
				Allow: []string{"internal.*"},
			},
		}
		userCreds := createUserCredsEx(t, userClaim, accKP)
		users[acc] = &namedCreds{name, userCreds}
	}
	mainAccJWT, err := mainAccClaim.Encode(oKp)
	require_NoError(t, err)
	preload[mainAcc] = mainAccJWT

	// Start the server with the preload.
	resolverPreload, err := json.Marshal(preload)
	require_NoError(t, err)
	conf := createConfFile(t, []byte(fmt.Sprintf(`
            listen: 127.0.0.1:4747
            http: 127.0.0.1:8222
            operator: %s
            system_account: %s
            resolver: MEM
            resolver_preload: %s
	`, ojwt, sysAcc, string(resolverPreload))))
	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()

	// Have a connection ready for each one of the accounts.
	type namedSub struct {
		name string
		nc   *nats.Conn
		sub  *nats.Subscription
	}
	subs := make(map[string]*namedSub)
	for acc, user := range users {
		nc := natsConnect(t, s.ClientURL(), user.creds,
			// Make the clients attempt to reconnect too fast,
			// changing this to be above ~200ms mitigates the issue.
			nats.ReconnectWait(15*time.Millisecond),
			nats.Name(user.name),
			nats.MaxReconnects(-1),
		)
		defer nc.Close()

		sub, err := nc.SubscribeSync("city.>")
		require_NoError(t, err)
		subs[acc] = &namedSub{user.name, nc, sub}
	}

	nc := natsConnect(t, s.ClientURL(), mainCreds, nats.ReconnectWait(15*time.Millisecond), nats.MaxReconnects(-1))
	defer nc.Close()

	conns := []*nats.Conn{nc}
	for _, nsub := range subs {
		conns = append(conns, nsub.nc)
	}
	// Wait for all clients to be reconnected and their subscriptions replayed.
	waitForClients := func(t *testing.T) {
		t.Helper()
		for _, conn := range conns {
			checkFor(t, 20*time.Second, 50*time.Millisecond, func() error {
				if !conn.IsConnected() {
					return fmt.Errorf("client %q not reconnected yet", conn.Opts.Name)
				}
				return nil
			})
			// Round-trip so the server has processed the replayed subscriptions.
			require_NoError(t, conn.Flush())
		}
	}

	// Tag every publish round with an increasing sequence.
	var round atomic.Uint64
	send := func(t *testing.T) {
		t.Helper()
		r := round.Add(1)
		for i := range maxAccounts {
			nc.Publish(fmt.Sprintf("city.%d-1.A4BDB048-69DC-4F10-916C-2B998249DC11", i), []byte(strconv.FormatUint(r, 10)))
		}
		nc.Flush()
	}

	ctx := t.Context()
	go func() {
		for range time.NewTicker(200 * time.Millisecond).C {
			select {
			case <-ctx.Done():
				return
			default:
			}
			send(t)
		}
	}()

	receive := func(t *testing.T) {
		t.Helper()
		// Only messages from a later round were published after the restart.
		start := round.Load()
		// One deadline for all accounts, an account that misses never recovers.
		deadline := time.Now().Add(15 * time.Second)
		var missed []string
		for _, nsub := range subs {
			var received bool
			for !received {
				msg, err := nsub.sub.NextMsg(time.Until(deadline))
				if err != nil {
					break
				}
				// Skip messages from a previous round.
				if r, err := strconv.ParseUint(string(msg.Data), 10, 64); err == nil && r > start {
					received = true
				}
			}
			if !received {
				missed = append(missed, nsub.name)
			}
		}
		if len(missed) > 0 {
			t.Fatalf("Missed messages after restart on %d of %d accounts: %v", len(missed), maxAccounts, missed)
		}
	}
	waitForClients(t)
	receive(t)

	restart := func(t *testing.T) *Server {
		t.Helper()
		s.Shutdown()
		s.WaitForShutdown()
		s, _ = RunServerWithConfig(conf)

		checkFor(t, 20*time.Second, 50*time.Millisecond, func() error {
			if status := s.healthz(nil); status.StatusCode != 200 {
				return fmt.Errorf("healthz not ready: %d - %s", status.StatusCode, status.Error)
			}
			return nil
		})
		return s
	}

	// Takes a few restarts for issue to show up.
	for range 5 {
		s := restart(t)
		defer s.Shutdown()
		waitForClients(t)
		receive(t)
	}
}

type blockedFetch struct {
	once     sync.Once
	fetching chan struct{}
	release  chan struct{}
}

type blockingFetchAccResolver struct {
	AccountResolver
	blocked map[string]*blockedFetch
}

func newBlockingFetchAccResolver(accs ...string) *blockingFetchAccResolver {
	r := &blockingFetchAccResolver{AccountResolver: &MemAccResolver{}, blocked: make(map[string]*blockedFetch)}
	for _, acc := range accs {
		r.blocked[acc] = &blockedFetch{fetching: make(chan struct{}), release: make(chan struct{})}
	}
	return r
}

func (r *blockingFetchAccResolver) Fetch(name string) (string, error) {
	if b, ok := r.blocked[name]; ok {
		b.once.Do(func() { close(b.fetching) })
		<-b.release
	}
	return r.AccountResolver.Fetch(name)
}

func TestJWTStreamImportsKeptWhileClaimsUpdateResolvesImports(t *testing.T) {
	_, missingAcc, _ := NewJwtAccountClaim("missing")
	resolver := newBlockingFetchAccResolver(missingAcc)
	opPub, err := oKp.PublicKey()
	require_NoError(t, err)
	opts := DefaultOptions()
	opts.TrustedKeys = []string{opPub}
	opts.AccountResolver = resolver
	s := RunServer(opts)
	defer s.Shutdown()

	expKP, expAcc, expClaim := NewJwtAccountClaim("exp")
	expClaim.Exports.Add(&jwt.Export{Type: jwt.Stream, Subject: "foo.>"})
	expJWT, err := expClaim.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, resolver.Store(expAcc, expJWT))

	impKP, impAcc, impClaim := NewJwtAccountClaim("imp")
	impClaim.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "foo.>", Account: expAcc})
	impJWT, err := impClaim.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, resolver.Store(impAcc, impJWT))
	acc, err := s.LookupAccount(impAcc)
	require_NoError(t, err)

	// Imports are sorted by subject, so the update resolves bar.> from the missing account first, and blocks on it.
	impClaim.Imports = jwt.Imports{{Type: jwt.Stream, Subject: "bar.>", Account: missingAcc}}
	impClaim.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "foo.>", Account: expAcc})
	updatedJWT, err := impClaim.Encode(oKp)
	require_NoError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.updateAccountWithClaimJWT(acc, updatedJWT)
	}()
	<-resolver.blocked[missingAcc].fetching

	nc := natsConnect(t, s.ClientURL(), createUserCreds(t, s, impKP))
	defer nc.Close()
	sub := natsSubSync(t, nc, "foo.bar")
	natsFlush(t, nc)

	close(resolver.blocked[missingAcc].release)
	<-done

	ncExp := natsConnect(t, s.ClientURL(), createUserCreds(t, s, expKP))
	defer ncExp.Close()
	natsPub(t, ncExp, "foo.bar", []byte("hello"))
	natsNexMsg(t, sub, time.Second)
}

func TestJWTStreamImportsKeptAfterNestedClaimsUpdate(t *testing.T) {
	resolver := &MemAccResolver{}
	opPub, err := oKp.PublicKey()
	require_NoError(t, err)
	opts := DefaultOptions()
	opts.TrustedKeys = []string{opPub}
	opts.AccountResolver = resolver
	s := RunServer(opts)
	defer s.Shutdown()

	expKP, expAcc, expClaim := NewJwtAccountClaim("exp")
	expClaim.Exports.Add(&jwt.Export{Type: jwt.Stream, Subject: "foo.>"})
	expJWT, err := expClaim.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, resolver.Store(expAcc, expJWT))

	_, xAcc, xClaim := NewJwtAccountClaim("x")
	xClaim.Exports.Add(&jwt.Export{Type: jwt.Stream, Subject: "bar.>"})
	xJWT, err := xClaim.Encode(oKp)
	require_NoError(t, err)

	// The importer waits for X, which isn't stored yet.
	impKP, impAcc, impClaim := NewJwtAccountClaim("imp")
	impClaim.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "bar.>", Account: xAcc})
	impClaim.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "foo.>", Account: expAcc})
	impJWT, err := impClaim.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, resolver.Store(impAcc, impJWT))
	acc, err := s.LookupAccount(impAcc)
	require_NoError(t, err)
	acc.mu.RLock()
	incomplete := acc.incomplete
	acc.mu.RUnlock()
	require_True(t, incomplete)

	// The update fetches X, whose refresh updates the importer again before the update ends.
	require_NoError(t, resolver.Store(xAcc, xJWT))
	impClaim.Tags.Add("updated")
	updatedJWT, err := impClaim.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, s.updateAccountWithClaimJWT(acc, updatedJWT))
	acc.mu.RLock()
	streams := len(acc.imports.streams)
	acc.mu.RUnlock()
	require_Equal(t, streams, 2)

	nc := natsConnect(t, s.ClientURL(), createUserCreds(t, s, impKP))
	defer nc.Close()
	sub := natsSubSync(t, nc, "foo.bar")
	natsFlush(t, nc)
	ncExp := natsConnect(t, s.ClientURL(), createUserCreds(t, s, expKP))
	defer ncExp.Close()
	natsPub(t, ncExp, "foo.bar", []byte("hello"))
	natsNexMsg(t, sub, time.Second)
}

func TestJWTStreamImportsKeptAfterOverlappingClaimsUpdates(t *testing.T) {
	_, missingAcc1, _ := NewJwtAccountClaim("missing1")
	_, missingAcc2, _ := NewJwtAccountClaim("missing2")
	resolver := newBlockingFetchAccResolver(missingAcc1, missingAcc2)
	opPub, err := oKp.PublicKey()
	require_NoError(t, err)
	opts := DefaultOptions()
	opts.TrustedKeys = []string{opPub}
	opts.AccountResolver = resolver
	s := RunServer(opts)
	defer s.Shutdown()

	expKP, expAcc, expClaim := NewJwtAccountClaim("exp")
	expClaim.Exports.Add(&jwt.Export{Type: jwt.Stream, Subject: "foo.>"})
	expJWT, err := expClaim.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, resolver.Store(expAcc, expJWT))

	impKP, impAcc, impClaim := NewJwtAccountClaim("imp")
	impClaim.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "foo.>", Account: expAcc})
	impJWT, err := impClaim.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, resolver.Store(impAcc, impJWT))
	acc, err := s.LookupAccount(impAcc)
	require_NoError(t, err)

	update := func(missingAcc string) chan struct{} {
		// Imports are sorted by subject, so the update resolves bar.> from the missing account first, and blocks on it.
		impClaim.Imports = jwt.Imports{{Type: jwt.Stream, Subject: "bar.>", Account: missingAcc}}
		impClaim.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "foo.>", Account: expAcc})
		updatedJWT, err := impClaim.Encode(oKp)
		require_NoError(t, err)
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.updateAccountWithClaimJWT(acc, updatedJWT)
		}()
		<-resolver.blocked[missingAcc].fetching
		return done
	}

	// The first update ends while the second one still resolves its imports.
	done1 := update(missingAcc1)
	done2 := update(missingAcc2)
	close(resolver.blocked[missingAcc1].release)
	<-done1
	close(resolver.blocked[missingAcc2].release)
	<-done2

	acc.mu.RLock()
	streams := len(acc.imports.streams)
	acc.mu.RUnlock()
	require_Equal(t, streams, 1)

	nc := natsConnect(t, s.ClientURL(), createUserCreds(t, s, impKP))
	defer nc.Close()
	sub := natsSubSync(t, nc, "foo.bar")
	natsFlush(t, nc)
	ncExp := natsConnect(t, s.ClientURL(), createUserCreds(t, s, expKP))
	defer ncExp.Close()
	natsPub(t, ncExp, "foo.bar", []byte("hello"))
	natsNexMsg(t, sub, time.Second)
}

func TestJWTStreamImportInvalidWhenExportRemovedDuringClaimsUpdate(t *testing.T) {
	_, missingAcc, _ := NewJwtAccountClaim("missing")
	resolver := newBlockingFetchAccResolver(missingAcc)
	opPub, err := oKp.PublicKey()
	require_NoError(t, err)
	opts := DefaultOptions()
	opts.TrustedKeys = []string{opPub}
	opts.AccountResolver = resolver
	s := RunServer(opts)
	defer s.Shutdown()

	expKP, expAcc, expClaim := NewJwtAccountClaim("exp")
	expClaim.Exports.Add(&jwt.Export{Type: jwt.Stream, Subject: "foo.>"})
	expJWT, err := expClaim.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, resolver.Store(expAcc, expJWT))
	exp, err := s.LookupAccount(expAcc)
	require_NoError(t, err)

	impKP, impAcc, impClaim := NewJwtAccountClaim("imp")
	impClaim.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "foo.>", Account: expAcc})
	impJWT, err := impClaim.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, resolver.Store(impAcc, impJWT))
	imp, err := s.LookupAccount(impAcc)
	require_NoError(t, err)

	nc := natsConnect(t, s.ClientURL(), createUserCreds(t, s, impKP))
	defer nc.Close()
	sub := natsSubSync(t, nc, "foo.bar")
	natsFlush(t, nc)

	// Imports are sorted by subject, so the update builds foo.> and then blocks on the missing account.
	impClaim.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "zzz.>", Account: missingAcc})
	updatedJWT, err := impClaim.Encode(oKp)
	require_NoError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.updateAccountWithClaimJWT(imp, updatedJWT)
	}()
	<-resolver.blocked[missingAcc].fetching

	// The exporter removes the export while the importer still resolves its imports.
	expClaim.Exports = nil
	expJWT, err = expClaim.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, s.updateAccountWithClaimJWT(exp, expJWT))

	close(resolver.blocked[missingAcc].release)
	<-done

	ncExp := natsConnect(t, s.ClientURL(), createUserCreds(t, s, expKP))
	defer ncExp.Close()
	natsPub(t, ncExp, "foo.bar", []byte("hello"))
	natsFlush(t, ncExp)
	_, err = sub.NextMsg(250 * time.Millisecond)
	require_Error(t, err, nats.ErrTimeout)
}

func TestJWTStreamImportInvalidWhenExporterDisallowedDuringClaimsUpdate(t *testing.T) {
	_, missingAcc, _ := NewJwtAccountClaim("missing")
	resolver := newBlockingFetchAccResolver(missingAcc)
	opPub, err := oKp.PublicKey()
	require_NoError(t, err)
	opts := DefaultOptions()
	opts.TrustedKeys = []string{opPub}
	opts.AccountResolver = resolver
	s := RunServer(opts)
	defer s.Shutdown()

	expKP, expAcc, expClaim := NewJwtAccountClaim("exp")
	expClaim.Exports.Add(&jwt.Export{Type: jwt.Stream, Subject: "foo.>"})
	expJWT, err := expClaim.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, resolver.Store(expAcc, expJWT))
	exp, err := s.LookupAccount(expAcc)
	require_NoError(t, err)

	impKP, impAcc, impClaim := NewJwtAccountClaim("imp")
	impClaim.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "foo.>", Account: expAcc})
	impJWT, err := impClaim.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, resolver.Store(impAcc, impJWT))
	imp, err := s.LookupAccount(impAcc)
	require_NoError(t, err)

	nc := natsConnect(t, s.ClientURL(), createUserCreds(t, s, impKP))
	defer nc.Close()
	sub := natsSubSync(t, nc, "foo.bar")
	natsFlush(t, nc)
	ncExp := natsConnect(t, s.ClientURL(), createUserCreds(t, s, expKP))
	defer ncExp.Close()

	// Imports are sorted by subject, so the update builds foo.> and then blocks on the missing account.
	impClaim.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "zzz.>", Account: missingAcc})
	updatedJWT, err := impClaim.Encode(oKp)
	require_NoError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.updateAccountWithClaimJWT(imp, updatedJWT)
	}()
	<-resolver.blocked[missingAcc].fetching

	// A config reload disallows the exporter's algorithm, then revalidates the imports.
	s.mu.Lock()
	s.setAllowedAlgorithmsLocked([]string{jwt.AlgorithmMLDSA44})
	s.mu.Unlock()
	require_False(t, s.isAccountAllowedByPolicy(exp))
	s.revalidateAllCrossAccountImports()

	close(resolver.blocked[missingAcc].release)
	<-done

	natsPub(t, ncExp, "foo.bar", []byte("hello"))
	natsFlush(t, ncExp)
	_, err = sub.NextMsg(250 * time.Millisecond)
	require_Error(t, err, nats.ErrTimeout)
}

func TestJWTStreamImportShadowSubsRemovedAfterOverlappingClaimsUpdates(t *testing.T) {
	_, missingAcc1, _ := NewJwtAccountClaim("missing1")
	_, missingAcc2, _ := NewJwtAccountClaim("missing2")
	resolver := newBlockingFetchAccResolver(missingAcc1, missingAcc2)
	opPub, err := oKp.PublicKey()
	require_NoError(t, err)
	opts := DefaultOptions()
	opts.TrustedKeys = []string{opPub}
	opts.AccountResolver = resolver
	s := RunServer(opts)
	defer s.Shutdown()

	expKP, expAcc, expClaim := NewJwtAccountClaim("exp")
	expClaim.Exports.Add(&jwt.Export{Type: jwt.Stream, Subject: "foo.>"})
	expClaim.Exports.Add(&jwt.Export{Type: jwt.Stream, Subject: "bar.>"})
	expJWT, err := expClaim.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, resolver.Store(expAcc, expJWT))

	impKP, impAcc, impClaim := NewJwtAccountClaim("imp")
	impClaim.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "foo.>", Account: expAcc})
	impJWT, err := impClaim.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, resolver.Store(impAcc, impJWT))
	acc, err := s.LookupAccount(impAcc)
	require_NoError(t, err)

	nc := natsConnect(t, s.ClientURL(), createUserCreds(t, s, impKP))
	defer nc.Close()
	sub := natsSubSync(t, nc, "bar.x")
	natsFlush(t, nc)

	update := func(missingAcc string, importBar bool) chan struct{} {
		impClaim.Imports = jwt.Imports{{Type: jwt.Stream, Subject: "baz.>", Account: missingAcc}}
		impClaim.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "foo.>", Account: expAcc})
		if importBar {
			impClaim.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "bar.>", Account: expAcc})
		}
		updatedJWT, err := impClaim.Encode(oKp)
		require_NoError(t, err)
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.updateAccountWithClaimJWT(acc, updatedJWT)
		}()
		<-resolver.blocked[missingAcc].fetching
		return done
	}

	// The first update adds the bar.> import, the second one removes it again.
	done1 := update(missingAcc1, true)
	done2 := update(missingAcc2, false)
	close(resolver.blocked[missingAcc1].release)
	<-done1
	close(resolver.blocked[missingAcc2].release)
	<-done2

	acc.mu.RLock()
	streams := len(acc.imports.streams)
	acc.mu.RUnlock()
	require_Equal(t, streams, 1)

	ncExp := natsConnect(t, s.ClientURL(), createUserCreds(t, s, expKP))
	defer ncExp.Close()
	natsPub(t, ncExp, "bar.x", []byte("hello"))
	natsFlush(t, ncExp)
	_, err = sub.NextMsg(250 * time.Millisecond)
	require_Error(t, err, nats.ErrTimeout)
}

func TestJWTConcurrentAccountUpdateKeepsImportsValid(t *testing.T) {
	preload := make(map[string]string)
	_, sysAcc, sysAccClaim := NewJwtAccountClaim("sys")
	sysAccJWT, err := sysAccClaim.Encode(oKp)
	require_NoError(t, err)
	preload[sysAcc] = sysAccJWT

	// All other accounts import from this account.
	_, mainAcc, mainAccClaim := NewJwtAccountClaim("main")
	mainAccClaim.Exports.Add(&jwt.Export{Type: jwt.Stream, Subject: "city.>"})

	maxAccounts := 20
	accounts := make([]string, 0, maxAccounts)
	for i := range maxAccounts {
		_, acc, accClaim := NewJwtAccountClaim(fmt.Sprintf("secondary-%d", i))
		accClaim.Imports.Add(&jwt.Import{
			Type:    jwt.Stream,
			Subject: jwt.Subject(fmt.Sprintf("city.%d-1.*", i)),
			Account: mainAcc,
		})
		accJWT, err := accClaim.Encode(oKp)
		require_NoError(t, err)
		preload[acc] = accJWT
		accounts = append(accounts, acc)
	}
	mainAccJWT, err := mainAccClaim.Encode(oKp)
	require_NoError(t, err)
	preload[mainAcc] = mainAccJWT

	resolverPreload, err := json.Marshal(preload)
	require_NoError(t, err)
	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: %s
	`, ojwt, sysAcc, string(resolverPreload))))
	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()

	// Load all accounts, setting up their imports.
	for _, acc := range accounts {
		_, err := s.LookupAccount(acc)
		require_NoError(t, err)
	}
	main, err := s.LookupAccount(mainAcc)
	require_NoError(t, err)

	invalidImports := func() []string {
		var invalid []string
		for _, name := range accounts {
			a, err := s.LookupAccount(name)
			require_NoError(t, err)
			a.mu.RLock()
			for _, im := range a.imports.streams {
				if im.invalid {
					invalid = append(invalid, a.nameTag)
				}
			}
			a.mu.RUnlock()
		}
		return invalid
	}
	require_Len(t, len(invalidImports()), 0)

	// Concurrent updates of the exporting account must not invalidate imports.
	accClaims, _, err := s.verifyAccountClaims(mainAccJWT)
	require_NoError(t, err)
	for range 50 {
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				s.UpdateAccountClaims(main, accClaims)
			})
		}
		wg.Wait()
		if invalid := invalidImports(); len(invalid) > 0 {
			t.Fatalf("Imports invalidated after concurrent account update: %v", invalid)
		}
	}
}

func TestJWTConcurrentSystemAccountUpdateKeepsJSAPIImportValid(t *testing.T) {
	preload := make(map[string]string)

	// An expired account, so the system account importing from it stays
	// incomplete and is updated again on every lookup.
	_, expAcc, expAccClaim := NewJwtAccountClaim("expired")
	expAccClaim.Exports.Add(&jwt.Export{Type: jwt.Stream, Subject: "expired.>"})
	expAccClaim.Expires = time.Now().Add(-time.Hour).Unix()
	expAccJWT, err := expAccClaim.Encode(oKp)
	require_NoError(t, err)
	preload[expAcc] = expAccJWT

	// System account, importing from the expired account.
	_, sysAcc, sysAccClaim := NewJwtAccountClaim("sys")
	sysAccClaim.Imports.Add(&jwt.Import{
		Type:    jwt.Stream,
		Subject: "expired.>",
		Account: expAcc,
	})
	sysAccJWT, err := sysAccClaim.Encode(oKp)
	require_NoError(t, err)
	preload[sysAcc] = sysAccJWT

	// JetStream enabled accounts, each gets a $JS.API.> import from the system account.
	maxAccounts := 20
	accounts := make([]string, 0, maxAccounts)
	for i := range maxAccounts {
		_, acc, accClaim := NewJwtAccountClaim(fmt.Sprintf("acc-%d", i))
		accClaim.Limits.JetStreamLimits = jwt.JetStreamLimits{
			DiskStorage: jwt.NoLimit, MemoryStorage: jwt.NoLimit,
		}
		accJWT, err := accClaim.Encode(oKp)
		require_NoError(t, err)
		preload[acc] = accJWT
		accounts = append(accounts, acc)
	}

	resolverPreload, err := json.Marshal(preload)
	require_NoError(t, err)
	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		jetstream: {store_dir: '%s'}
		operator: %s
		system_account: %s
		resolver: MEM
		resolver_preload: %s
	`, t.TempDir(), ojwt, sysAcc, string(resolverPreload))))
	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()

	sacc, err := s.LookupAccount(sysAcc)
	require_NoError(t, err)
	for _, acc := range accounts {
		_, err := s.LookupAccount(acc)
		require_NoError(t, err)
	}
	sacc.mu.RLock()
	incomplete := sacc.incomplete
	sacc.mu.RUnlock()
	require_True(t, incomplete)

	// Accounts whose $JS.API.> import is missing or invalid.
	badJSAPI := func() []string {
		var bad []string
		for _, name := range accounts {
			a, err := s.LookupAccount(name)
			require_NoError(t, err)
			a.mu.RLock()
			var found, invalid bool
			for _, sis := range a.imports.services {
				for _, si := range sis {
					if si == nil || si.acc == nil || si.acc.Name != sysAcc {
						continue
					}
					if si.from == jsAllAPI || si.to == jsAllAPI {
						found = true
						invalid = invalid || si.invalid
					}
				}
			}
			label := a.nameTag
			a.mu.RUnlock()
			if !found {
				bad = append(bad, label+"(missing)")
			} else if invalid {
				bad = append(bad, label+"(invalid)")
			}
		}
		return bad
	}
	if bad := badJSAPI(); len(bad) > 0 {
		t.Fatalf("Before any update, $JS.API.> imports already bad: %v", bad)
	}

	sysClaims, _, err := s.verifyAccountClaims(sysAccJWT)
	require_NoError(t, err)

	// Concurrent updates of the system account must not invalidate the imports.
	for round := range 200 {
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				s.UpdateAccountClaims(sacc, sysClaims)
			})
		}
		wg.Wait()
		if bad := badJSAPI(); len(bad) > 0 {
			t.Fatalf("round %d: $JS.API.> imports bad for %d of %d accounts: %v",
				round, len(bad), maxAccounts, bad)
		}
	}
}

func TestDefaultSentinelUser(t *testing.T) {
	var err error
	preload := make(map[string]string)

	_, sysPub, sysAC := NewJwtAccountClaim("SYS")
	preload[sysPub], err = sysAC.Encode(oKp)
	require_NoError(t, err)

	aKP, aPub, aAC := NewJwtAccountClaim("A")
	aScopedKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	aScopedPK, err := aScopedKP.PublicKey()
	require_NoError(t, err)

	sentinelScope := jwt.NewUserScope()
	sentinelScope.Key = aScopedPK
	sentinelScope.Role = "sentinel"
	sentinelScope.Description = "Sentinel Role"
	sentinelScope.Template = jwt.UserPermissionLimits{
		BearerToken: true,
		Permissions: jwt.Permissions{
			Pub: jwt.Permission{Deny: []string{">"}},
			Sub: jwt.Permission{Deny: []string{">"}},
		},
	}
	aAC.SigningKeys.AddScopedSigner(sentinelScope)

	preload[aPub], err = aAC.Encode(oKp)
	require_NoError(t, err)

	preloadConfig, err := json.MarshalIndent(preload, "", " ")
	require_NoError(t, err)

	// test that the user will be rejected
	conf := createConfFile(t, []byte(fmt.Sprintf(`
            listen: 127.0.0.1:4747
            operator: %s
            system_account: %s
            resolver: MEM
            resolver_preload: %s
`, ojwt, sysPub, preloadConfig)))

	ns, _ := RunServerWithConfig(conf)
	defer ns.Shutdown()
	_, err = nats.Connect(ns.ClientURL(), nats.MaxReconnects(0))
	require_Error(t, err)
	require_True(t, errors.Is(err, nats.ErrAuthorization))
	ns.Shutdown()

	// test that user can connect
	uKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	require_NoError(t, err)
	uPub, err := uKP.PublicKey()
	require_NoError(t, err)
	uc := jwt.NewUserClaims(uPub)
	uc.BearerToken = false
	uc.Name = "sentinel"
	sentinelToken, err := uc.Encode(aKP)
	require_NoError(t, err)
	conf = createConfFile(t, []byte(fmt.Sprintf(`
            listen: 127.0.0.1:4747
            operator: %s
            system_account: %s
            resolver: MEM
            resolver_preload: %s
			default_sentinel: %s
`, ojwt, sysPub, preloadConfig, sentinelToken)))

	// test non-bearer sentinel is rejected
	opts, err := ProcessConfigFile(conf)
	require_NoError(t, err)
	_, err = NewServer(opts)
	require_Error(t, err, fmt.Errorf("default sentinel must be a bearer token"))

	// correct and start server
	uc.BearerToken = true
	sentinelToken, err = uc.Encode(aKP)
	require_NoError(t, err)
	conf = createConfFile(t, []byte(fmt.Sprintf(`
            listen: 127.0.0.1:4747
            operator: %s
            system_account: %s
            resolver: MEM
            resolver_preload: %s
			default_sentinel: %s
`, ojwt, sysPub, preloadConfig, sentinelToken)))

	ns, _ = RunServerWithConfig(conf)
	nc, err := nats.Connect(ns.ClientURL())
	require_NoError(t, err)
	defer nc.Close()

	r, err := nc.Request("$SYS.REQ.USER.INFO", nil, time.Second*5)
	require_NoError(t, err)
	type SR struct {
		Data UserInfo `json:"data"`
	}
	var ui SR
	require_NoError(t, json.Unmarshal(r.Data, &ui))
	require_Equal(t, ui.Data.UserID, uPub)
	ns.Shutdown()

	// now lets make a sentinel that is a scoped user with bearer token
	uc = jwt.NewUserClaims(uPub)
	uc.IssuerAccount = aPub
	uc.UserPermissionLimits = jwt.UserPermissionLimits{}

	sentinelToken, err = uc.Encode(aScopedKP)
	require_NoError(t, err)
	conf = createConfFile(t, []byte(fmt.Sprintf(`
            listen: 127.0.0.1:4747
            operator: %s
            system_account: %s
            resolver: MEM
            resolver_preload: %s
			default_sentinel: %s
`, ojwt, sysPub, preloadConfig, sentinelToken)))
	ns, _ = RunServerWithConfig(conf)
	defer ns.Shutdown()
	nc, err = nats.Connect(ns.ClientURL())
	require_NoError(t, err)
	defer nc.Close()

}

func TestJWTUpdateAccountClaimsStreamAndServiceImportDeadlock(t *testing.T) {
	for _, exportType := range []jwt.ExportType{jwt.Stream, jwt.Service} {
		t.Run(exportType.String(), func(t *testing.T) {
			s := opTrustBasicSetup()
			defer s.Shutdown()
			buildMemAccResolver(s)

			// Get operator.
			okp, err := nkeys.FromSeed(oSeed)
			require_NoError(t, err)

			type Acc struct {
				pub string
				ac  *jwt.AccountClaims
				a   *Account
				c   *client
			}

			// Create accounts.
			var accs []*Acc
			numAccounts := 10
			for i := 0; i < numAccounts; i++ {
				aKp, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
				require_NoError(t, err)
				aPub, err := aKp.PublicKey()
				require_NoError(t, err)
				aAC := jwt.NewAccountClaims(aPub)
				aJWT, err := aAC.Encode(okp)
				require_NoError(t, err)
				addAccountToMemResolver(s, aPub, aJWT)

				aAcc, err := s.LookupAccount(aPub)
				require_NoError(t, err)

				aAcc.mu.Lock()
				c := aAcc.internalClient()
				aAcc.mu.Unlock()
				aAcc.addClient(c)

				accs = append(accs, &Acc{aPub, aAC, aAcc, c})
			}

			addImportExport := func(i int, acc *Acc) {
				localSubject := fmt.Sprintf("%s.%d", acc.pub, i)
				acc.ac.Exports.Add(&jwt.Export{Subject: jwt.Subject(localSubject), Type: exportType})
				for _, oAcc := range accs {
					if acc.pub == oAcc.pub {
						continue
					}
					externalSubject := fmt.Sprintf("%s.%d", oAcc.pub, i)
					acc.ac.Imports.Add(&jwt.Import{Account: oAcc.pub, Subject: jwt.Subject(externalSubject), Type: exportType})
				}
			}
			test := func(i int) {
				var start sync.WaitGroup
				var release sync.WaitGroup
				var finish sync.WaitGroup
				start.Add(numAccounts)
				release.Add(1)
				finish.Add(numAccounts)

				// Add imports/exports to both accounts and update in parallel, should not deadlock.
				for _, acc := range accs {
					acc := acc
					go func() {
						defer finish.Done()
						addImportExport(i, acc)
						jwt, err := acc.ac.Encode(okp)
						addAccountToMemResolver(s, acc.pub, jwt)
						start.Done()
						require_NoError(t, err)

						release.Wait()
						s.UpdateAccountClaims(acc.a, acc.ac)
					}()
				}

				start.Wait()

				// Lock all clients, once we release below we'll get all claim updates
				// in the same place after initial checks.
				for _, acc := range accs {
					acc.c.mu.Lock()
				}
				release.Done()

				// Wait some time for them to reach that point and be blocked on the client lock.
				time.Sleep(time.Second)
				for _, acc := range accs {
					acc.c.mu.Unlock()
				}

				// Eventually all goroutines should finish.
				finish.Wait()
			}

			// Repeat test multiple times, increasing the amount of imports/exports along the way.
			for i := 0; i < 30; i++ {
				test(i)
			}
		})
	}
}

func TestJWTJetStreamClientsExcludedForMaxConnsUpdate(t *testing.T) {
	sysKp, syspub := createKey(t)
	sysJwt := encodeClaim(t, jwt.NewAccountClaims(syspub), syspub)
	sysCreds := newUser(t, sysKp)

	accKp, accPub := createKey(t)
	accClaim := jwt.NewAccountClaims(accPub)
	accClaim.Name = "acc"
	accClaim.Limits.JetStreamTieredLimits["R1"] = jwt.JetStreamLimits{
		DiskStorage: 1100, MemoryStorage: 0, Consumer: 2, Streams: 2}
	accClaim.Limits.Conn = 5
	accJwt1 := encodeClaim(t, accClaim, accPub)
	accCreds := newUser(t, accKp)

	storeDir := t.TempDir()

	dirSrv := t.TempDir()
	cf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		server_name: s1
		jetstream: {max_mem_store: 256MB, max_file_store: 2GB, store_dir: '%s'}
		leaf {
			listen: 127.0.0.1:-1
		}
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
		}
	`, storeDir, ojwt, syspub, dirSrv)))

	s, _ := RunServerWithConfig(cf)
	defer s.Shutdown()

	updateJwt(t, s.ClientURL(), sysCreds, sysJwt, 1)
	updateJwt(t, s.ClientURL(), sysCreds, accJwt1, 1)

	nc, js := jsClientConnectURL(t, s.ClientURL(), nats.UserCredentials(accCreds))
	defer nc.Close()

	_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Replicas: 1, Subjects: []string{"foo"}})
	require_NoError(t, err)

	_, err = js.Publish("foo", nil)
	require_NoError(t, err)

	accClaim.Limits.Conn = 1
	accJwt1 = encodeClaim(t, accClaim, accPub)
	updateJwt(t, s.ClientURL(), sysCreds, accJwt1, 1)

	// Manually reconnect.
	nc.Close()
	nc, js = jsClientConnectURL(t, s.ClientURL(), nats.UserCredentials(accCreds))
	defer nc.Close()

	_, err = js.Publish("foo", nil)
	require_NoError(t, err)
}

func TestJWTClusterUserInfoContainsPermissions(t *testing.T) {
	tmpl := `
			listen: 127.0.0.1:-1
			server_name: %s
			jetstream: {max_mem_store: 256MB, max_file_store: 2GB, store_dir: '%s'}
			cluster {
				name: %s
				listen: 127.0.0.1:%d
				routes = [%s]
			}
	`
	opFrag := `
			operator: %s
			system_account: %s
			resolver: { type: MEM }
			resolver_preload = {
				%s : %s
				%s : %s
			}
		`

	_, syspub := createKey(t)
	sysJwt := encodeClaim(t, jwt.NewAccountClaims(syspub), syspub)

	accKp, aExpPub := createKey(t)
	accClaim := jwt.NewAccountClaims(aExpPub)
	accClaim.DefaultPermissions.Sub = jwt.Permission{
		Deny: []string{"foo"},
	}
	accJwt := encodeClaim(t, accClaim, aExpPub)
	accCreds := newUser(t, accKp)

	template := tmpl + fmt.Sprintf(opFrag, ojwt, syspub, syspub, sysJwt, aExpPub, accJwt)
	c := createJetStreamClusterWithTemplate(t, template, "R3S", 3)
	defer c.shutdown()

	// Since it's a bit of a race whether the local server responds via the
	// service import before a remote server does, we need to keep trying.
	// In 1000 attempts it is quite easy to reproduce the problem.
	test := func() {
		nc, _ := jsClientConnect(t, c.randomServer(), nats.UserCredentials(accCreds))
		defer nc.Close()

		resp, err := nc.Request(userDirectInfoSubj, nil, time.Second)
		require_NoError(t, err)

		response := ServerAPIResponse{Data: &UserInfo{}}
		require_NoError(t, json.Unmarshal(resp.Data, &response))

		userInfo := response.Data.(*UserInfo)
		require_NotNil(t, userInfo.Permissions)
	}
	for range 1000 {
		test()
	}
}

func TestJWTAccountLimitsOverflowInt32(t *testing.T) {
	// Without clamping, int32 truncation of values > MaxInt32 causes:
	// - mleafs/mconns wrapping to negative, triggering panics in
	//   updateRemoteServer (slice bounds out of range) and rejecting
	//   all connections.
	fooAC := newJWTTestAccountClaims()
	fooAC.Limits.Conn = math.MaxInt32 + 1
	fooAC.Limits.LeafNodeConn = math.MaxInt32 + 1
	fooAC.Limits.Subs = math.MaxInt32 + 1
	fooAC.Limits.Payload = math.MaxInt32 + 1

	s, fooKP, c, _ := setupJWTTestWitAccountClaims(t, fooAC, "+OK")
	defer s.Shutdown()
	defer c.close()

	fooPub, _ := fooKP.PublicKey()
	fooAcc, _ := s.LookupAccount(fooPub)
	fooAcc.mu.RLock()
	mconns := fooAcc.mconns
	mleafs := fooAcc.mleafs
	msubs := fooAcc.msubs
	mpay := fooAcc.mpay
	fooAcc.mu.RUnlock()

	// All account limits should be clamped to math.MaxInt32.
	if mconns != math.MaxInt32 {
		t.Fatalf("Expected account mconns to be MaxInt32 (%d), got %d", math.MaxInt32, mconns)
	}
	if mleafs != math.MaxInt32 {
		t.Fatalf("Expected account mleafs to be MaxInt32 (%d), got %d", math.MaxInt32, mleafs)
	}
	if msubs != math.MaxInt32 {
		t.Fatalf("Expected account msubs to be MaxInt32 (%d), got %d", math.MaxInt32, msubs)
	}
	if mpay != math.MaxInt32 {
		t.Fatalf("Expected account mpay to be MaxInt32 (%d), got %d", math.MaxInt32, mpay)
	}

	// Simulate a remote server update — without clamping this panics with:
	//   panic: runtime error: slice bounds out of range [2147483648:0]
	clients := fooAcc.updateRemoteServer(&AccountNumConns{
		Server: ServerInfo{
			ID:   "fake-server-1",
			Name: "fake-nats-1",
		},
		AccountStat: AccountStat{
			Account:   fooPub,
			Conns:     1,
			LeafNodes: 1,
		},
	})
	if len(clients) != 0 {
		t.Fatalf("Expected no clients to disconnect, got %d", len(clients))
	}
}

func TestJWTUserLimitsOverflowInt32SubPub(t *testing.T) {
	t.Run("Subs", func(t *testing.T) {
		nuc := newJWTTestUserClaims()
		// Without clamping, int32(math.MaxInt32+1) wraps to MinInt32,
		// making subsAtLimit() always true and blocking all subscriptions.
		nuc.Limits.Subs = math.MaxInt32 + 1
		s, c, cr := setupJWTTestWithUserClaims(t, nuc, "+OK")
		defer s.Shutdown()
		defer c.close()

		expectPong(t, cr)

		// With clamping, subscriptions should succeed.
		// Before, this would have been `-ERR 'maximum subscriptions exceeded`
		c.parseAsync("SUB foo 1\r\nPING\r\n")
		l, _ := cr.ReadString('\n')
		if !strings.HasPrefix(l, "+OK") {
			t.Fatalf("Expected +OK, got %q", l)
		}
	})

	t.Run("Payload", func(t *testing.T) {
		nuc := newJWTTestUserClaims()
		// Without clamping, int32(math.MaxInt32+1) wraps to MinInt32,
		// making int64(size) > int64(negative) always true and rejecting
		// all publishes and closing the connection.
		nuc.Limits.Payload = math.MaxInt32 + 1
		s, c, cr := setupJWTTestWithUserClaims(t, nuc, "+OK")
		defer s.Shutdown()
		defer c.close()

		expectPong(t, cr)

		// With clamping, publish should succeed.
		// Before, this would have caused `-ERR 'Maximum Payload Violation'`
		// then disconnect the client.
		c.parseAsync("PUB baz 5\r\nhello\r\nPING\r\n")
		l, _ := cr.ReadString('\n')
		if !strings.HasPrefix(l, "+OK") {
			t.Fatalf("Expected +OK, got %q", l)
		}
	})

	t.Run("ScopedSigningKey", func(t *testing.T) {
		// Without clamping in the scoped signing key path (client.go
		// userScope.Template.Limits), int32 truncation of values >
		// MaxInt32 would wrap to negative and reject all subs/publishes.
		akp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
		apub, _ := akp.PublicKey()
		nac := jwt.NewAccountClaims(apub)

		// Create a scoped signing key with overflow limits.
		skp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
		spub, _ := skp.PublicKey()
		scope := jwt.NewUserScope()
		scope.Key = spub
		scope.Template.Limits.Subs = math.MaxInt32 + 1
		scope.Template.Limits.Payload = math.MaxInt32 + 1
		nac.SigningKeys.AddScopedSigner(scope)

		ajwt, err := nac.Encode(oKp)
		require_NoError(t, err)

		// Create user signed by the scoped signing key.
		// SetScoped(true) clears UserPermissionLimits so the
		// scope template is used instead of user claims.
		ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
		upub, _ := ukp.PublicKey()
		nuc := jwt.NewUserClaims(upub)
		nuc.IssuerAccount = apub
		nuc.SetScoped(true)
		ujwt, err := nuc.Encode(skp)
		require_NoError(t, err)

		s := opTrustBasicSetup()
		defer s.Shutdown()
		buildMemAccResolver(s)
		addAccountToMemResolver(s, apub, ajwt)

		c, cr, l := newClientForServer(s)
		defer c.close()

		var info nonceInfo
		json.Unmarshal([]byte(l[5:]), &info)
		sigraw, _ := ukp.Sign([]byte(info.Nonce))
		sig := base64.RawURLEncoding.EncodeToString(sigraw)

		cs := fmt.Sprintf("CONNECT {\"jwt\":%q,\"sig\":\"%s\",\"verbose\":true,\"pedantic\":true}\r\nPING\r\n", ujwt, sig)
		wg := sync.WaitGroup{}
		wg.Add(1)
		go func() {
			c.parse([]byte(cs))
			wg.Done()
		}()
		l, _ = cr.ReadString('\n')
		if !strings.HasPrefix(l, "+OK") {
			t.Fatalf("Expected +OK on CONNECT, got %q", l)
		}
		wg.Wait()
		expectPong(t, cr)

		// SUB must succeed — without clamping, msubs overflows to
		// negative and subsAtLimit() always returns true.
		c.parseAsync("SUB foo 1\r\nPING\r\n")
		l, _ = cr.ReadString('\n')
		if !strings.HasPrefix(l, "+OK") {
			t.Fatalf("Expected +OK on SUB, got %q", l)
		}
		expectPong(t, cr)

		// PUB must succeed — without clamping, mpay overflows to
		// negative and the payload check always triggers.
		c.parseAsync("PUB baz 5\r\nhello\r\nPING\r\n")
		l, _ = cr.ReadString('\n')
		if !strings.HasPrefix(l, "+OK") {
			t.Fatalf("Expected +OK on PUB, got %q", l)
		}
	})
}

func TestJWTSystemAccountJetStreamDomainMapping(t *testing.T) {
	sysKp, sysPub := createKey(t)
	sysClaim := jwt.NewAccountClaims(sysPub)
	sysJwt := encodeClaim(t, sysClaim, sysPub)
	sysCreds := newUser(t, sysKp)

	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		server_name: SYSDOMAIN
		jetstream: { domain: HUB, store_dir: %q }
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: %q
		}
		resolver_preload: {
			%s: %s
		}
	`, t.TempDir(), ojwt, sysPub, t.TempDir(), sysPub, sysJwt)))
	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()

	sacc := s.SystemAccount()
	require_True(t, sacc != nil)

	domainAPI := fmt.Sprintf(jsDomainAPI, "HUB")
	hasDomainMapping := func() bool {
		sacc.mu.RLock()
		defer sacc.mu.RUnlock()
		for _, m := range sacc.mappings {
			if m.src == domainAPI {
				return true
			}
		}
		return false
	}

	// The domain prefixed API is mapped into the system account on startup.
	require_True(t, hasDomainMapping())

	// An account update can not carry the mapping, it is not part of the JWT.
	// Make sure updating the system account does not drop it.
	sysClaim.Mappings = jwt.Mapping{"foo": []jwt.WeightedMapping{{Subject: "bar"}}}
	require_Equal(t, updateJwt(t, s.ClientURL(), sysCreds, encodeClaim(t, sysClaim, sysPub), 1), 1)

	checkFor(t, 2*time.Second, 50*time.Millisecond, func() error {
		if !hasDomainMapping() {
			return fmt.Errorf("mapping %q was removed by the account update", domainAPI)
		}
		return nil
	})

	// And it must still resolve, getting a response at all proves the mapping.
	nc := natsConnect(t, s.ClientURL(), nats.UserCredentials(sysCreds))
	defer nc.Close()
	_, err := nc.Request(domainAPI[:len(domainAPI)-1]+"INFO", nil, 2*time.Second)
	require_NoError(t, err)
}

func TestJWTAccountImportExportAccountFunctions(t *testing.T) {
	sysKp, syspub := createKey(t)
	sysJwt := encodeClaim(t, jwt.NewAccountClaims(syspub), syspub)
	sysCreds := newUser(t, sysKp)

	expKp, expPub := createKey(t)
	impKp, impPub := createKey(t)
	expHash, impHash := getHash(expPub), getHash(impPub)

	expAC := jwt.NewAccountClaims(expPub)
	expAC.Exports.Add(&jwt.Export{Subject: "$JS.FC._.{{account-hash()}}.>", Type: jwt.Service})
	expAC.Exports.Add(&jwt.Export{Subject: "events.{{account-hash()}}.*", Type: jwt.Stream})
	expJwt := encodeClaim(t, expAC, expPub)

	impAC := jwt.NewAccountClaims(impPub)
	impAC.Imports.Add(&jwt.Import{Account: expPub, Subject: "$JS.FC._.{{account-hash-import()}}.>", Type: jwt.Service})
	impAC.Imports.Add(&jwt.Import{Account: expPub, Subject: "events.{{account-hash-import()}}.*", LocalSubject: "in.{{account-hash()}}.*", Type: jwt.Stream})
	impAC.AddMapping("m.{{account-hash()}}", jwt.WeightedMapping{Subject: "mapped.{{account-hash()}}"})
	impJwtMap := encodeClaim(t, impAC, impPub)
	impAC.Mappings = nil
	impJwtNoMap := encodeClaim(t, impAC, impPub)

	dirSrv := t.TempDir()
	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
		}
    `, ojwt, syspub, dirSrv)))
	srv, _ := RunServerWithConfig(conf)
	defer srv.Shutdown()
	require_Len(t, 1, updateJwt(t, srv.ClientURL(), sysCreds, sysJwt, 1))
	require_Len(t, 1, updateJwt(t, srv.ClientURL(), sysCreds, expJwt, 1))
	require_Len(t, 1, updateJwt(t, srv.ClientURL(), sysCreds, impJwtMap, 1))

	ncExp := natsConnect(t, srv.ClientURL(), createUserCreds(t, srv, expKp))
	defer ncExp.Close()
	ncImp := natsConnect(t, srv.ClientURL(), createUserCreds(t, srv, impKp))
	defer ncImp.Close()

	// Service import: the importer reaches the exporter's hash scoped subject.
	expSub := natsSubSync(t, ncExp, "$JS.FC._."+expHash+".>")
	natsFlush(t, ncExp)
	natsPub(t, ncImp, "$JS.FC._."+expHash+".ping", []byte("fc"))
	m := natsNexMsg(t, expSub, time.Second)
	require_Equal(t, m.Subject, "$JS.FC._."+expHash+".ping")

	// Stream import with a renamed local subject.
	impSub := natsSubSync(t, ncImp, "in."+impHash+".*")
	natsFlush(t, ncImp)
	natsPub(t, ncExp, "events."+expHash+".x", []byte("ev"))
	m = natsNexMsg(t, impSub, time.Second)
	require_Equal(t, m.Subject, "in."+impHash+".x")

	// Account mapping.
	mapSub := natsSubSync(t, ncImp, "mapped."+impHash)
	natsFlush(t, ncImp)
	natsPub(t, ncImp, "m."+impHash, []byte("map"))
	natsNexMsg(t, mapSub, time.Second)

	// Updating the claims with the same mapping must keep it (the stored source is the resolved one).
	require_Len(t, 1, updateJwt(t, srv.ClientURL(), sysCreds, impJwtMap, 1))
	natsPub(t, ncImp, "m."+impHash, []byte("map"))
	natsNexMsg(t, mapSub, time.Second)

	// Removing it from the claims removes it, the imports are still in place.
	require_Len(t, 1, updateJwt(t, srv.ClientURL(), sysCreds, impJwtNoMap, 1))
	natsPub(t, ncImp, "m."+impHash, []byte("map"))
	natsFlush(t, ncImp)
	if _, err := mapSub.NextMsg(100 * time.Millisecond); err == nil {
		t.Fatalf("Did not expect the mapping to still be in place")
	}
	natsPub(t, ncImp, "$JS.FC._."+expHash+".ping", []byte("fc"))
	m = natsNexMsg(t, expSub, time.Second)
	require_Equal(t, m.Subject, "$JS.FC._."+expHash+".ping")
}

func TestClaimValidateAccountFunctionMappings(t *testing.T) {
	_, aPub := createKey(t)

	claim := jwt.NewAccountClaims(aPub)
	claim.AddMapping("foo.{{account-hash()}}", jwt.WeightedMapping{Subject: "bar.{{account-hash()}}"})
	require_NoError(t, claimValidate(claim))

	claim = jwt.NewAccountClaims(aPub)
	claim.AddMapping("foo", jwt.WeightedMapping{Subject: "{{account-hash-import()}}"})
	require_Error(t, claimValidate(claim), ErrMappingFunctionNotAvailable)

	claim = jwt.NewAccountClaims(aPub)
	claim.AddMapping("foo.{{account-hash-leaf-remote()}}", jwt.WeightedMapping{Subject: "bar"})
	require_Error(t, claimValidate(claim), ErrMappingFunctionNotAvailable)
}

// A real account connection limit must still be reported as such, and not
// as an authentication error.
func TestJWTAccountMaxConnsStillReportedAsAccountLimit(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)
	fooAC.Limits.Conn = 1
	fooJWT, err := fooAC.Encode(okp)
	require_NoError(t, err)
	addAccountToMemResolver(s, fooPub, fooJWT)

	c1, cr1, cs1 := createClient(t, s, fooKP)
	defer c1.close()
	c1.parseAsync(cs1)
	l, _ := cr1.ReadString('\n')
	if !strings.HasPrefix(l, "PONG") {
		t.Fatalf("Expected PONG, got %q", l)
	}

	el := &captureErrorLogger{errCh: make(chan string, 10)}
	s.SetLogger(el, false, false)

	// This one exceeds the account connection limit.
	c2, cr2, cs2 := createClient(t, s, fooKP)
	defer c2.close()
	c2.parseAsync(cs2)
	l, _ = cr2.ReadString('\n')
	if !strings.Contains(l, ErrTooManyAccountConnections.Error()) {
		t.Fatalf("Expected the account connection limit error, got %q", l)
	}

	// The server must report the limit, not an authentication violation.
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
		if strings.Contains(e, ErrAuthentication.Error()) {
			t.Fatalf("account connection limit was reported as an authentication error: %q", e)
		}
	}
}

func TestJWTAccountNATSResolverSyncKeepsDeletedAccount(t *testing.T) {
	sysKp, syspub := createKey(t)
	sysJwt := encodeClaim(t, jwt.NewAccountClaims(syspub), syspub)
	sysCreds := newUser(t, sysKp)
	accKp, accPub := createKey(t)
	accJwt := encodeClaim(t, jwt.NewAccountClaims(accPub), accPub)
	accCreds := newUser(t, accKp)
	_, oldPub := createKey(t)
	oldJwt := encodeClaim(t, jwt.NewAccountClaims(oldPub), oldPub)

	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	for _, dir := range dirs {
		writeJWT(t, dir, syspub, sysJwt)
		writeJWT(t, dir, accPub, accJwt)
	}
	// An older version deleted this account on S1 and S2 by renaming its JWT, which isn't a delete proof.
	for _, dir := range dirs[:2] {
		require_NoError(t, os.WriteFile(filepath.Join(dir, oldPub+fileExtension+deletedSuffix), []byte(oldJwt), 0600))
	}
	conf := func(name, dir, routes string) string {
		return createConfFile(t, []byte(fmt.Sprintf(`
			listen: 127.0.0.1:-1
			server_name: %s
			operator: %s
			system_account: %s
			resolver: {
				type: full
				dir: '%s'
				allow_delete: true
				interval: "200ms"
			}
			cluster {
				name: C
				listen: 127.0.0.1:-1
				%s
			}
		`, name, ojwt, syspub, dir, routes)))
	}
	s1, _ := RunServerWithConfig(conf("S1", dirs[0], _EMPTY_))
	defer s1.Shutdown()
	routes := fmt.Sprintf("routes: [nats-route://127.0.0.1:%d]", s1.ClusterAddr().Port)
	s2, _ := RunServerWithConfig(conf("S2", dirs[1], routes))
	defer s2.Shutdown()
	conf3 := conf("S3", dirs[2], routes)
	s3, _ := RunServerWithConfig(conf3)
	checkClusterFormed(t, s1, s2, s3)

	// S3 is down during the delete.
	s3.Shutdown()
	s3.WaitForShutdown()

	nc := natsConnect(t, s1.ClientURL(), nats.UserCredentials(sysCreds))
	defer nc.Close()
	opPub, err := oKp.PublicKey()
	require_NoError(t, err)
	req := jwt.NewGenericClaims(opPub)
	req.Data["accounts"] = []string{accPub}
	reqJwt, err := req.Encode(oKp)
	require_NoError(t, err)
	resp, err := nc.Request(accDeleteReqSubj, []byte(reqJwt), time.Second)
	require_NoError(t, err)
	require_Contains(t, string(resp.Data), "deleted 1 accounts")

	hasJWT := func(dir string) bool {
		_, err := os.Stat(filepath.Join(dir, accPub+fileExtension))
		return err == nil
	}
	checkFor(t, 2*time.Second, 50*time.Millisecond, func() error {
		if hasJWT(dirs[0]) || hasJWT(dirs[1]) {
			return errors.New("account not deleted yet")
		}
		return nil
	})

	// S3 comes back with the deleted account still on disk.
	s3, _ = RunServerWithConfig(conf3)
	defer s3.Shutdown()
	l := &captureErrorLogger{errCh: make(chan string, 100)}
	s3.SetLogger(l, false, false)
	checkClusterFormed(t, s1, s2, s3)

	// Sync must apply the delete on S3, and not bring the account back on S1 and S2.
	checkFor(t, 10*time.Second, 100*time.Millisecond, func() error {
		for i, dir := range dirs {
			if hasJWT(dir) {
				return fmt.Errorf("account JWT exists on S%d", i+1)
			}
		}
		return nil
	})
	for _, s := range []*Server{s1, s2, s3} {
		_, err = nats.Connect(s.ClientURL(), nats.UserCredentials(accCreds), nats.NoReconnect())
		require_Error(t, err)
	}
	// The sync that applied the delete didn't send the older version's tombstone, which S3 would refuse.
	for len(l.errCh) > 0 {
		if e := <-l.errCh; strings.Contains(e, "Merging resulted in error") {
			t.Fatalf("Unexpected error: %s", e)
		}
	}
}

func TestJWTAccountLimitsMaxPayloadAsyncInfo(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)
	fooAC.Limits.Payload = 100
	fooJWT, err := fooAC.Encode(okp)
	require_NoError(t, err)
	addAccountToMemResolver(s, fooPub, fooJWT)

	connectClient := func(nuc *jwt.UserClaims, proto int) (*testAsyncClient, *bufio.Reader) {
		nkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
		pub, _ := nkp.PublicKey()
		if nuc == nil {
			nuc = jwt.NewUserClaims(pub)
		} else {
			nuc.Subject = pub
		}
		uJWT, err := nuc.Encode(fooKP)
		require_NoError(t, err)

		c, cr, l := newClientForServer(s)
		var info nonceInfo
		require_NoError(t, json.Unmarshal([]byte(l[5:]), &info))
		sigraw, _ := nkp.Sign([]byte(info.Nonce))
		sig := base64.RawURLEncoding.EncodeToString(sigraw)

		cs := fmt.Sprintf("CONNECT {\"jwt\":%q,\"sig\":%q,\"protocol\":%d}\r\nPING\r\n", uJWT, sig, proto)
		c.parseAsync(cs)
		pong, err := cr.ReadString('\n')
		require_NoError(t, err)
		if !strings.HasPrefix(pong, "PONG") {
			t.Fatalf("Expected PONG, got %q", pong)
		}
		// Clients with protocol >= ClientProtoInfo also receive an initial connect INFO on first PING
		if proto >= ClientProtoInfo {
			connectInfo, err := cr.ReadString('\n')
			require_NoError(t, err)
			if !strings.HasPrefix(connectInfo, "INFO ") {
				t.Fatalf("Expected initial connect INFO, got %q", connectInfo)
			}
		}
		return c, cr
	}

	// Client 1: protocol=1, inherits account limit 100
	c1, cr1 := connectClient(nil, ClientProtoInfo)
	defer c1.close()

	// Client 2: protocol=1, user limit = 50 (lower than account limit 100)
	uc2 := jwt.NewUserClaims("temp")
	uc2.Limits.Payload = 50
	c2, cr2 := connectClient(uc2, ClientProtoInfo)
	defer c2.close()

	// Client 3: protocol=0 (legacy client, does not support async INFO)
	c3, cr3 := connectClient(nil, 0)
	defer c3.close()

	// Verify initial effective limits
	require_True(t, atomic.LoadInt32(&c1.client.mpay) == 100)
	require_True(t, atomic.LoadInt32(&c2.client.mpay) == 50)
	require_True(t, atomic.LoadInt32(&c3.client.mpay) == 100)

	// Step 1: Raise account payload limit from 100 to 200
	fooAC.Limits.Payload = 200
	fooJWT, err = fooAC.Encode(okp)
	require_NoError(t, err)
	addAccountToMemResolver(s, fooPub, fooJWT)

	acc, err := s.LookupAccount(fooPub)
	require_NoError(t, err)
	s.UpdateAccountClaims(acc, fooAC)

	// Check client 1: limit updated 100 -> 200 and receives async INFO
	require_True(t, atomic.LoadInt32(&c1.client.mpay) == 200)
	line1, err := cr1.ReadString('\n')
	require_NoError(t, err)
	if !strings.HasPrefix(line1, "INFO ") {
		t.Fatalf("Client 1 expected async INFO, got: %q", line1)
	}
	var parsedInfo Info
	require_NoError(t, json.Unmarshal([]byte(line1[5:]), &parsedInfo))
	if parsedInfo.MaxPayload != 200 {
		t.Fatalf("Client 1 expected MaxPayload 200 in async INFO, got %d", parsedInfo.MaxPayload)
	}

	// Check client 2: user limit 50 < 200, so effective limit unchanged at 50, should NOT receive async INFO
	require_True(t, atomic.LoadInt32(&c2.client.mpay) == 50)
	// Check client 3: protocol=0, limit updated to 200, but should NOT receive async INFO
	require_True(t, atomic.LoadInt32(&c3.client.mpay) == 200)

	// Verify neither c2 nor c3 received async INFO by pinging them and expecting PONG directly
	c2.parseAsync("PING\r\n")
	pong2, err := cr2.ReadString('\n')
	require_NoError(t, err)
	if !strings.HasPrefix(pong2, "PONG") {
		t.Fatalf("Client 2 expected direct PONG (no async INFO), got: %q", pong2)
	}

	c3.parseAsync("PING\r\n")
	pong3, err := cr3.ReadString('\n')
	require_NoError(t, err)
	if !strings.HasPrefix(pong3, "PONG") {
		t.Fatalf("Client 3 expected direct PONG (no async INFO), got: %q", pong3)
	}

	// Step 2: Lower account payload limit to 30 (< user limit 50)
	fooAC.Limits.Payload = 30
	fooJWT, err = fooAC.Encode(okp)
	require_NoError(t, err)
	addAccountToMemResolver(s, fooPub, fooJWT)
	s.UpdateAccountClaims(acc, fooAC)

	// Client 1: effective limit lowered to 30 -> receives async INFO
	require_True(t, atomic.LoadInt32(&c1.client.mpay) == 30)
	line1, err = cr1.ReadString('\n')
	require_NoError(t, err)
	if !strings.HasPrefix(line1, "INFO ") {
		t.Fatalf("Client 1 expected async INFO, got: %q", line1)
	}
	require_NoError(t, json.Unmarshal([]byte(line1[5:]), &parsedInfo))
	if parsedInfo.MaxPayload != 30 {
		t.Fatalf("Client 1 expected MaxPayload 30 in async INFO, got %d", parsedInfo.MaxPayload)
	}

	// Client 2: effective limit lowered from 50 to 30 -> receives async INFO
	require_True(t, atomic.LoadInt32(&c2.client.mpay) == 30)
	line2, err := cr2.ReadString('\n')
	require_NoError(t, err)
	if !strings.HasPrefix(line2, "INFO ") {
		t.Fatalf("Client 2 expected async INFO, got: %q", line2)
	}
	require_NoError(t, json.Unmarshal([]byte(line2[5:]), &parsedInfo))
	if parsedInfo.MaxPayload != 30 {
		t.Fatalf("Client 2 expected MaxPayload 30 in async INFO, got %d", parsedInfo.MaxPayload)
	}

	// Client 3: effective limit lowered to 30, but protocol 0 -> NO async INFO
	require_True(t, atomic.LoadInt32(&c3.client.mpay) == 30)
	c3.parseAsync("PING\r\n")
	pong3, err = cr3.ReadString('\n')
	require_NoError(t, err)
	if !strings.HasPrefix(pong3, "PONG") {
		t.Fatalf("Client 3 expected direct PONG, got: %q", pong3)
	}
}

func TestReloadMaxPayloadAccountLimitsAndAsyncInfo(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	// Account Foo: Has account payload limit 500
	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)
	fooAC.Limits.Payload = 500
	fooJWT, err := fooAC.Encode(okp)
	require_NoError(t, err)
	addAccountToMemResolver(s, fooPub, fooJWT)

	// Account Bar: No account payload limit
	barKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	barPub, _ := barKP.PublicKey()
	barAC := jwt.NewAccountClaims(barPub)
	barAC.Limits.Payload = jwt.NoLimit
	barJWT, err := barAC.Encode(okp)
	require_NoError(t, err)
	addAccountToMemResolver(s, barPub, barJWT)

	connectClient := func(akp nkeys.KeyPair, apub string) (*testAsyncClient, *bufio.Reader) {
		nkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
		pub, _ := nkp.PublicKey()
		nuc := jwt.NewUserClaims(pub)
		uJWT, err := nuc.Encode(akp)
		require_NoError(t, err)

		c, cr, l := newClientForServer(s)
		var info nonceInfo
		require_NoError(t, json.Unmarshal([]byte(l[5:]), &info))
		sigraw, _ := nkp.Sign([]byte(info.Nonce))
		sig := base64.RawURLEncoding.EncodeToString(sigraw)

		cs := fmt.Sprintf("CONNECT {\"jwt\":%q,\"sig\":%q,\"protocol\":1}\r\nPING\r\n", uJWT, sig)
		c.parseAsync(cs)
		pong, err := cr.ReadString('\n')
		require_NoError(t, err)
		if !strings.HasPrefix(pong, "PONG") {
			t.Fatalf("Expected PONG, got %q", pong)
		}
		connectInfo, err := cr.ReadString('\n')
		require_NoError(t, err)
		if !strings.HasPrefix(connectInfo, "INFO ") {
			t.Fatalf("Expected initial connect INFO, got %q", connectInfo)
		}
		return c, cr
	}

	// Client A: in Account Foo (limit 500)
	cA, crA := connectClient(fooKP, fooPub)
	defer cA.close()

	// Client B: in Account Bar (unlimited)
	cB, crB := connectClient(barKP, barPub)
	defer cB.close()

	s.mu.Lock()
	s.clients[cA.cid] = cA.client
	s.clients[cB.cid] = cB.client
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.clients, cA.cid)
		delete(s.clients, cB.cid)
		s.mu.Unlock()
	}()

	// Initial effective limits
	require_True(t, atomic.LoadInt32(&cA.client.mpay) == 500)
	oldMpayB := atomic.LoadInt32(&cB.client.mpay)

	// Reload max_payload to 2048
	newOpts := *s.getOpts()
	newOpts.MaxPayload = 2048
	s.setOpts(&newOpts)
	mopt := &maxPayloadOption{newValue: 2048}
	mopt.Apply(s)

	// Client B limit changes to 2048 and receives async INFO
	if oldMpayB != 2048 {
		require_True(t, atomic.LoadInt32(&cB.client.mpay) == 2048)
		lineB, err := crB.ReadString('\n')
		require_NoError(t, err)
		if !strings.HasPrefix(lineB, "INFO ") {
			t.Fatalf("Client B expected async INFO, got: %q", lineB)
		}
		var parsedInfo Info
		require_NoError(t, json.Unmarshal([]byte(lineB[5:]), &parsedInfo))
		if parsedInfo.MaxPayload != 2048 {
			t.Fatalf("Client B expected MaxPayload 2048 in async INFO, got %d", parsedInfo.MaxPayload)
		}
	}

	// Client A limit was 500, minLimit(500, 2048) is STILL 500.
	// Client A must NOT receive async INFO and mpay must remain 500.
	require_True(t, atomic.LoadInt32(&cA.client.mpay) == 500)
	cA.parseAsync("PING\r\n")
	pongA, err := crA.ReadString('\n')
	require_NoError(t, err)
	if !strings.HasPrefix(pongA, "PONG") {
		t.Fatalf("Client A expected direct PONG (no async INFO), got %q", pongA)
	}

	// Now reload max_payload to 250 (lower than Client A's account limit of 500)
	newOpts2 := *s.getOpts()
	newOpts2.MaxPayload = 250
	s.setOpts(&newOpts2)
	mopt2 := &maxPayloadOption{newValue: 250}
	mopt2.Apply(s)

	// Client A limit becomes 250 and receives async INFO
	require_True(t, atomic.LoadInt32(&cA.client.mpay) == 250)
	lineA, err := crA.ReadString('\n')
	require_NoError(t, err)
	if !strings.HasPrefix(lineA, "INFO ") {
		t.Fatalf("Client A expected async INFO, got: %q", lineA)
	}
	var parsedInfoA Info
	require_NoError(t, json.Unmarshal([]byte(lineA[5:]), &parsedInfoA))
	if parsedInfoA.MaxPayload != 250 {
		t.Fatalf("Client A expected MaxPayload 250 in async INFO, got %d", parsedInfoA.MaxPayload)
	}

	// Client B limit becomes 250 and receives async INFO
	require_True(t, atomic.LoadInt32(&cB.client.mpay) == 250)
	lineB, err := crB.ReadString('\n')
	require_NoError(t, err)
	if !strings.HasPrefix(lineB, "INFO ") {
		t.Fatalf("Client B expected async INFO, got: %q", lineB)
	}
	var parsedInfoB Info
	require_NoError(t, json.Unmarshal([]byte(lineB[5:]), &parsedInfoB))
	if parsedInfoB.MaxPayload != 250 {
		t.Fatalf("Client B expected MaxPayload 250 in async INFO, got %d", parsedInfoB.MaxPayload)
	}
}

func TestApplyAccountLimitsDoesNotDisconnectAtExactSubsLimit(t *testing.T) {
	s := opTrustBasicSetup()
	defer s.Shutdown()
	buildMemAccResolver(s)

	okp, _ := nkeys.FromSeed(oSeed)

	fooKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	fooPub, _ := fooKP.PublicKey()
	fooAC := jwt.NewAccountClaims(fooPub)
	fooAC.Limits.Subs = 1
	fooJWT, err := fooAC.Encode(okp)
	require_NoError(t, err)
	addAccountToMemResolver(s, fooPub, fooJWT)

	nkp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	pub, _ := nkp.PublicKey()
	nuc := jwt.NewUserClaims(pub)
	uJWT, err := nuc.Encode(fooKP)
	require_NoError(t, err)

	c, cr, l := newClientForServer(s)
	defer c.close()
	var info nonceInfo
	require_NoError(t, json.Unmarshal([]byte(l[5:]), &info))
	sigraw, _ := nkp.Sign([]byte(info.Nonce))
	sig := base64.RawURLEncoding.EncodeToString(sigraw)

	cs := fmt.Sprintf("CONNECT {\"jwt\":%q,\"sig\":%q,\"protocol\":1}\r\nPING\r\n", uJWT, sig)
	c.parseAsync(cs)
	pong, err := cr.ReadString('\n')
	require_NoError(t, err)
	if !strings.HasPrefix(pong, "PONG") {
		t.Fatalf("Expected PONG, got %q", pong)
	}
	connectInfo, err := cr.ReadString('\n')
	require_NoError(t, err)
	if !strings.HasPrefix(connectInfo, "INFO ") {
		t.Fatalf("Expected initial connect INFO, got %q", connectInfo)
	}

	c.parseAsync("SUB foo 1\r\n")

	c.mu.Lock()
	c.applyAccountLimits()
	c.mu.Unlock()

	time.Sleep(50 * time.Millisecond)

	c.mu.Lock()
	closed := c.isClosed()
	c.mu.Unlock()
	require_False(t, closed)
}

func pqConnectRaw(t *testing.T, s *Server, ujwt string, ukp nkeys.KeyPair) (net.Conn, *bufio.Reader, string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", s.Addr().String(), 2*time.Second)
	require_NoError(t, err)
	br := bufio.NewReader(conn)
	infoLine, err := br.ReadString('\n')
	require_NoError(t, err)
	require_True(t, strings.HasPrefix(infoLine, "INFO "))

	var info struct {
		Nonce string `json:"nonce"`
	}
	require_NoError(t, json.Unmarshal([]byte(infoLine[5:]), &info))

	sig := ""
	if ukp != nil {
		rawSig, err := signAuthNonce(ukp, []byte(info.Nonce), nkeys.ContextClientAuthNonceV1)
		require_NoError(t, err)
		sig = base64.RawURLEncoding.EncodeToString(rawSig)
	}
	connect := fmt.Sprintf("CONNECT {\"jwt\":%q,\"sig\":%q,\"verbose\":true,\"pedantic\":true}\r\nPING\r\n", ujwt, sig)
	_, err = conn.Write([]byte(connect))
	require_NoError(t, err)
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	line, err := br.ReadString('\n')
	if err != nil {
		conn.Close()
		return nil, nil, err.Error()
	}
	return conn, br, line
}

func pqUserCredentials(t testing.TB, credsFile string) nats.Option {
	t.Helper()
	data, err := os.ReadFile(credsFile)
	require_NoError(t, err)
	uJWT, err := nkeys.ParseDecoratedJWT(data)
	require_NoError(t, err)
	kp, err := nkeys.ParseDecoratedNKey(data)
	require_NoError(t, err)
	return nats.UserJWT(
		func() (string, error) { return uJWT, nil },
		func(nonce []byte) ([]byte, error) {
			return signAuthNonce(kp, nonce, nkeys.ContextClientAuthNonceV1)
		},
	)
}

func TestJWTPQServerIdentityAndControlLine(t *testing.T) {
	baseOpts := DefaultOptions()
	baseOpts.Port = -1
	s := RunServer(baseOpts)
	defer s.Shutdown()

	// Adaptive default: without a PQ operator or PQ-only allowed_algorithms,
	// server_id stays Ed25519 (56 chars) for classical deployment compatibility.
	require_Equal(t, s.kp.Algorithm(), nkeys.AlgEd25519)
	require_True(t, nkeys.IsValidServerID(s.ID()))
	require_Equal(t, len(s.ID()), 56)
	if !fips140.Enabled() {
		require_True(t, s.xkp != nil && s.xkp.Algorithm() == nkeys.AlgX25519)
		require_True(t, s.pqxkp != nil && s.pqxkp.Algorithm() == nkeys.AlgXWingMLDSA44)
	} else {
		require_True(t, s.xkp == nil && s.pqxkp == nil)
	}

	// Excluding Ed25519 in allowed_algorithms selects ML-DSA-44 server_id.
	optsPQOnly := DefaultOptions()
	optsPQOnly.Port = -1
	optsPQOnly.AllowedAlgorithms = []string{jwt.AlgorithmMLDSA44}
	sPQOnly := RunServer(optsPQOnly)
	defer sPQOnly.Shutdown()
	require_Equal(t, sPQOnly.kp.Algorithm(), nkeys.AlgMLDSA44)
	require_True(t, nkeys.IsValidServerID(sPQOnly.ID()))
	require_True(t, len(sPQOnly.ID()) <= 64)

	optsEd := DefaultOptions()
	optsEd.Port = -1
	optsEd.AllowedAlgorithms = []string{jwt.AlgorithmNkey}
	sEd := RunServer(optsEd)
	defer sEd.Shutdown()
	require_Equal(t, sEd.kp.Algorithm(), nkeys.AlgEd25519)

	optsBad := DefaultOptions()
	optsBad.Port = -1
	optsBad.AllowedAlgorithms = []string{"RS256"}
	_, err := NewServer(optsBad)
	require_Error(t, err)

	// Negative max_connect_line must be rejected during config parsing.
	badConf := createConfFile(t, []byte("max_connect_line: -1\n"))
	defer removeFile(t, badConf)
	_, err = ProcessConfigFile(badConf)
	require_Error(t, err)

	// Regular control line stays bounded at 4KB while ML-DSA-87 CONNECT (>15KB) succeeds.
	opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA87)
	require_NoError(t, err)
	opPub, _ := opKP.PublicKey()
	oc := jwt.NewOperatorClaims(opPub)
	oc.Name = "OP87"
	_, err = oc.Encode(opKP)
	require_NoError(t, err)

	accKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA87)
	require_NoError(t, err)
	accPub, _ := accKP.PublicKey()
	accID, _ := accKP.ID()
	ac := jwt.NewAccountClaims(accPub)
	ac.Name = "ACC87"
	ajwt, err := ac.Encode(opKP)
	require_NoError(t, err)

	usrKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgMLDSA87)
	require_NoError(t, err)
	usrPub, _ := usrKP.PublicKey()
	uc := jwt.NewUserClaims(usrPub)
	ujwt, err := uc.Encode(accKP)
	require_NoError(t, err)

	mr := &MemAccResolver{}
	require_NoError(t, mr.Store(accID, ajwt))

	opts := DefaultOptions()
	opts.Port = -1
	opts.TrustedOperators = []*jwt.OperatorClaims{oc}
	opts.AccountResolver = mr
	sPQ := RunServer(opts)
	defer sPQ.Shutdown()
	require_Equal(t, sPQ.kp.Algorithm(), nkeys.AlgMLDSA87)

	conn, br, line := pqConnectRaw(t, sPQ, ujwt, usrKP)
	require_True(t, conn != nil)
	defer conn.Close()
	require_True(t, strings.HasPrefix(line, "+OK"))
	pong, err := br.ReadString('\n')
	require_NoError(t, err)
	require_True(t, strings.HasPrefix(pong, "PONG"))

	oversizedSub := "SUB " + strings.Repeat("a", MAX_CONTROL_LINE_SIZE+100) + " 1\r\n"
	_, err = conn.Write([]byte(oversizedSub))
	require_NoError(t, err)
	errLine, _ := br.ReadString('\n')
	require_Contains(t, errLine, "maximum control line exceeded")
}

func TestJWTPQOperatorAndUserAuthMatrix(t *testing.T) {
	for _, alg := range []nkeys.Alg{nkeys.AlgMLDSA44, nkeys.AlgMLDSA65, nkeys.AlgMLDSA87} {
		t.Run(alg.String(), func(t *testing.T) {
			opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, alg)
			require_NoError(t, err)
			opPub, _ := opKP.PublicKey()
			opSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, alg)
			require_NoError(t, err)
			opSKPub, _ := opSK.PublicKey()

			oc := jwt.NewOperatorClaims(opPub)
			oc.Name = "OP-" + alg.String()
			oc.StrictSigningKeyUsage = true
			oc.SigningKeys.Add(opSKPub)
			_, err = oc.Encode(opKP)
			require_NoError(t, err)

			accKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, alg)
			require_NoError(t, err)
			accPub, _ := accKP.PublicKey()
			accID, _ := accKP.ID()
			accSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, alg)
			require_NoError(t, err)
			accSKPub, _ := accSK.PublicKey()
			scopedSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, alg)
			require_NoError(t, err)
			scopedSKPub, _ := scopedSK.PublicKey()
			scopedBearerSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, alg)
			require_NoError(t, err)
			scopedBearerSKPub, _ := scopedBearerSK.PublicKey()

			scope := jwt.NewUserScope()
			scope.Key = scopedSKPub
			scope.Role = "reader"
			scope.Template.Sub.Allow.Add("data.>")
			scope.Template.Pub.Allow.Add("data.>")

			bearerScope := jwt.NewUserScope()
			bearerScope.Key = scopedBearerSKPub
			bearerScope.Role = "bearer-reader"
			bearerScope.Template.BearerToken = true
			bearerScope.Template.Sub.Allow.Add("data.>")

			ac := jwt.NewAccountClaims(accPub)
			ac.Name = "ACC-" + alg.String()
			ac.SigningKeys.Add(accSKPub)
			ac.SigningKeys.AddScopedSigner(scope)
			ac.SigningKeys.AddScopedSigner(bearerScope)
			ajwt, err := ac.Encode(opSK)
			require_NoError(t, err)

			mr := &MemAccResolver{}
			require_NoError(t, mr.Store(accID, ajwt))

			opts := DefaultOptions()
			opts.Port = -1
			opts.TrustedOperators = []*jwt.OperatorClaims{oc}
			opts.AccountResolver = mr
			s := RunServer(opts)
			defer s.Shutdown()

			u1KP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, alg)
			require_NoError(t, err)
			u1Pub, _ := u1KP.PublicKey()
			u1Seed, _ := u1KP.Seed()
			u1c := jwt.NewUserClaims(u1Pub)
			u1c.IssuerAccount = accID
			u1jwt, err := u1c.Encode(accSK)
			require_NoError(t, err)

			creds1, err := jwt.FormatUserConfigWithKey(u1jwt, u1Seed, accSKPub)
			require_NoError(t, err)
			credsFile := filepath.Join(t.TempDir(), "u1.creds")
			require_NoError(t, os.WriteFile(credsFile, creds1, 0600))

			nc1, err := nats.Connect(s.ClientURL(), pqUserCredentials(t, credsFile))
			require_NoError(t, err)
			defer nc1.Close()

			u2KP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, alg)
			require_NoError(t, err)
			u2Pub, _ := u2KP.PublicKey()
			u2Seed, _ := u2KP.Seed()
			u2c := jwt.NewUserClaims(u2Pub)
			u2c.IssuerAccount = accID
			u2c.SetScoped(true)
			u2jwt, err := u2c.Encode(scopedSK)
			require_NoError(t, err)
			creds2, err := jwt.FormatUserConfigWithKey(u2jwt, u2Seed, scopedSKPub)
			require_NoError(t, err)
			credsFile2 := filepath.Join(t.TempDir(), "u2.creds")
			require_NoError(t, os.WriteFile(credsFile2, creds2, 0600))

			nc2, err := nats.Connect(s.ClientURL(), pqUserCredentials(t, credsFile2))
			require_NoError(t, err)
			defer nc2.Close()

			sub, err := nc2.SubscribeSync("data.hello")
			require_NoError(t, err)
			require_NoError(t, nc2.Flush())
			require_NoError(t, nc1.Publish("data.hello", []byte("pq-world")))
			msg, err := sub.NextMsg(2 * time.Second)
			require_NoError(t, err)
			require_Equal(t, string(msg.Data), "pq-world")

			// Plain PQ bearer token connects without nonce sig and is redacted in Connz.
			u3KP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, alg)
			require_NoError(t, err)
			u3Pub, _ := u3KP.PublicKey()
			u3c := jwt.NewUserClaims(u3Pub)
			u3c.IssuerAccount = accID
			u3c.BearerToken = true
			u3jwt, err := u3c.Encode(accSK)
			require_NoError(t, err)
			require_Equal(t, redactBearerJWT(u3jwt), _EMPTY_)

			conn3, _, line3 := pqConnectRaw(t, s, u3jwt, nil)
			require_True(t, conn3 != nil)
			require_True(t, strings.HasPrefix(line3, "+OK"))

			// Scoped-template bearer JWT (raw JWT has BearerToken=false) must also be redacted in Connz.
			uSBKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, alg)
			require_NoError(t, err)
			uSBPub, _ := uSBKP.PublicKey()
			uSBc := jwt.NewUserClaims(uSBPub)
			uSBc.IssuerAccount = accID
			uSBc.SetScoped(true)
			uSBjwt, err := uSBc.Encode(scopedBearerSK)
			require_NoError(t, err)

			connSB, _, lineSB := pqConnectRaw(t, s, uSBjwt, nil)
			require_True(t, connSB != nil)
			require_True(t, strings.HasPrefix(lineSB, "+OK"))

			cz, err := s.Connz(&ConnzOptions{User: _EMPTY_, State: ConnOpen, Username: true})
			require_NoError(t, err)
			for _, ci := range cz.Conns {
				require_NotEqual(t, ci.JWT, u3jwt)
				require_NotEqual(t, ci.JWT, uSBjwt)
			}
			conn3.Close()
			connSB.Close()

			// Wrong nonce signature rejected.
			wrongKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, alg)
			require_NoError(t, err)
			conn4, _, line4 := pqConnectRaw(t, s, u1jwt, wrongKP)
			if conn4 != nil {
				conn4.Close()
			}
			require_Contains(t, line4, "Authorization Violation")
		})
	}
}

func TestJWTPQAllowedAlgorithmsEnforcement(t *testing.T) {
	opPQ, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	opPQPub, _ := opPQ.PublicKey()
	opEd, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
	require_NoError(t, err)
	opEdPub, _ := opEd.PublicKey()

	oc := jwt.NewOperatorClaims(opPQPub)
	oc.Name = "OP-MIX"
	oc.SigningKeys.Add(opEdPub)
	_, err = oc.Encode(opPQ)
	require_NoError(t, err)

	accPQ, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	accPQPub, _ := accPQ.PublicKey()
	accPQID, _ := accPQ.ID()
	accEd, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	accEdPub, _ := accEd.PublicKey()

	acPQ := jwt.NewAccountClaims(accPQPub)
	acPQ.SigningKeys.Add(accEdPub)
	ajwtPQ, err := acPQ.Encode(opPQ)
	require_NoError(t, err)

	uPQ, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	uPQPub, _ := uPQ.PublicKey()
	uPQjwt, err := jwt.NewUserClaims(uPQPub).Encode(accPQ)
	require_NoError(t, err)

	uEd, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	require_NoError(t, err)
	uEdPub, _ := uEd.PublicKey()
	uEdc := jwt.NewUserClaims(uEdPub)
	uEdc.IssuerAccount = accPQID
	uEdjwt, err := uEdc.Encode(accEd)
	require_NoError(t, err)

	mr := &MemAccResolver{}
	require_NoError(t, mr.Store(accPQID, ajwtPQ))

	opts := DefaultOptions()
	opts.Port = -1
	opts.TrustedOperators = []*jwt.OperatorClaims{oc}
	opts.AccountResolver = mr
	opts.AllowedAlgorithms = []string{jwt.AlgorithmMLDSA44, jwt.AlgorithmMLDSA65, jwt.AlgorithmMLDSA87}
	s := RunServer(opts)
	defer s.Shutdown()

	connPQ, _, linePQ := pqConnectRaw(t, s, uPQjwt, uPQ)
	require_True(t, connPQ != nil)
	connPQ.Close()
	require_True(t, strings.HasPrefix(linePQ, "+OK"))

	connEd, _, lineEd := pqConnectRaw(t, s, uEdjwt, uEd)
	if connEd != nil {
		connEd.Close()
	}
	require_Contains(t, lineEd, "Authorization Violation")

	// Verify distinct JOSE alg identifiers ("ed25519" vs "ed25519-nkey") are enforced for operators.
	confDisallowedOp := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		resolver: MEMORY
		allowed_algorithms: ["ed25519-nkey"]
	`, ojwt)))
	defer removeFile(t, confDisallowedOp)
	_, err = NewServer(LoadConfig(confDisallowedOp))
	require_Error(t, err)
	require_Contains(t, err.Error(), "disallowed JWT algorithm")
}

func TestJWTPQExpiredOperatorRejected(t *testing.T) {
	opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	opPub, _ := opKP.PublicKey()

	ocExpired := jwt.NewOperatorClaims(opPub)
	ocExpired.Name = "OP-EXPIRED"
	ocExpired.Expires = time.Now().Add(-time.Minute).Unix()
	_, err = ocExpired.Encode(opKP)
	require_NoError(t, err)

	opts := DefaultOptions()
	opts.Port = -1
	opts.TrustedOperators = []*jwt.OperatorClaims{ocExpired}
	opts.AccountResolver = &MemAccResolver{}
	_, err = NewServer(opts)
	require_Error(t, err)

	ocShort := jwt.NewOperatorClaims(opPub)
	ocShort.Name = "OP-SHORT"
	ocShort.Expires = time.Now().Add(2 * time.Second).Unix()
	_, err = ocShort.Encode(opKP)
	require_NoError(t, err)

	accKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	accPub, _ := accKP.PublicKey()
	accID, _ := accKP.ID()
	ajwt, err := jwt.NewAccountClaims(accPub).Encode(opKP)
	require_NoError(t, err)

	uKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	uPub, _ := uKP.PublicKey()
	ujwt, err := jwt.NewUserClaims(uPub).Encode(accKP)
	require_NoError(t, err)

	mr := &MemAccResolver{}
	require_NoError(t, mr.Store(accID, ajwt))

	opts2 := DefaultOptions()
	opts2.Port = -1
	opts2.TrustedOperators = []*jwt.OperatorClaims{ocShort}
	opts2.AccountResolver = mr
	s := RunServer(opts2)
	defer s.Shutdown()

	conn1, _, line1 := pqConnectRaw(t, s, ujwt, uKP)
	require_True(t, conn1 != nil)
	conn1.Close()
	require_True(t, strings.HasPrefix(line1, "+OK"))

	checkFor(t, 5*time.Second, 100*time.Millisecond, func() error {
		if s.isTrustedIssuer(ocShort.Subject) {
			return fmt.Errorf("operator still trusted")
		}
		return nil
	})

	conn2, _, line2 := pqConnectRaw(t, s, ujwt, uKP)
	if conn2 != nil {
		conn2.Close()
	}
	require_Contains(t, line2, "Authorization Violation")
}

func TestJWTPQCrossAccountActivation(t *testing.T) {
	opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	opPub, _ := opKP.PublicKey()
	opEd, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
	opEdPub, _ := opEd.PublicKey()

	oc := jwt.NewOperatorClaims(opPub)
	oc.Name = "OP-ACT"
	oc.SigningKeys.Add(opEdPub)
	_, err = oc.Encode(opKP)
	require_NoError(t, err)

	// Exporter migrated from classical A_old to PQ principal P1 while keeping sub = A_old immutable,
	// with A_old temporarily retained in SigningKeys alongside PQ SK and a scoped SK.
	expOld, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	expOldPub, _ := expOld.PublicKey()
	expP1, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	expP1Pub, _ := expP1.PublicKey()
	expSK, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	expSKPub, _ := expSK.PublicKey()
	expScopedSK, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	expScopedSKPub, _ := expScopedSK.PublicKey()

	impKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	impPub, _ := impKP.PublicKey()
	impID, _ := impKP.ID()

	expAC := jwt.NewAccountClaims(expOldPub)
	expAC.Name = "EXP"
	expAC.PublicKey = expP1Pub
	expAC.SigningKeys.Add(expSKPub, expOldPub)
	us := jwt.NewUserScope()
	us.Key = expScopedSKPub
	us.Role = "scoped-only"
	expAC.SigningKeys.AddScopedSigner(us)
	expAC.Exports.Add(&jwt.Export{
		Name:     "secret-stream",
		Subject:  "secret.>",
		Type:     jwt.Stream,
		TokenReq: true,
	})
	expAC.Exports.Add(&jwt.Export{
		Name:     "legacy-stream",
		Subject:  "legacy.>",
		Type:     jwt.Stream,
		TokenReq: true,
	})
	expAC.Exports.Add(&jwt.Export{
		Name:     "scoped-stream",
		Subject:  "scoped.>",
		Type:     jwt.Stream,
		TokenReq: true,
	})
	expJWT, err := expAC.Encode(opKP)
	require_NoError(t, err)

	// PQ Activation token issued by unscoped expSK with IssuerAccount = expOldPub.
	act := jwt.NewActivationClaims(impID)
	act.IssuerAccount = expOldPub
	act.ImportSubject = "secret.>"
	act.ImportType = jwt.Stream
	actJWT, err := act.Encode(expSK)
	require_NoError(t, err)

	// Legacy Ed25519 activation signed by A_old (IssuerAccount = "").
	legacyAct := jwt.NewActivationClaims(impID)
	legacyAct.ImportSubject = "legacy.>"
	legacyAct.ImportType = jwt.Stream
	legacyActJWT, err := legacyAct.Encode(expOld)
	require_NoError(t, err)

	// Activation signed by a scoped UserScope signing key MUST be rejected.
	scopedAct := jwt.NewActivationClaims(impID)
	scopedAct.IssuerAccount = expOldPub
	scopedAct.ImportSubject = "scoped.>"
	scopedAct.ImportType = jwt.Stream
	scopedActJWT, err := scopedAct.Encode(expScopedSK)
	require_NoError(t, err)

	impAC := jwt.NewAccountClaims(impPub)
	impAC.Name = "IMP"
	impAC.Imports.Add(&jwt.Import{
		Name:    "secret-import",
		Subject: "secret.>",
		Account: expOldPub,
		Type:    jwt.Stream,
		Token:   actJWT,
	})
	impAC.Imports.Add(&jwt.Import{
		Name:    "legacy-import",
		Subject: "legacy.>",
		Account: expOldPub,
		Type:    jwt.Stream,
		Token:   legacyActJWT,
	})
	impAC.Imports.Add(&jwt.Import{
		Name:    "scoped-import",
		Subject: "scoped.>",
		Account: expOldPub,
		Type:    jwt.Stream,
		Token:   scopedActJWT,
	})
	impJWT, err := impAC.Encode(opKP)
	require_NoError(t, err)

	mr := &MemAccResolver{}
	require_NoError(t, mr.Store(expOldPub, expJWT))
	require_NoError(t, mr.Store(impID, impJWT))

	opts := DefaultOptions()
	opts.Port = -1
	opts.TrustedOperators = []*jwt.OperatorClaims{oc}
	opts.AccountResolver = mr
	s := RunServer(opts)
	defer s.Shutdown()

	makeCreds := func(accKP nkeys.KeyPair, accPub, issAcc string) string {
		ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgMLDSA44)
		upub, _ := ukp.PublicKey()
		useed, _ := ukp.Seed()
		uc := jwt.NewUserClaims(upub)
		uc.IssuerAccount = issAcc
		ujwt, err := uc.Encode(accKP)
		require_NoError(t, err)
		creds, err := jwt.FormatUserConfigWithKey(ujwt, useed, accPub)
		require_NoError(t, err)
		f := filepath.Join(t.TempDir(), "u.creds")
		require_NoError(t, os.WriteFile(f, creds, 0600))
		return f
	}

	ncExp, err := nats.Connect(s.ClientURL(), pqUserCredentials(t, makeCreds(expP1, expP1Pub, expOldPub)))
	require_NoError(t, err)
	defer ncExp.Close()

	ncImp, err := nats.Connect(s.ClientURL(), pqUserCredentials(t, makeCreds(impKP, impPub, "")))
	require_NoError(t, err)
	defer ncImp.Close()

	sub, err := ncImp.SubscribeSync("secret.msg")
	require_NoError(t, err)
	subLegacy, err := ncImp.SubscribeSync("legacy.msg")
	require_NoError(t, err)
	subScoped, err := ncImp.SubscribeSync("scoped.msg")
	require_NoError(t, err)
	require_NoError(t, ncImp.Flush())

	require_NoError(t, ncExp.Publish("secret.msg", []byte("pq-activated")))
	msg, err := sub.NextMsg(2 * time.Second)
	require_NoError(t, err)
	require_Equal(t, string(msg.Data), "pq-activated")

	require_NoError(t, ncExp.Publish("legacy.msg", []byte("before-rm-old")))
	msg2, err := subLegacy.NextMsg(2 * time.Second)
	require_NoError(t, err)
	require_Equal(t, string(msg2.Data), "before-rm-old")

	// Scoped signing key activation must never be honored.
	require_NoError(t, ncExp.Publish("scoped.msg", []byte("must-not-deliver")))
	require_NoError(t, ncExp.Flush())
	_, err = subScoped.NextMsg(150 * time.Millisecond)
	require_Error(t, err)

	// Remove A_old from exporter SigningKeys and push updated JWT live:
	// legacy-import must immediately stop delivering while PQ secret-import keeps working!
	expAC.SigningKeys.Remove(expOldPub)
	expJWT2, err := expAC.Encode(opKP)
	require_NoError(t, err)
	require_NoError(t, mr.Store(expOldPub, expJWT2))
	acc, err := s.LookupAccount(expOldPub)
	require_NoError(t, err)
	require_NoError(t, s.updateAccountWithClaimJWT(acc, expJWT2))

	checkFor(t, 3*time.Second, 100*time.Millisecond, func() error {
		require_NoError(t, ncExp.Publish("legacy.msg", []byte("after-rm-old")))
		require_NoError(t, ncExp.Flush())
		if m, err := subLegacy.NextMsg(100 * time.Millisecond); err == nil {
			return fmt.Errorf("legacy import still active after removing A_old: got %q", string(m.Data))
		}
		return nil
	})
	require_NoError(t, ncExp.Publish("secret.msg", []byte("still-active")))
	msg3, err := sub.NextMsg(2 * time.Second)
	require_NoError(t, err)
	require_Equal(t, string(msg3.Data), "still-active")
}

func TestJWTPQ2AccountPrincipalStrictAndLiveEviction(t *testing.T) {
	opEd, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
	opEdPub, _ := opEd.PublicKey()
	opPQ, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	opPQPub, _ := opPQ.PublicKey()

	oc := jwt.NewOperatorClaims(opPQPub)
	oc.Name = "OP-PQ2"
	oc.SigningKeys.Add(opEdPub)
	_, err := oc.Encode(opPQ)
	require_NoError(t, err)

	accOld, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	accOldPub, _ := accOld.PublicKey()
	accP1, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	accP1Pub, _ := accP1.PublicKey()
	accP2, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA65)
	accP2Pub, _ := accP2.PublicKey()
	accSK, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	accSKPub, _ := accSK.PublicKey()

	// Upgrade A_old -> P1 (keeping immutable sub = A_old and retaining A_old in SigningKeys).
	migratedAC := jwt.NewAccountClaims(accOldPub)
	migratedAC.Name = "TENANT"
	migratedAC.PublicKey = accP1Pub
	migratedAC.SigningKeys.Add(accOldPub, accSKPub)
	migratedJWT, err := migratedAC.Encode(opPQ)
	require_NoError(t, err)

	mr := &MemAccResolver{}
	require_NoError(t, mr.Store(accOldPub, migratedJWT))

	opts := DefaultOptions()
	opts.Port = -1
	opts.TrustedOperators = []*jwt.OperatorClaims{oc}
	opts.AccountResolver = mr
	s := RunServer(opts)
	defer s.Shutdown()

	makeUser := func(alg nkeys.Alg, signer nkeys.KeyPair, signerPub, issAcc string) string {
		ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, alg)
		upub, _ := ukp.PublicKey()
		useed, _ := ukp.Seed()
		uc := jwt.NewUserClaims(upub)
		uc.IssuerAccount = issAcc
		ujwt, err := uc.Encode(signer)
		require_NoError(t, err)
		creds, err := jwt.FormatUserConfigWithKey(ujwt, useed, signerPub)
		require_NoError(t, err)
		f := filepath.Join(t.TempDir(), "u.creds")
		require_NoError(t, os.WriteFile(f, creds, 0600))
		return f
	}

	// 1. Legacy Ed25519 user (iss = A_old, issuer_account = "") connects while A_old is in SigningKeys.
	ncLegacy, err := nats.Connect(s.ClientURL(), pqUserCredentials(t, makeUser(nkeys.AlgEd25519, accOld, accOldPub, "")), nats.NoReconnect())
	require_NoError(t, err)
	defer ncLegacy.Close()

	// 2. PQ user signed by P1 WITH issuer_account = A_old connects.
	ncP1, err := nats.Connect(s.ClientURL(), pqUserCredentials(t, makeUser(nkeys.AlgMLDSA44, accP1, accP1Pub, accOldPub)), nats.NoReconnect())
	require_NoError(t, err)
	defer ncP1.Close()

	// 3. PQ user signed by P1 WITHOUT issuer_account MUST fail!
	ncBad, err := nats.Connect(s.ClientURL(), pqUserCredentials(t, makeUser(nkeys.AlgMLDSA44, accP1, accP1Pub, "")), nats.NoReconnect())
	if ncBad != nil {
		ncBad.Close()
	}
	require_Error(t, err)

	// 4. PQ user signed by PQ signing key SK with issuer_account = A_old connects.
	ncSK, err := nats.Connect(s.ClientURL(), pqUserCredentials(t, makeUser(nkeys.AlgMLDSA44, accSK, accSKPub, accOldPub)), nats.NoReconnect())
	require_NoError(t, err)
	defer ncSK.Close()

	// 5. Remove A_old from SigningKeys -> live legacy client is immediately evicted!
	migratedAC.SigningKeys.Remove(accOldPub)
	noOldJWT, err := migratedAC.Encode(opPQ)
	require_NoError(t, err)
	require_NoError(t, mr.Store(accOldPub, noOldJWT))
	acc, err := s.LookupAccount(accOldPub)
	require_NoError(t, err)
	require_NoError(t, s.updateAccountWithClaimJWT(acc, noOldJWT))

	checkFor(t, 2*time.Second, 25*time.Millisecond, func() error {
		if ncLegacy.IsConnected() {
			return errors.New("legacy A_old client still connected after A_old removal")
		}
		return nil
	})
	require_True(t, ncP1.IsConnected())
	require_True(t, ncSK.IsConnected())

	// 6. Enable per-account StrictSigningKeyUsage -> live P1 client is immediately evicted, SK survives!
	migratedAC.StrictSigningKeyUsage = true
	strictJWT, err := migratedAC.Encode(opPQ)
	require_NoError(t, err)
	require_NoError(t, mr.Store(accOldPub, strictJWT))
	require_NoError(t, s.updateAccountWithClaimJWT(acc, strictJWT))

	checkFor(t, 2*time.Second, 25*time.Millisecond, func() error {
		if ncP1.IsConnected() {
			return errors.New("principal P1 client still connected after Account.StrictSigningKeyUsage enabled")
		}
		return nil
	})
	require_True(t, ncSK.IsConnected())
	// New P1 connections are rejected under Account.StrictSigningKeyUsage.
	ncP1New, err := nats.Connect(s.ClientURL(), nats.UserCredentials(makeUser(nkeys.AlgMLDSA44, accP1, accP1Pub, accOldPub)), nats.NoReconnect())
	if ncP1New != nil {
		ncP1New.Close()
	}
	require_Error(t, err)

	// 7. PQ -> PQ principal rollover (P1 -> P2) keeps sub = A_old immutable and SK connected.
	migratedAC.PublicKey = accP2Pub
	rot2FinalJWT, err := migratedAC.Encode(opPQ)
	require_NoError(t, err)
	require_NoError(t, mr.Store(accOldPub, rot2FinalJWT))
	require_NoError(t, s.updateAccountWithClaimJWT(acc, rot2FinalJWT))
	require_Equal(t, acc.Name, accOldPub)
	require_Equal(t, acc.principalPublicKey(), accP2Pub)
	require_True(t, ncSK.IsConnected())
}

func TestJWTPQ2ColdSysBootstrapPolicy(t *testing.T) {
	sysKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	sysPub, _ := sysKP.PublicKey()

	// 1. Classical Ed25519 operator (non-strict): cold SYS placeholder retains A_old in signingKeys.
	opEd, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
	opEdPub, _ := opEd.PublicKey()
	ocEd := jwt.NewOperatorClaims(opEdPub)
	ocEd.Name = "OP-ED"
	ocEd.SystemAccount = sysPub
	_, err := ocEd.Encode(opEd)
	require_NoError(t, err)

	dir1 := t.TempDir()
	res1, err := NewDirAccResolver(dir1, 0, time.Minute, HardDelete)
	require_NoError(t, err)
	opts1 := DefaultOptions()
	opts1.Port = -1
	opts1.TrustedOperators = []*jwt.OperatorClaims{ocEd}
	opts1.AccountResolver = res1
	s1 := RunServer(opts1)
	defer s1.Shutdown()

	sysAcc1 := s1.SystemAccount()
	require_True(t, sysAcc1 != nil)
	_, ok := sysAcc1.hasIssuer(sysPub)
	require_True(t, ok)

	// 2. PQ operator (without SYS.jwt preloaded): cold SYS placeholder MUST leave signingKeys empty!
	opPQ, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	opPQPub, _ := opPQ.PublicKey()
	ocPQ := jwt.NewOperatorClaims(opPQPub)
	ocPQ.Name = "OP-PQ"
	ocPQ.SystemAccount = sysPub
	_, err = ocPQ.Encode(opPQ)
	require_NoError(t, err)

	dir2 := t.TempDir()
	res2, err := NewDirAccResolver(dir2, 0, time.Minute, HardDelete)
	require_NoError(t, err)
	opts2 := DefaultOptions()
	opts2.Port = -1
	opts2.TrustedOperators = []*jwt.OperatorClaims{ocPQ}
	opts2.AccountResolver = res2
	s2 := RunServer(opts2)
	defer s2.Shutdown()

	sysAcc2 := s2.SystemAccount()
	require_True(t, sysAcc2 != nil)
	_, ok = sysAcc2.hasIssuer(sysPub)
	require_False(t, ok)

	// Classical A_old user cannot connect against the cold PQ placeholder.
	ukp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	upub, _ := ukp.PublicKey()
	useed, _ := ukp.Seed()
	ujwt, err := jwt.NewUserClaims(upub).Encode(sysKP)
	require_NoError(t, err)
	creds, err := jwt.FormatUserConfig(ujwt, useed)
	require_NoError(t, err)
	cf := filepath.Join(t.TempDir(), "sys.creds")
	require_NoError(t, os.WriteFile(cf, creds, 0600))
	nc, err := nats.Connect(s2.ClientURL(), nats.UserCredentials(cf), nats.NoReconnect())
	if nc != nil {
		nc.Close()
	}
	require_Error(t, err)
}

func TestJWTPQ2PrincipalRollbackAndPQOnlyAllowedAlgs(t *testing.T) {
	opPQ, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	opPQPub, _ := opPQ.PublicKey()
	oc := jwt.NewOperatorClaims(opPQPub)
	oc.Name = "OP-PQONLY"
	_, err := oc.Encode(opPQ)
	require_NoError(t, err)

	accOld, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	accOldPub, _ := accOld.PublicKey()
	accP1, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	accP1Pub, _ := accP1.PublicKey()
	accSK, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	accSKPub, _ := accSK.PublicKey()

	// Migrated account: sub = A_old (opaque ID), PublicKey = P1, SigningKeys still contains A_old + PQ SK.
	ac := jwt.NewAccountClaims(accOldPub)
	ac.Name = "MIG"
	ac.PublicKey = accP1Pub
	ac.SigningKeys.Add(accOldPub, accSKPub)
	acJWT, err := ac.Encode(opPQ)
	require_NoError(t, err)

	mr := &MemAccResolver{}
	require_NoError(t, mr.Store(accOldPub, acJWT))

	// Server configured with PQ-only allowed_algorithms (Ed25519 disallowed).
	opts := DefaultOptions()
	opts.Port = -1
	opts.TrustedOperators = []*jwt.OperatorClaims{oc}
	opts.AccountResolver = mr
	opts.AllowedAlgorithms = []string{jwt.AlgorithmMLDSA44, jwt.AlgorithmMLDSA65, jwt.AlgorithmMLDSA87}
	s := RunServer(opts)
	defer s.Shutdown()

	// Migrated account JWT loads cleanly on PQ-only server; PQ user connects, Ed25519 user is rejected.
	uPQ, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgMLDSA44)
	uPQPub, _ := uPQ.PublicKey()
	uPQSeed, _ := uPQ.Seed()
	ucPQ := jwt.NewUserClaims(uPQPub)
	ucPQ.IssuerAccount = accOldPub
	uPQJWT, err := ucPQ.Encode(accSK)
	require_NoError(t, err)
	pqCreds, err := jwt.FormatUserConfigWithKey(uPQJWT, uPQSeed, accSKPub)
	require_NoError(t, err)
	pqFile := filepath.Join(t.TempDir(), "pq.creds")
	require_NoError(t, os.WriteFile(pqFile, pqCreds, 0600))

	ncPQ, err := nats.Connect(s.ClientURL(), pqUserCredentials(t, pqFile), nats.NoReconnect())
	require_NoError(t, err)
	defer ncPQ.Close()

	uEd, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	uEdPub, _ := uEd.PublicKey()
	uEdSeed, _ := uEd.Seed()
	uEdJWT, err := jwt.NewUserClaims(uEdPub).Encode(accOld)
	require_NoError(t, err)
	edCreds, err := jwt.FormatUserConfig(uEdJWT, uEdSeed)
	require_NoError(t, err)
	edFile := filepath.Join(t.TempDir(), "ed.creds")
	require_NoError(t, os.WriteFile(edFile, edCreds, 0600))
	ncEd, err := nats.Connect(s.ClientURL(), nats.UserCredentials(edFile), nats.NoReconnect())
	if ncEd != nil {
		ncEd.Close()
	}
	require_Error(t, err)

	// Operator-signed rollback clearing PublicKey back to "" is accepted
	// (nats-server trusts operator-signed account JWTs; allowed_algorithms
	// enforces PQ-only client/issuer policy).
	acBack := jwt.NewAccountClaims(accOldPub)
	acBack.Name = "MIG"
	acBackJWT, err := acBack.Encode(opPQ)
	require_NoError(t, err)

	acc, err := s.LookupAccount(accOldPub)
	require_NoError(t, err)
	require_NoError(t, s.updateAccountWithClaimJWT(acc, acBackJWT))
	require_Equal(t, acc.principalPublicKey(), accOldPub)
}

func TestJWTPQ2ReviewerAuditRegressions(t *testing.T) {
	// 1. Strict operator with zero signing keys is rejected (never turns off AuthRequired / operatorMode).
	opEmpty, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	opEmptyPub, _ := opEmpty.PublicKey()
	ocEmpty := jwt.NewOperatorClaims(opEmptyPub)
	ocEmpty.Name = "EMPTY-STRICT"
	ocEmpty.StrictSigningKeyUsage = true
	_, err := ocEmpty.Encode(opEmpty)
	require_NoError(t, err)
	optsEmpty := DefaultOptions()
	optsEmpty.Port = -1
	optsEmpty.TrustedOperators = []*jwt.OperatorClaims{ocEmpty}
	optsEmpty.AccountResolver = &MemAccResolver{}
	_, err = NewServer(optsEmpty)
	require_Error(t, err)

	// 2. default_js_domain accepts PQ-born account IDs (APQ2...).
	opPQ, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	opPQPub, _ := opPQ.PublicKey()
	ocPQ := jwt.NewOperatorClaims(opPQPub)
	ocPQ.Name = "OP-JSDOM"
	sysKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	sysPub, _ := sysKP.PublicKey()
	sysID, _ := sysKP.ID()
	ocPQ.SystemAccount = sysID
	_, err = ocPQ.Encode(opPQ)
	require_NoError(t, err)

	pqAccKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	pqAccPub, _ := pqAccKP.PublicKey()
	pqAccID, _ := pqAccKP.ID()
	pqAccJWT, err := jwt.NewAccountClaims(pqAccPub).Encode(opPQ)
	require_NoError(t, err)
	sysJWT, err := jwt.NewAccountClaims(sysPub).Encode(opPQ)
	require_NoError(t, err)

	mr := &MemAccResolver{}
	require_NoError(t, mr.Store(sysID, sysJWT))
	require_NoError(t, mr.Store(pqAccID, pqAccJWT))

	optsDom := DefaultOptions()
	optsDom.Port = -1
	optsDom.Cluster.Port = 0
	optsDom.ServerName = "S-DOM"
	optsDom.JetStream = true
	optsDom.StoreDir = t.TempDir()
	optsDom.TrustedOperators = []*jwt.OperatorClaims{ocPQ}
	optsDom.AccountResolver = mr
	optsDom.JsAccDefaultDomain = map[string]string{pqAccID: "hub"}
	sDom := RunServer(optsDom)
	defer sDom.Shutdown()

	// 3. UpdateAccountClaims rejects mismatched ac.Subject != a.Name.
	accLoaded, err := sDom.LookupAccount(pqAccID)
	require_NoError(t, err)
	otherAccKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	otherAccPub, _ := otherAccKP.PublicKey()
	otherAC := jwt.NewAccountClaims(otherAccPub)
	otherAC.Name = "OTHER"
	sDom.UpdateAccountClaims(accLoaded, otherAC)
	require_Equal(t, accLoaded.principalPublicKey(), pqAccPub)

	// 4. Leaf listener with configured NKey enforces allowed_algorithms (rejects classical leaf NKey on PQ-only server).
	leafEd, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	leafEdPub, _ := leafEd.PublicKey()
	leafEdSeed, _ := leafEd.Seed()
	optsLeaf := DefaultOptions()
	optsLeaf.Port = -1
	optsLeaf.LeafNode.Host = "127.0.0.1"
	optsLeaf.LeafNode.Port = -1
	optsLeaf.LeafNode.Nkey = leafEdPub
	optsLeaf.AllowedAlgorithms = []string{jwt.AlgorithmMLDSA44}
	sHub := RunServer(optsLeaf)
	defer sHub.Shutdown()

	hubURL := fmt.Sprintf("nats-leaf://127.0.0.1:%d", sHub.opts.LeafNode.Port)
	seedFile := filepath.Join(t.TempDir(), "leaf.seed")
	require_NoError(t, os.WriteFile(seedFile, leafEdSeed, 0600))
	remoteURL, err := url.Parse(hubURL)
	require_NoError(t, err)
	optsRemote := DefaultOptions()
	optsRemote.Port = -1
	optsRemote.LeafNode.Remotes = []*RemoteLeafOpts{{URLs: []*url.URL{remoteURL}, Credentials: seedFile}}
	sLeaf := RunServer(optsRemote)
	defer sLeaf.Shutdown()
	time.Sleep(250 * time.Millisecond)
	require_Equal(t, sHub.NumLeafNodes(), 0)

	// 5. Activation expiry invalidates narrower stream imports (foo.bar under foo.>)
	// and renamed service imports (local.svc -> svc.api under svc.>).
	expKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	expPub, _ := expKP.PublicKey()
	expID, _ := expKP.ID()
	impKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	impPub, _ := impKP.PublicKey()
	impID, _ := impKP.ID()

	expAC := jwt.NewAccountClaims(expPub)
	expAC.Name = "EXP"
	expAC.Exports.Add(&jwt.Export{Name: "stream-broad", Subject: "foo.>", Type: jwt.Stream, TokenReq: true})
	expAC.Exports.Add(&jwt.Export{Name: "svc-broad", Subject: "svc.>", Type: jwt.Service, TokenReq: true})
	expJWT, err := expAC.Encode(opPQ)
	require_NoError(t, err)

	expTime := time.Now().Add(2 * time.Second).Unix()
	actStream := jwt.NewActivationClaims(impID)
	actStream.IssuerAccount = expID
	actStream.ImportSubject = "foo.>"
	actStream.ImportType = jwt.Stream
	actStream.Expires = expTime
	actStreamJWT, err := actStream.Encode(expKP)
	require_NoError(t, err)

	actSvc := jwt.NewActivationClaims(impID)
	actSvc.IssuerAccount = expID
	actSvc.ImportSubject = "svc.>"
	actSvc.ImportType = jwt.Service
	actSvc.Expires = expTime
	actSvcJWT, err := actSvc.Encode(expKP)
	require_NoError(t, err)

	impAC := jwt.NewAccountClaims(impPub)
	impAC.Name = "IMP"
	impAC.Imports.Add(&jwt.Import{
		Name:    "narrow-stream",
		Subject: "foo.bar",
		Account: expID,
		Type:    jwt.Stream,
		Token:   actStreamJWT,
	})
	impAC.Imports.Add(&jwt.Import{
		Name:         "renamed-svc",
		Subject:      "svc.api",
		LocalSubject: "local.svc",
		Account:      expID,
		Type:         jwt.Service,
		Token:        actSvcJWT,
	})
	impJWT, err := impAC.Encode(opPQ)
	require_NoError(t, err)

	require_NoError(t, mr.Store(expID, expJWT))
	require_NoError(t, mr.Store(impID, impJWT))

	impAcc, err := sDom.LookupAccount(impID)
	require_NoError(t, err)
	// Confirm both imports start valid and then become invalid when the broader activations expire.
	checkFor(t, 4*time.Second, 50*time.Millisecond, func() error {
		impAcc.mu.RLock()
		defer impAcc.mu.RUnlock()
		if len(impAcc.imports.streams) != 1 || !impAcc.imports.streams[0].invalid {
			return errors.New("narrow stream import still valid after broader activation expired")
		}
		sis := impAcc.imports.services["local.svc"]
		if len(sis) != 1 || !sis[0].invalid {
			return errors.New("renamed service import still valid after broader activation expired")
		}
		return nil
	})

	// 6. Untrusted PQ resolver_preload JWT with unknown issuer is NOT written to DirJWTStore.
	rogueOp, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	rogueAcc, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	rogueAccPub, _ := rogueAcc.PublicKey()
	rogueAccID, _ := rogueAcc.ID()
	rogueJWT, err := jwt.NewAccountClaims(rogueAccPub).Encode(rogueOp)
	require_NoError(t, err)

	dirPre := t.TempDir()
	resPre, err := NewDirAccResolver(dirPre, 0, time.Minute, HardDelete)
	require_NoError(t, err)
	optsPre := DefaultOptions()
	optsPre.Port = -1
	optsPre.TrustedOperators = []*jwt.OperatorClaims{ocPQ}
	optsPre.AccountResolver = resPre
	optsPre.resolverPreloads = map[string]string{
		sysID:      sysJWT,
		rogueAccID: rogueJWT,
	}
	sPre := RunServer(optsPre)
	defer sPre.Shutdown()
	_, err = resPre.LoadAcc(rogueAccID)
	require_Error(t, err)

	// 7. Account.usePQAuthCallout treats non-PQ (non-Ed25519) AuthUsers as classical/non-PQ.
	aTmp := NewAccount(pqAccID)
	aTmp.extAuth = &jwt.ExternalAuthorization{AuthUsers: jwt.StringList{"plain-user"}}
	require_False(t, aTmp.usePQAuthCallout(true))
	require_True(t, aTmp.usePQAuthCallout(false))

	// 8. initClient keeps c.mccl >= c.mcl when MaxControlLine > MAX_CONNECT_LINE_SIZE and MaxConnectLine == 0.
	cTmp := &client{srv: sDom}
	optsBig := DefaultOptions()
	optsBig.MaxControlLine = 128 * 1024
	optsBig.MaxConnectLine = 0
	sBig := &Server{}
	sBig.setOpts(optsBig)
	cTmp.srv = sBig
	cTmp.initClient()
	require_Equal(t, cTmp.mccl, int32(128*1024))

	// 9. checkActivation rejects structurally invalid jwt.Import (Share=true on Stream import).
	expAcc, err := sDom.LookupAccount(expID)
	require_NoError(t, err)
	badShareImp := &jwt.Import{
		Name:    "bad-share-stream",
		Subject: "foo.bar",
		Account: expID,
		Type:    jwt.Stream,
		Share:   true,
		Token:   actStreamJWT,
	}
	expAcc.mu.RLock()
	require_False(t, expAcc.checkActivation(impAcc, badShareImp, nil, false))
	expAcc.mu.RUnlock()
}

func TestJWTPQ2NonceDomainSeparation(t *testing.T) {
	// Helper to send a raw CONNECT with explicit user/proxy signing contexts to client or leaf port.
	rawDialWithCtx := func(addr string, ujwt, nkey string, ukp nkeys.KeyPair, uCtx string, pkp nkeys.KeyPair, pCtx string) string {
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		require_NoError(t, err)
		defer conn.Close()
		br := bufio.NewReader(conn)
		infoLine, err := br.ReadString('\n')
		require_NoError(t, err)
		require_True(t, strings.HasPrefix(infoLine, "INFO "))
		var info struct {
			Nonce string `json:"nonce"`
		}
		require_NoError(t, json.Unmarshal([]byte(infoLine[5:]), &info))

		var uSig, pSig string
		if ukp != nil {
			raw, err := ukp.SignWithContext([]byte(info.Nonce), uCtx)
			require_NoError(t, err)
			uSig = base64.RawURLEncoding.EncodeToString(raw)
		}
		if pkp != nil {
			raw, err := pkp.SignWithContext([]byte(info.Nonce), pCtx)
			require_NoError(t, err)
			pSig = base64.RawURLEncoding.EncodeToString(raw)
		}
		connect := fmt.Sprintf("CONNECT {\"name\":\"raw-test\",\"jwt\":%q,\"nkey\":%q,\"sig\":%q,\"proxy_sig\":%q,\"verbose\":true}\r\nPING\r\n",
			ujwt, nkey, uSig, pSig)
		_, err = conn.Write([]byte(connect))
		require_NoError(t, err)
		conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		line, err := br.ReadString('\n')
		if err != nil {
			return err.Error()
		}
		return line
	}

	// 1. Operator-mode PQ JWT user + PQ trusted proxy + PQ leafnode hub & remote.
	opKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	opPub, _ := opKP.PublicKey()
	oc := jwt.NewOperatorClaims(opPub)
	oc.Name = "OP-DOM"
	_, err := oc.Encode(opKP)
	require_NoError(t, err)

	accKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	accPub, _ := accKP.PublicKey()
	accID, _ := accKP.ID()
	accClaim := jwt.NewAccountClaims(accPub)
	accClaim.Limits.LeafNodeConn = jwt.NoLimit
	acJWT, err := accClaim.Encode(opKP)
	require_NoError(t, err)

	uKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgMLDSA44)
	uPub, _ := uKP.PublicKey()
	uc := jwt.NewUserClaims(uPub)
	uc.ProxyRequired = true
	uJWT, err := uc.Encode(accKP)
	require_NoError(t, err)

	leafUKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgMLDSA44)
	leafUPub, _ := leafUKP.PublicKey()
	leafUSeed, _ := leafUKP.Seed()
	leafUJWT, err := jwt.NewUserClaims(leafUPub).Encode(accKP)
	require_NoError(t, err)
	leafCredsBytes, err := jwt.FormatUserConfigWithKey(leafUJWT, leafUSeed, accPub)
	require_NoError(t, err)
	leafCredsFile := filepath.Join(t.TempDir(), "leaf.creds")
	require_NoError(t, os.WriteFile(leafCredsFile, leafCredsBytes, 0600))

	proxyKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgMLDSA65)
	proxyPub, _ := proxyKP.PublicKey()

	mr := &MemAccResolver{}
	require_NoError(t, mr.Store(accID, acJWT))
	opts := DefaultOptions()
	opts.Port = -1
	opts.LeafNode.Host = "127.0.0.1"
	opts.LeafNode.Port = -1
	opts.TrustedOperators = []*jwt.OperatorClaims{oc}
	opts.AccountResolver = mr
	opts.Proxies = &ProxiesConfig{Trusted: []*ProxyConfig{{Key: proxyPub}}}
	s := RunServer(opts)
	defer s.Shutdown()

	clientAddr := s.Addr().String()
	leafAddr := fmt.Sprintf("127.0.0.1:%d", s.opts.LeafNode.Port)

	// Valid client + proxy contexts -> +OK
	require_True(t, strings.HasPrefix(rawDialWithCtx(clientAddr, uJWT, "", uKP, nkeys.ContextClientAuthNonceV1, proxyKP, nkeys.ContextProxyAuthNonceV1), "+OK"))
	// Empty context (signing oracle!) on user -> rejected
	require_Contains(t, rawDialWithCtx(clientAddr, uJWT, "", uKP, "", proxyKP, nkeys.ContextProxyAuthNonceV1), "Authorization Violation")
	// Leaf context replayed on client port -> rejected
	require_Contains(t, rawDialWithCtx(clientAddr, uJWT, "", uKP, nkeys.ContextLeafAuthNonceV1, proxyKP, nkeys.ContextProxyAuthNonceV1), "Authorization Violation")
	// Proxy context replayed as user signature on client port -> rejected
	require_Contains(t, rawDialWithCtx(clientAddr, uJWT, "", uKP, nkeys.ContextProxyAuthNonceV1, proxyKP, nkeys.ContextProxyAuthNonceV1), "Authorization Violation")
	// Wrong proxy context (client context or empty) -> rejected
	require_Contains(t, rawDialWithCtx(clientAddr, uJWT, "", uKP, nkeys.ContextClientAuthNonceV1, proxyKP, ""), "Authorization Violation")
	require_Contains(t, rawDialWithCtx(clientAddr, uJWT, "", uKP, nkeys.ContextClientAuthNonceV1, proxyKP, nkeys.ContextClientAuthNonceV1), "Authorization Violation")
	// PQ JWT signed with non-empty FIPS 204 context (non-RFC 9964) -> rejected
	uJWTParts := strings.Split(uJWT, ".")
	require_Equal(t, len(uJWTParts), 3)
	nonEmptyCtxSig, err := accKP.SignWithContext([]byte(uJWTParts[0]+"."+uJWTParts[1]), "NATS jwt v2")
	require_NoError(t, err)
	nonEmptyCtxUJWT := uJWTParts[0] + "." + uJWTParts[1] + "." + base64.RawURLEncoding.EncodeToString(nonEmptyCtxSig)
	require_Contains(t, rawDialWithCtx(clientAddr, nonEmptyCtxUJWT, "", uKP, nkeys.ContextClientAuthNonceV1, proxyKP, nkeys.ContextProxyAuthNonceV1), "Authorization Violation")

	// Leaf port rejects client context and empty context, accepts ContextLeafAuthNonceV1!
	require_Contains(t, rawDialWithCtx(leafAddr, leafUJWT, "", leafUKP, "", nil, ""), "Authorization Violation")
	require_Contains(t, rawDialWithCtx(leafAddr, leafUJWT, "", leafUKP, nkeys.ContextClientAuthNonceV1, nil, ""), "Authorization Violation")
	leafOK := rawDialWithCtx(leafAddr, leafUJWT, "", leafUKP, nkeys.ContextLeafAuthNonceV1, nil, "")
	require_True(t, strings.HasPrefix(leafOK, "PONG") || strings.HasPrefix(leafOK, "+OK") || strings.HasPrefix(leafOK, "INFO ") || strings.HasPrefix(leafOK, "LS+"))

	// Real outbound PQ leafnode server (server/leafnode.go signing with ContextLeafAuthNonceV1) connects cleanly!
	remoteURL, err := url.Parse("nats-leaf://" + leafAddr)
	require_NoError(t, err)
	leafOpts := DefaultOptions()
	leafOpts.Port = -1
	leafOpts.Cluster.Name = "leaf-cluster"
	leafOpts.LeafNode.Remotes = []*RemoteLeafOpts{{URLs: []*url.URL{remoteURL}, Credentials: leafCredsFile}}
	sLeaf := RunServer(leafOpts)
	defer sLeaf.Shutdown()
	checkLeafNodeConnectedCount(t, s, 1)

	// 2. Non-JWT PQ NKey user & leaf listener NKey enforce ContextClientAuthNonceV1 vs ContextLeafAuthNonceV1.
	nkOpts := DefaultOptions()
	nkOpts.Port = -1
	nkOpts.LeafNode.Host = "127.0.0.1"
	nkOpts.LeafNode.Port = -1
	nkOpts.Nkeys = []*NkeyUser{{Nkey: uPub}}
	nkOpts.LeafNode.Nkey = leafUPub
	sNK := RunServer(nkOpts)
	defer sNK.Shutdown()

	nkClientAddr := sNK.Addr().String()
	nkLeafAddr := fmt.Sprintf("127.0.0.1:%d", sNK.opts.LeafNode.Port)
	require_Contains(t, rawDialWithCtx(nkClientAddr, "", uPub, uKP, "", nil, ""), "Authorization Violation")
	require_Contains(t, rawDialWithCtx(nkClientAddr, "", uPub, uKP, nkeys.ContextLeafAuthNonceV1, nil, ""), "Authorization Violation")
	require_True(t, strings.HasPrefix(rawDialWithCtx(nkClientAddr, "", uPub, uKP, nkeys.ContextClientAuthNonceV1, nil, ""), "+OK"))

	require_Contains(t, rawDialWithCtx(nkLeafAddr, "", leafUPub, leafUKP, "", nil, ""), "Authorization Violation")
	require_Contains(t, rawDialWithCtx(nkLeafAddr, "", leafUPub, leafUKP, nkeys.ContextClientAuthNonceV1, nil, ""), "Authorization Violation")
	nkLeafOK := rawDialWithCtx(nkLeafAddr, "", leafUPub, leafUKP, nkeys.ContextLeafAuthNonceV1, nil, "")
	require_True(t, strings.HasPrefix(nkLeafOK, "PONG") || strings.HasPrefix(nkLeafOK, "+OK") || strings.HasPrefix(nkLeafOK, "INFO ") || strings.HasPrefix(nkLeafOK, "LS+"))

	// Outbound leafnode with raw PQ seed (Nkey) connects cleanly to leaf listener NKey!
	nkRemoteURL, err := url.Parse("nats-leaf://" + nkLeafAddr)
	require_NoError(t, err)
	nkLeafOpts := DefaultOptions()
	nkLeafOpts.Port = -1
	nkLeafOpts.Cluster.Name = "leaf-cluster"
	nkLeafOpts.LeafNode.Remotes = []*RemoteLeafOpts{{URLs: []*url.URL{nkRemoteURL}, Nkey: string(leafUSeed)}}
	sNKLeaf := RunServer(nkLeafOpts)
	defer sNKLeaf.Shutdown()
	checkLeafNodeConnectedCount(t, sNK, 1)
}

func TestJWTPQOperatorIdentityAndExpiryRenewal(t *testing.T) {
	t.Run("ClassicalOperatorKeepsEd25519ServerID", func(t *testing.T) {
		opEd, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
		require_NoError(t, err)
		opEdPub, _ := opEd.PublicKey()
		opEdSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
		require_NoError(t, err)
		opEdSKPub, _ := opEdSK.PublicKey()

		oc := jwt.NewOperatorClaims(opEdPub)
		oc.Name = "OP-CLASSICAL"
		oc.SigningKeys.Add(opEdSKPub)
		_, err = oc.Encode(opEd)
		require_NoError(t, err)

		opts := DefaultOptions()
		opts.Port = -1
		opts.TrustedOperators = []*jwt.OperatorClaims{oc}
		opts.AccountResolver = &MemAccResolver{}
		s := RunServer(opts)
		defer s.Shutdown()

		require_Equal(t, s.kp.Algorithm(), nkeys.AlgEd25519)
		require_Equal(t, s.legacyPub, s.ID())
	})

	t.Run("ExpiredOperatorLogsErrAndRenewsOnReload", func(t *testing.T) {
		opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
		require_NoError(t, err)
		opPub, _ := opKP.PublicKey()

		accKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
		require_NoError(t, err)
		accPub, _ := accKP.PublicKey()
		accID, _ := accKP.ID()
		ac := jwt.NewAccountClaims(accPub)
		ac.Name = "APP"
		ajwt, err := ac.Encode(opKP)
		require_NoError(t, err)

		uKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgMLDSA44)
		require_NoError(t, err)
		uPub, _ := uKP.PublicKey()
		ujwt, err := jwt.NewUserClaims(uPub).Encode(accKP)
		require_NoError(t, err)

		ocShort := jwt.NewOperatorClaims(opPub)
		ocShort.Name = "OP-EXP"
		ocShort.Expires = time.Now().UTC().Add(1 * time.Second).Unix()
		ojwtShort, err := ocShort.Encode(opKP)
		require_NoError(t, err)

		renderConf := func(ojwt string) []byte {
			return fmt.Appendf(nil, `
				port: -1
				operator: %s
				resolver: MEMORY
				resolver_preload: {
					%s: %s
				}
			`, ojwt, accID, ajwt)
		}
		conf := createConfFile(t, renderConf(ojwtShort))
		defer removeFile(t, conf)

		s, _ := RunServerWithConfig(conf)
		defer s.Shutdown()

		capture := &captureErrorLogger{errCh: make(chan string, 16)}
		s.SetLogger(capture, false, false)

		// Wait until operator expires; login must fail AND log a clear ERR.
		checkFor(t, 4*time.Second, 150*time.Millisecond, func() error {
			conn, _, line := pqConnectRaw(t, s, ujwt, uKP)
			if conn != nil {
				conn.Close()
			}
			if !strings.Contains(line, "Authorization Violation") {
				return fmt.Errorf("expected rejection after operator expiry, got %q", line)
			}
			return nil
		})
		select {
		case msg := <-capture.errCh:
			require_Contains(t, msg, "JWT expired")
		case <-time.After(time.Second):
			t.Fatalf("expected ERR log mentioning expired operator JWT")
		}

		// Renew operator JWT and reload without restart -> auth immediately recovers!
		ocRenewed := jwt.NewOperatorClaims(opPub)
		ocRenewed.Name = "OP-EXP"
		ocRenewed.Expires = time.Now().UTC().Add(time.Hour).Unix()
		ojwtRenewed, err := ocRenewed.Encode(opKP)
		require_NoError(t, err)
		require_NoError(t, os.WriteFile(conf, renderConf(ojwtRenewed), 0600))
		require_NoError(t, s.Reload())

		conn, _, line := pqConnectRaw(t, s, ujwt, uKP)
		require_True(t, conn != nil)
		conn.Close()
		require_True(t, strings.HasPrefix(line, "+OK"))
	})
}

func TestJWTPQExpiredPreloadDoesNotAbortDirResolverStartup(t *testing.T) {
	opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	opPub, _ := opKP.PublicKey()

	sysKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	sysPub, _ := sysKP.PublicKey()
	sysID, _ := sysKP.ID()

	oc := jwt.NewOperatorClaims(opPub)
	oc.Name = "OP-EXP-PRELOAD"
	oc.SystemAccount = sysID
	_, err = oc.Encode(opKP)
	require_NoError(t, err)

	sysJWT, err := jwt.NewAccountClaims(sysPub).Encode(opKP)
	require_NoError(t, err)

	validKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	validPub, _ := validKP.PublicKey()
	validID, _ := validKP.ID()
	validJWT, err := jwt.NewAccountClaims(validPub).Encode(opKP)
	require_NoError(t, err)

	expKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	expPub, _ := expKP.PublicKey()
	expID, _ := expKP.ID()
	expAC := jwt.NewAccountClaims(expPub)
	expAC.Name = "EXPIRED"
	expAC.Expires = time.Now().Add(-time.Hour).Unix()
	expJWT, err := expAC.Encode(opKP)
	require_NoError(t, err)

	uValidKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	uValidPub, _ := uValidKP.PublicKey()
	uValidJWT, err := jwt.NewUserClaims(uValidPub).Encode(validKP)
	require_NoError(t, err)

	uExpKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	uExpPub, _ := uExpKP.PublicKey()
	uExpJWT, err := jwt.NewUserClaims(uExpPub).Encode(expKP)
	require_NoError(t, err)

	for _, resolverType := range []string{"FULL", "CACHE"} {
		t.Run(resolverType, func(t *testing.T) {
			var res AccountResolver
			var rerr error
			if resolverType == "FULL" {
				res, rerr = NewDirAccResolver(t.TempDir(), 0, time.Minute, HardDelete)
			} else {
				res, rerr = NewCacheDirAccResolver(t.TempDir(), 0, time.Minute)
			}
			require_NoError(t, rerr)

			opts := DefaultOptions()
			opts.Port = -1
			opts.TrustedOperators = []*jwt.OperatorClaims{oc}
			opts.AccountResolver = res
			opts.resolverPreloads = map[string]string{
				sysID:   sysJWT,
				validID: validJWT,
				expID:   expJWT,
			}
			s := RunServer(opts)
			defer s.Shutdown()

			// Valid tenant connects cleanly.
			cValid, _, lineValid := pqConnectRaw(t, s, uValidJWT, uValidKP)
			require_True(t, cValid != nil)
			cValid.Close()
			require_True(t, strings.HasPrefix(lineValid, "+OK"))

			// Expired tenant is still rejected at authentication/lookup time.
			cExp, _, lineExp := pqConnectRaw(t, s, uExpJWT, uExpKP)
			if cExp != nil {
				cExp.Close()
			}
			require_Contains(t, lineExp, "Authorization Violation")
		})
	}
}

func TestJWTActivationNegativeSignerChecks(t *testing.T) {
	// Verify for both classical Ed25519 and PQ ML-DSA-44 exporter accounts:
	// 1. Activation signed by a scoped signing key is rejected.
	// 2. Activation signed by the account identity key under operator or account StrictSigningKeyUsage is rejected.
	// 3. Activation signed by an unknown key is rejected.
	// 4. Activation signed by a valid unscoped signing key succeeds.
	for _, tc := range []struct {
		name string
		alg  nkeys.Alg
	}{
		{"ed25519", nkeys.AlgEd25519},
		{"mldsa44", nkeys.AlgMLDSA44},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, tc.alg)
			require_NoError(t, err)
			opPub, _ := opKP.PublicKey()
			opSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, tc.alg)
			require_NoError(t, err)
			opSKPub, _ := opSK.PublicKey()

			newOperator := func(strict bool) *jwt.OperatorClaims {
				oc := jwt.NewOperatorClaims(opPub)
				oc.Name = "OP"
				oc.StrictSigningKeyUsage = strict
				oc.SigningKeys.Add(opSKPub)
				_, err := oc.Encode(opKP)
				require_NoError(t, err)
				return oc
			}
			ocStrict, ocLoose := newOperator(true), newOperator(false)

			unknownKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, tc.alg)
			require_NoError(t, err)

			expKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, tc.alg)
			require_NoError(t, err)
			expPub, _ := expKP.PublicKey()
			expID, _ := expKP.ID()
			expUnscopedSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, tc.alg)
			require_NoError(t, err)
			expUnscopedSKPub, _ := expUnscopedSK.PublicKey()
			expScopedSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, tc.alg)
			require_NoError(t, err)
			expScopedSKPub, _ := expScopedSK.PublicKey()

			impKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, tc.alg)
			require_NoError(t, err)
			impPub, _ := impKP.PublicKey()
			impID, _ := impKP.ID()
			impSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, tc.alg)
			require_NoError(t, err)
			impSKPub, _ := impSK.PublicKey()

			expAC := jwt.NewAccountClaims(expPub)
			expAC.Name = "EXP"
			expAC.SigningKeys.Add(expUnscopedSKPub)
			us := jwt.NewUserScope()
			us.Key = expScopedSKPub
			us.Role = "scoped"
			expAC.SigningKeys.AddScopedSigner(us)
			expAC.Exports.Add(&jwt.Export{
				Name:                 "priv",
				Subject:              "priv.>",
				Type:                 jwt.Stream,
				TokenReq:             true,
				AccountTokenPosition: 0,
			})
			expJWT, err := expAC.Encode(opSK)
			require_NoError(t, err)
			expAC.StrictSigningKeyUsage = true
			expStrictJWT, err := expAC.Encode(opSK)
			require_NoError(t, err)

			makeActivation := func(signer nkeys.KeyPair, setIssuerAccount bool) string {
				act := jwt.NewActivationClaims(impID)
				act.ImportSubject = "priv.>"
				act.ImportType = jwt.Stream
				if setIssuerAccount {
					act.IssuerAccount = expID
				}
				tok, aerr := act.Encode(signer)
				require_NoError(t, aerr)
				return tok
			}

			for _, sub := range []struct {
				name          string
				signer        nkeys.KeyPair
				issAccount    bool
				accountStrict bool
				expectOK      bool
			}{
				{"scoped_signer_rejected", expScopedSK, true, false, false},
				{"identity_key_under_strict_rejected", expKP, false, false, false},
				{"identity_key_under_account_strict_rejected", expKP, false, true, false},
				{"unknown_signer_rejected", unknownKP, true, false, false},
				{"unscoped_signer_accepted", expUnscopedSK, true, false, true},
				{"unscoped_signer_under_account_strict_accepted", expUnscopedSK, true, true, true},
			} {
				t.Run(sub.name, func(t *testing.T) {
					impAC := jwt.NewAccountClaims(impPub)
					impAC.Name = "IMP"
					impAC.SigningKeys.Add(impSKPub)
					impAC.Imports.Add(&jwt.Import{
						Name:    "priv",
						Subject: "priv.>",
						Account: expID,
						Token:   makeActivation(sub.signer, sub.issAccount),
						Type:    jwt.Stream,
					})
					impJWT, ierr := impAC.Encode(opSK)
					require_NoError(t, ierr)

					// Either the operator or the exporter account is strict.
					oc, expAccJWT := ocStrict, expJWT
					if sub.accountStrict {
						oc, expAccJWT = ocLoose, expStrictJWT
					}
					mr := &MemAccResolver{}
					require_NoError(t, mr.Store(expID, expAccJWT))
					require_NoError(t, mr.Store(impID, impJWT))

					opts := DefaultOptions()
					opts.Port = -1
					opts.TrustedOperators = []*jwt.OperatorClaims{oc}
					opts.AccountResolver = mr
					s := RunServer(opts)
					defer s.Shutdown()

					// Load both accounts; verify whether the stream import was accepted.
					_, err := s.LookupAccount(expID)
					require_NoError(t, err)
					impAcc, err := s.LookupAccount(impID)
					require_NoError(t, err)
					impAcc.mu.RLock()
					numImports := len(impAcc.imports.streams)
					impAcc.mu.RUnlock()
					if sub.expectOK {
						require_Equal(t, numImports, 1)
					} else {
						require_Equal(t, numImports, 0)
					}
				})
			}
		})
	}
}

func TestJWTTrustedEmptySliceNotOperatorMode(t *testing.T) {
	conf := createConfFile(t, []byte(`
		port: -1
		trusted: []
	`))
	defer removeFile(t, conf)
	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()

	require_False(t, s.isOperatorMode())
	nc, err := nats.Connect(s.ClientURL(), nats.NoReconnect())
	require_NoError(t, err)
	nc.Close()
}

type captureAllowedAlgNoticeLogger struct {
	DummyLogger
	mu   sync.Mutex
	msgs []string
}

func (l *captureAllowedAlgNoticeLogger) Noticef(format string, v ...any) {
	l.mu.Lock()
	l.msgs = append(l.msgs, fmt.Sprintf(format, v...))
	l.mu.Unlock()
}

func (l *captureAllowedAlgNoticeLogger) hasNotice(substr string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, m := range l.msgs {
		if strings.Contains(m, substr) {
			return true
		}
	}
	return false
}

func TestJWTAllowedAlgorithmsEd25519ExpandsAndLogs(t *testing.T) {
	opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
	require_NoError(t, err)
	opPub, _ := opKP.PublicKey()
	oc := jwt.NewOperatorClaims(opPub)
	oc.Name = "OP-ED"
	opJWT, err := oc.Encode(opKP)
	require_NoError(t, err)

	accKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	accPub, _ := accKP.PublicKey()
	acJWT, err := jwt.NewAccountClaims(accPub).Encode(opKP)
	require_NoError(t, err)

	userKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	require_NoError(t, err)
	userPub, _ := userKP.PublicKey()
	userSeed, _ := userKP.Seed()
	userJWT, err := jwt.NewUserClaims(userPub).Encode(accKP)
	require_NoError(t, err)
	creds, err := jwt.FormatUserConfig(userJWT, userSeed)
	require_NoError(t, err)
	credsFile := filepath.Join(t.TempDir(), "u.creds")
	require_NoError(t, os.WriteFile(credsFile, creds, 0600))

	render := func(algs string) []byte {
		return fmt.Appendf(nil, `
			listen: 127.0.0.1:-1
			allowed_algorithms: [%s]
			operator: %s
			resolver: MEMORY
			resolver_preload: {
				%s: %s
			}
		`, algs, opJWT, accPub, acJWT)
	}
	conf := createConfFile(t, render(`"ed25519"`))
	defer removeFile(t, conf)

	opts, err := ProcessConfigFile(conf)
	require_NoError(t, err)
	s, err := NewServer(opts)
	require_NoError(t, err)
	logger := &captureAllowedAlgNoticeLogger{}
	s.SetLogger(logger, false, false)
	go s.Start()
	defer s.Shutdown()
	require_True(t, s.ReadyForConnections(5*time.Second))

	// Startup must emit an INFO log noting the expansion of "ed25519" to include "ed25519-nkey".
	require_True(t, logger.hasNotice(`Expanded allowed_algorithms "ed25519" to also include "ed25519-nkey"`))

	// v2 classical Ed25519 user (ed25519-nkey header) must connect cleanly.
	nc, err := nats.Connect(s.ClientURL(), nats.UserCredentials(credsFile), nats.NoReconnect())
	require_NoError(t, err)
	nc.Close()

	// Reloading to only "ed25519-nkey" closes nothing, and back to "ed25519" expands and logs again.
	nc, err = nats.Connect(s.ClientURL(), nats.UserCredentials(credsFile), nats.NoReconnect())
	require_NoError(t, err)
	defer nc.Close()
	changeCurrentConfigContentWithNewContent(t, conf, render(`"ed25519-nkey"`))
	require_NoError(t, s.Reload())
	logger = &captureAllowedAlgNoticeLogger{}
	s.SetLogger(logger, false, false)
	changeCurrentConfigContentWithNewContent(t, conf, render(`"ed25519", "ML-DSA-44"`))
	require_NoError(t, s.Reload())
	require_True(t, logger.hasNotice(`Expanded allowed_algorithms "ed25519" to also include "ed25519-nkey"`))
	require_True(t, nc.IsConnected())
	require_NoError(t, nc.Flush())

	nc2, err := nats.Connect(s.ClientURL(), nats.UserCredentials(credsFile), nats.NoReconnect())
	require_NoError(t, err)
	nc2.Close()
}

func TestJWTAllowedAlgorithmsMLDSAIsCaseSensitive(t *testing.T) {
	require_NoError(t, validateAllowedAlgorithms([]string{"ML-DSA-44", "ML-DSA-65", "ML-DSA-87", "ED25519", "Ed25519-NKey"}))
	for _, alg := range []string{"ml-dsa-44", "Ml-Dsa-65", "ml-dsa-87"} {
		require_Error(t, validateAllowedAlgorithms([]string{alg}))

		opts := DefaultOptions()
		opts.AllowedAlgorithms = []string{alg}
		s, err := NewServer(opts)
		if s != nil {
			s.Shutdown()
		}
		require_Error(t, err)
		require_Contains(t, err.Error(), fmt.Sprintf("unsupported algorithm %q", alg))
	}
}

func TestJWTSystemAccountRejectsFullPQPublicKey(t *testing.T) {
	opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	opPub, _ := opKP.PublicKey()
	sysKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	sysPub, _ := sysKP.PublicKey()
	sysID, _ := sysKP.ID()

	oc := jwt.NewOperatorClaims(opPub)
	oc.Name = "OP-PQ"
	oc.SystemAccount = sysID
	opJWT, err := oc.Encode(opKP)
	require_NoError(t, err)
	sysJWT, err := jwt.NewAccountClaims(sysPub).Encode(opKP)
	require_NoError(t, err)

	// Full PQ public key in system_account config must be rejected.
	confBad := createConfFile(t, fmt.Appendf(nil, `
		port: -1
		operator: %s
		system_account: %s
		resolver: MEMORY
		resolver_preload: {
			%s: %s
		}
	`, opJWT, sysPub, sysID, sysJWT))
	defer removeFile(t, confBad)
	optsBad, err := ProcessConfigFile(confBad)
	require_NoError(t, err)
	sBad, err := NewServer(optsBad)
	if sBad != nil {
		sBad.Shutdown()
	}
	require_Error(t, err)
	require_Contains(t, err.Error(), "is not a valid account ID")

	// Canonical PQ account ID succeeds.
	confOK := createConfFile(t, fmt.Appendf(nil, `
		port: -1
		operator: %s
		system_account: %s
		resolver: MEMORY
		resolver_preload: {
			%s: %s
		}
	`, opJWT, sysID, sysID, sysJWT))
	defer removeFile(t, confOK)
	sOK, _ := RunServerWithConfig(confOK)
	defer sOK.Shutdown()
	require_Equal(t, sOK.SystemAccount().Name, sysID)
}

func TestJWTOperatorURLIssuesNonBlockingAndPreloadWrongClaimType(t *testing.T) {
	opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
	require_NoError(t, err)
	opPub, _ := opKP.PublicKey()
	oc := jwt.NewOperatorClaims(opPub)
	oc.Name = "OP-URL"
	// Trailing path in OperatorServiceURLs used to be ignored at startup; must remain non-blocking.
	oc.OperatorServiceURLs.Add("nats://127.0.0.1:4222/")
	opJWT, err := oc.Encode(opKP)
	require_NoError(t, err)

	opts := DefaultOptions()
	opts.Port = -1
	opts.TrustedOperators = []*jwt.OperatorClaims{oc}
	opts.operatorJWT = []string{opJWT}
	opts.AccountResolver = &MemAccResolver{}
	s, err := NewServer(opts)
	require_NoError(t, err)
	s.Shutdown()

	// Wrong claim type in resolver_preload reports the claim type instead of "<nil>".
	accKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	accPub, _ := accKP.PublicKey()
	uKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	require_NoError(t, err)
	uPub, _ := uKP.PublicKey()
	uJWT, err := jwt.NewUserClaims(uPub).Encode(accKP)
	require_NoError(t, err)

	_, err = validateResolverPreloads(map[string]string{accPub: uJWT}, nil, nil, nil)
	require_Error(t, err)
	require_Contains(t, err.Error(), "expected account claim")
	require_False(t, strings.Contains(err.Error(), "<nil>"))
}

func TestJWTLegacyClassicalAccountQuirksTolerated(t *testing.T) {
	opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
	require_NoError(t, err)
	opPub, _ := opKP.PublicKey()
	oc := jwt.NewOperatorClaims(opPub)
	oc.Name = "OP-LEGACY"
	_, err = oc.Encode(opKP)
	require_NoError(t, err)

	accKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	accPub, _ := accKP.PublicKey()
	skKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	skPub, _ := skKP.PublicKey()
	scopedKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	scopedPub, _ := scopedKP.PublicKey()

	// Construct a raw legacy v2.8.3-era classical account JWT containing:
	// - the account's own key in signing_keys
	// - duplicate signing keys, plain and scoped
	// - an invalid revocation key, in the account and in an export
	now := time.Now().UTC().Unix()
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"typ":"JWT","alg":"ed25519-nkey"}`))
	scoped := fmt.Sprintf(`{"kind":"user_scope","key":%q,"role":"r","template":{}}`, scopedPub)
	payloadJSON := fmt.Sprintf(`{"jti":"legacy-test-1","iat":%d,"iss":%q,"name":"LEGACY","sub":%q,"nats":{"type":"account","version":2,"limits":{"conn":-1,"subs":-1,"payload":-1,"exports":-1},"signing_keys":[%q,%q,%q,%s,%s],"revocations":{"INVALID_REVOCATION_KEY":%d},"exports":[{"name":"svc","subject":"svc","type":"service","revocations":{"INVALID_REVOCATION_KEY":%d}}]}}`,
		now, opPub, accPub, accPub, skPub, skPub, scoped, scoped, now, now)
	payload := base64.RawURLEncoding.EncodeToString([]byte(payloadJSON))
	signingInput := header + "." + payload
	sig, err := opKP.Sign([]byte(signingInput))
	require_NoError(t, err)
	legacyAccJWT := signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)

	uKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	require_NoError(t, err)
	uPub, _ := uKP.PublicKey()
	uSeed, _ := uKP.Seed()
	uc := jwt.NewUserClaims(uPub)
	uc.IssuerAccount = accPub
	uJWT, err := uc.Encode(skKP)
	require_NoError(t, err)
	creds, err := jwt.FormatUserConfig(uJWT, uSeed)
	require_NoError(t, err)
	credsFile := filepath.Join(t.TempDir(), "legacy.creds")
	require_NoError(t, os.WriteFile(credsFile, creds, 0600))

	mr := &MemAccResolver{}
	require_NoError(t, mr.Store(accPub, legacyAccJWT))
	opts := DefaultOptions()
	opts.Port = -1
	opts.TrustedOperators = []*jwt.OperatorClaims{oc}
	opts.AccountResolver = mr
	s := RunServer(opts)
	defer s.Shutdown()

	nc, err := nats.Connect(s.ClientURL(), nats.UserCredentials(credsFile), nats.NoReconnect())
	require_NoError(t, err)
	nc.Close()

	// The scoped key listed twice signs users too, and the export is kept.
	ucScoped := jwt.NewUserClaims(uPub)
	ucScoped.IssuerAccount = accPub
	ucScoped.UserPermissionLimits = jwt.UserPermissionLimits{}
	uScopedJWT, err := ucScoped.Encode(scopedKP)
	require_NoError(t, err)
	scopedCreds, err := jwt.FormatUserConfig(uScopedJWT, uSeed)
	require_NoError(t, err)
	scopedCredsFile := filepath.Join(t.TempDir(), "legacy-scoped.creds")
	require_NoError(t, os.WriteFile(scopedCredsFile, scopedCreds, 0600))
	nc, err = nats.Connect(s.ClientURL(), nats.UserCredentials(scopedCredsFile), nats.NoReconnect())
	require_NoError(t, err)
	nc.Close()

	acc, err := s.LookupAccount(accPub)
	require_NoError(t, err)
	acc.mu.RLock()
	_, hasExport := acc.exports.services["svc"]
	_, scopedOK := acc.hasIssuerNoLock(scopedPub)
	acc.mu.RUnlock()
	require_True(t, hasExport)
	require_True(t, scopedOK)
}

func TestJWTStrictSigningKeyRejectsSelfListedAccountIdentityKey(t *testing.T) {
	signRawJWT := func(t *testing.T, payloadJSON string, signer nkeys.KeyPair) string {
		t.Helper()
		header := base64.RawURLEncoding.EncodeToString([]byte(`{"typ":"JWT","alg":"ed25519-nkey"}`))
		payload := base64.RawURLEncoding.EncodeToString([]byte(payloadJSON))
		signingInput := header + "." + payload
		sig, err := signer.Sign([]byte(signingInput))
		require_NoError(t, err)
		return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
	}

	makeUserCreds := func(t *testing.T, dir, name string, signer nkeys.KeyPair, issuerAccount string) string {
		t.Helper()
		uKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
		require_NoError(t, err)
		uPub, _ := uKP.PublicKey()
		uSeed, _ := uKP.Seed()
		uc := jwt.NewUserClaims(uPub)
		uc.IssuerAccount = issuerAccount
		uJWT, err := uc.Encode(signer)
		require_NoError(t, err)
		creds, err := jwt.FormatUserConfig(uJWT, uSeed)
		require_NoError(t, err)
		p := filepath.Join(dir, name+".creds")
		require_NoError(t, os.WriteFile(p, creds, 0600))
		return p
	}

	cases := []struct {
		name           string
		opStrict       bool
		accStrict      bool
		selfListed     bool
		selfListedRole bool
	}{
		{name: "account_strict_not_listed", accStrict: true},
		{name: "account_strict_self_listed", accStrict: true, selfListed: true},
		{name: "account_strict_self_listed_scoped", accStrict: true, selfListed: true, selfListedRole: true},
		{name: "operator_strict_not_listed", opStrict: true},
		{name: "operator_strict_self_listed", opStrict: true, selfListed: true},
		{name: "operator_strict_self_listed_scoped", opStrict: true, selfListed: true, selfListedRole: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
			require_NoError(t, err)
			opPub, _ := opKP.PublicKey()
			opSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
			require_NoError(t, err)
			opSKPub, _ := opSK.PublicKey()

			oc := jwt.NewOperatorClaims(opPub)
			oc.Name = "OP"
			oc.StrictSigningKeyUsage = tc.opStrict
			oc.SigningKeys.Add(opSKPub)
			_, err = oc.Encode(opKP)
			require_NoError(t, err)

			accKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
			require_NoError(t, err)
			accPub, _ := accKP.PublicKey()
			accSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
			require_NoError(t, err)
			accSKPub, _ := accSK.PublicKey()

			accSigner := opKP
			accIssuer := opPub
			if tc.opStrict {
				accSigner = opSK
				accIssuer = opSKPub
			}

			var signingKeysJSON string
			switch {
			case tc.selfListed && tc.selfListedRole:
				signingKeysJSON = fmt.Sprintf(`[{"kind":"user_scope","key":%q,"role":"self"},%q]`, accPub, accSKPub)
			case tc.selfListed:
				signingKeysJSON = fmt.Sprintf(`[%q,%q]`, accPub, accSKPub)
			default:
				signingKeysJSON = fmt.Sprintf(`[%q]`, accSKPub)
			}

			now := time.Now().UTC().Unix()
			accPayload := fmt.Sprintf(
				`{"jti":"strict-acc-1","iat":%d,"iss":%q,"name":"ACC","sub":%q,"nats":{"type":"account","version":2,"strict_signing_key_usage":%t,"limits":{"conn":-1,"subs":-1,"payload":-1},"signing_keys":%s}}`,
				now, accIssuer, accPub, tc.accStrict, signingKeysJSON,
			)
			accJWT := signRawJWT(t, accPayload, accSigner)

			// Verify jwt.DecodeAccountClaims accepts the crafted JWT (the server must enforce strictness).
			_, err = jwt.DecodeAccountClaims(accJWT)
			require_NoError(t, err)

			mr := &MemAccResolver{}
			require_NoError(t, mr.Store(accPub, accJWT))

			opts := DefaultOptions()
			opts.Port = -1
			opts.TrustedOperators = []*jwt.OperatorClaims{oc}
			opts.AccountResolver = mr
			s := RunServer(opts)
			defer s.Shutdown()

			dir := t.TempDir()
			idDirectCreds := makeUserCreds(t, dir, "id-direct", accKP, _EMPTY_)
			idIssuerAccCreds := makeUserCreds(t, dir, "id-issuer-acc", accKP, accPub)
			skCreds := makeUserCreds(t, dir, "sk", accSK, accPub)

			// Users signed by the account identity key must be rejected in all cases.
			for _, creds := range []string{idDirectCreds, idIssuerAccCreds} {
				nc, err := nats.Connect(s.ClientURL(), nats.UserCredentials(creds), nats.NoReconnect())
				if err == nil {
					nc.Close()
					t.Fatalf("expected connection with account identity-signed user (%s) to fail under strict signing", creds)
				}
			}

			// Users signed by the separate account signing key must still succeed.
			nc, err := nats.Connect(s.ClientURL(), nats.UserCredentials(skCreds), nats.NoReconnect())
			require_NoError(t, err)
			nc.Close()
		})
	}
}

func TestJWTStrictSigningKeyRejectsSelfListedOperatorIdentityKey(t *testing.T) {
	signRawJWT := func(t *testing.T, payloadJSON string, signer nkeys.KeyPair) string {
		t.Helper()
		header := base64.RawURLEncoding.EncodeToString([]byte(`{"typ":"JWT","alg":"ed25519-nkey"}`))
		payload := base64.RawURLEncoding.EncodeToString([]byte(payloadJSON))
		signingInput := header + "." + payload
		sig, err := signer.Sign([]byte(signingInput))
		require_NoError(t, err)
		return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
	}

	opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
	require_NoError(t, err)
	opPub, _ := opKP.PublicKey()
	opSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
	require_NoError(t, err)
	opSKPub, _ := opSK.PublicKey()

	now := time.Now().UTC().Unix()

	// Case 1: Strict operator listing ONLY its own identity key in signing_keys has no usable signing keys.
	onlySelfPayload := fmt.Sprintf(
		`{"jti":"strict-op-only-self","iat":%d,"iss":%q,"name":"OP","sub":%q,"nats":{"type":"operator","version":2,"strict_signing_key_usage":true,"signing_keys":[%q]}}`,
		now, opPub, opPub, opPub,
	)
	onlySelfJWT := signRawJWT(t, onlySelfPayload, opKP)
	ocOnlySelf, err := jwt.DecodeOperatorClaims(onlySelfJWT)
	require_NoError(t, err)

	require_Equal(t, getSystemAccountIssuer([]*jwt.OperatorClaims{ocOnlySelf}, _EMPTY_), _EMPTY_)

	optsBad := DefaultOptions()
	optsBad.Port = -1
	optsBad.TrustedOperators = []*jwt.OperatorClaims{ocOnlySelf}
	optsBad.AccountResolver = &MemAccResolver{}
	_, err = NewServer(optsBad)
	require_Error(t, err)
	require_Contains(t, err.Error(), "no usable signing keys")

	// Case 2: Strict operator listing BOTH its own identity key (first) and a real signing key.
	// Identity key must be excluded from TrustedKeys, operator keys, system account issuer, and account verification.
	bothPayload := fmt.Sprintf(
		`{"jti":"strict-op-both","iat":%d,"iss":%q,"name":"OP","sub":%q,"nats":{"type":"operator","version":2,"strict_signing_key_usage":true,"signing_keys":[%q,%q]}}`,
		now, opPub, opPub, opPub, opSKPub,
	)
	bothJWT := signRawJWT(t, bothPayload, opKP)
	ocBoth, err := jwt.DecodeOperatorClaims(bothJWT)
	require_NoError(t, err)

	require_Equal(t, getSystemAccountIssuer([]*jwt.OperatorClaims{ocBoth}, _EMPTY_), opSKPub)

	accKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	accPub, _ := accKP.PublicKey()
	accSK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	accSKPub, _ := accSK.PublicKey()

	accByOpIDClaim := jwt.NewAccountClaims(accPub)
	accByOpIDClaim.SigningKeys.Add(accSKPub)
	accByOpIDJWT, err := accByOpIDClaim.Encode(opKP)
	require_NoError(t, err)

	acc2KP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	acc2Pub, _ := acc2KP.PublicKey()
	acc2SK, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	acc2SKPub, _ := acc2SK.PublicKey()

	accByOpSKClaim := jwt.NewAccountClaims(acc2Pub)
	accByOpSKClaim.SigningKeys.Add(acc2SKPub)
	accByOpSKJWT, err := accByOpSKClaim.Encode(opSK)
	require_NoError(t, err)

	mr := &MemAccResolver{}
	require_NoError(t, mr.Store(accPub, accByOpIDJWT))
	require_NoError(t, mr.Store(acc2Pub, accByOpSKJWT))

	opts := DefaultOptions()
	opts.Port = -1
	opts.TrustedOperators = []*jwt.OperatorClaims{ocBoth}
	opts.AccountResolver = mr
	s := RunServer(opts)
	defer s.Shutdown()

	opKeys, err := getOperatorKeys(s)
	require_NoError(t, err)
	if _, ok := opKeys[opPub]; ok {
		t.Fatalf("expected strict operator identity key %s to be excluded from getOperatorKeys", opPub)
	}
	if _, ok := opKeys[opSKPub]; !ok {
		t.Fatalf("expected strict operator signing key %s to be present in getOperatorKeys", opSKPub)
	}
	require_False(t, s.isTrustedIssuer(opPub))
	require_True(t, s.isTrustedIssuer(opSKPub))

	makeCreds := func(name string, signer nkeys.KeyPair, accID string) string {
		uKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
		require_NoError(t, err)
		uPub, _ := uKP.PublicKey()
		uSeed, _ := uKP.Seed()
		uc := jwt.NewUserClaims(uPub)
		uc.IssuerAccount = accID
		uJWT, err := uc.Encode(signer)
		require_NoError(t, err)
		creds, err := jwt.FormatUserConfig(uJWT, uSeed)
		require_NoError(t, err)
		p := filepath.Join(t.TempDir(), name+".creds")
		require_NoError(t, os.WriteFile(p, creds, 0600))
		return p
	}

	// Account signed by the operator's own identity key must be rejected.
	if nc, err := nats.Connect(s.ClientURL(), nats.UserCredentials(makeCreds("bad-acc", accSK, accPub)), nats.NoReconnect()); err == nil {
		nc.Close()
		t.Fatalf("expected connection to account signed by strict operator identity key to fail")
	}

	// Account signed by the operator's separate signing key must succeed.
	nc, err := nats.Connect(s.ClientURL(), nats.UserCredentials(makeCreds("good-acc", acc2SK, acc2Pub)), nats.NoReconnect())
	require_NoError(t, err)
	nc.Close()
}

func TestJWTAccountURLAndMemResolverRefuseOlderClaimUpdate(t *testing.T) {
	makeUserCreds := func(t *testing.T, signer nkeys.KeyPair, accPub string, setIssuerAcc bool) (string, string) {
		t.Helper()
		ukp, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
		require_NoError(t, err)
		upub, _ := ukp.PublicKey()
		useed, _ := ukp.Seed()
		uc := newJWTTestUserClaims()
		uc.Subject = upub
		if setIssuerAcc {
			uc.IssuerAccount = accPub
		}
		ujwt, err := uc.Encode(signer)
		require_NoError(t, err)
		return upub, genCredsFile(t, ujwt, useed)
	}

	for _, resolverType := range []string{"url", "mem"} {
		t.Run(resolverType, func(t *testing.T) {
			sysKp, sysPub := createKey(t)
			sysJWT, err := jwt.NewAccountClaims(sysPub).Encode(oKp)
			require_NoError(t, err)
			_, sysCreds := makeUserCreds(t, sysKp, sysPub, false)

			akp, apub := createKey(t)
			skkp, skpub := createKey(t)

			// Older claims: has signing key skpub, no user revocations.
			ac := jwt.NewAccountClaims(apub)
			ac.SigningKeys.Add(skpub)
			olderJWT, err := ac.Encode(oKp)
			require_NoError(t, err)

			uRevPub, uRevCreds := makeUserCreds(t, akp, apub, false)
			_, uKeepCreds := makeUserCreds(t, akp, apub, false)
			_, uSKCreds := makeUserCreds(t, skkp, apub, true)

			for time.Now().Unix() <= ac.IssuedAt {
				time.Sleep(20 * time.Millisecond)
			}

			// Newer claims: removes signing key skpub and revokes uRevPub.
			ac.SigningKeys.Remove(skpub)
			ac.Revoke(uRevPub)
			newerJWT, err := ac.Encode(oKp)
			require_NoError(t, err)
			newerIAT := ac.IssuedAt

			// Distinct JWT with the same IssuedAt (when encoded in the same second).
			acSameSec := *ac
			acSameSec.Tags = jwt.TagList{"same-second"}
			sameSecJWT, err := acSameSec.Encode(oKp)
			require_NoError(t, err)
			sameSecIssued := acSameSec.IssuedAt == newerIAT

			var mu sync.Mutex
			served := olderJWT
			conf := fmt.Sprintf(`
				listen: 127.0.0.1:-1
				operator: %s
				system_account: %s
			`, ojwt, sysPub)
			if resolverType == "url" {
				ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					defer mu.Unlock()
					switch r.URL.Path {
					case "/accounts/":
						w.WriteHeader(http.StatusOK)
					case "/accounts/" + apub:
						w.Write([]byte(served))
					case "/accounts/" + sysPub:
						w.Write([]byte(sysJWT))
					default:
						http.NotFound(w, r)
					}
				}))
				defer ts.Close()
				conf += fmt.Sprintf("resolver: URL(%s/accounts/)\n", ts.URL)
			} else {
				conf += fmt.Sprintf("resolver: MEM\nresolver_preload: { %s: %s, %s: %s }\n",
					sysPub, sysJWT, apub, olderJWT)
			}
			s, _ := RunServerWithConfig(createConfFile(t, []byte(conf)))
			defer s.Shutdown()

			// Load account A via connecting uKeep.
			ncKeep := natsConnect(t, s.ClientURL(), nats.UserCredentials(uKeepCreds))
			defer ncKeep.Close()

			acc, err := s.LookupAccount(apub)
			require_NoError(t, err)
			_, ok := acc.hasIssuer(skpub)
			require_True(t, ok)

			sys := natsConnect(t, s.ClientURL(), nats.UserCredentials(sysCreds))
			defer sys.Close()

			mu.Lock()
			served = newerJWT
			mu.Unlock()

			// Push newer claims.
			reqSubj := fmt.Sprintf(accUpdateEventSubjNew, apub)
			resp, err := sys.Request(reqSubj, []byte(newerJWT), 2*time.Second)
			require_NoError(t, err)
			require_Contains(t, string(resp.Data), "jwt updated")

			_, ok = acc.hasIssuer(skpub)
			require_False(t, ok)

			// Revoked user and removed signing-key user must be rejected.
			for _, creds := range []string{uRevCreds, uSKCreds} {
				nc, err := nats.Connect(s.ClientURL(), nats.UserCredentials(creds), nats.NoReconnect())
				if nc != nil {
					nc.Close()
				}
				require_Error(t, err)
			}

			// Replay older JWT on both current and legacy update subjects -> must be refused.
			for _, tmpl := range []string{accUpdateEventSubjNew, accUpdateEventSubjOld} {
				subj := fmt.Sprintf(tmpl, apub)
				resp, err := sys.Request(subj, []byte(olderJWT), 2*time.Second)
				require_NoError(t, err)
				require_Contains(t, string(resp.Data), errJWTOlderThanStored.Error())
			}

			acc.mu.RLock()
			curJWT := acc.claimJWT
			acc.mu.RUnlock()
			require_Equal(t, curJWT, newerJWT)
			_, ok = acc.hasIssuer(skpub)
			require_False(t, ok)

			for _, creds := range []string{uRevCreds, uSKCreds} {
				nc, err := nats.Connect(s.ClientURL(), nats.UserCredentials(creds), nats.NoReconnect())
				if nc != nil {
					nc.Close()
				}
				require_Error(t, err)
			}

			// Re-pushing the same JWT remains idempotent and succeeds.
			resp, err = sys.Request(reqSubj, []byte(newerJWT), 2*time.Second)
			require_NoError(t, err)
			require_Contains(t, string(resp.Data), "jwt updated")

			// A distinct JWT with equal IssuedAt is accepted in both directions (matching DirJWTStore.saveUpdate).
			if sameSecIssued {
				resp, err = sys.Request(reqSubj, []byte(sameSecJWT), 2*time.Second)
				require_NoError(t, err)
				require_Contains(t, string(resp.Data), "jwt updated")
				resp, err = sys.Request(reqSubj, []byte(newerJWT), 2*time.Second)
				require_NoError(t, err)
				require_Contains(t, string(resp.Data), "jwt updated")
			}
		})
	}
}

func TestJWTAccountMemReloadKeepsNewerClaimsOverStalePreload(t *testing.T) {
	for _, expiredPreload := range []bool{false, true} {
		name := "valid_stale_preload"
		if expiredPreload {
			name = "expired_stale_preload"
		}
		t.Run(name, func(t *testing.T) {
			sysKp, sysPub := createKey(t)
			sysJWT, err := jwt.NewAccountClaims(sysPub).Encode(oKp)
			require_NoError(t, err)
			sysUKp, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
			require_NoError(t, err)
			sysUPub, _ := sysUKp.PublicKey()
			sysUSeed, _ := sysUKp.Seed()
			sysUC := newJWTTestUserClaims()
			sysUC.Subject = sysUPub
			sysUJWT, err := sysUC.Encode(sysKp)
			require_NoError(t, err)
			sysCreds := genCredsFile(t, sysUJWT, sysUSeed)

			_, apub := createKey(t)
			_, skpub := createKey(t)

			ac := jwt.NewAccountClaims(apub)
			ac.SigningKeys.Add(skpub)
			if expiredPreload {
				ac.Expires = time.Now().Add(2 * time.Second).Unix()
			}
			olderJWT, err := ac.Encode(oKp)
			require_NoError(t, err)

			for time.Now().Unix() <= ac.IssuedAt {
				time.Sleep(20 * time.Millisecond)
			}
			ac.SigningKeys.Remove(skpub)
			ac.Expires = 0
			newerJWT, err := ac.Encode(oKp)
			require_NoError(t, err)

			conf := fmt.Sprintf(`
				listen: 127.0.0.1:-1
				operator: %s
				system_account: %s
				resolver: MEM
				resolver_preload: { %s: %s, %s: %s }
			`, ojwt, sysPub, sysPub, sysJWT, apub, olderJWT)
			confFile := createConfFile(t, []byte(conf))
			s, _ := RunServerWithConfig(confFile)
			defer s.Shutdown()

			acc, err := s.LookupAccount(apub)
			require_NoError(t, err)

			sys := natsConnect(t, s.ClientURL(), nats.UserCredentials(sysCreds))
			defer sys.Close()
			resp, err := sys.Request(fmt.Sprintf(accUpdateEventSubjNew, apub), []byte(newerJWT), 2*time.Second)
			require_NoError(t, err)
			require_Contains(t, string(resp.Data), "jwt updated")

			if expiredPreload {
				// Wait for the older preload JWT in config to expire before reloading.
				checkFor(t, 5*time.Second, 50*time.Millisecond, func() error {
					if _, _, verr := s.verifyAccountClaims(olderJWT); verr == nil {
						return fmt.Errorf("older preload not yet expired")
					}
					return nil
				})
			}

			// SIGHUP reload with older (or expired older) preload in config must keep the live account and its newer claims.
			require_NoError(t, s.Reload())

			accAfter, err := s.LookupAccount(apub)
			require_NoError(t, err)
			require_True(t, accAfter == acc)
			accAfter.mu.RLock()
			curJWT := accAfter.claimJWT
			accAfter.mu.RUnlock()
			require_Equal(t, curJWT, newerJWT)
			_, ok := accAfter.hasIssuer(skpub)
			require_False(t, ok)

			// The refreshed MemAccResolver should also carry the newer JWT forward.
			fetched, err := s.AccountResolver().Fetch(apub)
			require_NoError(t, err)
			require_Equal(t, fetched, newerJWT)
		})
	}
}

func TestJWTAccountStaleURLRefetchCannotReviveExpiredNewerClaims(t *testing.T) {
	_, apub := createKey(t)
	_, skpub := createKey(t)

	ac := jwt.NewAccountClaims(apub)
	ac.SigningKeys.Add(skpub)
	olderJWT, err := ac.Encode(oKp)
	require_NoError(t, err)
	olderIAT := ac.IssuedAt

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/accounts/":
			w.WriteHeader(http.StatusOK)
		case "/accounts/" + apub:
			// Backend stays stale with older non-expiring JWT.
			w.Write([]byte(olderJWT))
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	conf := fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		resolver: URL(%s/accounts/)
	`, ojwt, ts.URL)
	s, _ := RunServerWithConfig(createConfFile(t, []byte(conf)))
	defer s.Shutdown()

	acc, err := s.LookupAccount(apub)
	require_NoError(t, err)

	// Sign newerJWT after server startup so slow runners never expire it before admission.
	for time.Now().Unix() <= olderIAT {
		time.Sleep(20 * time.Millisecond)
	}
	ac.SigningKeys.Remove(skpub)
	ac.Expires = time.Now().Add(2 * time.Second).Unix()
	newerJWT, err := ac.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, s.updateAccountWithClaimJWT(acc, newerJWT))

	// Wait until newerJWT expires and update throttle (>1s) elapses.
	checkFor(t, 5*time.Second, 50*time.Millisecond, func() error {
		if !acc.IsExpired() {
			return fmt.Errorf("account not yet expired")
		}
		return nil
	})
	time.Sleep(1100 * time.Millisecond)

	// Lookup triggers updateAccount -> URL fetch returns olderJWT -> must remain expired, not roll back.
	_, err = s.LookupAccount(apub)
	require_Error(t, err, ErrAccountExpired)
	acc.mu.RLock()
	curJWT := acc.claimJWT
	acc.mu.RUnlock()
	require_Equal(t, curJWT, newerJWT)
}

func TestJWTAccountOlderClaimReplacesUntrustedStoredClaim(t *testing.T) {
	opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
	require_NoError(t, err)
	opPub, _ := opKP.PublicKey()

	opSK1, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
	require_NoError(t, err)
	opSK1Pub, _ := opSK1.PublicKey()

	opSK2, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
	require_NoError(t, err)
	opSK2Pub, _ := opSK2.PublicKey()

	ocBoth := jwt.NewOperatorClaims(opPub)
	ocBoth.SigningKeys.Add(opSK1Pub, opSK2Pub)
	opBothJWT, err := ocBoth.Encode(opKP)
	require_NoError(t, err)

	ocSK2Only := jwt.NewOperatorClaims(opPub)
	ocSK2Only.SigningKeys.Add(opSK2Pub)
	opSK2OnlyJWT, err := ocSK2Only.Encode(opKP)
	require_NoError(t, err)

	_, apub := createKey(t)

	// Issue opSK2-signed JWT FIRST (older IssuedAt = T0).
	ac2 := jwt.NewAccountClaims(apub)
	ac2.Tags.Add("from-opsk2")
	opSK2AccJWT, err := ac2.Encode(opSK2)
	require_NoError(t, err)

	for time.Now().Unix() <= ac2.IssuedAt {
		time.Sleep(20 * time.Millisecond)
	}

	// Issue opSK1-signed JWT SECOND (newer IssuedAt = T1 > T0).
	ac1 := jwt.NewAccountClaims(apub)
	ac1.Tags.Add("from-opsk1")
	opSK1AccJWT, err := ac1.Encode(opSK1)
	require_NoError(t, err)

	confFile := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		resolver: MEM
		resolver_preload: { %s: %s }
	`, opBothJWT, apub, opSK1AccJWT)))
	s, _ := RunServerWithConfig(confFile)
	defer s.Shutdown()

	acc, err := s.LookupAccount(apub)
	require_NoError(t, err)
	acc.mu.RLock()
	require_Equal(t, acc.claimJWT, opSK1AccJWT)
	acc.mu.RUnlock()

	// Reload config dropping opSK1 (keeping only opSK2) and preloading the older opSK2-signed JWT.
	// Because opSK1AccJWT no longer verifies under the reloaded operator, opSK2AccJWT must replace it.
	require_NoError(t, os.WriteFile(confFile, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		resolver: MEM
		resolver_preload: { %s: %s }
	`, opSK2OnlyJWT, apub, opSK2AccJWT)), 0o600))
	require_NoError(t, s.Reload())

	accAfter, err := s.LookupAccount(apub)
	require_NoError(t, err)
	accAfter.mu.RLock()
	curJWT := accAfter.claimJWT
	accAfter.mu.RUnlock()
	require_Equal(t, curJWT, opSK2AccJWT)
}

func TestJWTOverlappingClaimsUpdatesKeepNewestClaims(t *testing.T) {
	for _, test := range []struct {
		name           string
		reload         bool
		gateSvcExp     bool // block directly on the service exporter lookup to hit the cmu generation gate
		svcBeforeBlock bool // install svc.old before blocking on missingAcc to verify retirement of detached subs
		olderEndsFirst bool // release the overtaken older update before the newer one
	}{
		{"update arrives during reload reapply", true, false, false, false},
		{"second update ends before the first", false, false, false, false},
		{"service exporter fetch blocked hits cmu generation gate", false, true, false, false},
		{"fast service import before slow stream import retires old subs", false, false, true, false},
		{"update arrives during reload reapply, reload ends first", true, false, false, true},
		{"second update ends after the first", false, false, false, true},
		{"fast service import before slow stream import, older ends first", false, false, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, missingAcc, _ := NewJwtAccountClaim("missing")
			_, expPub, expAC := NewJwtAccountClaim("exporter")
			expAC.Exports.Add(
				&jwt.Export{Name: "old_svc", Subject: "svc.old", Type: jwt.Service},
				&jwt.Export{Name: "new_svc", Subject: "svc.new", Type: jwt.Service},
			)
			expJWT, err := expAC.Encode(oKp)
			require_NoError(t, err)

			_, exp2Pub, exp2AC := NewJwtAccountClaim("exporter2")
			exp2AC.Exports.Add(&jwt.Export{Name: "new_svc", Subject: "svc.new", Type: jwt.Service})
			exp2JWT, err := exp2AC.Encode(oKp)
			require_NoError(t, err)

			gatedAcc := missingAcc
			if test.gateSvcExp {
				gatedAcc = expPub
			}
			resolver := &gatedFetchAccResolver{AccountResolver: &MemAccResolver{}, acc: gatedAcc, blocked: make(chan struct{}, 2)}
			require_NoError(t, resolver.Store(expPub, expJWT))
			require_NoError(t, resolver.Store(exp2Pub, exp2JWT))

			opPub, err := oKp.PublicKey()
			require_NoError(t, err)
			opts := DefaultOptions()
			opts.Port = -1
			opts.TrustedKeys = []string{opPub}
			opts.AccountResolver = resolver
			s := RunServer(opts)
			defer s.Shutdown()

			ukp, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
			require_NoError(t, err)
			userPub, err := ukp.PublicKey()
			require_NoError(t, err)

			// Build initial/older claims.
			_, apub, ac := NewJwtAccountClaim("acc")
			ac.Limits.Payload = 1000
			ac.DefaultPermissions.Pub.Allow.Add("old.>")
			switch {
			case test.gateSvcExp:
				// Initial load has no expPub import so expPub is not yet in s.accounts;
				// the older update will trigger resolver.Fetch(expPub) and block inside
				// lookupAccount right before the cmu generation gate on AddServiceImportWithClaim.
				ac.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "foo.>", Account: missingAcc})
			case test.svcBeforeBlock:
				ac.Imports.Add(
					&jwt.Import{Type: jwt.Service, Subject: "svc.old", Account: expPub},
					&jwt.Import{Type: jwt.Stream, Subject: "foo.>", Account: missingAcc},
				)
			default:
				ac.Imports.Add(
					&jwt.Import{Type: jwt.Stream, Subject: "foo.>", Account: missingAcc},
					&jwt.Import{Type: jwt.Service, Subject: "svc.old", Account: expPub},
				)
			}
			olderJWT, err := ac.Encode(oKp)
			require_NoError(t, err)
			require_NoError(t, resolver.Store(apub, olderJWT))

			acc, err := s.LookupAccount(apub)
			require_NoError(t, err)

			resolver.mu.Lock()
			resolver.gated = true
			resolver.mu.Unlock()

			// Start older update and wait until it blocks in import lookup.
			older := make(chan error, 1)
			switch {
			case test.reload:
				snapshot, _, err := s.verifyAccountClaims(olderJWT)
				require_NoError(t, err)
				go func() { older <- s.updateAccountClaimsWithRefresh(acc, snapshot, olderJWT, false, true) }()
			case test.gateSvcExp:
				acOlder := jwt.NewAccountClaims(apub)
				acOlder.Name = "acc"
				acOlder.Limits.Payload = 1000
				acOlder.DefaultPermissions.Pub.Allow.Add("old.>")
				// Only one import: svc.old from expPub (unloaded), so lookupAccount(expPub) blocks
				// and on release the very next step is the cmu generation gate before AddServiceImportWithClaim.
				acOlder.Imports.Add(&jwt.Import{Type: jwt.Service, Subject: "svc.old", Account: expPub})
				olderJWT, err = acOlder.Encode(oKp)
				require_NoError(t, err)
				go func() { older <- s.updateAccountWithClaimJWT(acc, olderJWT) }()
			default:
				ac.Tags.Add("older")
				olderJWT, err = ac.Encode(oKp)
				require_NoError(t, err)
				go func() { older <- s.updateAccountWithClaimJWT(acc, olderJWT) }()
			}
			<-resolver.blocked

			// Newer claims revoke userPub, tighten limits/perms, and replace svc.old with svc.new.
			issuedAt := time.Now().Unix()
			acNew := jwt.NewAccountClaims(apub)
			acNew.Name = "acc"
			acNew.Revoke(userPub)
			acNew.Limits.Payload = 256
			acNew.Limits.DisallowBearer = true
			acNew.DefaultPermissions.Pub.Allow.Add("new.>")
			if test.gateSvcExp {
				// Use exp2Pub so newer update finishes without blocking on gated expPub.
				acNew.Imports.Add(&jwt.Import{Type: jwt.Service, Subject: "svc.new", Account: exp2Pub})
			} else {
				acNew.Imports.Add(
					&jwt.Import{Type: jwt.Stream, Subject: "foo.>", Account: missingAcc},
					&jwt.Import{Type: jwt.Service, Subject: "svc.new", Account: expPub},
				)
			}
			newerJWT, err := acNew.Encode(oKp)
			require_NoError(t, err)

			newer := make(chan error, 1)
			go func() { newer <- s.updateAccountWithClaimJWT(acc, newerJWT) }()
			if test.gateSvcExp {
				require_NoError(t, <-newer)
			} else {
				<-resolver.blocked
				// Revocation and DisallowBearer must already be enforced before Phase 3 finishes!
				require_True(t, acc.checkUserRevoked(userPub, issuedAt))
				if test.olderEndsFirst {
					// Overtaken, the older update must leave svc.old and its claims to the newer one.
					resolver.release(0)
					require_NoError(t, <-older)
				}
				resolver.release(1)
				require_NoError(t, <-newer)
			}

			// Even before releasing older, the winning update must have already retired svc.old's subscription.
			acc.mu.RLock()
			ic := acc.ic
			_, hasOldBeforeRelease := acc.imports.services["svc.old"]
			_, hasNewBeforeRelease := acc.imports.services["svc.new"]
			acc.mu.RUnlock()
			require_False(t, hasOldBeforeRelease)
			require_True(t, hasNewBeforeRelease)
			if ic != nil {
				ic.mu.Lock()
				for _, sub := range ic.subs {
					require_True(t, string(sub.subject) != "svc.old")
				}
				ic.mu.Unlock()
			}

			// Now release older and confirm nothing regresses or leaks.
			if !test.olderEndsFirst {
				resolver.release(0)
				require_NoError(t, <-older)
			}

			acc.mu.RLock()
			claimJWT := acc.claimJWT
			mpay := acc.mpay
			disallowBearer := acc.disallowBearer
			buildingLen := len(acc.imports.building)
			_, hasOldSvc := acc.imports.services["svc.old"]
			_, hasNewSvc := acc.imports.services["svc.new"]
			defPerms := acc.defaultPerms.clone()
			ic = acc.ic
			acc.mu.RUnlock()

			require_Equal(t, claimJWT, newerJWT)
			require_True(t, acc.checkUserRevoked(userPub, issuedAt))
			require_Equal(t, mpay, int32(256))
			require_True(t, disallowBearer)
			require_Equal(t, buildingLen, 0)
			require_False(t, hasOldSvc)
			require_True(t, hasNewSvc)
			require_Equal(t, len(defPerms.Publish.Allow), 1)
			require_Equal(t, defPerms.Publish.Allow[0], "new.>")
			if ic != nil {
				ic.mu.Lock()
				for _, sub := range ic.subs {
					require_True(t, string(sub.subject) != "svc.old")
				}
				ic.mu.Unlock()
			}
		})
	}
}

func TestJWTFetchAccountConcurrentTmpAccountsRaceKeepsNewerClaims(t *testing.T) {
	_, missingAcc, _ := NewJwtAccountClaim("missing")
	resolver := &gatedFetchAccResolver{AccountResolver: &MemAccResolver{}, acc: missingAcc, blocked: make(chan struct{}, 2)}

	opPub, err := oKp.PublicKey()
	require_NoError(t, err)
	opts := DefaultOptions()
	opts.Port = -1
	opts.TrustedKeys = []string{opPub}
	opts.AccountResolver = resolver
	s := RunServer(opts)
	defer s.Shutdown()

	_, skPub := createKey(t)
	ukp, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	require_NoError(t, err)
	uPub, _ := ukp.PublicKey()

	// Older JWT: has skPub and blocks on missingAcc while building in s.tmpAccounts.
	_, apub, acOld := NewJwtAccountClaim("acc")
	acOld.SigningKeys.Add(skPub)
	acOld.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "foo.>", Account: missingAcc})
	olderJWT, err := acOld.Encode(oKp)
	require_NoError(t, err)

	for time.Now().Unix() <= acOld.IssuedAt {
		time.Sleep(20 * time.Millisecond)
	}

	// Newer JWT: removes skPub and revokes uPub.
	acNew := jwt.NewAccountClaims(apub)
	acNew.Name = "acc"
	acNew.Revoke(uPub)
	newerJWT, err := acNew.Encode(oKp)
	require_NoError(t, err)
	issuedAt := time.Now().Unix()

	require_NoError(t, resolver.Store(apub, olderJWT))
	resolver.mu.Lock()
	resolver.gated = true
	resolver.mu.Unlock()

	// G1 fetches olderJWT, stores acc in s.tmpAccounts, and blocks in buildInternalAccount on missingAcc.
	g1Done := make(chan error, 1)
	go func() {
		_, ferr := s.fetchAccount(apub)
		g1Done <- ferr
	}()
	<-resolver.blocked

	// Resolver now serves newerJWT. G2 hits s.tmpAccounts (built == false), wins registerAccount,
	// and must apply newerJWT rather than stamping newerJWT onto olderJWT's state.
	require_NoError(t, resolver.Store(apub, newerJWT))
	acc2, err := s.fetchAccount(apub)
	require_NoError(t, err)

	// Release G1; its older update must be refused as stale.
	resolver.release(0)
	require_NoError(t, <-g1Done)

	acc2.mu.RLock()
	curJWT := acc2.claimJWT
	acc2.mu.RUnlock()
	require_Equal(t, curJWT, newerJWT)
	_, hasOldSK := acc2.hasIssuer(skPub)
	require_False(t, hasOldSK)
	require_True(t, acc2.checkUserRevoked(uPub, issuedAt))
}

func TestJWTOverlappingClaimsUpdatesPreservePendingSignerAndExportEnforcement(t *testing.T) {
	_, missingAcc, _ := NewJwtAccountClaim("missing")
	resolver := &gatedFetchAccResolver{AccountResolver: &MemAccResolver{}, acc: missingAcc, blocked: make(chan struct{}, 2)}

	opPub, err := oKp.PublicKey()
	require_NoError(t, err)
	opts := DefaultOptions()
	opts.Port = -1
	opts.TrustedKeys = []string{opPub}
	opts.AccountResolver = resolver
	s := RunServer(opts)
	defer s.Shutdown()

	skp, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	skPub, _ := skp.PublicKey()

	// Base account A has signing key skPub and stream export "exp.>".
	_, apub, acBase := NewJwtAccountClaim("acc")
	acBase.SigningKeys.Add(skPub)
	acBase.Exports.Add(&jwt.Export{Name: "exp", Subject: "exp.>", Type: jwt.Stream})
	acBase.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "missing.>", Account: missingAcc})
	baseJWT, err := acBase.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, resolver.Store(apub, baseJWT))

	// Importing account B imports "exp.>" from A.
	_, impPub, impAC := NewJwtAccountClaim("imp")
	impAC.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "exp.>", Account: apub})
	impJWT, err := impAC.Encode(oKp)
	require_NoError(t, err)
	require_NoError(t, resolver.Store(impPub, impJWT))

	// Connect a client to A authenticated by skp.
	ukp, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, nkeys.AlgEd25519)
	require_NoError(t, err)
	upub, _ := ukp.PublicKey()
	useed, _ := ukp.Seed()
	uc := newJWTTestUserClaims()
	uc.Subject = upub
	uc.IssuerAccount = apub
	ujwt, err := uc.Encode(skp)
	require_NoError(t, err)

	disconnected := make(chan struct{}, 1)
	ncSK := natsConnect(t, s.ClientURL(),
		nats.UserCredentials(genCredsFile(t, ujwt, useed)),
		nats.NoReconnect(),
		nats.ClosedHandler(func(_ *nats.Conn) {
			select {
			case disconnected <- struct{}{}:
			default:
			}
		}),
	)
	defer ncSK.Close()

	accA, err := s.LookupAccount(apub)
	require_NoError(t, err)
	accB, err := s.LookupAccount(impPub)
	require_NoError(t, err)
	accB.mu.RLock()
	require_Equal(t, len(accB.imports.streams), 1)
	require_False(t, accB.imports.streams[0].invalid)
	accB.mu.RUnlock()

	resolver.mu.Lock()
	resolver.gated = true
	resolver.mu.Unlock()

	// U1 removes skPub and removes export "exp.>", then blocks in Phase 2 on missingAcc.
	acU1 := jwt.NewAccountClaims(apub)
	acU1.Name = "acc"
	acU1.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "missing.>", Account: missingAcc})
	u1JWT, err := acU1.Encode(oKp)
	require_NoError(t, err)

	u1Done := make(chan error, 1)
	go func() { u1Done <- s.updateAccountWithClaimJWT(accA, u1JWT) }()
	<-resolver.blocked

	// U2 keeps skPub and "exp.>" removed (so U2's local diff against U1's Phase 1 sees no change)
	// and only adds a tag. U2 completes Phase 3 first while U1 is still blocked.
	acU2 := jwt.NewAccountClaims(apub)
	acU2.Name = "acc"
	acU2.Tags.Add("u2")
	acU2.Imports.Add(&jwt.Import{Type: jwt.Stream, Subject: "missing.>", Account: missingAcc})
	u2JWT, err := acU2.Encode(oKp)
	require_NoError(t, err)

	u2Done := make(chan error, 1)
	go func() { u2Done <- s.updateAccountWithClaimJWT(accA, u2JWT) }()
	<-resolver.blocked

	resolver.release(1)
	require_NoError(t, <-u2Done)
	resolver.release(0)
	require_NoError(t, <-u1Done)

	// U2 must have inherited U1's pending signer eviction and export invalidation!
	require_ChanRead(t, disconnected, 2*time.Second)
	accB.mu.RLock()
	require_Equal(t, len(accB.imports.streams), 1)
	require_True(t, accB.imports.streams[0].invalid)
	accB.mu.RUnlock()
}

func TestJWTServiceExportRefreshPreservesInFlightResponse(t *testing.T) {
	setup := func(t *testing.T, expExports jwt.Exports, impImports func(aPub, bPub string) jwt.Imports) (
		s *Server,
		aKp nkeys.KeyPair, aPub string,
		bKp nkeys.KeyPair, bPub string,
		ncA, ncB, sc *nats.Conn,
		updateJWT func(string),
	) {
		t.Helper()

		sKp, sPub := createKey(t)
		sClaim := jwt.NewAccountClaims(sPub)
		sClaim.Name = "SYS"
		sJWT := encodeClaim(t, sClaim, sPub)

		aKp, aPub = createKey(t)
		aClaim := jwt.NewAccountClaims(aPub)
		aClaim.Name = "A"
		aClaim.Exports = expExports
		aJWT := encodeClaim(t, aClaim, aPub)

		bKp, bPub = createKey(t)
		bClaim := jwt.NewAccountClaims(bPub)
		bClaim.Name = "B"
		bClaim.Imports = impImports(aPub, bPub)
		bJWT := encodeClaim(t, bClaim, bPub)

		conf := createConfFile(t, []byte(fmt.Sprintf(`
			listen: 127.0.0.1:-1
			operator: %s
			system_account: %s
			resolver: {
				type: full
				dir: '%s'
			}
			resolver_preload: {
				%s: "%s"
			}
		`, ojwt, sPub, t.TempDir(), sPub, sJWT)))

		s, _ = RunServerWithConfig(conf)
		t.Cleanup(s.Shutdown)

		sc = natsConnect(t, s.ClientURL(), createUserCreds(t, s, sKp))
		t.Cleanup(sc.Close)

		updateJWT = func(j string) {
			t.Helper()
			resp, err := sc.Request("$SYS.REQ.CLAIMS.UPDATE", []byte(j), 2*time.Second)
			require_NoError(t, err)
			var res struct {
				Error *ApiError `json:"error"`
			}
			require_NoError(t, json.Unmarshal(resp.Data, &res))
			if res.Error != nil {
				t.Fatalf("Unexpected claims update error: %+v", res.Error)
			}
		}

		updateJWT(aJWT)
		updateJWT(bJWT)

		ncA = natsConnect(t, s.ClientURL(), createUserCreds(t, s, aKp))
		t.Cleanup(ncA.Close)

		ncB = natsConnect(t, s.ClientURL(), createUserCreds(t, s, bKp))
		t.Cleanup(ncB.Close)

		return s, aKp, aPub, bKp, bPub, ncA, ncB, sc, updateJWT
	}

	t.Run("PublicSingletonExportPreserved", func(t *testing.T) {
		thresh := 5 * time.Second
		s, _, aPub, _, bPub, ncA, ncB, _, updateJWT := setup(t,
			jwt.Exports{
				&jwt.Export{
					Subject:           "svc.req",
					Type:              jwt.Service,
					ResponseType:      jwt.ResponseTypeSingleton,
					ResponseThreshold: thresh,
				},
			},
			func(aPub, _ string) jwt.Imports {
				return jwt.Imports{
					&jwt.Import{
						Subject: "svc.req",
						Type:    jwt.Service,
						Account: aPub,
					},
				}
			},
		)

		gotReq := make(chan struct{})
		releaseResp := make(chan struct{})
		_, err := ncA.Subscribe("svc.req", func(m *nats.Msg) {
			close(gotReq)
			<-releaseResp
			_ = m.Respond([]byte("ok"))
		})
		require_NoError(t, err)
		require_NoError(t, ncA.Flush())

		type reqRes struct {
			msg *nats.Msg
			err error
		}
		resCh := make(chan reqRes, 1)
		go func() {
			msg, err := ncB.Request("svc.req", []byte("ping"), 5*time.Second)
			resCh <- reqRes{msg, err}
		}()

		chanRecv(t, gotReq, 2*time.Second)

		accA, err := s.LookupAccount(aPub)
		require_NoError(t, err)
		accB, err := s.LookupAccount(bPub)
		require_NoError(t, err)
		require_Equal(t, accA.NumPendingResponses("svc.req"), 1)
		require_Equal(t, accB.NumPendingReverseResponses(), 1)

		// Update A's JWT twice while the request is in flight (tag change + unrelated export).
		for i := 1; i <= 2; i++ {
			aClaim := jwt.NewAccountClaims(aPub)
			aClaim.Name = "A"
			aClaim.Tags.Add(fmt.Sprintf("v%d", i))
			aClaim.Exports.Add(
				&jwt.Export{
					Subject:           "svc.req",
					Type:              jwt.Service,
					ResponseType:      jwt.ResponseTypeSingleton,
					ResponseThreshold: thresh,
				},
				&jwt.Export{
					Subject: jwt.Subject(fmt.Sprintf("svc.other.%d", i)),
					Type:    jwt.Service,
				},
			)
			updateJWT(encodeClaim(t, aClaim, aPub))

			// Pending response must remain present and rebound to the rebuilt serviceExport.
			require_Equal(t, accA.NumPendingResponses("svc.req"), 1)
			require_Equal(t, accB.NumPendingReverseResponses(), 1)
			gotThresh, err := accA.ServiceExportResponseThreshold("svc.req")
			require_NoError(t, err)
			require_Equal(t, gotThresh, thresh)
		}

		close(releaseResp)

		select {
		case res := <-resCh:
			require_NoError(t, res.err)
			require_Equal(t, string(res.msg.Data), "ok")
		case <-time.After(3 * time.Second):
			t.Fatalf("Timed out waiting for response after exporter JWT refresh")
		}

		checkFor(t, 2*time.Second, 10*time.Millisecond, func() error {
			if n := accA.NumPendingAllResponses(); n != 0 {
				return fmt.Errorf("expected 0 pending responses on A, got %d", n)
			}
			if n := accB.NumPendingReverseResponses(); n != 0 {
				return fmt.Errorf("expected 0 pending reverse responses on B, got %d", n)
			}
			return nil
		})
	})

	t.Run("PrivateActivationExportPreservedThenRevoked", func(t *testing.T) {
		aKp, aPub := createKey(t)
		bKp, bPub := createKey(t)
		sKp, sPub := createKey(t)

		sClaim := jwt.NewAccountClaims(sPub)
		sClaim.Name = "SYS"
		sJWT := encodeClaim(t, sClaim, sPub)

		act := jwt.NewActivationClaims(bPub)
		act.ImportSubject = "svc.priv"
		act.ImportType = jwt.Service
		actJWT, err := act.Encode(aKp)
		require_NoError(t, err)

		aClaim := jwt.NewAccountClaims(aPub)
		aClaim.Name = "A"
		aClaim.Exports.Add(&jwt.Export{
			Subject:  "svc.priv",
			Type:     jwt.Service,
			TokenReq: true,
		})
		aJWT := encodeClaim(t, aClaim, aPub)

		bClaim := jwt.NewAccountClaims(bPub)
		bClaim.Name = "B"
		bClaim.Imports.Add(&jwt.Import{
			Subject: "svc.priv",
			Type:    jwt.Service,
			Account: aPub,
			Token:   actJWT,
		})
		bJWT := encodeClaim(t, bClaim, bPub)

		conf := createConfFile(t, []byte(fmt.Sprintf(`
			listen: 127.0.0.1:-1
			operator: %s
			system_account: %s
			resolver: {
				type: full
				dir: '%s'
			}
			resolver_preload: {
				%s: "%s"
			}
		`, ojwt, sPub, t.TempDir(), sPub, sJWT)))

		s, _ := RunServerWithConfig(conf)
		defer s.Shutdown()

		sc := natsConnect(t, s.ClientURL(), createUserCreds(t, s, sKp))
		defer sc.Close()

		updateJWT := func(j string) {
			t.Helper()
			resp, err := sc.Request("$SYS.REQ.CLAIMS.UPDATE", []byte(j), 2*time.Second)
			require_NoError(t, err)
			var res struct {
				Error *ApiError `json:"error"`
			}
			require_NoError(t, json.Unmarshal(resp.Data, &res))
			if res.Error != nil {
				t.Fatalf("Unexpected claims update error: %+v", res.Error)
			}
		}

		updateJWT(aJWT)
		updateJWT(bJWT)

		ncA := natsConnect(t, s.ClientURL(), createUserCreds(t, s, aKp))
		defer ncA.Close()
		ncB := natsConnect(t, s.ClientURL(), createUserCreds(t, s, bKp))
		defer ncB.Close()

		accA, err := s.LookupAccount(aPub)
		require_NoError(t, err)
		accB, err := s.LookupAccount(bPub)
		require_NoError(t, err)

		gotReq := make(chan *nats.Msg, 1)
		release := make(chan struct{})
		_, err = ncA.Subscribe("svc.priv", func(m *nats.Msg) {
			gotReq <- m
			<-release
			_ = m.Respond([]byte("secret-ok"))
		})
		require_NoError(t, err)
		require_NoError(t, ncA.Flush())

		// 1) Update A's JWT without revoking B's activation: reply must still succeed.
		inbox1 := nats.NewInbox()
		sub1, err := ncB.SubscribeSync(inbox1)
		require_NoError(t, err)
		defer sub1.Unsubscribe()
		require_NoError(t, ncB.PublishRequest("svc.priv", inbox1, []byte("r1")))
		require_NoError(t, ncB.Flush())

		select {
		case <-gotReq:
		case <-time.After(2 * time.Second):
			t.Fatalf("Timed out waiting for request 1")
		}

		aClaimV2 := jwt.NewAccountClaims(aPub)
		aClaimV2.Name = "A"
		aClaimV2.Tags.Add("keep-activation")
		aClaimV2.Exports.Add(&jwt.Export{
			Subject:  "svc.priv",
			Type:     jwt.Service,
			TokenReq: true,
		})
		updateJWT(encodeClaim(t, aClaimV2, aPub))
		require_Equal(t, accA.NumPendingResponses("svc.priv"), 1)
		require_Equal(t, accB.NumPendingReverseResponses(), 1)

		release <- struct{}{}
		msg1, err := sub1.NextMsg(2 * time.Second)
		require_NoError(t, err)
		require_Equal(t, string(msg1.Data), "secret-ok")

		// 2) Send another request, then revoke B's activation in A's JWT.
		inbox2 := nats.NewInbox()
		sub2, err := ncB.SubscribeSync(inbox2)
		require_NoError(t, err)
		defer sub2.Unsubscribe()
		require_NoError(t, ncB.PublishRequest("svc.priv", inbox2, []byte("r2")))
		require_NoError(t, ncB.Flush())

		select {
		case <-gotReq:
		case <-time.After(2 * time.Second):
			t.Fatalf("Timed out waiting for request 2")
		}
		require_Equal(t, accA.NumPendingResponses("svc.priv"), 1)
		require_Equal(t, accB.NumPendingReverseResponses(), 1)

		revokedExp := &jwt.Export{
			Subject:  "svc.priv",
			Type:     jwt.Service,
			TokenReq: true,
		}
		revokedExp.RevokeAt(bPub, time.Now().Add(time.Minute))
		aClaimV3 := jwt.NewAccountClaims(aPub)
		aClaimV3.Name = "A"
		aClaimV3.Tags.Add("revoked")
		aClaimV3.Exports.Add(revokedExp)
		updateJWT(encodeClaim(t, aClaimV3, aPub))

		// Both export response map and importer reverse map must be cleaned immediately.
		require_Equal(t, accA.NumPendingAllResponses(), 0)
		require_Equal(t, accB.NumPendingReverseResponses(), 0)

		release <- struct{}{}
		require_NoError(t, ncA.Flush())
		require_NoError(t, ncB.Flush())

		if msg, err := sub2.NextMsg(50 * time.Millisecond); err != nats.ErrTimeout {
			t.Fatalf("Expected revoked in-flight response to be dropped, got msg=%v err=%v", msg, err)
		}
		require_Equal(t, accA.NumPendingAllResponses(), 0)
		require_Equal(t, accB.NumPendingReverseResponses(), 0)
	})

	t.Run("RemovedExportDropsInFlightAndCleansReverseMap", func(t *testing.T) {
		s, _, aPub, _, bPub, ncA, ncB, _, updateJWT := setup(t,
			jwt.Exports{
				&jwt.Export{
					Subject: "svc.rm",
					Type:    jwt.Service,
				},
			},
			func(aPub, _ string) jwt.Imports {
				return jwt.Imports{
					&jwt.Import{
						Subject: "svc.rm",
						Type:    jwt.Service,
						Account: aPub,
					},
				}
			},
		)

		accA, err := s.LookupAccount(aPub)
		require_NoError(t, err)
		accB, err := s.LookupAccount(bPub)
		require_NoError(t, err)

		gotReq := make(chan struct{})
		releaseResp := make(chan struct{})
		_, err = ncA.Subscribe("svc.rm", func(m *nats.Msg) {
			close(gotReq)
			<-releaseResp
			_ = m.Respond([]byte("should-not-arrive"))
		})
		require_NoError(t, err)
		require_NoError(t, ncA.Flush())

		inbox := nats.NewInbox()
		subB, err := ncB.SubscribeSync(inbox)
		require_NoError(t, err)
		defer subB.Unsubscribe()
		require_NoError(t, ncB.PublishRequest("svc.rm", inbox, []byte("ping")))
		require_NoError(t, ncB.Flush())

		chanRecv(t, gotReq, 2*time.Second)
		require_Equal(t, accA.NumPendingResponses("svc.rm"), 1)
		require_Equal(t, accB.NumPendingReverseResponses(), 1)

		// Remove the service export from A's JWT.
		aClaimV2 := jwt.NewAccountClaims(aPub)
		aClaimV2.Name = "A"
		aClaimV2.Tags.Add("removed")
		updateJWT(encodeClaim(t, aClaimV2, aPub))

		// Both A's response map and B's reverse map must be cleared even while subB is still active.
		require_Equal(t, accA.NumPendingAllResponses(), 0)
		require_Equal(t, accB.NumPendingReverseResponses(), 0)

		close(releaseResp)
		require_NoError(t, ncA.Flush())
		require_NoError(t, ncB.Flush())

		if msg, err := subB.NextMsg(50 * time.Millisecond); err != nats.ErrTimeout {
			t.Fatalf("Expected response for removed export to be dropped, got msg=%v err=%v", msg, err)
		}
		require_Equal(t, accA.NumPendingAllResponses(), 0)
		require_Equal(t, accB.NumPendingReverseResponses(), 0)
	})

	t.Run("ResponseTypeChangedDropsInFlightAndCleansReverseMap", func(t *testing.T) {
		s, _, aPub, _, bPub, ncA, ncB, _, updateJWT := setup(t,
			jwt.Exports{
				&jwt.Export{
					Subject:      "svc.rt",
					Type:         jwt.Service,
					ResponseType: jwt.ResponseTypeStream,
				},
			},
			func(aPub, _ string) jwt.Imports {
				return jwt.Imports{
					&jwt.Import{
						Subject: "svc.rt",
						Type:    jwt.Service,
						Account: aPub,
					},
				}
			},
		)

		accA, err := s.LookupAccount(aPub)
		require_NoError(t, err)
		accB, err := s.LookupAccount(bPub)
		require_NoError(t, err)

		replySubjCh := make(chan string, 1)
		_, err = ncA.Subscribe("svc.rt", func(m *nats.Msg) {
			replySubjCh <- m.Reply
		})
		require_NoError(t, err)
		require_NoError(t, ncA.Flush())

		inbox := nats.NewInbox()
		subB, err := ncB.SubscribeSync(inbox)
		require_NoError(t, err)
		defer subB.Unsubscribe()
		require_NoError(t, ncB.PublishRequest("svc.rt", inbox, []byte("start")))
		require_NoError(t, ncB.Flush())

		var replySubj string
		select {
		case replySubj = <-replySubjCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("Timed out waiting for streamed request")
		}

		// Chunk 1 before refresh.
		require_NoError(t, ncA.Publish(replySubj, []byte("c1")))
		require_NoError(t, ncA.Flush())
		m1, err := subB.NextMsg(2 * time.Second)
		require_NoError(t, err)
		require_Equal(t, string(m1.Data), "c1")

		// Refresh A's JWT keeping Streamed response type: chunk 2 must still be delivered.
		aClaimV2 := jwt.NewAccountClaims(aPub)
		aClaimV2.Name = "A"
		aClaimV2.Tags.Add("still-streamed")
		aClaimV2.Exports.Add(&jwt.Export{
			Subject:      "svc.rt",
			Type:         jwt.Service,
			ResponseType: jwt.ResponseTypeStream,
		})
		updateJWT(encodeClaim(t, aClaimV2, aPub))
		require_Equal(t, accA.NumPendingResponses("svc.rt"), 1)
		require_Equal(t, accB.NumPendingReverseResponses(), 1)

		require_NoError(t, ncA.Publish(replySubj, []byte("c2")))
		require_NoError(t, ncA.Flush())
		m2, err := subB.NextMsg(2 * time.Second)
		require_NoError(t, err)
		require_Equal(t, string(m2.Data), "c2")

		// Change response type from Streamed to Singleton: in-flight stream response must be dropped.
		aClaimV3 := jwt.NewAccountClaims(aPub)
		aClaimV3.Name = "A"
		aClaimV3.Tags.Add("now-singleton")
		aClaimV3.Exports.Add(&jwt.Export{
			Subject:      "svc.rt",
			Type:         jwt.Service,
			ResponseType: jwt.ResponseTypeSingleton,
		})
		updateJWT(encodeClaim(t, aClaimV3, aPub))
		require_Equal(t, accA.NumPendingAllResponses(), 0)
		require_Equal(t, accB.NumPendingReverseResponses(), 0)

		require_NoError(t, ncA.Publish(replySubj, []byte("c3")))
		require_NoError(t, ncA.Flush())
		require_NoError(t, ncB.Flush())
		if msg, err := subB.NextMsg(50 * time.Millisecond); err != nats.ErrTimeout {
			t.Fatalf("Expected mismatched response type reply to be dropped, got msg=%v err=%v", msg, err)
		}
	})

	t.Run("ResponseThresholdTimerReboundAfterRefresh", func(t *testing.T) {
		s, _, aPub, _, bPub, ncA, ncB, _, updateJWT := setup(t,
			jwt.Exports{
				&jwt.Export{
					Subject:           "svc.thresh",
					Type:              jwt.Service,
					ResponseThreshold: 5 * time.Second,
				},
			},
			func(aPub, _ string) jwt.Imports {
				return jwt.Imports{
					&jwt.Import{
						Subject: "svc.thresh",
						Type:    jwt.Service,
						Account: aPub,
					},
				}
			},
		)

		accA, err := s.LookupAccount(aPub)
		require_NoError(t, err)
		accB, err := s.LookupAccount(bPub)
		require_NoError(t, err)

		gotReq := make(chan struct{})
		_, err = ncA.Subscribe("svc.thresh", func(m *nats.Msg) {
			close(gotReq)
			// Intentionally never respond so the response threshold timer must expire it.
		})
		require_NoError(t, err)
		require_NoError(t, ncA.Flush())

		inbox := nats.NewInbox()
		subB, err := ncB.SubscribeSync(inbox)
		require_NoError(t, err)
		defer subB.Unsubscribe()
		require_NoError(t, ncB.PublishRequest("svc.thresh", inbox, []byte("ping")))
		require_NoError(t, ncB.Flush())

		chanRecv(t, gotReq, 2*time.Second)
		require_Equal(t, accA.NumPendingResponses("svc.thresh"), 1)
		require_Equal(t, accB.NumPendingReverseResponses(), 1)

		// Lower ResponseThreshold via JWT refresh; the rebound timer on the new
		// serviceExport must expire the unanswered request well before the old 5s threshold.
		shortThresh := 50 * time.Millisecond
		aClaimV2 := jwt.NewAccountClaims(aPub)
		aClaimV2.Name = "A"
		aClaimV2.Tags.Add("short-thresh")
		aClaimV2.Exports.Add(&jwt.Export{
			Subject:           "svc.thresh",
			Type:              jwt.Service,
			ResponseThreshold: shortThresh,
		})
		updateJWT(encodeClaim(t, aClaimV2, aPub))

		gotThresh, err := accA.ServiceExportResponseThreshold("svc.thresh")
		require_NoError(t, err)
		require_Equal(t, gotThresh, shortThresh)

		checkFor(t, time.Second, 15*time.Millisecond, func() error {
			if n := accA.NumPendingAllResponses(); n != 0 {
				return fmt.Errorf("expected 0 pending responses after rebound threshold expiry, got %d", n)
			}
			if n := accB.NumPendingReverseResponses(); n != 0 {
				return fmt.Errorf("expected 0 pending reverse responses after rebound threshold expiry, got %d", n)
			}
			return nil
		})
	})

	t.Run("AccountTokenPositionAndWildcardLocalSubjectPreserved", func(t *testing.T) {
		s, _, aPub, _, bPub, ncA, ncB, _, updateJWT := setup(t,
			jwt.Exports{
				&jwt.Export{
					Subject:              "acct.*.req",
					Type:                 jwt.Service,
					AccountTokenPosition: 2,
				},
				&jwt.Export{
					Subject: "wc.>",
					Type:    jwt.Service,
				},
			},
			func(aPub, bPub string) jwt.Imports {
				return jwt.Imports{
					&jwt.Import{
						Subject:      jwt.Subject("acct." + bPub + ".req"),
						LocalSubject: "my.acct.req",
						Type:         jwt.Service,
						Account:      aPub,
					},
					&jwt.Import{
						Subject:      "wc.*",
						LocalSubject: "local.*",
						Type:         jwt.Service,
						Account:      aPub,
					},
				}
			},
		)

		accA, err := s.LookupAccount(aPub)
		require_NoError(t, err)
		accB, err := s.LookupAccount(bPub)
		require_NoError(t, err)

		gotAcct := make(chan *nats.Msg, 2)
		releaseAcct := make(chan struct{})
		_, err = ncA.Subscribe("acct.*.req", func(m *nats.Msg) {
			gotAcct <- m
			<-releaseAcct
			_ = m.Respond([]byte("acct-ok"))
		})
		require_NoError(t, err)

		gotWC := make(chan struct{})
		releaseWC := make(chan struct{})
		_, err = ncA.Subscribe("wc.*", func(m *nats.Msg) {
			close(gotWC)
			<-releaseWC
			_ = m.Respond([]byte("wc-ok:" + m.Subject))
		})
		require_NoError(t, err)
		require_NoError(t, ncA.Flush())

		type reqRes struct {
			msg *nats.Msg
			err error
		}
		acctResCh := make(chan reqRes, 1)
		go func() {
			msg, err := ncB.Request("my.acct.req", []byte("r-acct"), 5*time.Second)
			acctResCh <- reqRes{msg, err}
		}()
		wcResCh := make(chan reqRes, 1)
		go func() {
			msg, err := ncB.Request("local.foo", []byte("r-wc"), 5*time.Second)
			wcResCh <- reqRes{msg, err}
		}()

		select {
		case <-gotAcct:
		case <-time.After(2 * time.Second):
			t.Fatalf("Timed out waiting for AccountTokenPosition request")
		}
		chanRecv(t, gotWC, 2*time.Second)

		require_Equal(t, accA.NumPendingAllResponses(), 2)
		require_Equal(t, accB.NumPendingReverseResponses(), 2)

		// Refresh A's JWT preserving both exports.
		aClaimV2 := jwt.NewAccountClaims(aPub)
		aClaimV2.Name = "A"
		aClaimV2.Tags.Add("keep-both")
		aClaimV2.Exports.Add(
			&jwt.Export{
				Subject:              "acct.*.req",
				Type:                 jwt.Service,
				AccountTokenPosition: 2,
			},
			&jwt.Export{
				Subject: "wc.>",
				Type:    jwt.Service,
			},
		)
		updateJWT(encodeClaim(t, aClaimV2, aPub))

		require_Equal(t, accA.NumPendingAllResponses(), 2)
		require_Equal(t, accA.NumPendingResponses("acct.*.req"), 1)
		require_Equal(t, accA.NumPendingResponses("wc.>"), 1)
		require_Equal(t, accB.NumPendingReverseResponses(), 2)

		releaseAcct <- struct{}{}
		close(releaseWC)

		select {
		case res := <-acctResCh:
			require_NoError(t, res.err)
			require_Equal(t, string(res.msg.Data), "acct-ok")
		case <-time.After(2 * time.Second):
			t.Fatalf("Timed out waiting for AccountTokenPosition reply")
		}
		select {
		case res := <-wcResCh:
			require_NoError(t, res.err)
			require_Equal(t, string(res.msg.Data), "wc-ok:wc.foo")
		case <-time.After(2 * time.Second):
			t.Fatalf("Timed out waiting for wildcard LocalSubject reply")
		}

		// Now send another AccountTokenPosition request, then move the export so B is no longer authorized.
		inbox := nats.NewInbox()
		subB, err := ncB.SubscribeSync(inbox)
		require_NoError(t, err)
		defer subB.Unsubscribe()
		require_NoError(t, ncB.PublishRequest("my.acct.req", inbox, []byte("r-acct-2")))
		require_NoError(t, ncB.Flush())

		select {
		case <-gotAcct:
		case <-time.After(2 * time.Second):
			t.Fatalf("Timed out waiting for second AccountTokenPosition request")
		}
		require_Equal(t, accA.NumPendingAllResponses(), 1)
		require_Equal(t, accB.NumPendingReverseResponses(), 1)

		aClaimV3 := jwt.NewAccountClaims(aPub)
		aClaimV3.Name = "A"
		aClaimV3.Tags.Add("drop-acct-pos")
		aClaimV3.Exports.Add(
			&jwt.Export{
				Subject:              "acct.other.*",
				Type:                 jwt.Service,
				AccountTokenPosition: 3,
			},
			&jwt.Export{
				Subject: "wc.>",
				Type:    jwt.Service,
			},
		)
		updateJWT(encodeClaim(t, aClaimV3, aPub))

		require_Equal(t, accA.NumPendingAllResponses(), 0)
		require_Equal(t, accB.NumPendingReverseResponses(), 0)

		releaseAcct <- struct{}{}
		require_NoError(t, ncA.Flush())
		require_NoError(t, ncB.Flush())
		if msg, err := subB.NextMsg(50 * time.Millisecond); err != nats.ErrTimeout {
			t.Fatalf("Expected reply after AccountTokenPosition export change to be dropped, got msg=%v err=%v", msg, err)
		}
	})

	t.Run("ThreeHopReplyToReplyPreservesTimerAndAuthOnRefresh", func(t *testing.T) {
		s, _, aPub, _, bPub, ncA, ncB, _, updateJWT := setup(t,
			jwt.Exports{
				&jwt.Export{
					Subject:           "svc.3hop",
					Type:              jwt.Service,
					ResponseThreshold: 5 * time.Second,
				},
			},
			func(aPub, _ string) jwt.Imports {
				return jwt.Imports{
					&jwt.Import{
						Subject: "svc.3hop",
						Type:    jwt.Service,
						Account: aPub,
					},
				}
			},
		)

		accA, err := s.LookupAccount(aPub)
		require_NoError(t, err)
		accB, err := s.LookupAccount(bPub)
		require_NoError(t, err)

		// Helper to drive a 3-hop exchange up to A receiving hop 3 (leaving rsi3 pending in A).
		startThreeHop := func(t *testing.T, refreshBOnHop2 bool) (hop3Msg *nats.Msg, subB2 *nats.Subscription, cleanup func()) {
			t.Helper()

			hop1Ch := make(chan *nats.Msg, 1)
			subA1, err := ncA.Subscribe("svc.3hop", func(m *nats.Msg) {
				hop1Ch <- m
			})
			require_NoError(t, err)
			require_NoError(t, ncA.Flush())

			inboxB1 := nats.NewInbox()
			subB1, err := ncB.SubscribeSync(inboxB1)
			require_NoError(t, err)
			require_NoError(t, ncB.PublishRequest("svc.3hop", inboxB1, []byte("hop1")))
			require_NoError(t, ncB.Flush())

			var m1 *nats.Msg
			select {
			case m1 = <-hop1Ch:
			case <-time.After(2 * time.Second):
				t.Fatalf("Timed out waiting for hop 1")
			}

			// Hop 2: A replies to B with its own reply inbox, creating rsi2 in B.exports.responses.
			inboxA1 := nats.NewInbox()
			subA2, err := ncA.SubscribeSync(inboxA1)
			require_NoError(t, err)
			require_NoError(t, ncA.PublishRequest(m1.Reply, inboxA1, []byte("hop2")))
			require_NoError(t, ncA.Flush())

			m2, err := subB1.NextMsg(2 * time.Second)
			require_NoError(t, err)
			require_Equal(t, string(m2.Data), "hop2")

			if refreshBOnHop2 {
				// Refreshing B's JWT while rsi2 (expAcc == A != B) is pending must NOT drop rsi2.
				bClaimV2 := jwt.NewAccountClaims(bPub)
				bClaimV2.Name = "B"
				bClaimV2.Tags.Add("hop2-refresh")
				bClaimV2.Imports.Add(&jwt.Import{
					Subject: "svc.3hop",
					Type:    jwt.Service,
					Account: aPub,
				})
				updateJWT(encodeClaim(t, bClaimV2, bPub))
				require_Equal(t, accB.NumPendingAllResponses(), 1)
			}

			// Hop 3: B replies to A's reply with inboxB2, creating rsi3 in A.exports.responses.
			inboxB2 := nats.NewInbox()
			subB2, err = ncB.SubscribeSync(inboxB2)
			require_NoError(t, err)
			require_NoError(t, ncB.PublishRequest(m2.Reply, inboxB2, []byte("hop3")))
			require_NoError(t, ncB.Flush())

			m3, err := subA2.NextMsg(2 * time.Second)
			require_NoError(t, err)
			require_Equal(t, string(m3.Data), "hop3")

			cleanup = func() {
				_ = subA1.Unsubscribe()
				_ = subA2.Unsubscribe()
				_ = subB1.Unsubscribe()
				_ = subB2.Unsubscribe()
			}
			return m3, subB2, cleanup
		}

		// Phase 1: 3-hop survives B refresh on hop 2, then A lowers ResponseThreshold to 50ms.
		// The rebound timer on A's new serviceExport must expire rsi3 instead of leaking it.
		_, _, cleanup1 := startThreeHop(t, true)
		defer cleanup1()
		require_Equal(t, accA.NumPendingResponses("svc.3hop"), 1)

		aClaimShort := jwt.NewAccountClaims(aPub)
		aClaimShort.Name = "A"
		aClaimShort.Tags.Add("3hop-short-thresh")
		aClaimShort.Exports.Add(&jwt.Export{
			Subject:           "svc.3hop",
			Type:              jwt.Service,
			ResponseThreshold: 50 * time.Millisecond,
		})
		updateJWT(encodeClaim(t, aClaimShort, aPub))

		checkFor(t, time.Second, 15*time.Millisecond, func() error {
			if n := accA.NumPendingAllResponses(); n != 0 {
				return fmt.Errorf("expected 3-hop rsi3 to expire on A, got %d", n)
			}
			if n := accB.NumPendingReverseResponses(); n != 0 {
				return fmt.Errorf("expected 0 reverse responses on B after 3-hop expiry, got %d", n)
			}
			return nil
		})
		cleanup1()

		// Restore 5s threshold for Phases 2 and 3.
		aClaimLong := jwt.NewAccountClaims(aPub)
		aClaimLong.Name = "A"
		aClaimLong.Tags.Add("3hop-long-thresh")
		aClaimLong.Exports.Add(&jwt.Export{
			Subject:           "svc.3hop",
			Type:              jwt.Service,
			ResponseThreshold: 5 * time.Second,
		})
		updateJWT(encodeClaim(t, aClaimLong, aPub))

		// Phase 2: 3-hop reply succeeds after A refreshes JWT keeping the export.
		m3, subB2, cleanup2 := startThreeHop(t, false)
		defer cleanup2()

		aClaimKeep := jwt.NewAccountClaims(aPub)
		aClaimKeep.Name = "A"
		aClaimKeep.Tags.Add("3hop-keep")
		aClaimKeep.Exports.Add(&jwt.Export{
			Subject:           "svc.3hop",
			Type:              jwt.Service,
			ResponseThreshold: 5 * time.Second,
		})
		updateJWT(encodeClaim(t, aClaimKeep, aPub))
		require_Equal(t, accA.NumPendingResponses("svc.3hop"), 1)

		require_NoError(t, m3.Respond([]byte("hop4-ok")))
		require_NoError(t, ncA.Flush())
		m4, err := subB2.NextMsg(2 * time.Second)
		require_NoError(t, err)
		require_Equal(t, string(m4.Data), "hop4-ok")
		cleanup2()

		// Phase 3: removing the export on A drops pending 3-hop rsi3 and cleans B's rrMap.
		m3Drop, subB2Drop, cleanup3 := startThreeHop(t, false)
		defer cleanup3()
		require_Equal(t, accA.NumPendingResponses("svc.3hop"), 1)

		aClaimDrop := jwt.NewAccountClaims(aPub)
		aClaimDrop.Name = "A"
		aClaimDrop.Tags.Add("3hop-drop")
		updateJWT(encodeClaim(t, aClaimDrop, aPub))

		require_Equal(t, accA.NumPendingAllResponses(), 0)
		require_Equal(t, accB.NumPendingReverseResponses(), 0)

		require_NoError(t, m3Drop.Respond([]byte("hop4-dropped")))
		require_NoError(t, ncA.Flush())
		require_NoError(t, ncB.Flush())
		if msg, err := subB2Drop.NextMsg(50 * time.Millisecond); err != nats.ErrTimeout {
			t.Fatalf("Expected 3-hop reply after export removal to be dropped, got msg=%v err=%v", msg, err)
		}
	})

	t.Run("ConsecutiveOrdinaryRefreshesNoLeakedTimersOnShutdown", func(t *testing.T) {
		s, _, aPub, _, bPub, ncA, ncB, _, updateJWT := setup(t,
			jwt.Exports{
				&jwt.Export{
					Subject:           "svc.shut",
					Type:              jwt.Service,
					ResponseThreshold: 10 * time.Second,
				},
			},
			func(aPub, _ string) jwt.Imports {
				return jwt.Imports{
					&jwt.Import{
						Subject: "svc.shut",
						Type:    jwt.Service,
						Account: aPub,
					},
				}
			},
		)

		accA, err := s.LookupAccount(aPub)
		require_NoError(t, err)

		_, err = ncA.Subscribe("svc.shut", func(m *nats.Msg) {
			_ = m.Respond([]byte("ok"))
		})
		require_NoError(t, err)
		require_NoError(t, ncA.Flush())

		grabSE := func() *serviceExport {
			accA.mu.RLock()
			defer accA.mu.RUnlock()
			return accA.exports.services["svc.shut"]
		}

		// Record every *serviceExport instance across consecutive ordinary JWT refreshes
		// (where checkServiceExportsEqual == true so B's osi.se stays on se0).
		seenSE := []*serviceExport{grabSE()}

		// Initial request arms se0.rtmr.
		resp, err := ncB.Request("svc.shut", []byte("init"), 2*time.Second)
		require_NoError(t, err)
		require_Equal(t, string(resp.Data), "ok")

		stopReqs := make(chan struct{})
		reqErrCh := make(chan error, 4)
		var wg sync.WaitGroup
		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stopReqs:
						return
					default:
					}
					if _, err := ncB.Request("svc.shut", []byte("ping"), 2*time.Second); err != nil {
						reqErrCh <- err
						return
					}
				}
			}()
		}

		for i := 1; i <= 6; i++ {
			aClaim := jwt.NewAccountClaims(aPub)
			aClaim.Name = "A"
			aClaim.Tags.Add(fmt.Sprintf("ord-%d", i))
			aClaim.Exports.Add(&jwt.Export{
				Subject:           "svc.shut",
				Type:              jwt.Service,
				ResponseThreshold: 10 * time.Second,
			})
			updateJWT(encodeClaim(t, aClaim, aPub))
			seenSE = append(seenSE, grabSE())
		}

		close(stopReqs)
		wg.Wait()
		close(reqErrCh)
		for err := range reqErrCh {
			t.Fatalf("Concurrent request failed during ordinary refreshes: %v", err)
		}

		// All superseded *serviceExport instances must be retired with no active timer.
		accA.mu.RLock()
		for idx, se := range seenSE[:len(seenSE)-1] {
			if se.rtmr != nil {
				accA.mu.RUnlock()
				t.Fatalf("Superseded serviceExport[%d] still has an active timer", idx)
			}
			if !se.retired {
				accA.mu.RUnlock()
				t.Fatalf("Superseded serviceExport[%d] was not marked retired", idx)
			}
		}
		accA.mu.RUnlock()

		// Arm the latest serviceExport timer, then verify Shutdown stops every timer.
		resp, err = ncB.Request("svc.shut", []byte("final"), 2*time.Second)
		require_NoError(t, err)
		require_Equal(t, string(resp.Data), "ok")

		accB, err := s.LookupAccount(bPub)
		require_NoError(t, err)
		checkFor(t, 2*time.Second, 10*time.Millisecond, func() error {
			if n := accA.NumPendingAllResponses(); n != 0 {
				return fmt.Errorf("expected 0 pending responses on A, got %d", n)
			}
			if n := accB.NumPendingReverseResponses(); n != 0 {
				return fmt.Errorf("expected 0 pending reverse responses on B, got %d", n)
			}
			return nil
		})

		s.Shutdown()

		accA.mu.RLock()
		for idx, se := range seenSE {
			if se.rtmr != nil {
				accA.mu.RUnlock()
				t.Fatalf("serviceExport[%d] timer leaked after server shutdown", idx)
			}
		}
		accA.mu.RUnlock()
	})

	t.Run("ResponseAddedAfterReconciliationRebindsOrRejects", func(t *testing.T) {
		aKp, aPub := createKey(t)
		bKp, bPub := createKey(t)
		sKp, sPub := createKey(t)

		sClaim := jwt.NewAccountClaims(sPub)
		sClaim.Name = "SYS"
		sJWT := encodeClaim(t, sClaim, sPub)

		act := jwt.NewActivationClaims(bPub)
		act.ImportSubject = "svc.late"
		act.ImportType = jwt.Service
		actJWT, err := act.Encode(aKp)
		require_NoError(t, err)

		aClaim := jwt.NewAccountClaims(aPub)
		aClaim.Name = "A"
		aClaim.Exports.Add(&jwt.Export{
			Subject:           "svc.late",
			Type:              jwt.Service,
			TokenReq:          true,
			ResponseThreshold: 120 * time.Millisecond,
		})
		aJWT := encodeClaim(t, aClaim, aPub)

		bClaim := jwt.NewAccountClaims(bPub)
		bClaim.Name = "B"
		bClaim.Imports.Add(&jwt.Import{
			Subject: "svc.late",
			Type:    jwt.Service,
			Account: aPub,
			Token:   actJWT,
		})
		bJWT := encodeClaim(t, bClaim, bPub)

		conf := createConfFile(t, []byte(fmt.Sprintf(`
			listen: 127.0.0.1:-1
			operator: %s
			system_account: %s
			resolver: {
				type: full
				dir: '%s'
			}
			resolver_preload: {
				%s: "%s"
			}
		`, ojwt, sPub, t.TempDir(), sPub, sJWT)))

		s, _ := RunServerWithConfig(conf)
		defer s.Shutdown()

		sc := natsConnect(t, s.ClientURL(), createUserCreds(t, s, sKp))
		defer sc.Close()

		updateJWT := func(j string) {
			t.Helper()
			resp, err := sc.Request("$SYS.REQ.CLAIMS.UPDATE", []byte(j), 2*time.Second)
			require_NoError(t, err)
			var res struct {
				Error *ApiError `json:"error"`
			}
			require_NoError(t, json.Unmarshal(resp.Data, &res))
			if res.Error != nil {
				t.Fatalf("Unexpected claims update error: %+v", res.Error)
			}
		}

		updateJWT(aJWT)
		updateJWT(bJWT)

		ncA := natsConnect(t, s.ClientURL(), createUserCreds(t, s, aKp))
		defer ncA.Close()
		ncB := natsConnect(t, s.ClientURL(), createUserCreds(t, s, bKp))
		defer ncB.Close()

		accA, err := s.LookupAccount(aPub)
		require_NoError(t, err)
		accB, err := s.LookupAccount(bPub)
		require_NoError(t, err)

		// Snapshot the pre-refresh serviceImport (invalid == false, se == oldSe)
		// to deterministically simulate a request that passed the si.invalid
		// check before a JWT refresh and reached addRespServiceImport after
		// reconciliation retired the old *serviceExport.
		accB.mu.RLock()
		sis := accB.imports.services["svc.late"]
		if len(sis) != 1 {
			accB.mu.RUnlock()
			t.Fatalf("Expected 1 service import on B, got %d", len(sis))
		}
		osiSnapshot := *sis[0]
		oldSe := osiSnapshot.se
		accB.mu.RUnlock()
		if oldSe == nil {
			t.Fatalf("Expected non-nil initial serviceExport")
		}

		// Phase 1: Export remains authorized across refresh. A late addRespServiceImport
		// referencing the retired oldSe must rebind to the active export and arm its timer.
		aClaimKeep := jwt.NewAccountClaims(aPub)
		aClaimKeep.Name = "A"
		aClaimKeep.Tags.Add("late-keep")
		aClaimKeep.Exports.Add(&jwt.Export{
			Subject:           "svc.late",
			Type:              jwt.Service,
			TokenReq:          true,
			ResponseThreshold: 120 * time.Millisecond,
		})
		updateJWT(encodeClaim(t, aClaimKeep, aPub))

		accA.mu.RLock()
		newSe := accA.exports.services["svc.late"]
		oldRetired := oldSe.retired
		oldTimer := oldSe.rtmr
		accA.mu.RUnlock()
		require_True(t, oldRetired)
		require_True(t, oldTimer == nil)
		require_True(t, newSe != nil && newSe != oldSe)

		inboxKeep := nats.NewInbox()
		subKeep, err := ncB.SubscribeSync(inboxKeep)
		require_NoError(t, err)
		defer subKeep.Unsubscribe()
		require_NoError(t, ncB.Flush())

		osiKeep := osiSnapshot
		rsiKeep := accA.addRespServiceImport(accB, inboxKeep, &osiKeep, false, nil, nil)
		accA.mu.RLock()
		keepInvalid := rsiKeep.invalid
		keepSe := rsiKeep.se
		oldTimerAfterKeep := oldSe.rtmr
		newTimerAfterKeep := newSe.rtmr
		accA.mu.RUnlock()
		require_False(t, keepInvalid)
		require_True(t, keepSe == newSe)
		require_True(t, oldTimerAfterKeep == nil)
		require_True(t, newTimerAfterKeep != nil)
		require_Equal(t, accA.NumPendingResponses("svc.late"), 1)
		require_Equal(t, accB.NumPendingReverseResponses(), 1)

		require_NoError(t, ncA.Publish(rsiKeep.from, []byte("late-ok")))
		require_NoError(t, ncA.Flush())
		msg, err := subKeep.NextMsg(2 * time.Second)
		require_NoError(t, err)
		require_Equal(t, string(msg.Data), "late-ok")
		require_Equal(t, accA.NumPendingAllResponses(), 0)
		require_Equal(t, accB.NumPendingReverseResponses(), 0)

		// Unanswered late-rebound request must also expire via the active export's timer.
		osiExpire := osiSnapshot
		_ = accA.addRespServiceImport(accB, inboxKeep, &osiExpire, false, nil, nil)
		require_Equal(t, accA.NumPendingResponses("svc.late"), 1)
		require_Equal(t, accB.NumPendingReverseResponses(), 1)
		checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
			if n := accA.NumPendingAllResponses(); n != 0 {
				return fmt.Errorf("expected late-rebound response to expire on A, got %d", n)
			}
			if n := accB.NumPendingReverseResponses(); n != 0 {
				return fmt.Errorf("expected 0 reverse responses on B after expiry, got %d", n)
			}
			return nil
		})

		// Phase 2: Export revoked after refresh. A late addRespServiceImport using a
		// pre-refresh snapshot (invalid == false, retired oldSe) must be rejected with
		// zero response or rrMap leaks and no reply routing.
		aClaimRevoke := jwt.NewAccountClaims(aPub)
		aClaimRevoke.Name = "A"
		aClaimRevoke.Tags.Add("late-revoke")
		revExport := &jwt.Export{
			Subject:           "svc.late",
			Type:              jwt.Service,
			TokenReq:          true,
			ResponseThreshold: 120 * time.Millisecond,
		}
		revExport.RevokeAt(bPub, time.Now().Add(time.Minute))
		aClaimRevoke.Exports.Add(revExport)
		updateJWT(encodeClaim(t, aClaimRevoke, aPub))

		inboxRevoke := nats.NewInbox()
		subRevoke, err := ncB.SubscribeSync(inboxRevoke)
		require_NoError(t, err)
		defer subRevoke.Unsubscribe()
		require_NoError(t, ncB.Flush())

		osiRevoke := osiSnapshot
		rsiRevoke := accA.addRespServiceImport(accB, inboxRevoke, &osiRevoke, false, nil, nil)
		accA.mu.RLock()
		revokeInvalid := rsiRevoke.invalid
		oldTimerAfterRevoke := oldSe.rtmr
		accA.mu.RUnlock()
		require_True(t, revokeInvalid)
		require_True(t, oldTimerAfterRevoke == nil)
		require_Equal(t, accA.NumPendingAllResponses(), 0)
		require_Equal(t, accB.NumPendingReverseResponses(), 0)

		require_NoError(t, ncA.Publish(rsiRevoke.from, []byte("should-drop-revoked")))
		require_NoError(t, ncA.Flush())
		require_NoError(t, ncB.Flush())
		if m, err := subRevoke.NextMsg(50 * time.Millisecond); err != nats.ErrTimeout {
			t.Fatalf("Expected reply for revoked export to be dropped, got msg=%v err=%v", m, err)
		}

		// Phase 3: Export removed after refresh. A late addRespServiceImport referencing
		// a retired export must be rejected with zero response or rrMap leaks.
		aClaimDrop := jwt.NewAccountClaims(aPub)
		aClaimDrop.Name = "A"
		aClaimDrop.Tags.Add("late-drop")
		updateJWT(encodeClaim(t, aClaimDrop, aPub))

		inboxDrop := nats.NewInbox()
		subDrop, err := ncB.SubscribeSync(inboxDrop)
		require_NoError(t, err)
		defer subDrop.Unsubscribe()
		require_NoError(t, ncB.Flush())

		osiDrop := osiSnapshot
		rsiDrop := accA.addRespServiceImport(accB, inboxDrop, &osiDrop, false, nil, nil)
		accA.mu.RLock()
		dropInvalid := rsiDrop.invalid
		oldTimerAfterDrop := oldSe.rtmr
		accA.mu.RUnlock()
		require_True(t, dropInvalid)
		require_True(t, oldTimerAfterDrop == nil)
		require_Equal(t, accA.NumPendingAllResponses(), 0)
		require_Equal(t, accB.NumPendingReverseResponses(), 0)

		require_NoError(t, ncA.Publish(rsiDrop.from, []byte("should-drop-removed")))
		require_NoError(t, ncA.Flush())
		require_NoError(t, ncB.Flush())
		if m, err := subDrop.NextMsg(50 * time.Millisecond); err != nats.ErrTimeout {
			t.Fatalf("Expected reply for removed export to be dropped, got msg=%v err=%v", m, err)
		}

		// Phase 4: Export response type changed (Singleton -> Streamed) after refresh.
		aClaimStream := jwt.NewAccountClaims(aPub)
		aClaimStream.Name = "A"
		aClaimStream.Tags.Add("late-stream")
		aClaimStream.Exports.Add(&jwt.Export{
			Subject:           "svc.late",
			Type:              jwt.Service,
			TokenReq:          true,
			ResponseType:      jwt.ResponseTypeStream,
			ResponseThreshold: 120 * time.Millisecond,
		})
		updateJWT(encodeClaim(t, aClaimStream, aPub))

		osiRT := osiSnapshot
		rsiRT := accA.addRespServiceImport(accB, inboxDrop, &osiRT, false, nil, nil)
		require_True(t, rsiRT.invalid)
		require_Equal(t, accA.NumPendingAllResponses(), 0)
		require_Equal(t, accB.NumPendingReverseResponses(), 0)
	})

	t.Run("RepeatedRefreshesPreserveElapsedResponseLifetime", func(t *testing.T) {
		const thresh = 180 * time.Millisecond

		s, _, aPub, _, bPub, ncA, ncB, _, updateJWT := setup(t,
			jwt.Exports{
				&jwt.Export{
					Subject:           "svc.ttl",
					Type:              jwt.Service,
					ResponseThreshold: thresh,
				},
			},
			func(aPub, _ string) jwt.Imports {
				return jwt.Imports{
					&jwt.Import{
						Subject: "svc.ttl",
						Type:    jwt.Service,
						Account: aPub,
					},
				}
			},
		)

		accA, err := s.LookupAccount(aPub)
		require_NoError(t, err)
		accB, err := s.LookupAccount(bPub)
		require_NoError(t, err)

		reqCh := make(chan *nats.Msg, 4)
		_, err = ncA.Subscribe("svc.ttl", func(m *nats.Msg) {
			reqCh <- m
		})
		require_NoError(t, err)
		require_NoError(t, ncA.Flush())

		refreshA := func(tag string, rt time.Duration) {
			aClaim := jwt.NewAccountClaims(aPub)
			aClaim.Name = "A"
			aClaim.Tags.Add(tag)
			aClaim.Exports.Add(&jwt.Export{
				Subject:           "svc.ttl",
				Type:              jwt.Service,
				ResponseThreshold: rt,
			})
			updateJWT(encodeClaim(t, aClaim, aPub))
		}

		// Phase 1: Repeated high-frequency JWT refreshes faster than ResponseThreshold
		// must NOT keep an unanswered response alive indefinitely.
		inbox1 := nats.NewInbox()
		sub1, err := ncB.SubscribeSync(inbox1)
		require_NoError(t, err)
		defer sub1.Unsubscribe()
		require_NoError(t, ncB.PublishRequest("svc.ttl", inbox1, []byte("req1")))
		require_NoError(t, ncB.Flush())

		var m1 *nats.Msg
		select {
		case m1 = <-reqCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("Timed out waiting for req1")
		}
		require_Equal(t, accA.NumPendingResponses("svc.ttl"), 1)
		require_Equal(t, accB.NumPendingReverseResponses(), 1)

		expired := false
		deadline := time.Now().Add(4 * thresh)
		for i := 1; time.Now().Before(deadline); i++ {
			time.Sleep(25 * time.Millisecond)
			refreshA(fmt.Sprintf("freq-%d", i), thresh)
			if accA.NumPendingAllResponses() == 0 && accB.NumPendingReverseResponses() == 0 {
				expired = true
				break
			}
		}
		if !expired {
			t.Fatalf("Expected in-flight response to expire despite repeated refreshes (pendingA=%d reverseB=%d)",
				accA.NumPendingAllResponses(), accB.NumPendingReverseResponses())
		}

		// Late reply after expiry must be dropped.
		require_NoError(t, m1.Respond([]byte("too-late")))
		require_NoError(t, ncA.Flush())
		require_NoError(t, ncB.Flush())
		if msg, err := sub1.NextMsg(50 * time.Millisecond); err != nats.ErrTimeout {
			t.Fatalf("Expected late reply after expiry to be dropped, got msg=%v err=%v", msg, err)
		}

		// Phase 2: A single refresh near the threshold must arm the new export's timer
		// for only the remaining lifetime rather than another full ResponseThreshold.
		const longThresh = 600 * time.Millisecond
		refreshA("long-thresh", longThresh)

		inbox2 := nats.NewInbox()
		sub2, err := ncB.SubscribeSync(inbox2)
		require_NoError(t, err)
		defer sub2.Unsubscribe()
		require_NoError(t, ncB.PublishRequest("svc.ttl", inbox2, []byte("req2")))
		require_NoError(t, ncB.Flush())

		select {
		case <-reqCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("Timed out waiting for req2")
		}
		require_Equal(t, accA.NumPendingResponses("svc.ttl"), 1)

		// Age si.ts so only ~60ms remain out of the 600ms threshold, then refresh once.
		accA.mu.Lock()
		for _, si := range accA.exports.responses {
			si.ts = time.Now().Add(-(longThresh - 60*time.Millisecond)).UnixNano()
		}
		accA.mu.Unlock()

		refreshA("near-expiry", longThresh)
		checkFor(t, 350*time.Millisecond, 15*time.Millisecond, func() error {
			if n := accA.NumPendingAllResponses(); n != 0 {
				return fmt.Errorf("expected response to expire on remaining lifetime (< %v), got %d pending", longThresh, n)
			}
			if n := accB.NumPendingReverseResponses(); n != 0 {
				return fmt.Errorf("expected 0 reverse responses on B after remaining-lifetime expiry, got %d", n)
			}
			return nil
		})

		// Phase 3: An already-overdue response is expired synchronously during reconciliation.
		inbox3 := nats.NewInbox()
		sub3, err := ncB.SubscribeSync(inbox3)
		require_NoError(t, err)
		defer sub3.Unsubscribe()
		require_NoError(t, ncB.PublishRequest("svc.ttl", inbox3, []byte("req3")))
		require_NoError(t, ncB.Flush())

		select {
		case <-reqCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("Timed out waiting for req3")
		}
		require_Equal(t, accA.NumPendingResponses("svc.ttl"), 1)

		accA.mu.Lock()
		for _, si := range accA.exports.responses {
			si.ts = time.Now().Add(-(longThresh + 50*time.Millisecond)).UnixNano()
		}
		accA.mu.Unlock()

		refreshA("overdue-reconcile", longThresh)
		require_Equal(t, accA.NumPendingAllResponses(), 0)
		require_Equal(t, accB.NumPendingReverseResponses(), 0)
	})
}

func TestJWTServiceExportConcurrentRefreshRace(t *testing.T) {
	sKp, sPub := createKey(t)
	sClaim := jwt.NewAccountClaims(sPub)
	sClaim.Name = "SYS"
	sJWT := encodeClaim(t, sClaim, sPub)

	aKp, aPub := createKey(t)
	buildAJWT := func(iter int) (string, error) {
		aClaim := jwt.NewAccountClaims(aPub)
		aClaim.Name = "A"
		aClaim.Tags.Add(fmt.Sprintf("iter-%d", iter))
		raceThresh := 2 * time.Second
		probeThresh := 10 * time.Millisecond
		if iter%2 == 1 {
			raceThresh = 3 * time.Second
			probeThresh = 20 * time.Millisecond
		}
		aClaim.Exports.Add(
			&jwt.Export{
				Subject:           "svc.race",
				Type:              jwt.Service,
				ResponseType:      jwt.ResponseTypeSingleton,
				ResponseThreshold: raceThresh,
			},
			&jwt.Export{
				Subject:           "svc.thresh.race",
				Type:              jwt.Service,
				ResponseType:      jwt.ResponseTypeSingleton,
				ResponseThreshold: probeThresh,
			},
		)
		if iter%2 == 1 {
			aClaim.Exports.Add(&jwt.Export{
				Subject: "svc.extra",
				Type:    jwt.Service,
			})
		}
		return aClaim.Encode(oKp)
	}

	bKp, bPub := createKey(t)
	bClaim := jwt.NewAccountClaims(bPub)
	bClaim.Name = "B"
	bClaim.Imports.Add(
		&jwt.Import{
			Subject: "svc.race",
			Type:    jwt.Service,
			Account: aPub,
		},
		&jwt.Import{
			Subject: "svc.thresh.race",
			Type:    jwt.Service,
			Account: aPub,
		},
	)
	bJWT := encodeClaim(t, bClaim, bPub)

	conf := createConfFile(t, []byte(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: {
			type: full
			dir: '%s'
		}
		resolver_preload: {
			%s: "%s"
		}
	`, ojwt, sPub, t.TempDir(), sPub, sJWT)))

	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()

	sc := natsConnect(t, s.ClientURL(), createUserCreds(t, s, sKp))
	defer sc.Close()

	pushJWT := func(j string) error {
		resp, err := sc.Request("$SYS.REQ.CLAIMS.UPDATE", []byte(j), 2*time.Second)
		if err != nil {
			return err
		}
		var res struct {
			Error *ApiError `json:"error"`
		}
		if err := json.Unmarshal(resp.Data, &res); err != nil {
			return err
		}
		if res.Error != nil {
			return fmt.Errorf("claims update error: %+v", res.Error)
		}
		return nil
	}

	aJWT0, err := buildAJWT(0)
	require_NoError(t, err)
	require_NoError(t, pushJWT(aJWT0))
	require_NoError(t, pushJWT(bJWT))

	ncA := natsConnect(t, s.ClientURL(), createUserCreds(t, s, aKp))
	defer ncA.Close()
	_, err = ncA.Subscribe("svc.race", func(m *nats.Msg) {
		_ = m.Respond(m.Data)
	})
	require_NoError(t, err)
	// Subscribe to svc.thresh.race without replying so checkExpiredResponses fires
	// concurrently with JWT ResponseThreshold updates under -race.
	_, err = ncA.Subscribe("svc.thresh.race", func(m *nats.Msg) {})
	require_NoError(t, err)
	require_NoError(t, ncA.Flush())

	probeConn := natsConnect(t, s.ClientURL(), createUserCreds(t, s, bKp))
	defer probeConn.Close()
	probeInbox := nats.NewInbox()
	probeSub, err := probeConn.SubscribeSync(probeInbox)
	require_NoError(t, err)
	defer probeSub.Unsubscribe()
	require_NoError(t, probeConn.Flush())

	const (
		numWorkers = 8
		reqsPerWkr = 250
	)
	clients := make([]*nats.Conn, numWorkers)
	for i := range clients {
		clients[i] = natsConnect(t, s.ClientURL(), createUserCreds(t, s, bKp))
		defer clients[i].Close()
	}

	stopRefresh := make(chan struct{})
	var refreshCount atomic.Int64
	var refreshErr atomic.Value
	var refreshWG sync.WaitGroup
	refreshWG.Add(1)
	go func() {
		defer refreshWG.Done()
		for i := 1; ; i++ {
			select {
			case <-stopRefresh:
				return
			default:
			}
			j, err := buildAJWT(i)
			if err != nil {
				refreshErr.Store(err)
				return
			}
			if err := pushJWT(j); err != nil {
				refreshErr.Store(err)
				return
			}
			refreshCount.Add(1)
		}
	}()

	refreshWG.Add(1)
	go func() {
		defer refreshWG.Done()
		for {
			select {
			case <-stopRefresh:
				return
			default:
			}
			_ = probeConn.PublishRequest("svc.thresh.race", probeInbox, []byte("probe"))
			time.Sleep(2 * time.Millisecond)
		}
	}()

	errCh := make(chan error, numWorkers)
	var reqWG sync.WaitGroup
	for w := 0; w < numWorkers; w++ {
		reqWG.Add(1)
		go func(id int, nc *nats.Conn) {
			defer reqWG.Done()
			for i := 0; i < reqsPerWkr; i++ {
				payload := fmt.Sprintf("w%d-r%d", id, i)
				resp, err := nc.Request("svc.race", []byte(payload), 2*time.Second)
				if err != nil {
					errCh <- fmt.Errorf("worker %d req %d failed: %w", id, i, err)
					return
				}
				if string(resp.Data) != payload {
					errCh <- fmt.Errorf("worker %d req %d payload mismatch: got %q want %q", id, i, string(resp.Data), payload)
					return
				}
			}
		}(w, clients[w])
	}

	reqWG.Wait()
	close(stopRefresh)
	refreshWG.Wait()

	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if v := refreshErr.Load(); v != nil {
		t.Fatalf("JWT refresh failed: %v", v)
	}
	if refreshCount.Load() == 0 {
		t.Fatalf("Expected at least one JWT refresh during concurrent requests")
	}

	accA, err := s.LookupAccount(aPub)
	require_NoError(t, err)
	accB, err := s.LookupAccount(bPub)
	require_NoError(t, err)
	checkFor(t, 2*time.Second, 10*time.Millisecond, func() error {
		if n := accA.NumPendingAllResponses(); n != 0 {
			return fmt.Errorf("expected 0 pending responses on A, got %d", n)
		}
		if n := accB.NumPendingReverseResponses(); n != 0 {
			return fmt.Errorf("expected 0 pending reverse responses on B, got %d", n)
		}
		return nil
	})
}
