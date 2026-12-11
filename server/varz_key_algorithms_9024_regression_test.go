// Copyright 2026 The NATS Authors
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

// Regressions introduced by PR 9024 (pass on main, fail on the PR), found in the follow-up probes. Each test asserts the correct
// behaviour, so it fails while the issue is present.

package server

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
)

// r9024bKeyAlgorithms reads Varz.KeyAlgorithms by reflection, so this file compiles
// on main where the field doesn't exist (the test is skipped there).
func r9024bKeyAlgorithms(t *testing.T, v *Varz) []string {
	t.Helper()
	f := reflect.ValueOf(v).Elem().FieldByName("KeyAlgorithms")
	if !f.IsValid() {
		t.Skip("Varz.KeyAlgorithms doesn't exist on this tree (N/A)")
	}
	return f.Interface().([]string)
}

// R13 (regression in 9024, new field; low, monitoring only): varz key_algorithms omits a strict operator's
// identity-key algorithm, which processTrustedKeys leaves out of trustedKeyMap, although accepting its
// accounts still requires it. allowed_algorithms copied from key_algorithms then rejects the operator.
// strict-signing-key operator whose identity key is ML-DSA-87 and whose only
// signing key is ML-DSA-44. Acceptance of accounts it signs still requires the identity
// key's algorithm (resolveOperatorKeyWithTimeCheckLocked checks e.opSubjAlg/e.opJWTAlg),
// so varz key_algorithms should list ML-DSA-87, and a server whose allowed_algorithms is
// exactly that key_algorithms list should still accept the operator's accounts.
// "single": only the strict operator (the server key then happens to be ML-DSA-87).
// "two_ops": an ML-DSA-65 operator is listed first, so the server key is ML-DSA-65.
func TestMonitorVarzKeyAlgorithmsStrictOperatorIdentity(t *testing.T) {
	for _, mode := range []string{"single", "two_ops"} {
		t.Run(mode, func(t *testing.T) {
			opKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA87)
			opPub, _ := opKP.PublicKey()
			opSK, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
			opSKPub, _ := opSK.PublicKey()
			oc := jwt.NewOperatorClaims(opPub)
			oc.StrictSigningKeyUsage = true
			oc.SigningKeys.Add(opSKPub)
			opJWT, err := oc.Encode(opKP)
			require_NoError(t, err)
			ops := opJWT
			if mode == "two_ops" {
				op1KP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA65)
				op1Pub, _ := op1KP.PublicKey()
				op1JWT, err := jwt.NewOperatorClaims(op1Pub).Encode(op1KP)
				require_NoError(t, err)
				ops = fmt.Sprintf("[%s, %s]", op1JWT, opJWT)
			}
			aKP, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
			aPub, _ := aKP.PublicKey()
			aID, _ := aKP.ID()
			aJWT, err := jwt.NewAccountClaims(aPub).Encode(opSK)
			require_NoError(t, err)

			start := func(allowed string) (*Server, error) {
				conf := "listen: 127.0.0.1:-1\n"
				if allowed != _EMPTY_ {
					conf += "allowed_algorithms: " + allowed + "\n"
				}
				conf += fmt.Sprintf("operator: %s\nresolver: MEM\nresolver_preload: { %s: %s }\n", ops, aID, aJWT)
				opts, err := ProcessConfigFile(createConfFile(t, []byte(conf)))
				if err != nil {
					return nil, err
				}
				opts.NoLog, opts.NoSigs = true, true
				s, err := NewServer(opts)
				if err != nil {
					return nil, err
				}
				s.Start()
				return s, nil
			}
			s, err := start(_EMPTY_)
			require_NoError(t, err)
			_, err = s.LookupAccount(aID)
			require_NoError(t, err)
			v, err := s.Varz(nil)
			require_NoError(t, err)
			keyAlgs := r9024bKeyAlgorithms(t, v)
			s.Shutdown()
			t.Logf("server key %v, key_algorithms = %v", s.kp.Algorithm(), keyAlgs)

			var quoted []string
			for _, a := range keyAlgs {
				quoted = append(quoted, fmt.Sprintf("%q", a))
			}
			s2, err := start("[" + strings.Join(quoted, ", ") + "]")
			if err != nil {
				t.Errorf("allowed_algorithms = key_algorithms %v is rejected at startup: %v", keyAlgs, err)
			} else {
				defer s2.Shutdown()
				if _, err := s2.LookupAccount(aID); err != nil {
					t.Errorf("allowed_algorithms = key_algorithms %v rejects the strict operator's account: %v", keyAlgs, err)
				}
			}
			found := false
			for _, a := range keyAlgs {
				found = found || a == "ML-DSA-87"
			}
			if !found {
				t.Errorf("key_algorithms %v omits the strict operator identity key's ML-DSA-87", keyAlgs)
			}
		})
	}
}
