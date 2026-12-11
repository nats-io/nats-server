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

// Regressions introduced by PR 9024 (pass on main, fail on the PR).
// Each test asserts the correct behaviour, so it fails while the issue is present.

package server

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
)

// r9024v1Env holds an operator with an ML-DSA-44 identity key and an Ed25519 signing key,
// an Ed25519 signed exporter and an ML-DSA-44 signed importer of the exporter's "pub.>" stream.
type r9024v1Env struct {
	opFile         string
	opOld, opNew   nkeys.KeyPair
	sysID, sysJWT  string
	expKP, impKP   nkeys.KeyPair
	expPub, expJWT string
	impID, impJWT  string
	impAC          *jwt.AccountClaims
}

func r9024v1NewEnv(t *testing.T, js bool) *r9024v1Env {
	t.Helper()
	e := &r9024v1Env{}
	var err error
	e.opOld, err = nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
	require_NoError(t, err)
	opOldPub, _ := e.opOld.PublicKey()
	e.opNew, err = nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	opNewPub, _ := e.opNew.PublicKey()

	sysKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	sysPub, _ := sysKP.PublicKey()
	e.sysID, _ = sysKP.ID()

	oc := jwt.NewOperatorClaims(opNewPub)
	oc.Name = "OP"
	oc.SystemAccount = e.sysID
	oc.SigningKeys.Add(opOldPub)
	opJWT, err := oc.Encode(e.opNew)
	require_NoError(t, err)
	e.sysJWT, err = jwt.NewAccountClaims(sysPub).Encode(e.opNew)
	require_NoError(t, err)

	e.expKP, err = nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	e.expPub, _ = e.expKP.PublicKey()
	expAC := jwt.NewAccountClaims(e.expPub)
	expAC.Exports.Add(&jwt.Export{Subject: "pub.>", Type: jwt.Stream})
	e.expJWT, err = expAC.Encode(e.opOld)
	require_NoError(t, err)

	e.impKP, err = nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	impPub, _ := e.impKP.PublicKey()
	e.impID, _ = e.impKP.ID()
	e.impAC = jwt.NewAccountClaims(impPub)
	e.impAC.Imports.Add(&jwt.Import{Subject: "pub.>", Account: e.expPub, Type: jwt.Stream})
	if js {
		e.impAC.Limits.JetStreamLimits.DiskStorage = -1
		e.impAC.Limits.JetStreamLimits.MemoryStorage = -1
	}
	e.impJWT, err = e.impAC.Encode(e.opNew)
	require_NoError(t, err)

	e.opFile = filepath.Join(t.TempDir(), "op.jwt")
	require_NoError(t, os.WriteFile(e.opFile, []byte(opJWT), 0600))
	return e
}

// writeConf writes a server config using a full resolver in resolverDir, with extra lines added.
func (e *r9024v1Env) writeConf(t *testing.T, conf string, port int, resolverDir, algsLine, extra string) {
	t.Helper()
	cfg := fmt.Sprintf(`
		port: %d
		%s
		operator: %q
		%s
		resolver: {
			type: full
			dir: %q
		}
		resolver_preload: {
			%s: %s
			%s: %s
			%s: %s
		}
	`, port, algsLine, e.opFile, extra, resolverDir, e.sysID, e.sysJWT, e.expPub, e.expJWT, e.impID, e.impJWT)
	require_NoError(t, os.WriteFile(conf, []byte(cfg), 0600))
}

// R9 (regression in 9024 from 61f12b15; needs -race; low-medium): varz reads opts.AllowedAlgorithms while a
// reload sorts the live slice in place (imposeOrder) without the server lock. The root cause, imposeOrder
// sorting live option slices, already races on base for other fields; sorting copies would fix both.
func TestMonitorVarzAllowedAlgorithmsReloadRace(t *testing.T) {
	for i := 0; i < 10; i++ {
		e := r9024v1NewEnv(t, false)
		conf := filepath.Join(t.TempDir(), "srv.conf")
		e.writeConf(t, conf, -1, t.TempDir(), `allowed_algorithms: ["ed25519-nkey", "ML-DSA-65", "ML-DSA-44"]`, _EMPTY_)
		s, _ := RunServerWithConfig(conf)
		var stop atomic.Bool
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				_, _ = s.Varz(nil)
			}
		}()
		time.Sleep(5 * time.Millisecond)
		clone := s.getOpts().Clone()
		clone.TrustedKeys = nil
		require_NoError(t, s.ReloadOptions(clone))
		stop.Store(true)
		wg.Wait()
		s.Shutdown()
	}
}
