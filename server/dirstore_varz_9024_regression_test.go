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
	"strings"
	"testing"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
)

// R10 (regression in 9024 from c39c2802; low, unusual setup): with a symlinked shard dir, saveIfNewer now
// succeeds and Hash() covers the JWT, but Pack and Reload (filepath.Walk) skip the link, so peers merging the
// pack never converge. Base refused this in saveIfNewer (the server's write path), though base SaveAcc already
// had the same mismatch.
func TestDirJWTStoreShardedSymlinkedShardDirHashMatchesPack(t *testing.T) {
	kp, err := nkeys.CreateAccount()
	require_NoError(t, err)
	pub, err := kp.PublicKey()
	require_NoError(t, err)
	theJWT, err := jwt.NewAccountClaims(pub).Encode(kp)
	require_NoError(t, err)

	dir, outside := t.TempDir(), t.TempDir()
	s1, err := NewExpiringDirJWTStore(dir, true, true, NoDelete, 0, 0, true, 0, nil)
	require_NoError(t, err)
	defer s1.Close()
	shard := filepath.Dir(s1.pathForKey(pub))
	require_NoError(t, os.Symlink(outside, shard))

	if err := s1.saveIfNewer(pub, theJWT); err != nil {
		// Refusing the symlinked shard dir is consistent too.
		t.Logf("saveIfNewer refused the symlinked shard dir: %v", err)
		return
	}
	require_True(t, s1.Hash() != [32]byte{})

	s2, err := NewExpiringDirJWTStore(t.TempDir(), true, true, NoDelete, 0, 0, true, 0, nil)
	require_NoError(t, err)
	defer s2.Close()
	pack, err := s1.Pack(-1)
	require_NoError(t, err)
	require_NoError(t, s2.Merge(pack))
	// A peer that merges the pack has the same JWTs, so the same hash.
	require_True(t, s2.Hash() == s1.Hash())

	// And the JWT is still covered by the hash after the store re-indexes the directory.
	h := s1.Hash()
	require_NoError(t, s1.Reload())
	require_True(t, s1.Hash() == h)
}

// R11 (regression in 9024 from 61f12b15; cosmetic, new field): varz allowed_algorithms canonicalizes Ed25519
// spellings without de-duplicating them, so ["ed25519", "ED25519"] lists ed25519 twice.
func TestMonitorVarzAlgorithmsDedup(t *testing.T) {
	for _, test := range []struct {
		name, allowed, want string
	}{
		{name: "ed25519 in two cases", allowed: `["ed25519", "ED25519"]`, want: "ed25519,ed25519-nkey"},
		{name: "ed25519-nkey in two cases", allowed: `["ed25519-nkey", "ED25519-NKEY"]`, want: "ed25519-nkey"},
	} {
		t.Run(test.name, func(t *testing.T) {
			conf := createConfFile(t, fmt.Appendf(nil, "listen: 127.0.0.1:-1\nallowed_algorithms: %s\n", test.allowed))
			s, _ := RunServerWithConfig(conf)
			defer s.Shutdown()
			v, err := s.Varz(nil)
			require_NoError(t, err)
			require_Equal(t, strings.Join(v.AllowedAlgorithms, ","), test.want)
		})
	}
}
