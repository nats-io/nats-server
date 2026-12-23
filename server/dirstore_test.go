// Copyright 2012-2026 The NATS Authors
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
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
)

var (
	one, two, three, four  = "", "", "", ""
	jwt1, jwt2, jwt3, jwt4 = "", "", "", ""
	op                     nkeys.KeyPair
)

func init() {
	op, _ = nkeys.CreateOperator()

	nkone, _ := nkeys.CreateAccount()
	pub, _ := nkone.PublicKey()
	one, _ = nkone.ID()
	ac := jwt.NewAccountClaims(pub)
	jwt1, _ = ac.Encode(op)

	nktwo, _ := nkeys.CreateAccount()
	pub, _ = nktwo.PublicKey()
	two, _ = nktwo.ID()
	ac = jwt.NewAccountClaims(pub)
	jwt2, _ = ac.Encode(op)

	nkthree, _ := nkeys.CreateAccount()
	pub, _ = nkthree.PublicKey()
	three, _ = nkthree.ID()
	ac = jwt.NewAccountClaims(pub)
	jwt3, _ = ac.Encode(op)

	nkfour, _ := nkeys.CreateAccount()
	pub, _ = nkfour.PublicKey()
	four, _ = nkfour.ID()
	ac = jwt.NewAccountClaims(pub)
	jwt4, _ = ac.Encode(op)
}

func TestShardedDirStoreWriteAndReadonly(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	store, err := NewDirJWTStore(dir, true, false)
	require_NoError(t, err)

	expected := map[string]string{
		one:   "alpha",
		two:   "beta",
		three: "gamma",
		four:  "delta",
	}

	for k, v := range expected {
		store.SaveAcc(k, v)
	}

	for k, v := range expected {
		got, err := store.LoadAcc(k)
		require_NoError(t, err)
		require_Equal(t, v, got)
	}

	got, err := store.LoadAcc("random")
	require_Error(t, err)
	require_Equal(t, "", got)

	got, err = store.LoadAcc("")
	require_Error(t, err)
	require_Equal(t, "", got)

	err = store.SaveAcc("", "onetwothree")
	require_Error(t, err)
	store.Close()

	// re-use the folder for readonly mode
	store, err = NewImmutableDirJWTStore(dir, true)
	require_NoError(t, err)

	require_True(t, store.IsReadOnly())

	err = store.SaveAcc("five", "omega")
	require_Error(t, err)

	for k, v := range expected {
		got, err := store.LoadAcc(k)
		require_NoError(t, err)
		require_Equal(t, v, got)
	}
	store.Close()
}

func TestUnshardedDirStoreWriteAndReadonly(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	store, err := NewDirJWTStore(dir, false, false)
	require_NoError(t, err)

	expected := map[string]string{
		one:   "alpha",
		two:   "beta",
		three: "gamma",
		four:  "delta",
	}

	require_False(t, store.IsReadOnly())

	for k, v := range expected {
		store.SaveAcc(k, v)
	}

	for k, v := range expected {
		got, err := store.LoadAcc(k)
		require_NoError(t, err)
		require_Equal(t, v, got)
	}

	got, err := store.LoadAcc("random")
	require_Error(t, err)
	require_Equal(t, "", got)

	got, err = store.LoadAcc("")
	require_Error(t, err)
	require_Equal(t, "", got)

	err = store.SaveAcc("", "onetwothree")
	require_Error(t, err)
	store.Close()

	// re-use the folder for readonly mode
	store, err = NewImmutableDirJWTStore(dir, false)
	require_NoError(t, err)

	require_True(t, store.IsReadOnly())

	err = store.SaveAcc("five", "omega")
	require_Error(t, err)

	for k, v := range expected {
		got, err := store.LoadAcc(k)
		require_NoError(t, err)
		require_Equal(t, v, got)
	}
	store.Close()
}

func TestNoCreateRequiresDir(t *testing.T) {
	t.Parallel()
	_, err := NewDirJWTStore("/a/b/c", true, false)
	require_Error(t, err)
}

func TestCreateMakesDir(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	fullPath := filepath.Join(dir, "a/b")

	_, err := os.Stat(fullPath)
	require_Error(t, err)
	require_True(t, os.IsNotExist(err))

	s, err := NewDirJWTStore(fullPath, false, true)
	require_NoError(t, err)
	s.Close()

	_, err = os.Stat(fullPath)
	require_NoError(t, err)
}

func TestDirStoreInaccessibleParent(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("directory permission bits do not block traversal on Windows")
	}
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory permission checks")
	}
	t.Parallel()

	dir := t.TempDir()
	parent := filepath.Join(dir, "parent")
	require_NoError(t, os.Mkdir(parent, 0o755))
	child := filepath.Join(parent, "child")
	require_NoError(t, os.Mkdir(child, 0o755))

	// Remove the search bit on the parent so stat of child returns EACCES
	// rather than IsNotExist. Previously this panicked with a nil pointer
	// dereference instead of returning an error.
	require_NoError(t, os.Chmod(parent, 0o000))
	t.Cleanup(func() { os.Chmod(parent, 0o755) })

	_, err := NewDirJWTStore(child, false, true)
	require_Error(t, err)
}

func TestShardedDirStorePackMerge(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	dir2 := t.TempDir()
	dir3 := t.TempDir()

	store, err := NewDirJWTStore(dir, true, false)
	require_NoError(t, err)

	expected := map[string]string{
		one:   "alpha",
		two:   "beta",
		three: "gamma",
		four:  "delta",
	}

	require_False(t, store.IsReadOnly())

	for k, v := range expected {
		store.SaveAcc(k, v)
	}

	for k, v := range expected {
		got, err := store.LoadAcc(k)
		require_NoError(t, err)
		require_Equal(t, v, got)
	}

	got, err := store.LoadAcc("random")
	require_Error(t, err)
	require_Equal(t, "", got)

	pack, err := store.Pack(-1)
	require_NoError(t, err)

	inc, err := NewDirJWTStore(dir2, true, false)
	require_NoError(t, err)

	inc.Merge(pack)

	for k, v := range expected {
		got, err := inc.LoadAcc(k)
		require_NoError(t, err)
		require_Equal(t, v, got)
	}

	got, err = inc.LoadAcc("random")
	require_Error(t, err)
	require_Equal(t, "", got)

	limitedPack, err := inc.Pack(1)
	require_NoError(t, err)

	limited, err := NewDirJWTStore(dir3, true, false)

	require_NoError(t, err)

	limited.Merge(limitedPack)

	count := 0
	for k, v := range expected {
		got, err := limited.LoadAcc(k)
		if err == nil {
			count++
			require_Equal(t, v, got)
		}
	}

	require_Len(t, 1, count)

	got, err = inc.LoadAcc("random")
	require_Error(t, err)
	require_Equal(t, "", got)
}

func TestShardedToUnsharedDirStorePackMerge(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	dir2 := t.TempDir()

	store, err := NewDirJWTStore(dir, true, false)
	require_NoError(t, err)

	expected := map[string]string{
		one:   "alpha",
		two:   "beta",
		three: "gamma",
		four:  "delta",
	}

	require_False(t, store.IsReadOnly())

	for k, v := range expected {
		store.SaveAcc(k, v)
	}

	for k, v := range expected {
		got, err := store.LoadAcc(k)
		require_NoError(t, err)
		require_Equal(t, v, got)
	}

	got, err := store.LoadAcc("random")
	require_Error(t, err)
	require_Equal(t, "", got)

	pack, err := store.Pack(-1)
	require_NoError(t, err)

	inc, err := NewDirJWTStore(dir2, false, false)
	require_NoError(t, err)

	inc.Merge(pack)

	for k, v := range expected {
		got, err := inc.LoadAcc(k)
		require_NoError(t, err)
		require_Equal(t, v, got)
	}

	got, err = inc.LoadAcc("random")
	require_Error(t, err)
	require_Equal(t, "", got)

	err = store.Merge("foo")
	require_Error(t, err)

	err = store.Merge("") // will skip it
	require_NoError(t, err)

	err = store.Merge("a|something") // should fail on a for sharding
	require_Error(t, err)
}

func TestMergeOnlyOnNewer(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	dirStore, err := NewDirJWTStore(dir, true, false)
	require_NoError(t, err)

	accountKey, err := nkeys.CreateAccount()
	require_NoError(t, err)

	pubKey, err := accountKey.PublicKey()
	require_NoError(t, err)

	account := jwt.NewAccountClaims(pubKey)
	account.Name = "old"
	olderJWT, err := account.Encode(accountKey)
	require_NoError(t, err)

	time.Sleep(2 * time.Second)

	account.Name = "new"
	newerJWT, err := account.Encode(accountKey)
	require_NoError(t, err)

	// Should work
	err = dirStore.SaveAcc(pubKey, olderJWT)
	require_NoError(t, err)
	fromStore, err := dirStore.LoadAcc(pubKey)
	require_NoError(t, err)
	require_Equal(t, olderJWT, fromStore)

	// should replace
	err = dirStore.saveIfNewer(pubKey, newerJWT)
	require_NoError(t, err)
	fromStore, err = dirStore.LoadAcc(pubKey)
	require_NoError(t, err)
	require_Equal(t, newerJWT, fromStore)

	// should fail
	err = dirStore.saveIfNewer(pubKey, olderJWT)
	require_NoError(t, err)
	fromStore, err = dirStore.LoadAcc(pubKey)
	require_NoError(t, err)
	require_Equal(t, newerJWT, fromStore)
}

func TestDirStoreSaveIfNewerThroughSymlink(t *testing.T) {
	t.Parallel()
	dir, outside := t.TempDir(), t.TempDir()

	dirStore, err := NewDirJWTStore(dir, false, false)
	require_NoError(t, err)
	defer dirStore.Close()

	accountKey, err := nkeys.CreateAccount()
	require_NoError(t, err)
	pubKey, err := accountKey.PublicKey()
	require_NoError(t, err)

	account := jwt.NewAccountClaims(pubKey)
	olderJWT, err := account.Encode(accountKey)
	require_NoError(t, err)
	time.Sleep(time.Second)
	newerJWT, err := account.Encode(accountKey)
	require_NoError(t, err)

	// The JWT file links to a file outside the store directory.
	target := filepath.Join(outside, pubKey+fileExtension)
	require_NoError(t, os.WriteFile(target, []byte(olderJWT), defaultFilePerms))
	require_NoError(t, os.Symlink(target, dirStore.pathForKey(pubKey)))
	fromStore, err := dirStore.LoadAcc(pubKey)
	require_NoError(t, err)
	require_Equal(t, fromStore, olderJWT)

	require_NoError(t, dirStore.saveIfNewer(pubKey, newerJWT))
	fromStore, err = dirStore.LoadAcc(pubKey)
	require_NoError(t, err)
	require_Equal(t, fromStore, newerJWT)

	// The file it links to is updated, and the link stays.
	fromTarget, err := os.ReadFile(target)
	require_NoError(t, err)
	require_Equal(t, string(fromTarget), newerJWT)
	info, err := os.Lstat(dirStore.pathForKey(pubKey))
	require_NoError(t, err)
	require_True(t, info.Mode()&os.ModeSymlink != 0)
}

func TestDirStoreWritesReplaceFile(t *testing.T) {
	dir := t.TempDir()
	store, err := NewExpiringDirJWTStore(dir, false, true, RenameDeleted, 0, 0, true, 0, nil)
	require_NoError(t, err)
	defer store.Close()
	accKey, err := nkeys.CreateAccount()
	require_NoError(t, err)
	pubKey, err := accKey.PublicKey()
	require_NoError(t, err)
	path := filepath.Join(dir, pubKey+fileExtension)

	stat := func(path string) os.FileInfo {
		t.Helper()
		info, err := os.Stat(path)
		require_NoError(t, err)
		return info
	}
	// Overwriting in place would leave a torn file on a crash.
	createTestAccount(t, store, 0, accKey)
	before := stat(path)
	account := jwt.NewAccountClaims(pubKey)
	account.Name = "updated"
	update, err := account.Encode(accKey)
	require_NoError(t, err)
	require_NoError(t, store.SaveAcc(pubKey, update))
	require_False(t, os.SameFile(before, stat(path)))

	now := time.Now().Unix()
	require_NoError(t, store.delete(pubKey, now, nil))
	before = stat(path + deletedSuffix)
	require_NoError(t, store.delete(pubKey, now+1, nil))
	require_False(t, os.SameFile(before, stat(path+deletedSuffix)))

	entries, err := os.ReadDir(dir)
	require_NoError(t, err)
	require_Len(t, len(entries), 1)
}

func TestDirStoreMergeTieBreak(t *testing.T) {
	accKey, err := nkeys.CreateAccount()
	require_NoError(t, err)
	pubKey, err := accKey.PublicKey()
	require_NoError(t, err)

	// Two different JWTs issued in the same second.
	var jwt1, jwt2 string
	for {
		claim := jwt.NewAccountClaims(pubKey)
		jwt1, err = claim.Encode(accKey)
		require_NoError(t, err)
		claim.Tags.Add("other")
		jwt2, err = claim.Encode(accKey)
		require_NoError(t, err)
		c1, err := jwt.DecodeGenericWithKey(jwt1, pubKey)
		require_NoError(t, err)
		c2, err := jwt.DecodeGenericWithKey(jwt2, pubKey)
		require_NoError(t, err)
		if c1.IssuedAt == c2.IssuedAt {
			break
		}
	}

	// Each store merges the other's JWT, both must keep the same one.
	a, err := NewExpiringDirJWTStore(t.TempDir(), false, true, NoDelete, 0, 0, true, 0, nil)
	require_NoError(t, err)
	defer a.Close()
	b, err := NewExpiringDirJWTStore(t.TempDir(), false, true, NoDelete, 0, 0, true, 0, nil)
	require_NoError(t, err)
	defer b.Close()
	require_NoError(t, a.SaveAcc(pubKey, jwt1))
	require_NoError(t, b.SaveAcc(pubKey, jwt2))
	require_NoError(t, a.Merge(fmt.Sprintf("%s|%s", pubKey, jwt2)))
	require_NoError(t, b.Merge(fmt.Sprintf("%s|%s", pubKey, jwt1)))
	fromA, err := a.LoadAcc(pubKey)
	require_NoError(t, err)
	fromB, err := b.LoadAcc(pubKey)
	require_NoError(t, err)
	require_Equal(t, fromA, fromB)
}

func createTestAccount(t *testing.T, dirStore *DirJWTStore, expSec int, accKey nkeys.KeyPair) string {
	t.Helper()
	pubKey, err := accKey.PublicKey()
	require_NoError(t, err)
	account := jwt.NewAccountClaims(pubKey)
	if expSec > 0 {
		account.Expires = time.Now().Round(time.Second).Add(time.Second * time.Duration(expSec)).Unix()
	}
	jwt, err := account.Encode(accKey)
	require_NoError(t, err)
	err = dirStore.SaveAcc(pubKey, jwt)
	require_NoError(t, err)
	return jwt
}

func assertStoreSize(t *testing.T, dirStore *DirJWTStore, length int) {
	t.Helper()
	// Count actual JWT files recursively. In shard mode files are nested in
	// subdirectories named by the key's last two characters, so a plain
	// os.ReadDir of the top-level directory would miscount when two keys share
	// the same shard suffix.
	var fileCnt int
	err := filepath.Walk(dirStore.directory, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() && strings.HasSuffix(path, fileExtension) {
			fileCnt++
		}
		return nil
	})
	require_NoError(t, err)
	require_Len(t, fileCnt, length)
	dirStore.Lock()
	require_Len(t, len(dirStore.expiration.idx), length)
	require_Len(t, dirStore.expiration.lru.Len(), length)
	require_Len(t, len(dirStore.expiration.heap), length)
	dirStore.Unlock()
}

func TestExpiration(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	dirStore, err := NewExpiringDirJWTStore(dir, false, false, NoDelete, time.Millisecond*50, 10, true, 0, nil)
	require_NoError(t, err)
	defer dirStore.Close()

	account := func(expSec int) {
		accountKey, err := nkeys.CreateAccount()
		require_NoError(t, err)
		createTestAccount(t, dirStore, expSec, accountKey)
	}

	hBegin := dirStore.Hash()
	account(100)
	hNoExp := dirStore.Hash()
	require_NotEqual(t, hBegin, hNoExp)
	account(1)
	nh2 := dirStore.Hash()
	require_NotEqual(t, hNoExp, nh2)
	assertStoreSize(t, dirStore, 2)

	failAt := time.Now().Add(4 * time.Second)
	for time.Now().Before(failAt) {
		time.Sleep(100 * time.Millisecond)
		f, err := os.ReadDir(dir)
		require_NoError(t, err)
		if len(f) == 1 {
			lh := dirStore.Hash()
			require_Equal(t, string(hNoExp[:]), string(lh[:]))
			return
		}
	}
	t.Fatalf("Waited more than 4 seconds for the file with expiration 1 second to expire")
}

func TestLimit(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	dirStore, err := NewExpiringDirJWTStore(dir, false, false, NoDelete, time.Millisecond*100, 5, true, 0, nil)
	require_NoError(t, err)
	defer dirStore.Close()

	account := func(expSec int) {
		accountKey, err := nkeys.CreateAccount()
		require_NoError(t, err)
		createTestAccount(t, dirStore, expSec, accountKey)
	}

	h := dirStore.Hash()

	accountKey, err := nkeys.CreateAccount()
	require_NoError(t, err)
	// update first account
	for i := 0; i < 10; i++ {
		createTestAccount(t, dirStore, 50, accountKey)
		assertStoreSize(t, dirStore, 1)
	}
	// new accounts
	for i := 0; i < 10; i++ {
		account(i)
		nh := dirStore.Hash()
		require_NotEqual(t, h, nh)
		h = nh
	}
	// first account should be gone now
	key, _ := accountKey.ID()
	_, err = os.Stat(fmt.Sprintf("%s/%s.jwt", dir, key))
	require_True(t, os.IsNotExist(err))

	// update first account
	for i := 0; i < 10; i++ {
		createTestAccount(t, dirStore, 50, accountKey)
		assertStoreSize(t, dirStore, 5)
	}
}

func TestLimitNoEvict(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	dirStore, err := NewExpiringDirJWTStore(dir, false, false, NoDelete, time.Millisecond*50, 2, false, 0, nil)
	require_NoError(t, err)
	defer dirStore.Close()

	accountKey1, err := nkeys.CreateAccount()
	require_NoError(t, err)
	pKey1, err := accountKey1.ID()
	require_NoError(t, err)
	accountKey2, err := nkeys.CreateAccount()
	require_NoError(t, err)
	accountKey3, err := nkeys.CreateAccount()
	require_NoError(t, err)
	pKey3, err := accountKey3.ID()
	require_NoError(t, err)

	createTestAccount(t, dirStore, 100, accountKey1)
	assertStoreSize(t, dirStore, 1)
	createTestAccount(t, dirStore, 1, accountKey2)
	assertStoreSize(t, dirStore, 2)

	hBefore := dirStore.Hash()
	// 2 jwt are already stored. third must result in an error
	pubKey, err := accountKey3.PublicKey()
	require_NoError(t, err)
	account := jwt.NewAccountClaims(pubKey)
	jwt, err := account.Encode(accountKey3)
	require_NoError(t, err)
	err = dirStore.SaveAcc(pubKey, jwt)
	require_Error(t, err)
	assertStoreSize(t, dirStore, 2)
	_, err = os.Stat(fmt.Sprintf("%s/%s.jwt", dir, pKey1))
	require_NoError(t, err)
	_, err = os.Stat(fmt.Sprintf("%s/%s.jwt", dir, pKey3))
	require_True(t, os.IsNotExist(err))
	// check that the hash did not change
	hAfter := dirStore.Hash()
	require_True(t, bytes.Equal(hBefore[:], hAfter[:]))
	// wait for expiration of account2
	time.Sleep(2200 * time.Millisecond)
	err = dirStore.SaveAcc(pubKey, jwt)
	require_NoError(t, err)
	assertStoreSize(t, dirStore, 2)
	_, err = os.Stat(fmt.Sprintf("%s/%s.jwt", dir, pKey1))
	require_NoError(t, err)
	_, err = os.Stat(fmt.Sprintf("%s/%s.jwt", dir, pKey3))
	require_NoError(t, err)
}

func TestLruLoad(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	dirStore, err := NewExpiringDirJWTStore(dir, false, false, NoDelete, time.Millisecond*100, 2, true, 0, nil)
	require_NoError(t, err)
	defer dirStore.Close()

	accountKey1, err := nkeys.CreateAccount()
	require_NoError(t, err)
	pKey1, err := accountKey1.ID()
	require_NoError(t, err)
	accountKey2, err := nkeys.CreateAccount()
	require_NoError(t, err)
	accountKey3, err := nkeys.CreateAccount()
	require_NoError(t, err)
	pKey3, err := accountKey3.ID()
	require_NoError(t, err)

	createTestAccount(t, dirStore, 10, accountKey1)
	assertStoreSize(t, dirStore, 1)
	createTestAccount(t, dirStore, 10, accountKey2)
	assertStoreSize(t, dirStore, 2)
	dirStore.LoadAcc(pKey1) // will reorder 1/2
	createTestAccount(t, dirStore, 10, accountKey3)
	assertStoreSize(t, dirStore, 2)

	_, err = os.Stat(fmt.Sprintf("%s/%s.jwt", dir, pKey1))
	require_NoError(t, err)
	_, err = os.Stat(fmt.Sprintf("%s/%s.jwt", dir, pKey3))
	require_NoError(t, err)
}

func TestLruVolume(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	dirStore, err := NewExpiringDirJWTStore(dir, false, false, NoDelete, time.Millisecond*50, 2, true, 0, nil)
	require_NoError(t, err)
	defer dirStore.Close()
	replaceCnt := 500 // needs to be bigger than 2 due to loop unrolling
	keys := make([]string, replaceCnt)

	key, err := nkeys.CreateAccount()
	require_NoError(t, err)
	keys[0], err = key.ID()
	require_NoError(t, err)
	createTestAccount(t, dirStore, 10000, key) // not intended to expire
	assertStoreSize(t, dirStore, 1)

	key, err = nkeys.CreateAccount()
	require_NoError(t, err)
	keys[1], err = key.ID()
	require_NoError(t, err)
	createTestAccount(t, dirStore, 10000, key)
	assertStoreSize(t, dirStore, 2)

	for i := 2; i < replaceCnt; i++ {
		k, err := nkeys.CreateAccount()
		require_NoError(t, err)
		keys[i], err = k.ID()
		require_NoError(t, err)

		createTestAccount(t, dirStore, 10000+rand.IntN(10000), k) // not intended to expire
		assertStoreSize(t, dirStore, 2)
		_, err = os.Stat(fmt.Sprintf("%s/%s.jwt", dir, keys[i-2]))
		require_Error(t, err)
		require_True(t, os.IsNotExist(err))
		_, err = os.Stat(fmt.Sprintf("%s/%s.jwt", dir, keys[i-1]))
		require_NoError(t, err)
		_, err = os.Stat(fmt.Sprintf("%s/%s.jwt", dir, keys[i]))
		require_NoError(t, err)
	}
}

func TestLru(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	dirStore, err := NewExpiringDirJWTStore(dir, false, false, NoDelete, time.Millisecond*50, 2, true, 0, nil)
	require_NoError(t, err)
	defer dirStore.Close()

	accountKey1, err := nkeys.CreateAccount()
	require_NoError(t, err)
	pKey1, err := accountKey1.ID()
	require_NoError(t, err)
	accountKey2, err := nkeys.CreateAccount()
	require_NoError(t, err)
	accountKey3, err := nkeys.CreateAccount()
	require_NoError(t, err)
	pKey3, err := accountKey3.ID()
	require_NoError(t, err)

	createTestAccount(t, dirStore, 1000, accountKey1)
	assertStoreSize(t, dirStore, 1)
	createTestAccount(t, dirStore, 1000, accountKey2)
	assertStoreSize(t, dirStore, 2)
	createTestAccount(t, dirStore, 1000, accountKey3)
	assertStoreSize(t, dirStore, 2)
	_, err = os.Stat(fmt.Sprintf("%s/%s.jwt", dir, pKey1))
	require_Error(t, err)
	require_True(t, os.IsNotExist(err))
	_, err = os.Stat(fmt.Sprintf("%s/%s.jwt", dir, pKey3))
	require_NoError(t, err)

	// update -> will change this keys position for eviction
	createTestAccount(t, dirStore, 1000, accountKey2)
	assertStoreSize(t, dirStore, 2)
	// recreate -> will evict 3
	createTestAccount(t, dirStore, 1, accountKey1)
	assertStoreSize(t, dirStore, 2)
	_, err = os.Stat(fmt.Sprintf("%s/%s.jwt", dir, pKey3))
	require_True(t, os.IsNotExist(err))
	// let key1 expire. sleep expSec=1 + 1 for rounding
	time.Sleep(2200 * time.Millisecond)
	assertStoreSize(t, dirStore, 1)
	_, err = os.Stat(fmt.Sprintf("%s/%s.jwt", dir, pKey1))
	require_True(t, os.IsNotExist(err))
	// recreate key3 - no eviction
	createTestAccount(t, dirStore, 1000, accountKey3)
	assertStoreSize(t, dirStore, 2)
}

func TestReload(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	notificationChan := make(chan struct{}, 5)
	dirStore, err := NewExpiringDirJWTStore(dir, false, false, NoDelete, time.Millisecond*100, 2, true, 0, func(publicKey string) {
		notificationChan <- struct{}{}
	})
	require_NoError(t, err)
	defer dirStore.Close()
	newAccount := func() string {
		t.Helper()
		accKey, err := nkeys.CreateAccount()
		require_NoError(t, err)
		pKey, err := accKey.ID()
		require_NoError(t, err)
		pubKey, err := accKey.PublicKey()
		require_NoError(t, err)
		account := jwt.NewAccountClaims(pubKey)
		jwt, err := account.Encode(accKey)
		require_NoError(t, err)
		file := fmt.Sprintf("%s/%s.jwt", dir, pKey)
		err = os.WriteFile(file, []byte(jwt), 0644)
		require_NoError(t, err)
		return file
	}
	files := make(map[string]struct{})
	assertStoreSize(t, dirStore, 0)
	hash := dirStore.Hash()
	emptyHash := [sha256.Size]byte{}
	require_True(t, bytes.Equal(hash[:], emptyHash[:]))
	for i := 0; i < 5; i++ {
		files[newAccount()] = struct{}{}
		err = dirStore.Reload()
		require_NoError(t, err)
		<-notificationChan
		assertStoreSize(t, dirStore, i+1)
		hash = dirStore.Hash()
		require_False(t, bytes.Equal(hash[:], emptyHash[:]))
		msg, err := dirStore.Pack(-1)
		require_NoError(t, err)
		require_Len(t, len(strings.Split(msg, "\n")), len(files))
	}
	for k := range files {
		hash = dirStore.Hash()
		require_False(t, bytes.Equal(hash[:], emptyHash[:]))
		removeFile(t, k)
		err = dirStore.Reload()
		require_NoError(t, err)
		assertStoreSize(t, dirStore, len(files)-1)
		delete(files, k)
		msg, err := dirStore.Pack(-1)
		require_NoError(t, err)
		if len(files) != 0 { // when len is 0, we have an empty line
			require_Len(t, len(strings.Split(msg, "\n")), len(files))
		}
	}
	require_True(t, len(notificationChan) == 0)
	hash = dirStore.Hash()
	require_True(t, bytes.Equal(hash[:], emptyHash[:]))
}

func TestExpirationUpdate(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	dirStore, err := NewExpiringDirJWTStore(dir, false, false, NoDelete, time.Millisecond*50, 10, true, 0, nil)
	require_NoError(t, err)
	defer dirStore.Close()

	accountKey, err := nkeys.CreateAccount()
	require_NoError(t, err)

	h := dirStore.Hash()

	createTestAccount(t, dirStore, 0, accountKey)
	nh := dirStore.Hash()
	require_NotEqual(t, h, nh)
	h = nh

	time.Sleep(1500 * time.Millisecond)
	f, err := os.ReadDir(dir)
	require_NoError(t, err)
	require_Len(t, len(f), 1)

	createTestAccount(t, dirStore, 2, accountKey)
	nh = dirStore.Hash()
	require_NotEqual(t, h, nh)
	h = nh

	time.Sleep(1500 * time.Millisecond)
	f, err = os.ReadDir(dir)
	require_NoError(t, err)
	require_Len(t, len(f), 1)

	createTestAccount(t, dirStore, 0, accountKey)
	nh = dirStore.Hash()
	require_NotEqual(t, h, nh)
	h = nh

	time.Sleep(1500 * time.Millisecond)
	f, err = os.ReadDir(dir)
	require_NoError(t, err)
	require_Len(t, len(f), 1)

	createTestAccount(t, dirStore, 1, accountKey)
	nh = dirStore.Hash()
	require_NotEqual(t, h, nh)

	time.Sleep(1500 * time.Millisecond)
	f, err = os.ReadDir(dir)
	require_NoError(t, err)
	require_Len(t, len(f), 0)

	empty := [32]byte{}
	h = dirStore.Hash()
	require_Equal(t, string(h[:]), string(empty[:]))
}

func TestTTL(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	require_OneJWT := func() {
		t.Helper()
		f, err := os.ReadDir(dir)
		require_NoError(t, err)
		require_Len(t, len(f), 1)
	}
	test := func(op func(store *DirJWTStore, accountKey nkeys.KeyPair, accountPubKey string, jwt string)) {
		dirStore, err := NewExpiringDirJWTStore(dir, false, false, NoDelete, 50*time.Millisecond, 10, true, 200*time.Millisecond, nil)
		require_NoError(t, err)
		defer dirStore.Close()

		accountKey, err := nkeys.CreateAccount()
		require_NoError(t, err)
		pubKey, err := accountKey.PublicKey()
		require_NoError(t, err)
		jwt := createTestAccount(t, dirStore, 0, accountKey)
		require_OneJWT()
		// observe non expiration due to activity
		for i := 0; i < 4; i++ {
			time.Sleep(110 * time.Millisecond)
			op(dirStore, accountKey, pubKey, jwt)
			require_OneJWT()
		}
		// observe expiration
		for i := 0; i < 40; i++ {
			time.Sleep(50 * time.Millisecond)
			f, err := os.ReadDir(dir)
			require_NoError(t, err)
			if len(f) == 0 {
				return
			}
		}
		t.Fatalf("jwt should have expired by now")
	}
	t.Run("no expiration due to load", func(t *testing.T) {
		test(func(store *DirJWTStore, accountKey nkeys.KeyPair, pubKey string, jwt string) {
			store.LoadAcc(pubKey)
		})
	})
	t.Run("no expiration due to store", func(t *testing.T) {
		test(func(store *DirJWTStore, accountKey nkeys.KeyPair, pubKey string, jwt string) {
			store.SaveAcc(pubKey, jwt)
		})
	})
	t.Run("no expiration due to overwrite", func(t *testing.T) {
		test(func(store *DirJWTStore, accountKey nkeys.KeyPair, pubKey string, jwt string) {
			createTestAccount(t, store, 0, accountKey)
		})
	})
}

func TestRemove(t *testing.T) {
	for deleteType, test := range map[deleteType]struct {
		expected int
		moved    int
	}{
		HardDelete:    {0, 0},
		RenameDeleted: {0, 1},
		NoDelete:      {1, 0},
	} {
		deleteType, test := deleteType, test // fixes govet capturing loop variables
		t.Run("", func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			require_OneJWT := func() {
				t.Helper()
				f, err := os.ReadDir(dir)
				require_NoError(t, err)
				require_Len(t, len(f), 1)
			}
			dirStore, err := NewExpiringDirJWTStore(dir, false, false, deleteType, 0, 10, true, 0, nil)
			delPubKey := ""
			dirStore.deleted = func(publicKey string) {
				delPubKey = publicKey
			}
			require_NoError(t, err)
			defer dirStore.Close()
			accountKey, err := nkeys.CreateAccount()
			require_NoError(t, err)
			pubKey, err := accountKey.PublicKey()
			require_NoError(t, err)
			accID, err := accountKey.ID()
			require_NoError(t, err)
			createTestAccount(t, dirStore, 0, accountKey)
			require_OneJWT()
			dirStore.delete(pubKey, time.Now().Unix(), nil)
			if deleteType == NoDelete {
				require_True(t, delPubKey == "")
			} else {
				require_Equal(t, delPubKey, accID)
			}
			f, err := filepath.Glob(dir + string(os.PathSeparator) + "/*.jwt")
			require_NoError(t, err)
			require_Len(t, len(f), test.expected)
			f, err = filepath.Glob(dir + string(os.PathSeparator) + "/*.jwt.deleted")
			require_NoError(t, err)
			require_Len(t, len(f), test.moved)
		})
	}
}

const infDur = time.Duration(math.MaxInt64)

func TestNotificationOnPack(t *testing.T) {
	t.Parallel()
	jwts := map[string]string{
		one:   jwt1,
		two:   jwt2,
		three: jwt3,
		four:  jwt4,
	}
	notificationChan := make(chan struct{}, len(jwts)) // set to same len so all extra will block
	notification := func(pubKey string) {
		if _, ok := jwts[pubKey]; !ok {
			t.Fatalf("Key not found: %s", pubKey)
		}
		notificationChan <- struct{}{}
	}
	dirPack := t.TempDir()
	packStore, err := NewExpiringDirJWTStore(dirPack, false, false, NoDelete, infDur, 0, true, 0, notification)
	require_NoError(t, err)
	// prefill the store with data
	for k, v := range jwts {
		require_NoError(t, packStore.SaveAcc(k, v))
	}
	for i := 0; i < len(jwts); i++ {
		<-notificationChan
	}
	msg, err := packStore.Pack(-1)
	require_NoError(t, err)
	hash := packStore.Hash()
	packStore.Close()
	for _, shard := range []bool{true, false, true, false} {
		dirMerge := t.TempDir()
		mergeStore, err := NewExpiringDirJWTStore(dirMerge, shard, false, NoDelete, infDur, 0, true, 0, notification)
		require_NoError(t, err)
		// set
		err = mergeStore.Merge(msg)
		require_NoError(t, err)
		assertStoreSize(t, mergeStore, len(jwts))
		hash1 := mergeStore.Hash()
		require_True(t, bytes.Equal(hash[:], hash1[:]))
		for i := 0; i < len(jwts); i++ {
			<-notificationChan
		}
		// overwrite - assure
		err = mergeStore.Merge(msg)
		require_NoError(t, err)
		assertStoreSize(t, mergeStore, len(jwts))
		hash2 := mergeStore.Hash()
		require_True(t, bytes.Equal(hash1[:], hash2[:]))

		hash = hash1
		msg, err = mergeStore.Pack(-1)
		require_NoError(t, err)
		mergeStore.Close()
		require_True(t, len(notificationChan) == 0)

		for k, v := range jwts {
			j, err := packStore.LoadAcc(k)
			require_NoError(t, err)
			require_Equal(t, j, v)
		}
	}
}

func TestNotificationOnPackWalk(t *testing.T) {
	t.Parallel()
	const storeCnt = 5
	const keyCnt = 50
	const iterCnt = 8
	store := [storeCnt]*DirJWTStore{}
	for i := 0; i < storeCnt; i++ {
		dirMerge := t.TempDir()
		mergeStore, err := NewExpiringDirJWTStore(dirMerge, true, false, NoDelete, infDur, 0, true, 0, nil)
		require_NoError(t, err)
		store[i] = mergeStore
	}
	for i := 0; i < iterCnt; i++ { //iterations
		jwts := make(map[string]string)
		for j := 0; j < keyCnt; j++ {
			kp, _ := nkeys.CreateAccount()
			key, _ := kp.PublicKey()
			ac := jwt.NewAccountClaims(key)
			jwts[key], _ = ac.Encode(op)
			require_NoError(t, store[0].SaveAcc(key, jwts[key]))
		}
		for j := 0; j < storeCnt-1; j++ { // stores
			err := store[j].PackWalk(3, func(partialPackMsg string) {
				err := store[j+1].Merge(partialPackMsg)
				require_NoError(t, err)
			})
			require_NoError(t, err)
		}
		for i := 0; i < storeCnt-1; i++ {
			h1 := store[i].Hash()
			h2 := store[i+1].Hash()
			require_True(t, bytes.Equal(h1[:], h2[:]))
		}
	}
	for i := 0; i < storeCnt; i++ {
		store[i].Close()
	}
}

func TestDirStoreMergeKeepsDeleted(t *testing.T) {
	newStore := func() *DirJWTStore {
		store, err := NewExpiringDirJWTStore(t.TempDir(), false, true, RenameDeleted, 0, 0, true, 0, nil)
		require_NoError(t, err)
		store.deleted = func(string) {}
		t.Cleanup(store.Close)
		return store
	}
	merge := func(from, to *DirJWTStore) {
		t.Helper()
		require_NoError(t, from.packWalk(1, true, func(msg string) {
			require_NoError(t, to.Merge(msg))
		}))
	}
	live := func(store *DirJWTStore, pubKey string) bool {
		_, err := os.Stat(filepath.Join(store.directory, normalizeDirStoreKey(pubKey)+fileExtension))
		return err == nil
	}
	a, b := newStore(), newStore()
	accKey, err := nkeys.CreateAccount()
	require_NoError(t, err)
	pubKey, err := accKey.PublicKey()
	require_NoError(t, err)
	jwt1 := createTestAccount(t, a, 0, accKey)
	require_NoError(t, b.SaveAcc(pubKey, jwt1))
	// a gets an older JWT of a second account, b gets a newer one after the sleep below.
	staleKey, err := nkeys.CreateAccount()
	require_NoError(t, err)
	stalePubKey, err := staleKey.PublicKey()
	require_NoError(t, err)
	createTestAccount(t, a, 0, staleKey)

	// The delete only reaches a.
	require_NoError(t, a.delete(pubKey, time.Now().Unix(), nil))
	require_False(t, live(a, pubKey))

	// The deleted JWT can't be saved again, it must be re-issued.
	require_Error(t, a.SaveAcc(pubKey, jwt1))
	require_False(t, live(a, pubKey))

	// a must not take the deleted JWT back from b.
	merge(b, a)
	require_False(t, live(a, pubKey))

	// b must apply the tombstone from a.
	merge(a, b)
	require_False(t, live(b, pubKey))
	_, err = os.Stat(filepath.Join(b.directory, normalizeDirStoreKey(pubKey)+fileExtension+deletedSuffix))
	require_NoError(t, err)

	// A newer JWT creates the account again. JWTs are issued with second precision.
	time.Sleep(1100 * time.Millisecond)
	jwt2 := createTestAccount(t, b, 0, accKey)
	createTestAccount(t, b, 0, staleKey)
	// The delete of the second account only reaches a, which has an older JWT than b.
	require_NoError(t, a.delete(stalePubKey, time.Now().Unix(), nil))
	merge(b, a)
	theJWT, err := a.LoadAcc(pubKey)
	require_NoError(t, err)
	require_Equal(t, theJWT, jwt2)
	require_False(t, live(a, stalePubKey))
	merge(a, b)
	require_False(t, live(b, stalePubKey))

	// The delete only reaches b, which doesn't have the account.
	thirdKey, err := nkeys.CreateAccount()
	require_NoError(t, err)
	thirdPubKey, err := thirdKey.PublicKey()
	require_NoError(t, err)
	createTestAccount(t, a, 0, thirdKey)
	require_NoError(t, b.delete(thirdPubKey, time.Now().Unix(), nil))
	merge(a, b)
	require_False(t, live(b, thirdPubKey))
	merge(b, a)
	require_False(t, live(a, thirdPubKey))

	// A delete issued before the local JWT keeps the JWT, but is still recorded.
	fourthKey, err := nkeys.CreateAccount()
	require_NoError(t, err)
	fourthPubKey, err := fourthKey.PublicKey()
	require_NoError(t, err)
	createTestAccount(t, a, 0, fourthKey)
	require_Error(t, a.delete(fourthPubKey, time.Now().Unix()-10, nil), errJWTReissued)
	require_True(t, live(a, fourthPubKey))
	tombPath := filepath.Join(a.directory, normalizeDirStoreKey(fourthPubKey)+fileExtension+deletedSuffix)
	tomb, err := os.ReadFile(tombPath)
	require_NoError(t, err)

	// So a peer's delete also repairs the tombstone of a re-issued account.
	require_NoError(t, os.WriteFile(tombPath, []byte("corrupt"), defaultFilePerms))
	require_NoError(t, a.Merge(packTombstonePrefix+fourthPubKey+"|"+string(tomb)))
	require_True(t, live(a, fourthPubKey))
	repaired, err := os.ReadFile(tombPath)
	require_NoError(t, err)
	require_Equal(t, decodeUnverified(string(repaired)).IssuedAt, decodeUnverified(string(tomb)).IssuedAt)
}

// corruptIssuedAt changes when a JWT was issued but keeps its signature, so it still decodes.
func corruptIssuedAt(t *testing.T, theJWT string, issuedAt int64) string {
	t.Helper()
	parts := strings.Split(theJWT, ".")
	require_Len(t, len(parts), 3)
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	require_NoError(t, err)
	var claims map[string]any
	require_NoError(t, json.Unmarshal(payload, &claims))
	claims["iat"] = issuedAt
	payload, err = json.Marshal(claims)
	require_NoError(t, err)
	parts[1] = base64.RawURLEncoding.EncodeToString(payload)
	return strings.Join(parts, ".")
}

func TestDirStoreCacheIgnoresCorruptTombstone(t *testing.T) {
	_, accPub := createKey(t)
	accJwt := encodeClaim(t, jwt.NewAccountClaims(accPub), accPub)
	for _, cache := range []bool{false, true} {
		t.Run(fmt.Sprintf("cache=%v", cache), func(t *testing.T) {
			dir := t.TempDir()
			tombPath := filepath.Join(dir, accPub+fileExtension+deletedSuffix)
			require_NoError(t, os.WriteFile(tombPath, []byte("corrupt"), defaultFilePerms))
			store, err := NewExpiringDirJWTStore(dir, false, false, HardDelete, 0, 10, cache, 0, nil)
			require_NoError(t, err)
			defer store.Close()

			// Only a full resolver can get the delete from a peer.
			err = store.saveIfNewer(accPub, accJwt)
			if !cache {
				require_Error(t, err, errCorruptTombstone)
				return
			}
			require_NoError(t, err)
			theJWT, err := store.LoadAcc(accPub)
			require_NoError(t, err)
			require_Equal(t, theJWT, accJwt)
		})
	}
}

func TestDirStoreCorruptClaimsNotTrusted(t *testing.T) {
	for _, alg := range nkeys.SignatureAlgorithms() {
		t.Run(alg.String(), func(t *testing.T) {
			opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, alg)
			require_NoError(t, err)
			opPub, err := opKP.PublicKey()
			require_NoError(t, err)
			opID, err := opKP.ID()
			require_NoError(t, err)
			accKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, alg)
			require_NoError(t, err)
			accPub, err := accKP.PublicKey()
			require_NoError(t, err)
			accID, err := accKP.ID()
			require_NoError(t, err)

			dir := t.TempDir()
			store, err := NewExpiringDirJWTStore(dir, false, true, RenameDeleted, 0, 0, true, 0, nil)
			require_NoError(t, err)
			defer store.Close()
			store.operatorKey = func(issuer string) (string, bool) { return opPub, issuer == opID }
			path := filepath.Join(dir, accID+fileExtension)

			now := time.Now().Unix()
			accJWT, err := jwt.NewAccountClaims(accPub).Encode(opKP)
			require_NoError(t, err)
			del := jwt.NewGenericClaims(opPub)
			del.Data["accounts"] = []string{accID}
			delJWT, err := del.Encode(opKP)
			require_NoError(t, err)

			// A corrupt JWT doesn't count as re-issued, the delete removes it.
			later := corruptIssuedAt(t, accJWT, now+1000)
			require_NoError(t, os.WriteFile(path, []byte(later), defaultFilePerms))
			require_NoError(t, store.deleteWithProof(accID, now+10, nil, delJWT, false))
			_, err = os.Stat(path)
			require_True(t, os.IsNotExist(err))

			for _, corrupt := range []string{
				corruptIssuedAt(t, delJWT, 0),
				corruptIssuedAt(t, delJWT, now+1000),
				delJWT[:len(delJWT)/2],
				_EMPTY_,
			} {
				// A corrupt tombstone doesn't bring back the account.
				require_NoError(t, os.WriteFile(path+deletedSuffix, []byte(corrupt), defaultFilePerms))
				require_Error(t, store.SaveAcc(accID, accJWT), errCorruptTombstone)
				require_Error(t, store.saveIfNewer(accID, accJWT), errCorruptTombstone)
				require_Error(t, store.saveUpdate(accID, accJWT), errCorruptTombstone)

				// The actual delete always replaces it, also if it looks newer.
				require_NoError(t, store.deleteWithProof(accID, now, nil, delJWT, false))
				tomb, err := os.ReadFile(path + deletedSuffix)
				require_NoError(t, err)
				require_Equal(t, string(tomb), delJWT)
			}

			// Older versions renamed the deleted JWT itself, which is still a valid tombstone.
			require_NoError(t, os.WriteFile(path+deletedSuffix, []byte(accJWT), defaultFilePerms))
			err = store.SaveAcc(accID, accJWT)
			require_Error(t, err)
			require_Contains(t, err.Error(), "must be re-issued")

			// With an intact JWT on disk the account was re-issued, so a corrupt tombstone doesn't block updates.
			require_NoError(t, os.WriteFile(path, []byte(accJWT), defaultFilePerms))
			require_NoError(t, os.WriteFile(path+deletedSuffix, []byte("corrupt"), defaultFilePerms))
			account := jwt.NewAccountClaims(accPub)
			account.Name = "updated"
			update, err := account.Encode(opKP)
			require_NoError(t, err)
			require_NoError(t, store.saveUpdate(accID, update))
			require_Len(t, len(store.corrupt), 1)
			require_Error(t, store.SaveAcc(accID, corruptIssuedAt(t, accJWT, now-1000)), errCorruptTombstone)

			// But it does if that JWT is also corrupt.
			require_NoError(t, os.WriteFile(path, []byte(corruptIssuedAt(t, accJWT, 1)), defaultFilePerms))
			require_Error(t, store.saveUpdate(accID, update), errCorruptTombstone)

			// A JWT isn't corrupt if its operator was rotated out.
			noKey := func(string) (string, bool) { return _EMPTY_, false }
			require_False(t, isCorruptJWT(accJWT, noKey))
			require_False(t, isCorruptTombstone(delJWT, noKey))
		})
	}
}

func TestDirStoreCorruptAfterOperatorReload(t *testing.T) {
	opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	opPub, err := opKP.PublicKey()
	require_NoError(t, err)
	skKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	skPub, err := skKP.PublicKey()
	require_NoError(t, err)
	account := func(signer nkeys.KeyPair) (string, string) {
		accKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
		require_NoError(t, err)
		accPub, err := accKP.PublicKey()
		require_NoError(t, err)
		accID, err := accKP.ID()
		require_NoError(t, err)
		accJWT, err := jwt.NewAccountClaims(accPub).Encode(signer)
		require_NoError(t, err)
		return accID, accJWT
	}
	sysID, sysJWT := account(opKP)
	accID, accJWT := account(skKP)

	op := jwt.NewOperatorClaims(opPub)
	op.SystemAccount = sysID
	opJWT, err := op.Encode(opKP)
	require_NoError(t, err)
	dir := t.TempDir()
	conf := func(opJWT string) []byte {
		return fmt.Appendf(nil, `
			listen: 127.0.0.1:-1
			operator: %q
			system_account: %q
			resolver: {
				type: full
				dir: %q
			}
			resolver_preload: {
				%s: %q
			}
		`, opJWT, sysID, dir, sysID, sysJWT)
	}
	confFile := createConfFile(t, conf(opJWT))
	s, _ := RunServerWithConfig(confFile)
	defer s.Shutdown()

	// A signing key that's added by a reload can be used right away.
	op.SigningKeys.Add(skPub)
	opJWT, err = op.Encode(opKP)
	require_NoError(t, err)
	require_NoError(t, os.WriteFile(confFile, conf(opJWT), 0600))
	require_NoError(t, s.Reload())
	dar, ok := s.AccountResolver().(*DirAccResolver)
	require_True(t, ok)
	require_NoError(t, dar.Store(accID, accJWT))
	names, err := dar.DirJWTStore.scan(nil)
	require_NoError(t, err)
	require_Len(t, len(names), 0)

	corrupt := corruptIssuedAt(t, accJWT, 1)
	require_NoError(t, os.WriteFile(filepath.Join(dir, accID+fileExtension), []byte(corrupt), defaultFilePerms))
	names, err = dar.DirJWTStore.scan(nil)
	require_NoError(t, err)
	require_True(t, slices.Equal(names, []string{accID + fileExtension}))
}

func TestDirStoreUnreadableFiles(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Relies on /proc to get a disk error")
	}
	dir := t.TempDir()
	store, err := NewExpiringDirJWTStore(dir, false, true, RenameDeleted, 0, 0, true, 0, nil)
	require_NoError(t, err)
	defer store.Close()
	keys := make([]string, 4)
	for i := range keys {
		accKey, err := nkeys.CreateAccount()
		require_NoError(t, err)
		keys[i], err = accKey.PublicKey()
		require_NoError(t, err)
		createTestAccount(t, store, 0, accKey)
	}
	// Files are walked in order, so the unreadable ones come first.
	slices.Sort(keys)
	link := func(target, path string) {
		require_NoError(t, os.RemoveAll(path))
		require_NoError(t, os.Symlink(target, path))
	}
	// One can't be read for another reason than a disk error, so it isn't known to be lost.
	link(dir, filepath.Join(dir, keys[0]+fileExtension))
	link("/proc/self/mem", filepath.Join(dir, keys[1]+fileExtension))
	_, err = os.ReadFile(filepath.Join(dir, keys[1]+fileExtension))
	require_Error(t, err, syscall.EIO)

	// The intact files are still sent.
	hash := store.Hash()
	var packed []string
	err = store.packWalk(1, true, func(msg string) {
		packed = append(packed, msg[:strings.IndexByte(msg, '|')])
	})
	require_Error(t, err, syscall.EISDIR)
	require_True(t, slices.Equal(packed, keys[2:]))

	// An account list includes the one lost to a disk error, like any other corrupt JWT.
	packed = nil
	err = store.PackWalk(1, func(msg string) {
		packed = append(packed, msg[:strings.IndexByte(msg, '|')])
	})
	require_Error(t, err, syscall.EISDIR)
	require_True(t, slices.Equal(packed, keys[1:]))

	// Loading it returns that it's corrupt, so that it's fetched from peers.
	_, err = store.LoadAcc(keys[1])
	require_Error(t, err, errCorruptJWT)
	_, err = store.LoadAcc(keys[0])
	require_Error(t, err, syscall.EISDIR)

	// The one lost to a disk error counts as corrupt, so peers repair it.
	names, err := store.scan(nil)
	require_Error(t, err, syscall.EISDIR)
	require_True(t, slices.Equal(names, []string{keys[1] + fileExtension}))
	require_NotEqual(t, store.Hash(), hash)

	// A directory that can't be listed could hold corrupt files, so it's reported too.
	if os.Getuid() != 0 {
		require_NoError(t, os.Mkdir(filepath.Join(dir, "unlistable"), 0))
		_, err = store.scan(nil)
		require_Error(t, err, syscall.EACCES)
	}
}

func TestDirStoreRemovedJWTNotCorrupt(t *testing.T) {
	for _, test := range []struct {
		name   string
		limit  int64
		expSec int
	}{
		{"Expired", 10, 1},
		{"Evicted", 1, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			store, err := NewExpiringDirJWTStore(dir, false, true, RenameDeleted, 50*time.Millisecond, test.limit, true, 0, nil)
			require_NoError(t, err)
			defer store.Close()
			accKey, err := nkeys.CreateAccount()
			require_NoError(t, err)
			pubKey, err := accKey.PublicKey()
			require_NoError(t, err)
			createTestAccount(t, store, test.expSec, accKey)
			path := filepath.Join(dir, pubKey+fileExtension)
			require_NoError(t, os.WriteFile(path, []byte("corrupt"), defaultFilePerms))
			names, err := store.scan(nil)
			require_NoError(t, err)
			require_Len(t, len(names), 1)

			// Once the JWT is removed, there's nothing left to repair.
			otherKey, err := nkeys.CreateAccount()
			require_NoError(t, err)
			otherJWT := createTestAccount(t, store, 0, otherKey)
			checkFor(t, 5*time.Second, 50*time.Millisecond, func() error {
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					return fmt.Errorf("JWT not removed yet")
				}
				return nil
			})
			require_Equal(t, store.Hash(), sha256.Sum256([]byte(otherJWT)))
		})
	}
}

func TestDirStoreScanCorrupt(t *testing.T) {
	newStore := func(dir string) *DirJWTStore {
		store, err := NewExpiringDirJWTStore(dir, false, true, RenameDeleted, 0, math.MaxInt64, false, 0, nil)
		require_NoError(t, err)
		t.Cleanup(store.Close)
		return store
	}
	newAccount := func(store *DirJWTStore) (string, string) {
		accKey, err := nkeys.CreateAccount()
		require_NoError(t, err)
		pubKey, err := accKey.PublicKey()
		require_NoError(t, err)
		return pubKey, createTestAccount(t, store, 0, accKey)
	}

	dirA := t.TempDir()
	a, b := newStore(dirA), newStore(t.TempDir())
	intactKey, intactJWT := newAccount(b)
	corruptKey, validJWT := newAccount(b)
	require_NoError(t, a.SaveAcc(intactKey, intactJWT))
	require_NoError(t, a.SaveAcc(corruptKey, validJWT))
	require_Equal(t, a.Hash(), b.Hash())
	jwtName, tombName := corruptKey+fileExtension, corruptKey+fileExtension+deletedSuffix
	scan := func(want ...string) {
		t.Helper()
		names, err := a.scan(nil)
		require_NoError(t, err)
		require_True(t, slices.Equal(names, want))
	}

	// The corrupt JWT looks newer than the peer's.
	path := filepath.Join(dirA, jwtName)
	corruptJWT := corruptIssuedAt(t, validJWT, time.Now().Unix()+1000)
	require_NoError(t, os.WriteFile(path, []byte(corruptJWT), defaultFilePerms))

	// Packing leaves it out, also before a scan.
	var packed []string
	require_NoError(t, a.packWalk(1, true, func(msg string) {
		packed = append(packed, msg[:strings.IndexByte(msg, '|')])
	}))
	require_True(t, slices.Equal(packed, []string{intactKey}))
	scan(jwtName)

	// A copy in another directory is ignored.
	stray := filepath.Join(dirA, "backup")
	require_NoError(t, os.Mkdir(stray, 0700))
	require_NoError(t, os.WriteFile(filepath.Join(stray, intactKey+fileExtension), []byte("corrupt"), defaultFilePerms))
	scan(jwtName)

	// The hash also differs from a peer that deleted the account, so that the delete isn't missed.
	require_NotEqual(t, a.Hash(), b.Hash())
	c := newStore(t.TempDir())
	require_NoError(t, c.SaveAcc(intactKey, intactJWT))
	require_NotEqual(t, a.Hash(), c.Hash())

	// Restoring the file by hand is noticed by both the scan and the sync.
	for _, notice := range []func(){
		func() { scan() },
		func() { require_NoError(t, a.saveIfNewer(corruptKey, validJWT)) },
	} {
		require_NoError(t, os.WriteFile(path, []byte(validJWT), defaultFilePerms))
		notice()
		require_Equal(t, a.Hash(), b.Hash())
		require_NoError(t, os.WriteFile(path, []byte(corruptJWT), defaultFilePerms))
		scan(jwtName)
		require_NotEqual(t, a.Hash(), b.Hash())
	}

	// Also from a peer that deleted two accounts, if both JWTs are corrupt in the same way.
	for _, key := range []string{intactKey, corruptKey} {
		require_NoError(t, os.WriteFile(filepath.Join(dirA, key+fileExtension), nil, defaultFilePerms))
	}
	a.Close()
	a = newStore(dirA)
	names, err := a.scan(nil)
	require_NoError(t, err)
	require_Len(t, len(names), 2)
	require_NotEqual(t, a.Hash(), newStore(t.TempDir()).Hash())

	// A peer's pack repairs it.
	require_NoError(t, b.PackWalk(1, func(msg string) {
		require_NoError(t, a.Merge(msg))
	}))
	theJWT, err := a.LoadAcc(corruptKey)
	require_NoError(t, err)
	require_Equal(t, theJWT, validJWT)
	require_Equal(t, a.Hash(), b.Hash())
	scan()

	// Delete an account on both. A corrupt tombstone makes the hash differ, until a peer's delete repairs it.
	for _, store := range []*DirJWTStore{a, b} {
		require_NoError(t, store.delete(corruptKey, time.Now().Unix(), nil))
	}
	require_Equal(t, a.Hash(), b.Hash())
	require_NoError(t, os.WriteFile(path+deletedSuffix, []byte("corrupt"), defaultFilePerms))
	scan(tombName)
	require_NotEqual(t, a.Hash(), b.Hash())
	require_NoError(t, b.packWalk(1, true, func(msg string) {
		require_NoError(t, a.Merge(msg))
	}))
	require_Equal(t, a.Hash(), b.Hash())

	// Nor does the hash differ anymore if the corrupt tombstone is removed by hand.
	require_NoError(t, os.WriteFile(path+deletedSuffix, []byte("corrupt"), defaultFilePerms))
	scan(tombName)
	require_NotEqual(t, a.Hash(), b.Hash())
	require_NoError(t, os.Remove(path+deletedSuffix))
	scan()
	require_Equal(t, a.Hash(), b.Hash())

	// Tombstones left from before are also repaired if deletes are disabled or hard deletes are enabled.
	proof, err := os.ReadFile(filepath.Join(b.directory, corruptKey+fileExtension+deletedSuffix))
	require_NoError(t, err)
	deletedAt := decodeUnverified(string(proof)).IssuedAt
	a.verifyDelete = func(string, string) (int64, error) { return deletedAt, nil }
	for _, dt := range []deleteType{NoDelete, HardDelete} {
		a.deleteType = dt
		require_NoError(t, os.WriteFile(path+deletedSuffix, []byte("corrupt"), defaultFilePerms))
		scan(tombName)
		require_NotEqual(t, a.Hash(), b.Hash())
		require_NoError(t, a.Merge(packTombstonePrefix+corruptKey+"|"+string(proof)))
		require_Equal(t, a.Hash(), b.Hash())
		repaired, err := os.ReadFile(path + deletedSuffix)
		require_NoError(t, err)
		require_Equal(t, string(repaired), string(proof))
	}

	// But a tombstone isn't added, and with deletes disabled the JWT stays.
	require_NoError(t, os.Remove(path+deletedSuffix))
	require_NoError(t, os.WriteFile(path, []byte(validJWT), defaultFilePerms))
	a.deleteType = NoDelete
	require_NoError(t, a.Merge(packTombstonePrefix+corruptKey+"|"+string(proof)))
	_, err = os.Stat(path)
	require_NoError(t, err)
	_, err = os.Stat(path + deletedSuffix)
	require_True(t, os.IsNotExist(err))

	// A corrupt tombstone next to it is removed, or the delete would refuse an intact copy of the JWT.
	require_NoError(t, os.WriteFile(path+deletedSuffix, []byte("corrupt"), defaultFilePerms))
	require_NoError(t, os.WriteFile(path, []byte(corruptJWT), defaultFilePerms))
	scan(jwtName, tombName)
	require_NoError(t, a.Merge(packTombstonePrefix+corruptKey+"|"+string(proof)))
	_, err = os.Stat(path + deletedSuffix)
	require_True(t, os.IsNotExist(err))
	require_NoError(t, a.Merge(corruptKey+"|"+validJWT))
	theJWT, err = a.LoadAcc(corruptKey)
	require_NoError(t, err)
	require_Equal(t, theJWT, validJWT)
	scan()

	// If both are corrupt, a sync first repairs the tombstone, and only the next one repairs or deletes the JWT.
	var deletes int
	a.deleted = func(string) { deletes++ }
	for _, dt := range []deleteType{RenameDeleted, HardDelete} {
		a.deleteType = dt
		corruptBoth := func() {
			t.Helper()
			require_NoError(t, os.WriteFile(path, []byte(corruptJWT), defaultFilePerms))
			require_NoError(t, os.WriteFile(path+deletedSuffix, []byte("corrupt"), defaultFilePerms))
		}
		for _, reissued := range []bool{true, false} {
			deletes = 0
			deletedAt = decodeUnverified(validJWT).IssuedAt
			if reissued {
				deletedAt--
			}
			tombstone := corruptIssuedAt(t, string(proof), deletedAt)
			corruptBoth()
			if reissued {
				require_Error(t, a.Merge(corruptKey+"|"+validJWT), errCorruptTombstone)
			}
			require_NoError(t, a.Merge(packTombstonePrefix+corruptKey+"|"+tombstone))
			require_Equal(t, deletes, 0)
			require_Len(t, len(a.corrupt), 1)
			scan(jwtName)
			if reissued {
				require_NoError(t, a.Merge(corruptKey+"|"+validJWT))
			}
			require_NoError(t, a.Merge(packTombstonePrefix+corruptKey+"|"+tombstone))
			scan()
			theJWT, err = a.LoadAcc(corruptKey)
			if reissued {
				require_NoError(t, err)
				require_Equal(t, theJWT, validJWT)
				require_Equal(t, deletes, 0)
			} else {
				require_True(t, os.IsNotExist(err))
				require_Equal(t, deletes, 1)
			}
		}

		// A delete that isn't from a sync applies right away.
		deletes = 0
		corruptBoth()
		require_NoError(t, a.deleteWithProof(corruptKey, deletedAt, nil, string(proof), false))
		require_Equal(t, deletes, 1)
		scan()
	}
}

func TestDirStorePQPrincipalRotationAndRollback(t *testing.T) {
	opPQ, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	accOld, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	accOldPub, _ := accOld.PublicKey()
	accP1, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	accP1Pub, _ := accP1.PublicKey()
	accP2, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA65)
	require_NoError(t, err)
	accP2Pub, _ := accP2.PublicKey()

	store, err := NewDirJWTStore(t.TempDir(), false, true)
	require_NoError(t, err)
	defer store.Close()

	base := time.Now().UTC().Unix()

	// 1. Classical account saved initially.
	acOld := jwt.NewAccountClaims(accOldPub)
	acOld.Name = "TENANT"
	acOld.IssuedAt = base
	oldJWT, err := acOld.Encode(opPQ)
	require_NoError(t, err)
	require_NoError(t, store.save(accOldPub, oldJWT))

	// 2. Upgraded to PQ principal P1 (immutable sub = accOldPub).
	acP1 := jwt.NewAccountClaims(accOldPub)
	acP1.Name = "TENANT"
	acP1.PublicKey = accP1Pub
	acP1.IssuedAt = base + 5
	p1JWT, err := acP1.Encode(opPQ)
	require_NoError(t, err)
	require_NoError(t, store.save(accOldPub, p1JWT))

	// 3. PQ -> PQ rotation (P1 -> P2) succeeds cleanly.
	acP2 := jwt.NewAccountClaims(accOldPub)
	acP2.Name = "TENANT"
	acP2.PublicKey = accP2Pub
	acP2.IssuedAt = base + 10
	p2JWT, err := acP2.Encode(opPQ)
	require_NoError(t, err)
	require_NoError(t, store.save(accOldPub, p2JWT))
	loaded, err := store.load(accOldPub)
	require_NoError(t, err)
	require_Equal(t, loaded, p2JWT)

	// 4. Operator-signed rollback (PublicKey cleared) with newer iat succeeds via saveIfNewer.
	// jwt.Encode stamps IssuedAt with whole Unix seconds, so advance by >1s.
	time.Sleep(1100 * time.Millisecond)
	acBack := jwt.NewAccountClaims(accOldPub)
	acBack.Name = "TENANT"
	backJWT, err := acBack.Encode(opPQ)
	require_NoError(t, err)
	require_NoError(t, store.saveIfNewer(accOldPub, backJWT))
	loaded, err = store.load(accOldPub)
	require_NoError(t, err)
	require_Equal(t, loaded, backJWT)
}

func TestDirStoreMergeResilience(t *testing.T) {
	opPQ, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	opOther, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	opPQPub, _ := opPQ.PublicKey()
	opPQID, _ := opPQ.ID()

	accGood, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	accGoodPub, _ := accGood.PublicKey()
	accGoodID, _ := accGood.ID()
	accBad, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	accBadPub, _ := accBad.PublicKey()
	accBadID, _ := accBad.ID()

	store, err := NewExpiringDirJWTStore(t.TempDir(), false, true, RenameDeleted, 0, 100, false, 0, nil)
	require_NoError(t, err)
	defer store.Close()

	// Merge with one untrusted/retired-issuer entry followed by a valid entry:
	// Merge returns an error for the bad entry, AND still persists the valid entry!
	store.verify = func(claimJWT string) (*jwt.AccountClaims, error) {
		c, err := jwt.DecodeWithResolver(claimJWT, func(id string) (string, bool) {
			if id == opPQID {
				return opPQPub, true
			}
			return "", false
		})
		if err != nil {
			return nil, err
		}
		return c.(*jwt.AccountClaims), nil
	}
	badJWT, err := jwt.NewAccountClaims(accBadPub).Encode(opOther)
	require_NoError(t, err)
	goodJWT, err := jwt.NewAccountClaims(accGoodPub).Encode(opPQ)
	require_NoError(t, err)
	pack := fmt.Sprintf("%s|%s\n%s|%s", accBadID, badJWT, accGoodID, goodJWT)
	err = store.Merge(pack)
	require_Error(t, err)
	gotGood, err := store.load(accGoodID)
	require_NoError(t, err)
	require_Equal(t, gotGood, goodJWT)
	_, err = store.load(accBadID)
	require_Error(t, err)
}

func TestDirStoreClassicalAndPQRoundTrip(t *testing.T) {
	for _, alg := range nkeys.SignatureAlgorithms() {
		t.Run(alg.String(), func(t *testing.T) {
			opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, alg)
			require_NoError(t, err)
			accKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, alg)
			require_NoError(t, err)
			accPub, err := accKP.PublicKey()
			require_NoError(t, err)
			accID, err := accKP.ID()
			require_NoError(t, err)

			ac := jwt.NewAccountClaims(accPub)
			ac.Name = "ACC-" + alg.String()
			acJWT, err := ac.Encode(opKP)
			require_NoError(t, err)

			s1, err := NewExpiringDirJWTStore(t.TempDir(), false, true, RenameDeleted, 0, 100, false, 0, nil)
			require_NoError(t, err)
			defer s1.Close()
			s2, err := NewExpiringDirJWTStore(t.TempDir(), false, true, RenameDeleted, 0, 100, false, 0, nil)
			require_NoError(t, err)
			defer s2.Close()

			// The full public key and the ID name the same stored JWT.
			require_NoError(t, s1.SaveAcc(accPub, acJWT))
			for _, key := range []string{accID, accPub} {
				got, err := s1.LoadAcc(key)
				require_NoError(t, err)
				require_Equal(t, got, acJWT)
			}
			require_NotEqual(t, s1.Hash(), [sha256.Size]byte{})

			pack, err := s1.Pack(-1)
			require_NoError(t, err)
			require_NoError(t, s2.Merge(pack))
			got2, err := s2.LoadAcc(accID)
			require_NoError(t, err)
			require_Equal(t, got2, acJWT)
			require_Equal(t, s2.Hash(), s1.Hash())

			require_NoError(t, s1.delete(accID, time.Now().UTC().Unix()+5, nil))
			var delPacks []string
			require_NoError(t, s1.packWalk(100, true, func(p string) {
				delPacks = append(delPacks, p)
			}))
			for _, p := range delPacks {
				require_NoError(t, s2.Merge(p))
			}
			_, err = s2.LoadAcc(accID)
			require_Error(t, err)
		})
	}
}

func TestDirStoreSaveIfNewerOverwritesUntrustedDiskJWT(t *testing.T) {
	opOld, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgEd25519)
	require_NoError(t, err)
	opNew, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	opNewPub, _ := opNew.PublicKey()
	opNewID, _ := opNew.ID()

	accOld, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	accOldPub, _ := accOld.PublicKey()
	accP1, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	accP1Pub, _ := accP1.PublicKey()

	// Older trusted O_new-signed PQ JWT (iat = T).
	acTrustedOld := jwt.NewAccountClaims(accOldPub)
	acTrustedOld.Name = "TRUSTED-T"
	acTrustedOld.PublicKey = accP1Pub
	trustedOldJWT, err := acTrustedOld.Encode(opNew)
	require_NoError(t, err)

	// Advance iat by >1s so the untrusted O_old JWT and newer trusted O_new JWT have iat > T.
	time.Sleep(1100 * time.Millisecond)

	acUntrustedNewer := jwt.NewAccountClaims(accOldPub)
	acUntrustedNewer.Name = "UNTRUSTED-T+1"
	untrustedNewerJWT, err := acUntrustedNewer.Encode(opOld)
	require_NoError(t, err)

	acTrustedNewer := jwt.NewAccountClaims(accOldPub)
	acTrustedNewer.Name = "TRUSTED-T+1"
	acTrustedNewer.PublicKey = accP1Pub
	trustedNewerJWT, err := acTrustedNewer.Encode(opNew)
	require_NoError(t, err)

	// Store starts with the newer untrusted O_old JWT already on disk (simulating a node
	// returning from a v2.15.3/O_old rollback to a pq2/O_new config that no longer trusts O_old).
	dir := t.TempDir()
	seedStore, err := NewExpiringDirJWTStore(dir, false, true, RenameDeleted, 0, 100, false, 0, nil)
	require_NoError(t, err)
	require_NoError(t, seedStore.save(accOldPub, untrustedNewerJWT))
	seedStore.Close()

	// Reopen with a verifier that only trusts O_new.
	store, err := NewExpiringDirJWTStore(dir, false, true, RenameDeleted, 0, 100, false, 0, nil)
	require_NoError(t, err)
	defer store.Close()
	store.verify = func(claimJWT string) (*jwt.AccountClaims, error) {
		c, err := jwt.DecodeWithResolver(claimJWT, func(id string) (string, bool) {
			if id == opNewID {
				return opNewPub, true
			}
			return "", false
		})
		if err != nil {
			return nil, err
		}
		return c.(*jwt.AccountClaims), nil
	}

	// Peer gossip delivers the valid O_new-signed JWT (iat = T) via Merge/saveIfNewer;
	// it MUST overwrite the newer untrusted O_old-signed JWT (iat = T+1) on disk.
	peerStore, err := NewExpiringDirJWTStore(t.TempDir(), false, true, RenameDeleted, 0, 100, false, 0, nil)
	require_NoError(t, err)
	defer peerStore.Close()
	require_NoError(t, peerStore.SaveAcc(accOldPub, trustedOldJWT))
	pack, err := peerStore.Pack(-1)
	require_NoError(t, err)
	require_NoError(t, store.Merge(pack))

	got, err := store.load(accOldPub)
	require_NoError(t, err)
	require_Equal(t, got, trustedOldJWT)

	// Now save the newer trusted O_new JWT (iat = T+1) and verify an older trusted
	// O_new JWT (iat = T) does NOT overwrite it.
	require_NoError(t, store.saveIfNewer(accOldPub, trustedNewerJWT))
	got, err = store.load(accOldPub)
	require_NoError(t, err)
	require_Equal(t, got, trustedNewerJWT)

	require_NoError(t, store.saveIfNewer(accOldPub, trustedOldJWT))
	got, err = store.load(accOldPub)
	require_NoError(t, err)
	require_Equal(t, got, trustedNewerJWT)
}

func TestDirStoreMergeVerifiesDeleteTombstone(t *testing.T) {
	opKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	opPub, _ := opKP.PublicKey()
	sysKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	sysPub, _ := sysKP.PublicKey()
	sysID, _ := sysKP.ID()
	accKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	accPub, _ := accKP.PublicKey()
	accID, _ := accKP.ID()
	otherKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	otherID, _ := otherKP.ID()

	opClaim := jwt.NewOperatorClaims(opPub)
	opClaim.Name = "OP"
	opClaim.SystemAccount = sysID
	opJWT, err := opClaim.Encode(opKP)
	require_NoError(t, err)
	sysJWT, err := jwt.NewAccountClaims(sysPub).Encode(opKP)
	require_NoError(t, err)
	accJWT, err := jwt.NewAccountClaims(accPub).Encode(opKP)
	require_NoError(t, err)

	jwtDir := t.TempDir()
	conf := createConfFile(t, fmt.Appendf(nil, `
		listen: 127.0.0.1:-1
		operator: %q
		system_account: %q
		resolver: {
			type: full
			dir: %q
			allow_delete: true
		}
		resolver_preload: {
			%s: %q
		}
	`, opJWT, sysID, jwtDir, sysID, sysJWT))
	defer removeFile(t, conf)
	s, _ := RunServerWithConfig(conf)
	defer s.Shutdown()

	dar, ok := s.AccountResolver().(*DirAccResolver)
	require_True(t, ok)
	require_NoError(t, dar.Store(accID, accJWT))

	// 1. Unsigned far-future forged tombstone MUST be rejected.
	hdr, _ := json.Marshal(map[string]string{"typ": "JWT", "alg": jwt.AlgorithmNkey})
	pay, _ := json.Marshal(map[string]any{
		"sub": accID, "iss": accID, "jti": "forged",
		"iat":  time.Now().Add(10 * 365 * 24 * time.Hour).Unix(),
		"nats": map[string]any{"type": "account", "version": 2},
	})
	forged := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(pay) + "."
	require_Error(t, dar.Merge(packTombstonePrefix+accID+"|"+forged))

	// 2. Valid operator-signed AccountClaims prefixed with "-" MUST be rejected.
	require_Error(t, dar.Merge(packTombstonePrefix+accID+"|"+accJWT))

	// 3. Valid operator-signed delete GenericClaims for a different account MUST be rejected.
	otherDel := jwt.NewGenericClaims(opPub)
	otherDel.Data["accounts"] = []string{otherID}
	otherDelJWT, err := otherDel.Encode(opKP)
	require_NoError(t, err)
	require_Error(t, dar.Merge(packTombstonePrefix+accID+"|"+otherDelJWT))

	// 4. Future NotBefore operator-signed delete claim MUST be rejected.
	futureDel := jwt.NewGenericClaims(opPub)
	futureDel.Data["accounts"] = []string{accID}
	futureDel.NotBefore = time.Now().Add(time.Hour).Unix()
	futureDelJWT, err := futureDel.Encode(opKP)
	require_NoError(t, err)
	require_Error(t, dar.Merge(packTombstonePrefix+accID+"|"+futureDelJWT))

	// Account MUST still be live with no tombstone written.
	got, err := dar.LoadAcc(accID)
	require_NoError(t, err)
	require_Equal(t, got, accJWT)
	_, err = os.Stat(filepath.Join(jwtDir, accID+fileExtension+deletedSuffix))
	require_Error(t, err)

	// 5. Valid operator-signed delete claim succeeds and persists the signed proof.
	validDel := jwt.NewGenericClaims(opPub)
	validDel.Data["accounts"] = []string{accID}
	validDelJWT, err := validDel.Encode(opKP)
	require_NoError(t, err)
	require_NoError(t, dar.Merge(packTombstonePrefix+accID+"|"+validDelJWT))
	_, err = dar.LoadAcc(accID)
	require_Error(t, err)
	tombPath := filepath.Join(jwtDir, accID+fileExtension+deletedSuffix)
	tombBytes, err := os.ReadFile(tombPath)
	require_NoError(t, err)
	require_Equal(t, string(tombBytes), validDelJWT)

	// 6. Re-merging the exact same signed proof does not rewrite the tombstone file.
	past := time.Now().Add(-time.Hour)
	require_NoError(t, os.Chtimes(tombPath, past, past))
	require_NoError(t, dar.Merge(packTombstonePrefix+accID+"|"+validDelJWT))
	fi, err := os.Stat(tombPath)
	require_NoError(t, err)
	require_True(t, fi.ModTime().Before(time.Now().Add(-30*time.Minute)))
}

func TestDirStoreSaveUpdateRefusesOlderJWT(t *testing.T) {
	dir := t.TempDir()
	dirStore, err := NewExpiringDirJWTStore(dir, false, false, NoDelete, time.Millisecond*50, 5, true, 0, nil)
	require_NoError(t, err)
	defer dirStore.Close()
	var changed int
	dirStore.changed = func(string) { changed++ }

	accountKey, err := nkeys.CreateAccount()
	require_NoError(t, err)
	pubKey, err := accountKey.PublicKey()
	require_NoError(t, err)

	account := jwt.NewAccountClaims(pubKey)
	account.Name = "old"
	olderJWT, err := account.Encode(accountKey)
	require_NoError(t, err)
	for time.Now().Unix() <= account.IssuedAt {
		time.Sleep(50 * time.Millisecond)
	}
	account.Name = "new"
	newerJWT, err := account.Encode(accountKey)
	require_NoError(t, err)
	// Same issue time as newerJWT, with other content.
	account.Name = "new-too"
	sameTimeJWT, err := account.Encode(accountKey)
	require_NoError(t, err)
	if account.IssuedAt != decodeUnverified(newerJWT).IssuedAt {
		t.Skip("the clock moved to the next second between two encodes")
	}

	loaded := func(expected string) {
		t.Helper()
		fromStore, err := dirStore.LoadAcc(pubKey)
		require_NoError(t, err)
		require_Equal(t, expected, fromStore)
	}

	// The first JWT, and then a newer one, are stored.
	require_NoError(t, dirStore.saveUpdate(pubKey, olderJWT))
	loaded(olderJWT)
	require_NoError(t, dirStore.saveUpdate(pubKey, newerJWT))
	loaded(newerJWT)
	require_Equal(t, changed, 2)

	// An older JWT is refused, with an error.
	err = dirStore.saveUpdate(pubKey, olderJWT)
	require_Error(t, err, errJWTOlderThanStored)
	loaded(newerJWT)
	require_Equal(t, changed, 2)

	// A JWT with the same issue time is stored. There is no order between the two.
	require_NoError(t, dirStore.saveUpdate(pubKey, sameTimeJWT))
	loaded(sameTimeJWT)
	require_NoError(t, dirStore.saveUpdate(pubKey, newerJWT))
	loaded(newerJWT)

	// A sync does not return an error for an older JWT.
	require_NoError(t, dirStore.saveIfNewer(pubKey, olderJWT))
	loaded(newerJWT)
}

func TestDirStoreReloadConcurrentDeleteKeepsIndexInSync(t *testing.T) {
	for range 50 {
		dir := t.TempDir()
		store, err := NewExpiringDirJWTStore(dir, false, false, HardDelete, time.Hour, 0, false, 0, nil)
		require_NoError(t, err)
		jwts := map[string]string{}
		for range 50 {
			kp, err := nkeys.CreateAccount()
			require_NoError(t, err)
			pub, err := kp.PublicKey()
			require_NoError(t, err)
			jwts[pub] = createTestAccount(t, store, 0, kp)
		}

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			store.Reload()
		}()
		go func() {
			defer wg.Done()
			for pub := range jwts {
				store.delete(pub, time.Now().Unix(), nil)
			}
		}()
		wg.Wait()

		files, err := filepath.Glob(filepath.Join(dir, "*"+fileExtension))
		require_NoError(t, err)
		store.Lock()
		tracked := len(store.expiration.idx)
		store.Unlock()
		require_Equal(t, tracked, len(files))

		// Storing a deleted JWT again must write it back to disk.
		for pub, theJWT := range jwts {
			require_NoError(t, store.saveIfNewer(pub, theJWT))
			_, err := store.LoadAcc(pub)
			require_NoError(t, err)
			break
		}
		store.Close()
	}
}

func TestDirStoreEvictionWithMissingFile(t *testing.T) {
	dir := t.TempDir()
	store, err := NewExpiringDirJWTStore(dir, false, false, HardDelete, time.Hour, 2, true, 0, nil)
	require_NoError(t, err)
	defer store.Close()

	kp1, err := nkeys.CreateAccount()
	require_NoError(t, err)
	createTestAccount(t, store, 0, kp1)
	kp2, err := nkeys.CreateAccount()
	require_NoError(t, err)
	createTestAccount(t, store, 0, kp2)

	// The least recently used JWT is the one to evict, and its file is gone.
	pub1, err := kp1.PublicKey()
	require_NoError(t, err)
	require_NoError(t, os.Remove(filepath.Join(dir, pub1+fileExtension)))

	for range 3 {
		kp, err := nkeys.CreateAccount()
		require_NoError(t, err)
		pub, err := kp.PublicKey()
		require_NoError(t, err)
		theJWT, err := jwt.NewAccountClaims(pub).Encode(kp)
		require_NoError(t, err)
		require_NoError(t, store.SaveAcc(pub, theJWT))
	}
}

func TestDirStoreExpirationWithMissingFile(t *testing.T) {
	dir := t.TempDir()
	store, err := NewExpiringDirJWTStore(dir, false, false, HardDelete, 20*time.Millisecond, 10, true, 200*time.Millisecond, nil)
	require_NoError(t, err)
	defer store.Close()

	kp1, err := nkeys.CreateAccount()
	require_NoError(t, err)
	createTestAccount(t, store, 0, kp1)
	time.Sleep(10 * time.Millisecond)
	kp2, err := nkeys.CreateAccount()
	require_NoError(t, err)
	createTestAccount(t, store, 0, kp2)

	// The first JWT to expire has its file removed, which must not block
	// the expiration of the second one.
	pub1, err := kp1.PublicKey()
	require_NoError(t, err)
	require_NoError(t, os.Remove(filepath.Join(dir, pub1+fileExtension)))

	checkFor(t, 2*time.Second, 50*time.Millisecond, func() error {
		files, err := filepath.Glob(filepath.Join(dir, "*"+fileExtension))
		if err != nil {
			return err
		}
		if len(files) != 0 {
			return fmt.Errorf("JWTs not expired: %v", files)
		}
		return nil
	})
	store.Lock()
	tracked := len(store.expiration.idx)
	store.Unlock()
	require_Equal(t, tracked, 0)
}
