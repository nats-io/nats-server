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
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strings"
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

	// A delete issued before the local JWT is ignored, without a tombstone.
	fourthKey, err := nkeys.CreateAccount()
	require_NoError(t, err)
	fourthPubKey, err := fourthKey.PublicKey()
	require_NoError(t, err)
	createTestAccount(t, a, 0, fourthKey)
	require_Error(t, a.delete(fourthPubKey, time.Now().Unix()-10, nil), errJWTReissued)
	require_True(t, live(a, fourthPubKey))
	_, err = os.Stat(filepath.Join(a.directory, normalizeDirStoreKey(fourthPubKey)+fileExtension+deletedSuffix))
	require_True(t, os.IsNotExist(err))
}

func TestDirStorePQPublicKeyDowngradeRatchet(t *testing.T) {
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

	// 1. Classical account saved initially.
	acOld := jwt.NewAccountClaims(accOldPub)
	acOld.Name = "TENANT"
	oldJWT, err := acOld.Encode(opPQ)
	require_NoError(t, err)
	require_NoError(t, store.save(accOldPub, oldJWT))

	// 2. Upgraded to PQ principal P1 (immutable sub = accOldPub).
	acP1 := jwt.NewAccountClaims(accOldPub)
	acP1.Name = "TENANT"
	acP1.PublicKey = accP1Pub
	p1JWT, err := acP1.Encode(opPQ)
	require_NoError(t, err)
	require_NoError(t, store.save(accOldPub, p1JWT))

	// 3. Attempting to downgrade PublicKey back to "" via save() MUST fail!
	acDown := jwt.NewAccountClaims(accOldPub)
	acDown.Name = "TENANT"
	downJWT, err := acDown.Encode(opPQ)
	require_NoError(t, err)
	require_Error(t, store.save(accOldPub, downJWT), errAccountPublicKeyDowngrade)

	// 4. Attempting to downgrade via saveIfNewer() with >= iat MUST fail!
	require_Error(t, store.saveIfNewer(accOldPub, downJWT), errAccountPublicKeyDowngrade)

	// 5. PQ -> PQ rotation (P1 -> P2) succeeds cleanly!
	acP2 := jwt.NewAccountClaims(accOldPub)
	acP2.Name = "TENANT"
	acP2.PublicKey = accP2Pub
	p2JWT, err := acP2.Encode(opPQ)
	require_NoError(t, err)
	require_NoError(t, store.save(accOldPub, p2JWT))
	loaded, err := store.load(accOldPub)
	require_NoError(t, err)
	require_Equal(t, loaded, p2JWT)
}

func TestDirStorePQTombstoneRatchetAndMergeResilience(t *testing.T) {
	opPQ, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	opOther, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	opPQPub, _ := opPQ.PublicKey()
	opPQID, _ := opPQ.ID()

	accOld, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	accOldPub, _ := accOld.PublicKey()
	accP1, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	accP1Pub, _ := accP1.PublicKey()
	accGood, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	accGoodPub, _ := accGood.PublicKey()
	accGoodID, _ := accGood.ID()
	accBad, _ := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	accBadPub, _ := accBad.PublicKey()
	accBadID, _ := accBad.ID()

	store, err := NewExpiringDirJWTStore(t.TempDir(), false, true, RenameDeleted, 0, 100, false, 0, nil)
	require_NoError(t, err)
	defer store.Close()

	// 1. Save PQ-migrated account, delete with RenameDeleted tombstone, then try classical reissue -> MUST fail!
	acP1 := jwt.NewAccountClaims(accOldPub)
	acP1.Name = "MIG"
	acP1.PublicKey = accP1Pub
	p1JWT, err := acP1.Encode(opPQ)
	require_NoError(t, err)
	require_NoError(t, store.save(accOldPub, p1JWT))
	require_NoError(t, store.delete(accOldPub, time.Now().UTC().Unix()+1, nil))

	acDown := jwt.NewAccountClaims(accOldPub)
	acDown.Name = "MIG"
	downJWT, err := acDown.Encode(opPQ)
	require_NoError(t, err)
	require_Error(t, store.save(accOldPub, downJWT), errAccountPublicKeyDowngrade)
	require_Error(t, store.saveIfNewer(accOldPub, downJWT), errAccountPublicKeyDowngrade)

	// 1b. Peer tombstone gossip with newer IssuedAt and empty PublicKey MUST NOT
	//     overwrite local PQ tombstone PublicKey (monotonically preserves ratchet).
	peerStore, err := NewExpiringDirJWTStore(t.TempDir(), false, true, RenameDeleted, 0, 100, false, 0, nil)
	require_NoError(t, err)
	defer peerStore.Close()
	require_NoError(t, peerStore.delete(accOldPub, time.Now().UTC().Unix()+10, nil))
	peerPack, err := peerStore.Pack(-1)
	require_NoError(t, err)
	require_NoError(t, store.Merge(peerPack))
	require_Error(t, store.save(accOldPub, downJWT), errAccountPublicKeyDowngrade)
	require_Error(t, store.saveIfNewer(accOldPub, downJWT), errAccountPublicKeyDowngrade)

	// 2. Merge with one untrusted/retired-issuer entry followed by a valid entry:
	//    Merge returns an error for the bad entry, AND still persists the valid entry!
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
			accKP, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, tc.alg)
			require_NoError(t, err)
			accPub, err := accKP.PublicKey()
			require_NoError(t, err)
			accID, err := accKP.ID()
			require_NoError(t, err)

			ac := jwt.NewAccountClaims(accPub)
			ac.Name = "ACC-" + tc.name
			acJWT, err := ac.Encode(opKP)
			require_NoError(t, err)

			s1, err := NewExpiringDirJWTStore(t.TempDir(), false, true, RenameDeleted, 0, 100, false, 0, nil)
			require_NoError(t, err)
			defer s1.Close()
			s2, err := NewExpiringDirJWTStore(t.TempDir(), false, true, RenameDeleted, 0, 100, false, 0, nil)
			require_NoError(t, err)
			defer s2.Close()

			require_NoError(t, s1.SaveAcc(accID, acJWT))
			got, err := s1.LoadAcc(accID)
			require_NoError(t, err)
			require_Equal(t, got, acJWT)

			pack, err := s1.Pack(-1)
			require_NoError(t, err)
			require_NoError(t, s2.Merge(pack))
			got2, err := s2.LoadAcc(accID)
			require_NoError(t, err)
			require_Equal(t, got2, acJWT)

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

func TestDirStorePQTombstoneOfflineGossipUpgrade(t *testing.T) {
	opPQ, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	accOld, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	accOldPub, _ := accOld.PublicKey()
	accP1, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	accP1Pub, _ := accP1.PublicKey()

	base := time.Now().UTC().Unix()

	// Stale classical JWT held by an offline node.
	acOld := jwt.NewAccountClaims(accOldPub)
	acOld.Name = "OLD"
	acOld.IssuedAt = base
	oldJWT, err := acOld.Encode(opPQ)
	require_NoError(t, err)

	// Peer rotated the account to PQ and deleted it at base+10.
	acPQ := jwt.NewAccountClaims(accOldPub)
	acPQ.Name = "MIG"
	acPQ.PublicKey = accP1Pub
	acPQ.IssuedAt = base + 5
	pqJWT, err := acPQ.Encode(opPQ)
	require_NoError(t, err)

	// Re-issued classical downgrade attempt at base+20.
	acDown := jwt.NewAccountClaims(accOldPub)
	acDown.Name = "DOWN"
	acDown.IssuedAt = base + 20
	downJWT, err := acDown.Encode(opPQ)
	require_NoError(t, err)

	// Case 1: Rejoined offline node holds stale classical live JWT and merges peer's PQ tombstone.
	peerStore, err := NewExpiringDirJWTStore(t.TempDir(), false, true, RenameDeleted, 0, 100, false, 0, nil)
	require_NoError(t, err)
	defer peerStore.Close()
	require_NoError(t, peerStore.SaveAcc(accOldPub, pqJWT))
	require_NoError(t, peerStore.delete(accOldPub, base+10, nil))
	var pqTombPacks []string
	require_NoError(t, peerStore.packWalk(100, true, func(p string) {
		pqTombPacks = append(pqTombPacks, p)
	}))
	require_True(t, len(pqTombPacks) > 0)

	rejoinDir := t.TempDir()
	rejoinStore, err := NewExpiringDirJWTStore(rejoinDir, false, true, RenameDeleted, 0, 100, false, 0, nil)
	require_NoError(t, err)
	require_NoError(t, rejoinStore.SaveAcc(accOldPub, oldJWT))
	for _, p := range pqTombPacks {
		require_NoError(t, rejoinStore.Merge(p))
	}
	// Rejoined node must reject classical downgrade immediately and after restart.
	require_Error(t, rejoinStore.save(accOldPub, downJWT), errAccountPublicKeyDowngrade)
	require_Error(t, rejoinStore.saveIfNewer(accOldPub, downJWT), errAccountPublicKeyDowngrade)
	rejoinStore.Close()

	reopened, err := NewExpiringDirJWTStore(rejoinDir, false, true, RenameDeleted, 0, 100, false, 0, nil)
	require_NoError(t, err)
	defer reopened.Close()
	require_Error(t, reopened.save(accOldPub, downJWT), errAccountPublicKeyDowngrade)

	// Case 2: Equal-timestamp classical tombstone is upgraded by incoming PQ tombstone.
	classicalTombStore, err := NewExpiringDirJWTStore(t.TempDir(), false, true, RenameDeleted, 0, 100, false, 0, nil)
	require_NoError(t, err)
	defer classicalTombStore.Close()
	require_NoError(t, classicalTombStore.SaveAcc(accOldPub, oldJWT))
	require_NoError(t, classicalTombStore.delete(accOldPub, base+10, nil))
	var classicalTombPacks []string
	require_NoError(t, classicalTombStore.packWalk(100, true, func(p string) {
		classicalTombPacks = append(classicalTombPacks, p)
	}))
	require_True(t, len(classicalTombPacks) > 0)

	freshDir := t.TempDir()
	freshStore, err := NewExpiringDirJWTStore(freshDir, false, true, RenameDeleted, 0, 100, false, 0, nil)
	require_NoError(t, err)
	for _, p := range classicalTombPacks {
		require_NoError(t, freshStore.Merge(p))
	}
	for _, p := range pqTombPacks {
		require_NoError(t, freshStore.Merge(p))
	}
	require_Error(t, freshStore.save(accOldPub, downJWT), errAccountPublicKeyDowngrade)
	freshStore.Close()

	freshReopened, err := NewExpiringDirJWTStore(freshDir, false, true, RenameDeleted, 0, 100, false, 0, nil)
	require_NoError(t, err)
	defer freshReopened.Close()
	require_Error(t, freshReopened.save(accOldPub, downJWT), errAccountPublicKeyDowngrade)
}

func TestDirStorePQDowngradeRatchetOnExpiryAndLRUEviction(t *testing.T) {
	opPQ, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	accOld, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	accOldPub, _ := accOld.PublicKey()
	accP1, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	accP1Pub, _ := accP1.PublicKey()

	makePQJWT := func(exp int64) string {
		ac := jwt.NewAccountClaims(accOldPub)
		ac.Name = "MIG"
		ac.PublicKey = accP1Pub
		ac.Expires = exp
		tok, err := ac.Encode(opPQ)
		require_NoError(t, err)
		return tok
	}
	makeClassicalJWT := func() string {
		ac := jwt.NewAccountClaims(accOldPub)
		ac.Name = "DOWN"
		ac.IssuedAt = time.Now().UTC().Unix() + 60
		tok, err := ac.Encode(opPQ)
		require_NoError(t, err)
		return tok
	}

	// 1. RenameDeleted with expiring PQ JWT writes a PQ tombstone that survives restart.
	dirRename := t.TempDir()
	sRename, err := NewExpiringDirJWTStore(dirRename, false, true, RenameDeleted, 0, 100, false, 50*time.Millisecond, nil)
	require_NoError(t, err)
	require_NoError(t, sRename.SaveAcc(accOldPub, makePQJWT(time.Now().UTC().Unix()+1)))
	checkFor(t, 4*time.Second, 50*time.Millisecond, func() error {
		if _, err := sRename.LoadAcc(accOldPub); err == nil {
			return fmt.Errorf("expected expired JWT to be removed")
		}
		return nil
	})
	downJWT := makeClassicalJWT()
	require_Error(t, sRename.save(accOldPub, downJWT), errAccountPublicKeyDowngrade)
	sRename.Close()

	sRenameReopened, err := NewExpiringDirJWTStore(dirRename, false, true, RenameDeleted, 0, 100, false, 0, nil)
	require_NoError(t, err)
	defer sRenameReopened.Close()
	require_Error(t, sRenameReopened.save(accOldPub, downJWT), errAccountPublicKeyDowngrade)

	// 2. HardDelete (CACHE TTL expiry) retains in-memory PQ ratchet while running.
	dirTTL := t.TempDir()
	sTTL, err := NewExpiringDirJWTStore(dirTTL, false, false, HardDelete, 100*time.Millisecond, 100, false, 50*time.Millisecond, nil)
	require_NoError(t, err)
	defer sTTL.Close()
	require_NoError(t, sTTL.SaveAcc(accOldPub, makePQJWT(0)))
	// Poll disk without calling LoadAcc so we do not refresh the TTL access timestamp.
	checkFor(t, 3*time.Second, 50*time.Millisecond, func() error {
		if _, err := os.Stat(filepath.Join(dirTTL, accOldPub+fileExtension)); !os.IsNotExist(err) {
			return fmt.Errorf("expected TTL-expired JWT file to be removed")
		}
		return nil
	})
	_, err = sTTL.LoadAcc(accOldPub)
	require_Error(t, err)
	require_Error(t, sTTL.save(accOldPub, downJWT), errAccountPublicKeyDowngrade)
	require_Error(t, sTTL.saveIfNewer(accOldPub, downJWT), errAccountPublicKeyDowngrade)

	// 3. CACHE LRU eviction retains in-memory PQ ratchet while running.
	sLRU, err := NewExpiringDirJWTStore(t.TempDir(), false, false, HardDelete, 0, 1, true, 0, nil)
	require_NoError(t, err)
	defer sLRU.Close()
	require_NoError(t, sLRU.SaveAcc(accOldPub, makePQJWT(0)))

	accOther, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	accOtherPub, _ := accOther.PublicKey()
	accOtherID, _ := accOther.ID()
	otherJWT, err := jwt.NewAccountClaims(accOtherPub).Encode(opPQ)
	require_NoError(t, err)
	require_NoError(t, sLRU.SaveAcc(accOtherID, otherJWT))

	// First account was evicted by limit=1, yet classical downgrade must still be rejected.
	_, err = sLRU.LoadAcc(accOldPub)
	require_Error(t, err)
	require_Error(t, sLRU.save(accOldPub, downJWT), errAccountPublicKeyDowngrade)
	require_Error(t, sLRU.saveIfNewer(accOldPub, downJWT), errAccountPublicKeyDowngrade)
}

func TestDirStoreMergePrefersPQOverNewerClassicalIAT(t *testing.T) {
	opPQ, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteOperator, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	accOld, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgEd25519)
	require_NoError(t, err)
	accOldPub, _ := accOld.PublicKey()
	accP1, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteAccount, nkeys.AlgMLDSA44)
	require_NoError(t, err)
	accP1Pub, _ := accP1.PublicKey()

	base := time.Now().UTC().Unix()
	acPQ := jwt.NewAccountClaims(accOldPub)
	acPQ.Name = "PQ"
	acPQ.PublicKey = accP1Pub
	acPQ.IssuedAt = base
	pqJWT, err := acPQ.Encode(opPQ)
	require_NoError(t, err)

	acClassicalNewer := jwt.NewAccountClaims(accOldPub)
	acClassicalNewer.Name = "CLASSICAL-NEWER"
	acClassicalNewer.IssuedAt = base + 30
	classicalJWT, err := acClassicalNewer.Encode(opPQ)
	require_NoError(t, err)

	// Node A has classical JWT with newer iat; merging Node B's PQ JWT (older iat) must upgrade to PQ.
	storeA, err := NewExpiringDirJWTStore(t.TempDir(), false, true, RenameDeleted, 0, 100, false, 0, nil)
	require_NoError(t, err)
	defer storeA.Close()
	storeB, err := NewExpiringDirJWTStore(t.TempDir(), false, true, RenameDeleted, 0, 100, false, 0, nil)
	require_NoError(t, err)
	defer storeB.Close()

	require_NoError(t, storeA.SaveAcc(accOldPub, classicalJWT))
	require_NoError(t, storeB.SaveAcc(accOldPub, pqJWT))

	packB, err := storeB.Pack(-1)
	require_NoError(t, err)
	require_NoError(t, storeA.Merge(packB))
	gotA, err := storeA.LoadAcc(accOldPub)
	require_NoError(t, err)
	require_Equal(t, gotA, pqJWT)

	// Reverse direction: Node B rejects classical downgrade even though classical iat is newer.
	require_Error(t, storeB.saveIfNewer(accOldPub, classicalJWT), errAccountPublicKeyDowngrade)
	gotB, err := storeB.LoadAcc(accOldPub)
	require_NoError(t, err)
	require_Equal(t, gotB, pqJWT)
}
