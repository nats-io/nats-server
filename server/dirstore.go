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
	"container/heap"
	"container/list"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nkeys"

	"github.com/nats-io/jwt/v2" // only used to decode, not for storage
)

const (
	fileExtension = ".jwt"
	// A deleted JWT is renamed with this suffix and acts as a tombstone.
	deletedSuffix = ".deleted"
	// Marks a tombstone in a pack. Older servers reject it as an invalid account key.
	packTombstonePrefix = "-"
)

// Returned if a delete is ignored, since the JWT was re-issued after it.
var (
	errJWTReissued              = errors.New("jwt was re-issued after the delete")
	errAccountAlreadyRolledOver = errors.New("account already rolled over")
)

// validatePathExists checks that the provided path exists and is a dir if requested
func validatePathExists(path string, dir bool) (string, error) {
	if path == _EMPTY_ {
		return _EMPTY_, errors.New("path is not specified")
	}

	abs, err := filepath.Abs(path)
	if err != nil {
		return _EMPTY_, fmt.Errorf("error parsing path [%s]: %v", abs, err)
	}

	var finfo os.FileInfo
	if finfo, err = os.Stat(abs); err != nil {
		if os.IsNotExist(err) {
			return _EMPTY_, fmt.Errorf("the path [%s] doesn't exist", abs)
		}
		return _EMPTY_, fmt.Errorf("error accessing path [%s]: %v", abs, err)
	}

	mode := finfo.Mode()
	if dir && mode.IsRegular() {
		return _EMPTY_, fmt.Errorf("the path [%s] is not a directory", abs)
	}

	if !dir && mode.IsDir() {
		return _EMPTY_, fmt.Errorf("the path [%s] is not a file", abs)
	}

	return abs, nil
}

// ValidateDirPath checks that the provided path exists and is a dir
func validateDirPath(path string) (string, error) {
	return validatePathExists(path, true)
}

// JWTChanged functions are called when the store file watcher notices a JWT changed
type JWTChanged func(publicKey string)

// DirJWTStore implements the JWT Store interface, keeping JWTs in an optionally sharded
// directory structure
type DirJWTStore struct {
	sync.Mutex
	directory        string
	shard            bool
	readonly         bool
	deleteType       deleteType
	operator         map[string]string
	rolloverBindings map[string]string
	expiration       *expirationTracker
	changed          JWTChanged
	deleted          JWTChanged
	verify           func(claimJWT string) (*jwt.AccountClaims, error)
}

func newDir(dirPath string, create bool) (string, error) {
	fullPath, err := validateDirPath(dirPath)
	if err != nil {
		if !create {
			return _EMPTY_, err
		}
		if err = os.MkdirAll(dirPath, defaultDirPerms); err != nil {
			return _EMPTY_, err
		}
		if fullPath, err = validateDirPath(dirPath); err != nil {
			return _EMPTY_, err
		}
	}
	return fullPath, nil
}

// future proofing in case new options will be added
type dirJWTStoreOption any

// Creates a directory based jwt store.
// Reads files only, does NOT watch directories and files.
func NewImmutableDirJWTStore(dirPath string, shard bool, _ ...dirJWTStoreOption) (*DirJWTStore, error) {
	theStore, err := NewDirJWTStore(dirPath, shard, false, nil)
	if err != nil {
		return nil, err
	}
	theStore.readonly = true
	return theStore, nil
}

// Creates a directory based jwt store.
// Operates on files only, does NOT watch directories and files.
func NewDirJWTStore(dirPath string, shard bool, create bool, _ ...dirJWTStoreOption) (*DirJWTStore, error) {
	fullPath, err := newDir(dirPath, create)
	if err != nil {
		return nil, err
	}
	theStore := &DirJWTStore{
		directory: fullPath,
		shard:     shard,
	}
	if err := theStore.loadRolloverBindingsLocked(); err != nil {
		return nil, err
	}
	return theStore, nil
}

type deleteType int

const (
	NoDelete deleteType = iota
	RenameDeleted
	HardDelete
)

// Creates a directory based jwt store.
//
// When ttl is set deletion of file is based on it and not on the jwt expiration
// To completely disable expiration (including expiration in jwt) set ttl to max duration time.Duration(math.MaxInt64)
//
// limit defines how many files are allowed at any given time. Set to math.MaxInt64 to disable.
// evictOnLimit determines the behavior once limit is reached.
// * true - Evict based on lru strategy
// * false - return an error
func NewExpiringDirJWTStore(dirPath string, shard bool, create bool, delete deleteType, expireCheck time.Duration, limit int64,
	evictOnLimit bool, ttl time.Duration, changeNotification JWTChanged, _ ...dirJWTStoreOption) (*DirJWTStore, error) {
	fullPath, err := newDir(dirPath, create)
	if err != nil {
		return nil, err
	}
	theStore := &DirJWTStore{
		directory:  fullPath,
		shard:      shard,
		deleteType: delete,
		changed:    changeNotification,
	}
	if err := theStore.loadRolloverBindingsLocked(); err != nil {
		return nil, err
	}
	if expireCheck <= 0 {
		if ttl != 0 {
			expireCheck = ttl / 2
		}
		if expireCheck == 0 || expireCheck > time.Minute {
			expireCheck = time.Minute
		}
	}
	if limit <= 0 {
		limit = math.MaxInt64
	}
	theStore.startExpiring(expireCheck, limit, evictOnLimit, ttl)
	theStore.Lock()
	err = filepath.Walk(dirPath, func(path string, info os.FileInfo, err error) error {
		if strings.HasSuffix(path, fileExtension) {
			_, file := filepath.Split(path)
			pkey := strings.TrimSuffix(file, fileExtension)
			if next, rolled := theStore.rolloverBindings[pkey]; rolled && next != _EMPTY_ && next != pkey {
				if !theStore.readonly {
					_ = os.Remove(path)
				}
				return nil
			}
			if theJwt, err := os.ReadFile(path); err == nil {
				hash := sha256.Sum256(theJwt)
				theStore.expiration.track(pkey, &hash, string(theJwt))
			}
		}
		return nil
	})
	theStore.Unlock()
	if err != nil {
		theStore.Close()
		return nil, err
	}
	return theStore, err
}

func (store *DirJWTStore) IsReadOnly() bool {
	return store.readonly
}

func (store *DirJWTStore) LoadAcc(publicKey string) (string, error) {
	return store.load(publicKey)
}

func (store *DirJWTStore) SaveAcc(publicKey string, theJWT string) error {
	return store.save(publicKey, theJWT)
}

func (store *DirJWTStore) LoadAct(hash string) (string, error) {
	return store.load(hash)
}

func (store *DirJWTStore) SaveAct(hash string, theJWT string) error {
	return store.save(hash, theJWT)
}

func (store *DirJWTStore) Close() {
	store.Lock()
	defer store.Unlock()
	if store.expiration != nil {
		store.expiration.close()
		store.expiration = nil
	}
}

// Pack up to maxJWTs into a package
func (store *DirJWTStore) Pack(maxJWTs int) (string, error) {
	count := 0
	var pack []string
	if maxJWTs > 0 {
		pack = make([]string, 0, maxJWTs)
	} else {
		pack = []string{}
	}
	store.Lock()
	err := filepath.Walk(store.directory, func(path string, info os.FileInfo, err error) error {
		if info != nil && !info.IsDir() && strings.HasSuffix(path, fileExtension) { // this is a JWT
			if count == maxJWTs { // won't match negative
				return nil
			}
			pubKey := strings.TrimSuffix(filepath.Base(path), fileExtension)
			if store.expiration != nil {
				if _, ok := store.expiration.idx[pubKey]; !ok {
					return nil // only include indexed files
				}
			}
			jwtBytes, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if store.expiration != nil {
				ut, err := jwt.ParseGenericUnverified(string(jwtBytes))
				if err == nil {
					if exp := ut.UnverifiedClaims().Claims().Expires; exp > 0 && exp < time.Now().Unix() {
						return nil
					}
				}
			}
			pack = append(pack, fmt.Sprintf("%s|%s", pubKey, string(jwtBytes)))
			count++
		}
		return nil
	})
	store.Unlock()
	if err != nil {
		return _EMPTY_, err
	} else {
		return strings.Join(pack, "\n"), nil
	}
}

// Pack up to maxJWTs into a message and invoke callback with it
func (store *DirJWTStore) PackWalk(maxJWTs int, cb func(partialPackMsg string)) error {
	return store.packWalk(maxJWTs, false, cb)
}

// packWalk packs JWTs like PackWalk, and tombstones if requested.
func (store *DirJWTStore) packWalk(maxJWTs int, tombstones bool, cb func(partialPackMsg string)) error {
	if maxJWTs <= 0 || cb == nil {
		return errors.New("bad arguments to PackWalk")
	}
	var packMsg []string
	store.Lock()
	dir := store.directory
	exp := store.expiration
	store.Unlock()
	add := func(line string) {
		packMsg = append(packMsg, line)
		if len(packMsg) == maxJWTs { // won't match negative
			cb(strings.Join(packMsg, "\n"))
			packMsg = nil
		}
	}
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if info != nil && !info.IsDir() && strings.HasSuffix(path, fileExtension) { // this is a JWT
			pubKey := strings.TrimSuffix(filepath.Base(path), fileExtension)
			store.Lock()
			if exp != nil {
				if _, ok := exp.idx[pubKey]; !ok {
					store.Unlock()
					return nil // only include indexed files
				}
			}
			jwtBytes, err := os.ReadFile(path)
			store.Unlock()
			if err != nil {
				return err
			}
			if len(jwtBytes) == 0 {
				// Skip if no contents in the JWT.
				return nil
			}
			if exp != nil {
				ut, err := jwt.ParseGenericUnverified(string(jwtBytes))
				if err == nil {
					if e := ut.UnverifiedClaims().Claims().Expires; e > 0 && e < time.Now().Unix() {
						return nil
					}
				}
			}
			add(fmt.Sprintf("%s|%s", pubKey, string(jwtBytes)))
		} else if tombstones && info != nil && !info.IsDir() && strings.HasSuffix(path, fileExtension+deletedSuffix) {
			jwtBytes, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			pubKey := strings.TrimSuffix(filepath.Base(path), fileExtension+deletedSuffix)
			add(fmt.Sprintf("%s%s|%s", packTombstonePrefix, pubKey, string(jwtBytes)))
		}
		return nil
	})
	if packMsg != nil {
		cb(strings.Join(packMsg, "\n"))
	}
	return err
}

// Merge takes the JWTs from package and adds them to the store
// Merge is destructive in the sense that it doesn't check if the JWT
// is newer or anything like that.
func (store *DirJWTStore) Merge(pack string) error {
	newJWTs := strings.Split(pack, "\n")
	for _, line := range newJWTs {
		if line == _EMPTY_ { // ignore blank lines
			continue
		}
		split := strings.Split(line, "|")
		if len(split) != 2 {
			return fmt.Errorf("line in package didn't contain 2 entries: %q", line)
		}
		pubKey, tombstone := strings.CutPrefix(split[0], packTombstonePrefix)
		pubKey = normalizeDirStoreKey(pubKey)
		if !nkeys.IsValidAccountID(pubKey) {
			return fmt.Errorf("key to merge is not a valid public account key")
		}
		if !tombstone {
			if err := store.saveIfNewer(pubKey, split[1]); err != nil {
				return err
			}
			continue
		}
		// Apply a delete that a peer sent during sync.
		if deleted := decodeUnverified(split[1]); deleted.Subject != pubKey {
			return fmt.Errorf("jwt subject nkey and provided nkey do not match")
		} else if store.deleteType != NoDelete {
			// A peer's delete doesn't apply to a JWT re-issued after it.
			if err := store.delete(pubKey, deleted.IssuedAt, deleted); err != nil && err != errJWTReissued {
				return err
			}
		}
	}
	return nil
}

func (store *DirJWTStore) Reload() error {
	store.Lock()
	exp := store.expiration
	if exp == nil || store.readonly {
		store.Unlock()
		return nil
	}
	idx := exp.idx
	changed := store.changed
	isCache := store.expiration.evictOnLimit
	// Reload persisted rollover bindings before resetting the live index so a
	// corrupt or unreadable binding file never clears a healthy index.
	if err := store.loadRolloverBindingsLocked(); err != nil {
		store.Unlock()
		return err
	}
	// clear out indexing data structures
	exp.heap = make([]*jwtItem, 0, len(exp.heap))
	exp.idx = make(map[string]*list.Element)
	exp.lru = list.New()
	exp.hash = [sha256.Size]byte{}
	store.Unlock()
	return filepath.Walk(store.directory, func(path string, info os.FileInfo, err error) error {
		if strings.HasSuffix(path, fileExtension) {
			_, file := filepath.Split(path)
			pkey := strings.TrimSuffix(file, fileExtension)
			store.Lock()
			next, rolled := store.rolloverBindings[pkey]
			store.Unlock()
			if rolled && next != _EMPTY_ && next != pkey {
				if !store.readonly {
					_ = os.Remove(path)
				}
				return nil
			}
			if theJwt, err := os.ReadFile(path); err == nil {
				hash := sha256.Sum256(theJwt)
				notify := isCache // for cache, issue cb even when file not present (may have been evicted)
				if i, ok := idx[pkey]; ok {
					notify = !bytes.Equal(i.Value.(*jwtItem).hash[:], hash[:])
				}
				store.Lock()
				exp.track(pkey, &hash, string(theJwt))
				store.Unlock()
				if notify && changed != nil {
					changed(pkey)
				}
			}
		}
		return nil
	})
}

func normalizeDirStoreKey(publicKey string) string {
	if nkeys.IsValidID(publicKey) {
		return publicKey
	}
	if id, err := nkeys.IDFromPublicKey(publicKey); err == nil {
		return id
	}
	return publicKey
}

func (store *DirJWTStore) pathForKey(publicKey string) string {
	if len(publicKey) < 2 {
		return _EMPTY_
	}
	if !nkeys.IsValidID(publicKey) {
		return _EMPTY_
	}
	fileName := fmt.Sprintf("%s%s", publicKey, fileExtension)
	if store.shard {
		last := publicKey[len(publicKey)-2:]
		return filepath.Join(store.directory, last, fileName)
	} else {
		return filepath.Join(store.directory, fileName)
	}
}

const rolloverBindingsFile = "rollover_bindings.json"

type persistedRolloverBindings struct {
	Bindings map[string]string `json:"bindings"`
}

func (store *DirJWTStore) loadRolloverBindingsLocked() error {
	if store.directory == _EMPTY_ {
		return nil
	}
	data, err := os.ReadFile(filepath.Join(store.directory, rolloverBindingsFile))
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("failed to read %s: %w", rolloverBindingsFile, err)
	}
	var pb persistedRolloverBindings
	if err := json.Unmarshal(data, &pb); err != nil {
		return fmt.Errorf("failed to parse %s: %w", rolloverBindingsFile, err)
	}
	if len(pb.Bindings) > 0 {
		store.rolloverBindings = pb.Bindings
	}
	return nil
}

func (store *DirJWTStore) persistRolloverBindingsLocked(bindings map[string]string) error {
	if store.readonly || store.directory == _EMPTY_ {
		return nil
	}
	data, err := json.Marshal(persistedRolloverBindings{Bindings: bindings})
	if err != nil {
		return err
	}
	target := filepath.Join(store.directory, rolloverBindingsFile)
	tmp := target + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, defaultFilePerms)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, target); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

func (store *DirJWTStore) resolveLatestKeyLocked(publicKey string) string {
	cur := publicKey
	for i := 0; i <= jwt.MaxPredecessorChain+1; i++ {
		next, ok := store.rolloverBindings[cur]
		if !ok || next == _EMPTY_ || next == cur {
			break
		}
		cur = next
	}
	return cur
}

func (store *DirJWTStore) rolloverChainKeysLocked(publicKey string) (string, []string) {
	latest := store.resolveLatestKeyLocked(publicKey)
	seen := map[string]struct{}{latest: {}}
	keys := []string{latest}
	if publicKey != latest {
		seen[publicKey] = struct{}{}
		keys = append(keys, publicKey)
	}
	for pred := range store.rolloverBindings {
		if store.resolveLatestKeyLocked(pred) == latest {
			if _, ok := seen[pred]; !ok {
				seen[pred] = struct{}{}
				keys = append(keys, pred)
			}
		}
	}
	return latest, keys
}

type rolloverLink struct {
	pred string
	next string
}

func (store *DirJWTStore) checkRolloverLocked(theJWT string, verified *jwt.AccountClaims) ([]rolloverLink, error) {
	ac := verified
	if ac == nil {
		ut, err := jwt.ParseUnverified(theJWT)
		if err != nil || ut.Type() != jwt.AccountClaim {
			return nil, nil
		}
		var ok bool
		ac, ok = ut.UnverifiedClaims().(*jwt.AccountClaims)
		if !ok {
			return nil, nil
		}
		if len(ac.Predecessors) > 0 {
			if _, err := ac.VerifySuccessionChain(); err != nil {
				return nil, fmt.Errorf("invalid account succession chain: %w", err)
			}
		}
	}
	if existing, rolled := store.rolloverBindings[ac.Subject]; rolled && existing != _EMPTY_ && existing != ac.Subject {
		return nil, fmt.Errorf("account %q already rolled over to %q, cannot revert: %w", ac.Subject, existing, errAccountAlreadyRolledOver)
	}
	if len(ac.Predecessors) == 0 {
		return nil, nil
	}
	links := make([]rolloverLink, 0, len(ac.Predecessors))
	for i, p := range ac.Predecessors {
		nextID := ac.Subject
		if i+1 < len(ac.Predecessors) {
			nextID = ac.Predecessors[i+1].Account
		}
		if existing, exists := store.rolloverBindings[p.Account]; exists && existing != nextID {
			return nil, fmt.Errorf("predecessor account %q already bound to %q, cannot rebind to %q", p.Account, existing, nextID)
		}
		links = append(links, rolloverLink{pred: p.Account, next: nextID})
	}
	return links, nil
}

func (store *DirJWTStore) recordRolloverLocked(links []rolloverLink) ([]string, error) {
	if len(links) == 0 {
		return nil, nil
	}
	dirty := false
	preds := make([]string, 0, len(links))
	for _, l := range links {
		preds = append(preds, l.pred)
		if store.rolloverBindings[l.pred] != l.next {
			dirty = true
		}
	}
	if !dirty {
		return preds, nil
	}
	nextBindings := make(map[string]string, len(store.rolloverBindings)+len(links))
	for k, v := range store.rolloverBindings {
		nextBindings[k] = v
	}
	for _, l := range links {
		nextBindings[l.pred] = l.next
	}
	if err := store.persistRolloverBindingsLocked(nextBindings); err != nil {
		return nil, err
	}
	store.rolloverBindings = nextBindings
	return preds, nil
}

// Load checks the memory store and returns the matching JWT or an error
// Assumes lock is NOT held
func (store *DirJWTStore) load(publicKey string) (string, error) {
	publicKey = normalizeDirStoreKey(publicKey)
	store.Lock()
	defer store.Unlock()
	lookupKey := store.resolveLatestKeyLocked(publicKey)
	if path := store.pathForKey(lookupKey); path == _EMPTY_ {
		return _EMPTY_, fmt.Errorf("invalid public key")
	} else if data, err := os.ReadFile(path); err != nil {
		return _EMPTY_, err
	} else {
		if store.expiration != nil {
			store.expiration.updateTrack(lookupKey)
		}
		return string(data), nil
	}
}

// write that keeps hash of all jwt in sync
// Assumes the lock is held. Does return true or an error never both.
func (store *DirJWTStore) write(path string, publicKey string, theJWT string) (bool, error) {
	if len(theJWT) == 0 {
		return false, fmt.Errorf("invalid JWT")
	}
	var newHash *[sha256.Size]byte
	if store.expiration != nil {
		h := sha256.Sum256([]byte(theJWT))
		newHash = &h
		if v, ok := store.expiration.idx[publicKey]; ok {
			store.expiration.updateTrack(publicKey)
			// this write is an update, move to back
			it := v.Value.(*jwtItem)
			oldHash := it.hash[:]
			if bytes.Equal(oldHash, newHash[:]) {
				return false, nil
			}
		} else if int64(store.expiration.Len()) >= store.expiration.limit {
			if !store.expiration.evictOnLimit {
				return false, errors.New("jwt store is full")
			}
			// this write is an add, pick the least recently used value for removal
			i := store.expiration.lru.Front().Value.(*jwtItem)
			if err := os.Remove(store.pathForKey(i.publicKey)); err != nil {
				return false, err
			} else {
				store.expiration.unTrack(i.publicKey)
			}
		}
	}
	if err := os.WriteFile(path, []byte(theJWT), defaultFilePerms); err != nil {
		return false, err
	} else if store.expiration != nil {
		store.expiration.track(publicKey, newHash, theJWT)
	}
	return true, nil
}

// delete applies a delete issued at deletedAt, and removes the local JWT.
// With RenameDeleted, a tombstone records the delete, even without a local JWT.
// The deleted claims, if known, are kept in the tombstone for recovery.
func (store *DirJWTStore) delete(publicKey string, deletedAt int64, deleted *jwt.AccountClaims) error {
	if store.readonly {
		return fmt.Errorf("store is read-only")
	} else if store.deleteType == NoDelete {
		return fmt.Errorf("store is not set up to for delete")
	}
	publicKey = normalizeDirStoreKey(publicKey)
	store.Lock()
	defer store.Unlock()
	if store.pathForKey(publicKey) == _EMPTY_ {
		return fmt.Errorf("invalid public key")
	}
	latest, chainKeys := store.rolloverChainKeysLocked(publicKey)
	latestPath := store.pathForKey(latest)
	if latestPath == _EMPTY_ {
		return fmt.Errorf("invalid public key")
	}
	latestLive, err := readUnverified(latestPath)
	if err != nil {
		return err
	} else if latestLive != nil && latestLive.IssuedAt > deletedAt {
		// Ignore the delete if the latest JWT was re-issued after it.
		return errJWTReissued
	}
	if latestLive != nil {
		for _, p := range latestLive.Predecessors {
			found := false
			for _, existing := range chainKeys {
				if existing == p.Account {
					found = true
					break
				}
			}
			if !found {
				chainKeys = append(chainKeys, p.Account)
			}
		}
	}
	for _, key := range chainKeys {
		delCopy := deleted
		if key != latest {
			delCopy = nil
		}
		if err := store.deleteOneLocked(key, deletedAt, delCopy); err != nil {
			if key == latest || !errors.Is(err, errJWTReissued) {
				return err
			}
		}
	}
	return nil
}

func (store *DirJWTStore) deleteOneLocked(publicKey string, deletedAt int64, deleted *jwt.AccountClaims) error {
	name := store.pathForKey(publicKey)
	if name == _EMPTY_ {
		return fmt.Errorf("invalid public key")
	}
	live, err := readUnverified(name)
	if err != nil {
		return err
	} else if live != nil {
		// Ignore the delete if the JWT was re-issued after it.
		if live.IssuedAt > deletedAt {
			return errJWTReissued
		}
		deleted = live
	}
	if store.deleteType == RenameDeleted {
		tomb, err := readUnverified(name + deletedSuffix)
		if err != nil {
			return err
		}
		// Keep the latest delete.
		if tomb == nil || tomb.IssuedAt < deletedAt {
			if deleted == nil {
				deleted = tomb
			}
			if deleted == nil {
				deleted = &jwt.AccountClaims{}
			}
			tombClaims := *deleted
			tombClaims.Subject, tombClaims.IssuedAt = publicKey, deletedAt
			// The tombstone has no signature, since a deleted JWT must be re-issued anyway.
			header, _ := json.Marshal(jwt.Header{Type: jwt.TokenTypeJwt, Algorithm: jwt.AlgorithmNkey})
			payload, err := json.Marshal(&tombClaims)
			if err != nil {
				return err
			}
			tombstone := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(payload) + "."
			if err := os.MkdirAll(filepath.Dir(name), defaultDirPerms); err != nil {
				return err
			}
			if err := os.WriteFile(name+deletedSuffix, []byte(tombstone), defaultFilePerms); err != nil {
				return err
			}
		}
	}
	if live == nil {
		return nil
	}
	if err := os.Remove(name); err != nil && !os.IsNotExist(err) {
		return err
	}
	store.expiration.unTrack(publicKey)
	if store.deleted != nil {
		store.deleted(publicKey)
	}
	return nil
}

// readUnverified reads the account claims of a JWT or tombstone, without verifying a signature.
// It returns nil if the file doesn't exist, and empty claims if it can't be decoded.
func readUnverified(path string) (*jwt.AccountClaims, error) {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	return decodeUnverified(string(data)), nil
}

// decodeUnverified decodes account claims without verifying the signature.
// It returns empty claims if they can't be decoded.
func decodeUnverified(token string) *jwt.AccountClaims {
	var claims jwt.AccountClaims
	if parts := strings.Split(token, "."); len(parts) == 3 {
		if payload, err := base64.RawURLEncoding.DecodeString(parts[1]); err == nil {
			json.Unmarshal(payload, &claims)
		}
	}
	return &claims
}

func (store *DirJWTStore) verifyAndNormalizeKey(publicKey, theJWT string) (string, *jwt.AccountClaims, error) {
	publicKey = normalizeDirStoreKey(publicKey)
	store.Lock()
	verifyFn := store.verify
	store.Unlock()
	if verifyFn != nil {
		ac, err := verifyFn(theJWT)
		if err != nil {
			return _EMPTY_, nil, err
		}
		if ac != nil && ac.Subject != _EMPTY_ && ac.Subject != publicKey {
			if !ac.HasAccountID(publicKey) {
				return _EMPTY_, nil, fmt.Errorf("jwt subject nkey and provided nkey do not match")
			}
			publicKey = ac.Subject
		}
		return publicKey, ac, nil
	}
	if ut, err := jwt.ParseUnverified(theJWT); err == nil && ut.Type() == jwt.AccountClaim {
		if ac, ok := ut.UnverifiedClaims().(*jwt.AccountClaims); ok && ac.Subject != _EMPTY_ && ac.Subject != publicKey {
			if ac.HasAccountID(publicKey) {
				publicKey = ac.Subject
			}
		}
	}
	return publicKey, nil, nil
}

// writeAndRecordRolloverLocked writes theJWT to path and durably persists any
// rollover bindings. If binding persistence fails, the JWT write is rolled back
// so the store never exposes an uncommitted rollover.
func (store *DirJWTStore) writeAndRecordRolloverLocked(path, publicKey, theJWT string, links []rolloverLink) (bool, []string, error) {
	var prevData []byte
	var prevExists bool
	var evictedKey, evictedPath string
	var evictedData []byte
	if len(links) > 0 {
		if data, rerr := os.ReadFile(path); rerr == nil {
			prevData = data
			prevExists = true
		} else if !os.IsNotExist(rerr) {
			return false, nil, rerr
		}
		// If store.write will evict an LRU victim on add, snapshot it so we can
		// restore it if binding persistence fails.
		if store.expiration != nil && store.expiration.evictOnLimit {
			if _, ok := store.expiration.idx[publicKey]; !ok && int64(store.expiration.Len()) >= store.expiration.limit {
				if front := store.expiration.lru.Front(); front != nil {
					victim := front.Value.(*jwtItem)
					vp := store.pathForKey(victim.publicKey)
					if vp != _EMPTY_ {
						if vd, verr := os.ReadFile(vp); verr == nil {
							evictedKey, evictedPath, evictedData = victim.publicKey, vp, vd
						}
					}
				}
			}
		}
	}
	changed, err := store.write(path, publicKey, theJWT)
	if err != nil {
		return false, nil, err
	}
	if len(links) == 0 {
		return changed, nil, nil
	}
	preds, err := store.recordRolloverLocked(links)
	if err != nil {
		if prevExists {
			_ = os.WriteFile(path, prevData, defaultFilePerms)
			if store.expiration != nil {
				h := sha256.Sum256(prevData)
				store.expiration.track(publicKey, &h, string(prevData))
			}
		} else {
			_ = os.Remove(path)
			if store.expiration != nil {
				store.expiration.unTrack(publicKey)
			}
		}
		if evictedKey != _EMPTY_ {
			if os.WriteFile(evictedPath, evictedData, defaultFilePerms) == nil && store.expiration != nil {
				h := sha256.Sum256(evictedData)
				store.expiration.track(evictedKey, &h, string(evictedData))
			}
		}
		return false, nil, err
	}
	// Remove and untrack superseded predecessor JWT files now that N.jwt and
	// rollover_bindings.json are durably committed. LoadAcc(pred) continues
	// resolving pred -> N via rolloverBindings, while Hash() and Pack() stay
	// identical across peers regardless of whether they learned A or N first.
	for _, p := range preds {
		if p == _EMPTY_ || p == publicKey {
			continue
		}
		if pp := store.pathForKey(p); pp != _EMPTY_ {
			_ = os.Remove(pp)
		}
		store.expiration.unTrack(p)
	}
	return changed, preds, nil
}

// Save puts the JWT in a map by public key and performs update callbacks
// Assumes lock is NOT held
func (store *DirJWTStore) save(publicKey string, theJWT string) error {
	if store.readonly {
		return fmt.Errorf("store is read-only")
	}
	publicKey, verifiedAC, err := store.verifyAndNormalizeKey(publicKey, theJWT)
	if err != nil {
		return err
	}
	store.Lock()
	path := store.pathForKey(publicKey)
	if path == _EMPTY_ {
		store.Unlock()
		return fmt.Errorf("invalid public key")
	}
	dirPath := filepath.Dir(path)
	if _, err := validateDirPath(dirPath); err != nil {
		if err := os.MkdirAll(dirPath, defaultDirPerms); err != nil {
			store.Unlock()
			return err
		}
	}
	// Only a re-issued JWT can replace a delete.
	if deleted, err := store.isDeleted(path, decodeUnverified(theJWT).IssuedAt); err != nil {
		store.Unlock()
		return err
	} else if deleted {
		store.Unlock()
		return fmt.Errorf("jwt was deleted, it must be re-issued")
	}
	links, err := store.checkRolloverLocked(theJWT, verifiedAC)
	if err != nil {
		store.Unlock()
		return err
	}
	changed, preds, err := store.writeAndRecordRolloverLocked(path, publicKey, theJWT, links)
	cb := store.changed
	store.Unlock()
	if err == nil && changed && cb != nil {
		cb(publicKey)
		for _, p := range preds {
			if p != publicKey {
				cb(p)
			}
		}
	}
	return err
}

// Assumes the lock is NOT held, and only updates if the jwt is new, or the one on disk is older
// When changed, invokes jwt changed callback
func (store *DirJWTStore) saveIfNewer(publicKey string, theJWT string) error {
	if store.readonly {
		return fmt.Errorf("store is read-only")
	}
	publicKey, verifiedAC, err := store.verifyAndNormalizeKey(publicKey, theJWT)
	if err != nil {
		return err
	}
	path := store.pathForKey(publicKey)
	if path == _EMPTY_ {
		return fmt.Errorf("invalid public key")
	}
	dirPath := filepath.Dir(path)
	if _, err := validateDirPath(dirPath); err != nil {
		if err := os.MkdirAll(dirPath, defaultDirPerms); err != nil {
			return err
		}
	}
	// Compare under the lock, so a concurrent save or delete can't be overwritten.
	store.Lock()
	if _, err := os.Stat(path); err == nil {
		var newUT, existingUT *jwt.UnverifiedToken
		if newUT, err = jwt.ParseGenericUnverified(theJWT); err != nil {
			store.Unlock()
			return err
		}
		newJWT := newUT.UnverifiedClaims().Claims()
		if existing, err := os.ReadFile(path); err != nil {
			store.Unlock()
			return err
		} else if existingUT, err = jwt.ParseGenericUnverified(string(existing)); err != nil {
			// skip if it can't be decoded
		} else {
			existingJWT := existingUT.UnverifiedClaims().Claims()
			if existingJWT.IssuedAt > newJWT.IssuedAt {
				store.Unlock()
				return nil
			} else if existingJWT.IssuedAt == newJWT.IssuedAt && string(existing) >= theJWT {
				// Keep the same JWT on all servers, if issued in the same second.
				// The ID can't decide, it doesn't cover the account claims.
				store.Unlock()
				return nil
			} else if newJWT.Subject != publicKey {
				store.Unlock()
				return fmt.Errorf("jwt subject nkey and provided nkey do not match")
			} else if existingJWT.Subject != newJWT.Subject {
				store.Unlock()
				return fmt.Errorf("subject of existing and new jwt do not match")
			}
		}
	}
	// Don't bring back an account that was deleted after this JWT was issued.
	if deleted, err := store.isDeleted(path, decodeUnverified(theJWT).IssuedAt); err != nil || deleted {
		store.Unlock()
		return err
	}
	links, err := store.checkRolloverLocked(theJWT, verifiedAC)
	if err != nil {
		store.Unlock()
		if errors.Is(err, errAccountAlreadyRolledOver) {
			// Peer packed a superseded predecessor JWT during sync; ignore as a no-op
			// so Merge converges once the peer learns the successor JWT.
			return nil
		}
		return err
	}
	cb := store.changed
	changed, preds, err := store.writeAndRecordRolloverLocked(path, publicKey, theJWT, links)
	store.Unlock()
	if err != nil {
		return err
	} else if changed && cb != nil {
		cb(publicKey)
		for _, p := range preds {
			if p != publicKey {
				cb(p)
			}
		}
	}
	return nil
}

// isDeleted returns whether the tombstone next to path covers a JWT issued at issuedAt.
// A tombstone covers JWTs issued at or before the delete.
func (store *DirJWTStore) isDeleted(path string, issuedAt int64) (bool, error) {
	tomb, err := readUnverified(path + deletedSuffix)
	if err != nil || tomb == nil {
		return false, err
	}
	return issuedAt <= tomb.IssuedAt, nil
}

func xorAssign(lVal *[sha256.Size]byte, rVal [sha256.Size]byte) {
	for i := range rVal {
		(*lVal)[i] ^= rVal[i]
	}
}

// returns a hash representing all indexed jwt
func (store *DirJWTStore) Hash() [sha256.Size]byte {
	store.Lock()
	defer store.Unlock()
	if store.expiration == nil {
		return [sha256.Size]byte{}
	} else {
		return store.expiration.hash
	}
}

// An jwtItem is something managed by the priority queue
type jwtItem struct {
	index      int
	publicKey  string
	expiration int64 // consists of unix time of expiration (ttl when set or jwt expiration) in seconds
	hash       [sha256.Size]byte
}

// A expirationTracker implements heap.Interface and holds Items.
type expirationTracker struct {
	heap         []*jwtItem // sorted by jwtItem.expiration
	idx          map[string]*list.Element
	lru          *list.List // keep which jwt are least used
	limit        int64      // limit how many jwt are being tracked
	evictOnLimit bool       // when limit is hit, error or evict using lru
	ttl          time.Duration
	hash         [sha256.Size]byte // xor of all jwtItem.hash in idx
	quit         chan struct{}
	wg           sync.WaitGroup
}

func (q *expirationTracker) Len() int { return len(q.heap) }

func (q *expirationTracker) Less(i, j int) bool {
	pq := q.heap
	return pq[i].expiration < pq[j].expiration
}

func (q *expirationTracker) Swap(i, j int) {
	pq := q.heap
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].index = i
	pq[j].index = j
}

func (q *expirationTracker) Push(x any) {
	n := len(q.heap)
	item := x.(*jwtItem)
	item.index = n
	q.heap = append(q.heap, item)
	q.idx[item.publicKey] = q.lru.PushBack(item)
}

func (q *expirationTracker) Pop() any {
	old := q.heap
	n := len(old)
	item := old[n-1]
	old[n-1] = nil // avoid memory leak
	item.index = -1
	q.heap = old[0 : n-1]
	q.lru.Remove(q.idx[item.publicKey])
	delete(q.idx, item.publicKey)
	return item
}

func (pq *expirationTracker) updateTrack(publicKey string) {
	if e, ok := pq.idx[publicKey]; ok {
		i := e.Value.(*jwtItem)
		if pq.ttl != 0 {
			// only update expiration when set
			i.expiration = time.Now().Add(pq.ttl).UnixNano()
			heap.Fix(pq, i.index)
		}
		if pq.evictOnLimit {
			pq.lru.MoveToBack(e)
		}
	}
}

func (pq *expirationTracker) unTrack(publicKey string) {
	if pq == nil {
		return
	}
	if it, ok := pq.idx[publicKey]; ok {
		xorAssign(&pq.hash, it.Value.(*jwtItem).hash)
		heap.Remove(pq, it.Value.(*jwtItem).index)
		delete(pq.idx, publicKey)
	}
}

func (pq *expirationTracker) track(publicKey string, hash *[sha256.Size]byte, theJWT string) {
	var exp int64
	// prioritize ttl over expiration
	if pq.ttl != 0 {
		if pq.ttl == time.Duration(math.MaxInt64) {
			exp = math.MaxInt64
		} else {
			exp = time.Now().Add(pq.ttl).UnixNano()
		}
	} else {
		if ut, err := jwt.ParseGenericUnverified(theJWT); err == nil {
			if gExp := ut.UnverifiedClaims().Claims().Expires; gExp != 0 {
				exp = time.Unix(gExp, 0).UnixNano()
			}
		}
		if exp == 0 {
			exp = math.MaxInt64 // default to indefinite
		}
	}
	if e, ok := pq.idx[publicKey]; ok {
		i := e.Value.(*jwtItem)
		xorAssign(&pq.hash, i.hash) // remove old hash
		i.expiration = exp
		i.hash = *hash
		heap.Fix(pq, i.index)
	} else {
		heap.Push(pq, &jwtItem{-1, publicKey, exp, *hash})
	}
	xorAssign(&pq.hash, *hash) // add in new hash
}

func (pq *expirationTracker) close() {
	if pq == nil || pq.quit == nil {
		return
	}
	close(pq.quit)
	pq.quit = nil
}

func (store *DirJWTStore) startExpiring(reCheck time.Duration, limit int64, evictOnLimit bool, ttl time.Duration) {
	store.Lock()
	defer store.Unlock()
	quit := make(chan struct{})
	pq := &expirationTracker{
		make([]*jwtItem, 0, 10),
		make(map[string]*list.Element),
		list.New(),
		limit,
		evictOnLimit,
		ttl,
		[sha256.Size]byte{},
		quit,
		sync.WaitGroup{},
	}
	store.expiration = pq
	pq.wg.Add(1)
	go func() {
		t := time.NewTicker(reCheck)
		defer t.Stop()
		defer pq.wg.Done()
		for {
			now := time.Now().UnixNano()
			store.Lock()
			if pq.Len() > 0 {
				if it := pq.heap[0]; it.expiration <= now {
					path := store.pathForKey(it.publicKey)
					if err := os.Remove(path); err == nil {
						heap.Pop(pq)
						pq.unTrack(it.publicKey)
						xorAssign(&pq.hash, it.hash)
						store.Unlock()
						continue // we removed an entry, check next one right away
					}
				}
			}
			store.Unlock()
			select {
			case <-t.C:
			case <-quit:
				return
			}
		}
	}()
}
