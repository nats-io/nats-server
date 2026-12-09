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
	errJWTReissued               = errors.New("jwt was re-issued after the delete")
	errAccountPublicKeyDowngrade = errors.New("cannot downgrade post-quantum account public_key to classical")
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
	directory  string
	shard      bool
	readonly   bool
	deleteType deleteType
	operator   map[string]string
	expiration *expirationTracker
	changed    JWTChanged
	deleted    JWTChanged
	verify     func(claimJWT string) (*jwt.AccountClaims, error)
	pqAccounts map[string]struct{}
}

func isAccountPQ(ac *jwt.AccountClaims) bool {
	return ac != nil && (nkeys.Algorithm(ac.PublicKey).IsPostQuantum() || nkeys.Algorithm(ac.Subject).IsPostQuantum())
}

func (store *DirJWTStore) recordPQAccountLocked(publicKey string, ac *jwt.AccountClaims) {
	if !isAccountPQ(ac) {
		return
	}
	if store.pqAccounts == nil {
		store.pqAccounts = make(map[string]struct{})
	}
	store.pqAccounts[publicKey] = struct{}{}
}

func (store *DirJWTStore) isPQAccountLocked(publicKey string) bool {
	if store.pqAccounts == nil {
		return false
	}
	_, ok := store.pqAccounts[publicKey]
	return ok
}

func (store *DirJWTStore) writeTombstoneLocked(name, publicKey string, deletedAt int64, tombClaims *jwt.AccountClaims) error {
	tombClaims.Subject, tombClaims.IssuedAt = publicKey, deletedAt
	// The tombstone has no signature, since a deleted JWT must be re-issued anyway.
	header, _ := json.Marshal(jwt.Header{Type: jwt.TokenTypeJwt, Algorithm: jwt.AlgorithmNkey})
	payload, err := json.Marshal(tombClaims)
	if err != nil {
		return err
	}
	tombstone := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(payload) + "."
	if err := os.MkdirAll(filepath.Dir(name), defaultDirPerms); err != nil {
		return err
	}
	return os.WriteFile(name+deletedSuffix, []byte(tombstone), defaultFilePerms)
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
			if theJwt, err := os.ReadFile(path); err == nil {
				hash := sha256.Sum256(theJwt)
				_, file := filepath.Split(path)
				theStore.expiration.track(strings.TrimSuffix(file, fileExtension), &hash, string(theJwt))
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
	var errs []error
	for _, line := range newJWTs {
		if line == _EMPTY_ { // ignore blank lines
			continue
		}
		split := strings.Split(line, "|")
		if len(split) != 2 {
			errs = append(errs, fmt.Errorf("line in package didn't contain 2 entries: %q", line))
			continue
		}
		pubKey, tombstone := strings.CutPrefix(split[0], packTombstonePrefix)
		pubKey = normalizeDirStoreKey(pubKey)
		if !nkeys.IsValidAccountID(pubKey) {
			errs = append(errs, fmt.Errorf("key to merge is not a valid public account key"))
			continue
		}
		if !tombstone {
			if err := store.saveIfNewer(pubKey, split[1]); err != nil {
				errs = append(errs, err)
			}
			continue
		}
		// Apply a delete that a peer sent during sync.
		if deleted := decodeUnverified(split[1]); deleted.Subject != pubKey {
			errs = append(errs, fmt.Errorf("jwt subject nkey and provided nkey do not match"))
		} else if store.deleteType != NoDelete {
			// A peer's delete doesn't apply to a JWT re-issued after it.
			if err := store.delete(pubKey, deleted.IssuedAt, deleted); err != nil && err != errJWTReissued {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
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
	// clear out indexing data structures
	exp.heap = make([]*jwtItem, 0, len(exp.heap))
	exp.idx = make(map[string]*list.Element)
	exp.lru = list.New()
	exp.hash = [sha256.Size]byte{}
	store.Unlock()
	return filepath.Walk(store.directory, func(path string, info os.FileInfo, err error) error {
		if strings.HasSuffix(path, fileExtension) {
			if theJwt, err := os.ReadFile(path); err == nil {
				hash := sha256.Sum256(theJwt)
				_, file := filepath.Split(path)
				pkey := strings.TrimSuffix(file, fileExtension)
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

func isAccountPublicKeyDowngrade(existing, incoming *jwt.AccountClaims) bool {
	if existing == nil || incoming == nil {
		return false
	}
	if existing.PublicKey == _EMPTY_ || !nkeys.Algorithm(existing.PublicKey).IsPostQuantum() {
		return false
	}
	return incoming.PublicKey == _EMPTY_ || !nkeys.Algorithm(incoming.PublicKey).IsPostQuantum()
}

func (store *DirJWTStore) pathForKey(publicKey string) string {
	if len(publicKey) < 2 || !nkeys.IsValidID(publicKey) {
		return _EMPTY_
	}
	if strings.ContainsAny(publicKey, `/\.`) || filepath.Base(publicKey) != publicKey {
		return _EMPTY_
	}
	fileName := fmt.Sprintf("%s%s", publicKey, fileExtension)
	var p string
	if store.shard {
		last := publicKey[len(publicKey)-2:]
		p = filepath.Join(store.directory, last, fileName)
	} else {
		p = filepath.Join(store.directory, fileName)
	}
	cleanDir := filepath.Clean(store.directory)
	cleanPath := filepath.Clean(p)
	if rel, err := filepath.Rel(cleanDir, cleanPath); err != nil || rel == "." || rel == ".." ||
		strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return _EMPTY_
	}
	if cleanDir != "." && cleanDir != string(filepath.Separator) && !strings.HasPrefix(cleanPath, cleanDir+string(filepath.Separator)) {
		return _EMPTY_
	}
	return cleanPath
}

// Load checks the memory store and returns the matching JWT or an error
// Assumes lock is NOT held
func (store *DirJWTStore) load(publicKey string) (string, error) {
	publicKey = normalizeDirStoreKey(publicKey)
	store.Lock()
	defer store.Unlock()
	if path := store.pathForKey(publicKey); path == _EMPTY_ {
		return _EMPTY_, fmt.Errorf("invalid public key")
	} else if data, err := os.ReadFile(path); err != nil {
		return _EMPTY_, err
	} else {
		if store.expiration != nil {
			store.expiration.updateTrack(publicKey)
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
			evictPath := store.pathForKey(i.publicKey)
			if evAC, _ := readUnverified(evictPath); isAccountPQ(evAC) {
				store.recordPQAccountLocked(i.publicKey, evAC)
			}
			if err := os.Remove(evictPath); err != nil {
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
	name := store.pathForKey(publicKey)
	if name == _EMPTY_ {
		return fmt.Errorf("invalid public key")
	}
	incoming := deleted
	live, err := readUnverified(name)
	if err != nil {
		return err
	} else if live != nil {
		// Ignore the delete if the JWT was re-issued after it.
		if live.IssuedAt > deletedAt {
			return errJWTReissued
		}
		merged := *live
		if incoming != nil && isAccountPublicKeyDowngrade(incoming, &merged) {
			merged.PublicKey = incoming.PublicKey
		}
		deleted = &merged
	}
	store.recordPQAccountLocked(publicKey, incoming)
	store.recordPQAccountLocked(publicKey, deleted)
	if store.deleteType == RenameDeleted {
		tomb, err := readUnverified(name + deletedSuffix)
		if err != nil {
			return err
		}
		// Keep the latest delete, and upgrade an equal-timestamp classical tombstone
		// when the incoming/live claims carry a PQ PublicKey.
		upgradeEqualTomb := tomb != nil && tomb.IssuedAt == deletedAt && deleted != nil && isAccountPublicKeyDowngrade(deleted, tomb)
		if tomb == nil || tomb.IssuedAt < deletedAt || upgradeEqualTomb {
			if deleted == nil {
				deleted = tomb
			}
			if deleted == nil {
				deleted = &jwt.AccountClaims{}
			}
			tombClaims := *deleted
			if tomb != nil && isAccountPublicKeyDowngrade(tomb, &tombClaims) {
				tombClaims.PublicKey = tomb.PublicKey
			}
			store.recordPQAccountLocked(publicKey, &tombClaims)
			if err := store.writeTombstoneLocked(name, publicKey, deletedAt, &tombClaims); err != nil {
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
			return _EMPTY_, nil, fmt.Errorf("jwt subject nkey and provided nkey do not match")
		}
		return publicKey, ac, nil
	}
	return publicKey, nil, nil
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
	incomingAC := verifiedAC
	if incomingAC == nil {
		incomingAC = decodeUnverified(theJWT)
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
	// Monotonic PublicKey downgrade ratchet: never allow clearing a PQ PublicKey back to classical,
	// including across delete/reissue tombstones (RenameDeleted) and in-memory evictions.
	if existingAC, err := readUnverified(path); err != nil {
		store.Unlock()
		return err
	} else {
		store.recordPQAccountLocked(publicKey, existingAC)
		if isAccountPublicKeyDowngrade(existingAC, incomingAC) {
			store.Unlock()
			return errAccountPublicKeyDowngrade
		}
	}
	if store.isPQAccountLocked(publicKey) && !isAccountPQ(incomingAC) {
		store.Unlock()
		return errAccountPublicKeyDowngrade
	}
	if deleted, err := store.checkTombstone(path, incomingAC); err != nil {
		store.Unlock()
		return err
	} else if deleted {
		store.Unlock()
		return fmt.Errorf("jwt was deleted, it must be re-issued")
	}
	changed, err := store.write(path, publicKey, theJWT)
	if err == nil {
		store.recordPQAccountLocked(publicKey, incomingAC)
	}
	cb := store.changed
	store.Unlock()
	if changed && cb != nil {
		cb(publicKey)
	}
	return err
}

func (store *DirJWTStore) readFile(path string) ([]byte, error) {
	rel, err := filepath.Rel(store.directory, path)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(store.directory)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return root.ReadFile(rel)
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
	incomingAC := verifiedAC
	if incomingAC == nil {
		incomingAC = decodeUnverified(theJWT)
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
		if existing, err := store.readFile(path); err != nil {
			store.Unlock()
			return err
		} else if existingUT, err = jwt.ParseGenericUnverified(string(existing)); err != nil {
			// skip if it can't be decoded
		} else {
			existingJWT := existingUT.UnverifiedClaims().Claims()
			existingAC := decodeUnverified(string(existing))
			store.recordPQAccountLocked(publicKey, existingAC)
			existingIsPQ := isAccountPQ(existingAC)
			incomingIsPQ := isAccountPQ(incomingAC)
			if existingIsPQ && !incomingIsPQ {
				store.Unlock()
				return errAccountPublicKeyDowngrade
			}
			if newJWT.Subject != publicKey {
				store.Unlock()
				return fmt.Errorf("jwt subject nkey and provided nkey do not match")
			}
			if existingJWT.Subject != newJWT.Subject {
				store.Unlock()
				return fmt.Errorf("subject of existing and new jwt do not match")
			}
			// Prefer PQ over classical before comparing iat so clusters converge to PQ
			// even when a lagging node saw a later-issued classical JWT.
			if !(incomingIsPQ && !existingIsPQ) {
				if existingJWT.IssuedAt > newJWT.IssuedAt {
					store.Unlock()
					return nil
				} else if existingJWT.IssuedAt == newJWT.IssuedAt && string(existing) >= theJWT {
					// Keep the same JWT on all servers, if issued in the same second.
					// The ID can't decide, it doesn't cover the account claims.
					store.Unlock()
					return nil
				}
			}
		}
	}
	if store.isPQAccountLocked(publicKey) && !isAccountPQ(incomingAC) {
		store.Unlock()
		return errAccountPublicKeyDowngrade
	}
	// Don't bring back an account that was deleted after this JWT was issued,
	// and preserve the PQ PublicKey downgrade ratchet across tombstones.
	if deleted, err := store.checkTombstone(path, incomingAC); err != nil {
		store.Unlock()
		return err
	} else if deleted {
		store.Unlock()
		return nil
	}
	cb := store.changed
	changed, err := store.write(path, publicKey, theJWT)
	if err == nil {
		store.recordPQAccountLocked(publicKey, incomingAC)
	}
	store.Unlock()
	if err != nil {
		return err
	} else if changed && cb != nil {
		cb(publicKey)
	}
	return nil
}

// checkTombstone checks any tombstone next to path for PQ PublicKey downgrade
// across RenameDeleted and whether the tombstone covers incomingAC.
func (store *DirJWTStore) checkTombstone(path string, incomingAC *jwt.AccountClaims) (bool, error) {
	tomb, err := readUnverified(path + deletedSuffix)
	if err != nil || tomb == nil {
		return false, err
	}
	if isAccountPublicKeyDowngrade(tomb, incomingAC) {
		return false, errAccountPublicKeyDowngrade
	}
	return incomingAC != nil && incomingAC.IssuedAt <= tomb.IssuedAt, nil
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
					expAC, _ := readUnverified(path)
					if isAccountPQ(expAC) {
						store.recordPQAccountLocked(it.publicKey, expAC)
						if store.deleteType == RenameDeleted {
							tomb, _ := readUnverified(path + deletedSuffix)
							if tomb == nil || tomb.IssuedAt < expAC.IssuedAt || (tomb.IssuedAt == expAC.IssuedAt && isAccountPublicKeyDowngrade(expAC, tomb)) {
								tombClaims := *expAC
								_ = store.writeTombstoneLocked(path, it.publicKey, expAC.IssuedAt, &tombClaims)
							}
						}
					}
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
