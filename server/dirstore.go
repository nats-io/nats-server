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
	"syscall"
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
var errJWTReissued = errors.New("jwt was re-issued after the delete")

// Returned for a claims update with a JWT that was issued before the stored one.
var errJWTOlderThanStored = errors.New("jwt is older than the stored jwt, it must be re-issued")

// Returned if a tombstone can't be parsed or its signature doesn't match.
var errCorruptTombstone = errors.New("jwt tombstone is corrupt")

// Returned if the account's JWT can't be parsed or its signature doesn't match.
var errCorruptJWT = errors.New("account jwt is corrupt")

// Limits disk IO of JWT stores, their writes are already serialized by the store lock.
var dirStoreDios = newDiskIOSemaphore(minConcurrentIOs)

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
	directory    string
	shard        bool
	readonly     bool
	deleteType   deleteType
	operatorKey  jwt.KeyResolver
	expiration   *expirationTracker
	changed      JWTChanged
	deleted      JWTChanged
	verify       func(claimJWT string) (*jwt.AccountClaims, error)
	verifyDelete func(pubKey, deleteJWT string) (int64, error)
	corrupt      map[string]struct{} // paths of corrupt JWTs and tombstones, until replaced or removed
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
		corrupt:   make(map[string]struct{}),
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
		corrupt:    make(map[string]struct{}),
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
			if theJwt, err := readStoreFile(path); err == nil {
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
	verifyDelete := store.verifyDelete
	operatorKey := store.operatorKey
	store.Unlock()
	add := func(line string) {
		packMsg = append(packMsg, line)
		if len(packMsg) == maxJWTs { // won't match negative
			cb(strings.Join(packMsg, "\n"))
			packMsg = nil
		}
	}
	// Still send the other files if one can't be read, and report it once done.
	var errs []error
	skip := func(err error) error {
		if !os.IsNotExist(err) {
			errs = append(errs, err)
		}
		return nil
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
			jwtBytes, err := readStoreFile(path)
			store.Unlock()
			if err != nil {
				return skip(err)
			}
			// Don't sync a corrupt JWT, peers refuse it. Account lists still include it.
			if tombstones && isCorruptJWT(string(jwtBytes), operatorKey) {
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
			jwtBytes, err := readStoreFile(path)
			if err != nil {
				return skip(err)
			}
			pubKey := strings.TrimSuffix(filepath.Base(path), fileExtension+deletedSuffix)
			// Peers refuse a tombstone that isn't a valid delete proof, like the deleted JWT older versions kept.
			if verifyDelete != nil {
				if _, err := verifyDelete(pubKey, string(jwtBytes)); err != nil {
					return nil
				}
			}
			add(fmt.Sprintf("%s%s|%s", packTombstonePrefix, pubKey, string(jwtBytes)))
		}
		return nil
	})
	if packMsg != nil {
		cb(strings.Join(packMsg, "\n"))
	}
	return errors.Join(append(errs, err)...)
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
		store.Lock()
		verifyDelete := store.verifyDelete
		store.Unlock()
		if verifyDelete != nil {
			deletedAt, err := verifyDelete(pubKey, split[1])
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if err := store.deleteWithProof(pubKey, deletedAt, nil, split[1], true); err != nil && err != errJWTReissued {
				errs = append(errs, err)
			}
			continue
		}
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
	return filepath.Walk(store.directory, func(path string, _ os.FileInfo, _ error) error {
		if !strings.HasSuffix(path, fileExtension) {
			return nil
		}
		// Read and track the file under the lock, so that a concurrent
		// delete or update can't leave the index out of sync with the files.
		store.Lock()
		theJwt, err := readStoreFile(path)
		if err != nil {
			store.Unlock()
			return nil
		}
		hash := sha256.Sum256(theJwt)
		_, file := filepath.Split(path)
		pkey := strings.TrimSuffix(file, fileExtension)
		exp.track(pkey, &hash, string(theJwt))
		store.Unlock()
		notify := isCache // for cache, issue cb even when file not present (may have been evicted)
		if i, ok := idx[pkey]; ok {
			notify = !bytes.Equal(i.Value.(*jwtItem).hash[:], hash[:])
		}
		if notify && changed != nil {
			changed(pkey)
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
	} else if data, err := readStoreFile(path); err != nil {
		return _EMPTY_, err
	} else {
		if store.expiration != nil {
			store.expiration.updateTrack(publicKey)
		}
		// Only verify for a server, other stores can hold any string that isn't empty.
		if len(data) == 0 || (store.operatorKey != nil && isCorruptJWT(string(data), store.operatorKey)) {
			store.corrupt[path] = struct{}{}
			return _EMPTY_, errCorruptJWT
		}
		return string(data), nil
	}
}

// readStoreFile reads a JWT or tombstone. If the disk can't read it back it's lost,
// so return it as empty, which counts as corrupt and is repaired by peers.
func readStoreFile(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, syscall.EIO) {
		return nil, nil
	}
	return data, err
}

// writeStoreFile writes a JWT or tombstone, so that a crash leaves either the old or the new file.
// It isn't synced, a file lost on power loss is repaired by peers.
func writeStoreFile(path, content string) error {
	// Replace the file a symlink points to, not the symlink.
	if target, err := filepath.EvalSymlinks(path); err == nil {
		path = target
	}
	return writeAtomically(dirStoreDios, path, []byte(content), defaultFilePerms, false)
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
			// Only skip the write if the file is actually there and intact.
			if bytes.Equal(oldHash, newHash[:]) {
				if data, err := readStoreFile(path); err == nil && string(data) == theJWT {
					delete(store.corrupt, path)
					return false, nil
				}
			}
		} else if int64(store.expiration.Len()) >= store.expiration.limit {
			if !store.expiration.evictOnLimit {
				return false, errors.New("jwt store is full")
			}
			// this write is an add, pick the least recently used value for removal
			i := store.expiration.lru.Front().Value.(*jwtItem)
			// A missing file was already removed, so just stop tracking it.
			if err := os.Remove(store.pathForKey(i.publicKey)); err != nil && !os.IsNotExist(err) {
				return false, err
			} else {
				store.expiration.unTrack(i.publicKey)
				delete(store.corrupt, store.pathForKey(i.publicKey))
			}
		}
	}
	if err := writeStoreFile(path, theJWT); err != nil {
		return false, err
	} else if store.expiration != nil {
		store.expiration.track(publicKey, newHash, theJWT)
	}
	delete(store.corrupt, path)
	return true, nil
}

// delete applies a delete issued at deletedAt, and removes the local JWT.
// With RenameDeleted, a tombstone records the delete, even without a local JWT.
func (store *DirJWTStore) delete(publicKey string, deletedAt int64, deleted *jwt.AccountClaims) error {
	return store.deleteWithProof(publicKey, deletedAt, deleted, _EMPTY_, false)
}

// deleteWithProof applies a delete issued at deletedAt, optionally persisting
// the operator-signed delete claim JWT as the tombstone so peers can verify
// tombstone gossip during sync. If deletes are disabled the JWT stays, and a
// proof only replaces a corrupt tombstone, or removes it if there's a JWT.
// A delete fromPeer could be from before the account was re-issued.
func (store *DirJWTStore) deleteWithProof(publicKey string, deletedAt int64, deleted *jwt.AccountClaims, deleteProof string, fromPeer bool) error {
	if store.readonly {
		return fmt.Errorf("store is read-only")
	} else if store.deleteType == NoDelete && deleteProof == _EMPTY_ {
		return fmt.Errorf("store is not set up to for delete")
	}
	publicKey = normalizeDirStoreKey(publicKey)
	store.Lock()
	defer store.Unlock()
	name := store.pathForKey(publicKey)
	if name == _EMPTY_ {
		return fmt.Errorf("invalid public key")
	}
	data, err := readStoreFile(name)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	exists := err == nil
	corrupt := exists && isCorruptJWT(string(data), store.operatorKey)
	var reissued bool
	// A corrupt JWT can't count as re-issued, and the delete removes it.
	if exists && !corrupt {
		live := decodeUnverified(string(data))
		// A JWT re-issued after the delete stays, but the delete is still recorded.
		if reissued = live.IssuedAt > deletedAt; !reissued {
			deleted = live
		}
	}
	tombPath := name + deletedSuffix
	existingTombBytes, err := readStoreFile(tombPath)
	corruptTomb := err == nil && isCorruptTombstone(string(existingTombBytes), store.operatorKey)
	if store.deleteType == NoDelete && corruptTomb && exists {
		// The delete doesn't apply to this account, so recording it would refuse intact copies of its JWT.
		if err := os.Remove(tombPath); err != nil && !os.IsNotExist(err) {
			return err
		}
		delete(store.corrupt, tombPath)
		return nil
	}
	if store.deleteType == RenameDeleted || corruptTomb {
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		var tomb *jwt.AccountClaims
		if err == nil && !corruptTomb {
			tomb = decodeUnverified(string(existingTombBytes))
		}
		// Keep the latest delete (or upgrade an existing same-timestamp tombstone with a signed proof),
		// skipping the write when the exact signed proof is already on disk.
		needWrite := tomb == nil || tomb.IssuedAt < deletedAt ||
			(tomb.IssuedAt == deletedAt && deleteProof != _EMPTY_ && !bytes.Equal(existingTombBytes, []byte(deleteProof)))
		if needWrite {
			var tombstone string
			if deleteProof != _EMPTY_ {
				tombstone = deleteProof
			} else {
				if deleted == nil {
					deleted = &jwt.AccountClaims{}
				}
				deleted.Subject, deleted.IssuedAt = publicKey, deletedAt
				// Unsigned tombstone used only when no signed delete claim is available (standalone store tests).
				header, _ := json.Marshal(jwt.Header{Type: jwt.TokenTypeJwt, Algorithm: jwt.AlgorithmNkey})
				payload, err := json.Marshal(deleted)
				if err != nil {
					return err
				}
				tombstone = base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(payload) + "."
			}
			if err := os.MkdirAll(filepath.Dir(name), defaultDirPerms); err != nil {
				return err
			}
			if err := writeStoreFile(tombPath, tombstone); err != nil {
				return err
			}
		}
		delete(store.corrupt, tombPath)
	}
	if store.deleteType == NoDelete {
		return nil
	}
	if fromPeer && corrupt && corruptTomb {
		// The corrupt tombstone refused an intact copy of the JWT, so let the next sync repair or delete it.
		store.corrupt[name] = struct{}{}
		return nil
	}
	delete(store.corrupt, name)
	if reissued {
		return errJWTReissued
	} else if !exists {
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

// isCorruptJWT returns whether the JWT can't be parsed or its signature doesn't match.
// It doesn't check trust, a JWT from an operator that's no longer trusted is still intact.
func isCorruptJWT(theJWT string, operatorKey jwt.KeyResolver) bool {
	token, err := jwt.ParseGenericUnverified(theJWT)
	if err != nil {
		return true
	}
	_, err = token.Verify(nil)
	if errors.Is(err, jwt.ErrIssuerKeyRequired) && operatorKey != nil {
		// A post-quantum JWT only has its issuer's ID, not the key.
		_, err = token.Verify(operatorKey)
	}
	// Without the key it can't be checked, but its operator isn't trusted, so the account doesn't load.
	// Don't count it as corrupt, or removing an operator key would do that to every JWT it signed.
	return err != nil && !errors.Is(err, jwt.ErrIssuerKeyRequired)
}

// isCorruptTombstone is like isCorruptJWT, but also accepts a tombstone without a signature.
func isCorruptTombstone(tombstone string, operatorKey jwt.KeyResolver) bool {
	if strings.HasSuffix(tombstone, ".") {
		return decodeUnverified(tombstone).Subject == _EMPTY_
	}
	return isCorruptJWT(tombstone, operatorKey)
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
	if deleted, err := store.isDeleted(path, incomingAC.IssuedAt); err != nil {
		store.Unlock()
		return err
	} else if deleted {
		store.Unlock()
		return fmt.Errorf("jwt was deleted, it must be re-issued")
	}
	changed, err := store.write(path, publicKey, theJWT)
	cb := store.changed
	store.Unlock()
	if changed && cb != nil {
		cb(publicKey)
	}
	return err
}

// Assumes the lock is NOT held, and only updates if the jwt is new, or the one on disk is older
// When changed, invokes jwt changed callback
func (store *DirJWTStore) saveIfNewer(publicKey string, theJWT string) error {
	return store.saveUnlessOlder(publicKey, theJWT, false)
}

// saveUpdate stores a JWT from a claims update request. It refuses a JWT that
// was issued before the stored one. Without this check, a claims update with
// an old JWT of the account brings back the signing keys that the account had
// then, and drops the revocations that it got later.
// Assumes the lock is NOT held. When changed, invokes jwt changed callback
func (store *DirJWTStore) saveUpdate(publicKey string, theJWT string) error {
	return store.saveUnlessOlder(publicKey, theJWT, true)
}

// saveUnlessOlder stores theJWT unless the JWT on disk is newer and still valid.
// A sync (update false) keeps the JWT on disk without an error, and a JWT with
// the same issue time wins by its content, so that all servers keep the same
// one. A claims update (update true) returns an error if the JWT on disk was
// issued later or was deleted, and always takes a JWT with the same issue time.
func (store *DirJWTStore) saveUnlessOlder(publicKey string, theJWT string, update bool) error {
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
	var verifiedUntrusted []byte
	for {
		// Not through os.Root, which refuses symlinks out of the store that load and write follow.
		// pathForKey already keeps the path inside the store.
		existing, err := readStoreFile(path)
		if errors.Is(err, os.ErrNotExist) {
			break
		}
		if err != nil {
			store.Unlock()
			return err
		}
		// A claims update with the JWT on disk still runs the changed callback.
		if !update && string(existing) == theJWT {
			break
		}
		newUT, err := jwt.ParseGenericUnverified(theJWT)
		if err != nil {
			store.Unlock()
			return err
		}
		newJWT := newUT.UnverifiedClaims().Claims()
		// A corrupt JWT on disk is always replaced, its claims can't be compared.
		if !isCorruptJWT(string(existing), store.operatorKey) {
			existingJWT := decodeUnverified(string(existing))
			if newJWT.Subject != publicKey {
				store.Unlock()
				return fmt.Errorf("jwt subject nkey and provided nkey do not match")
			}
			if existingJWT.Subject != newJWT.Subject {
				store.Unlock()
				return fmt.Errorf("subject of existing and new jwt do not match")
			}
			existingWins := existingJWT.IssuedAt > newJWT.IssuedAt ||
				(!update && existingJWT.IssuedAt == newJWT.IssuedAt && string(existing) >= theJWT)
			if existingWins {
				var olderErr error
				if update {
					olderErr = errJWTOlderThanStored
				}
				verifyFn := store.verify
				if verifyFn == nil {
					store.Unlock()
					return olderErr
				}
				if verifiedUntrusted == nil || !bytes.Equal(verifiedUntrusted, existing) {
					// Verify outside store.Lock() to preserve lock ordering
					// (verifyFn acquires Server.mu).
					store.Unlock()
					_, verr := verifyFn(string(existing))
					if verr == nil {
						return olderErr
					}
					verifiedUntrusted = existing
					store.Lock()
					continue
				}
				// Existing on-disk JWT is untrusted/invalid under current policy;
				// overwrite it with the verified incoming JWT.
			}
		}
		break
	}
	// Don't bring back an account that was deleted after this JWT was issued.
	if deleted, err := store.isDeleted(path, incomingAC.IssuedAt); err != nil || deleted {
		store.Unlock()
		if err == nil && update {
			err = fmt.Errorf("jwt was deleted, it must be re-issued")
		}
		return err
	}
	cb := store.changed
	changed, err := store.write(path, publicKey, theJWT)
	store.Unlock()
	if err != nil {
		return err
	} else if changed && cb != nil {
		cb(publicKey)
	}
	return nil
}

// scan verifies the JWTs and tombstones on disk, and stops early on quit.
// Returns the names of the corrupt files.
func (store *DirJWTStore) scan(quit <-chan struct{}) (corrupt []string, err error) {
	store.Lock()
	store.corrupt = make(map[string]struct{}) // marked again below
	store.Unlock()
	// Still verify the other files if one can't be read, and report it once done.
	var errs []error
	err = filepath.Walk(store.directory, func(path string, info os.FileInfo, err error) error {
		select {
		case <-quit:
			return filepath.SkipAll
		default:
		}
		if err != nil {
			if !os.IsNotExist(err) {
				errs = append(errs, err)
			}
			return nil
		}
		isCorrupt := isCorruptJWT
		jwtPath, tombstone := strings.CutSuffix(path, deletedSuffix)
		if tombstone {
			isCorrupt = isCorruptTombstone
		}
		// Skip anything else, like a copy in another directory.
		if jwtPath != store.pathForKey(strings.TrimSuffix(filepath.Base(jwtPath), fileExtension)) {
			return nil
		}
		store.Lock()
		defer store.Unlock()
		if data, err := readStoreFile(path); err != nil && !os.IsNotExist(err) {
			errs = append(errs, err)
		} else if err == nil && isCorrupt(string(data), store.operatorKey) {
			store.corrupt[path] = struct{}{}
			corrupt = append(corrupt, info.Name())
		}
		return nil
	})
	return corrupt, errors.Join(append(errs, err)...)
}

// isDeleted returns whether the tombstone next to path covers a JWT issued at issuedAt.
// A tombstone covers JWTs issued at or before the delete.
// A corrupt tombstone returns an error, unless the account is known to be re-issued after the delete.
func (store *DirJWTStore) isDeleted(path string, issuedAt int64) (bool, error) {
	tomb, err := readStoreFile(path + deletedSuffix)
	if os.IsNotExist(err) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	if isCorruptTombstone(string(tomb), store.operatorKey) {
		store.corrupt[path+deletedSuffix] = struct{}{}
		// An intact JWT next to it was issued after the delete, so one that isn't older was too.
		live, err := readStoreFile(path)
		if err == nil && !isCorruptJWT(string(live), store.operatorKey) && issuedAt >= decodeUnverified(string(live)).IssuedAt {
			return false, nil
		}
		// A cache doesn't sync, so peers can't repair it. It also doesn't record its own deletes.
		if store.deleteType == HardDelete && store.expiration != nil && store.expiration.evictOnLimit {
			return false, nil
		}
		return false, errCorruptTombstone
	}
	return issuedAt <= decodeUnverified(string(tomb)).IssuedAt, nil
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
	var hash [sha256.Size]byte
	if store.expiration != nil {
		hash = store.expiration.hash
	}
	// A corrupt file makes the hash differ from all peers, so sync repairs or deletes it.
	for path := range store.corrupt {
		xorAssign(&hash, sha256.Sum256([]byte(path)))
	}
	return hash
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
					// A missing file was already removed. Untrack it, or it
					// would block expiration of all the entries behind it.
					if err := os.Remove(path); err == nil || os.IsNotExist(err) {
						heap.Pop(pq)
						pq.unTrack(it.publicKey)
						xorAssign(&pq.hash, it.hash)
						delete(store.corrupt, path)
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
