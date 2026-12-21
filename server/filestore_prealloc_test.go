package server

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func init() {
	// Run any filestore test with zero-filled blocks on: NATS_TEST_PREALLOC_ALL=true go test -run TestFileStore ...
	if os.Getenv("NATS_TEST_PREALLOC_ALL") == "true" {
		preallocAllStores = true
		raftWALPrealloc = true
	}
}

// preallocRecord builds a record-shaped byte run of total length rl (only the length field matters here).
func preallocRecord(rl uint32) []byte {
	b := make([]byte, rl)
	binary.LittleEndian.PutUint32(b, rl)
	for i := 4; i < len(b); i++ {
		b[i] = 0xAB
	}
	return b
}

func TestZeroTailStart(t *testing.T) {
	rec := preallocRecord(emptyRecordLen + 20)
	hrec := preallocRecord(emptyRecordLen + 20)
	binary.LittleEndian.PutUint32(hrec, binary.LittleEndian.Uint32(hrec)|hbit)

	join := func(parts ...[]byte) []byte {
		var out []byte
		for _, p := range parts {
			out = append(out, p...)
		}
		return out
	}
	zeros := func(n int) []byte { return make([]byte, n) }
	dataEnd := len(rec) * 2

	for _, tc := range []struct {
		name    string
		buf     []byte
		wantEnd int
		wantOK  bool
	}{
		{"records then zero tail", join(rec, rec, zeros(500)), dataEnd, true},
		{"headers bit record then zero tail", join(rec, hrec, zeros(64)), dataEnd, true},
		{"zero tail only", zeros(200), 0, true},
		{"no tail, records fill the file", join(rec, rec), 0, false},
		{"empty buffer", nil, 0, false},
		{"non-zero byte inside the tail", join(rec, zeros(100), []byte{1}, zeros(10)), 0, false},
		{"record longer than the file", join(rec, preallocRecord(emptyRecordLen + 90)[:40]), 0, false},
		{"record shorter than the minimum", join(rec, []byte{5, 0, 0, 0}, zeros(60)), 0, false},
		{"short zero tail of 3 bytes is padding", join(rec, zeros(3)), len(rec), true},
		{"non-zero short remainder is not padding", join(rec, []byte{0, 0, 7}), 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end, ok := zeroTailStart(tc.buf)
			if ok != tc.wantOK || end != tc.wantEnd {
				t.Fatalf("got (%d, %v), want (%d, %v)", end, ok, tc.wantEnd, tc.wantOK)
			}
		})
	}
}

func setPreallocForTest(t *testing.T, on bool) {
	t.Helper()
	old := raftWALPrealloc
	raftWALPrealloc = on
	t.Cleanup(func() { raftWALPrealloc = old })
}

func preallocWALConfig(dir string, blockSize uint64) FileStoreConfig {
	return FileStoreConfig{StoreDir: dir, BlockSize: blockSize, AsyncFlush: false, SyncAlways: true, Prealloc: true}
}

func openPreallocStore(t *testing.T, fcfg FileStoreConfig) *fileStore {
	t.Helper()
	fs, err := newFileStoreWithCreated(fcfg, StreamConfig{Name: "wal", Storage: FileStorage}, time.Now(), nil, nil)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	return fs
}

func preallocPayload(i int) []byte {
	return []byte(fmt.Sprintf("payload-%08d-%s", i, strings.Repeat("x", 60+i%50)))
}

func storePreallocMsgs(t *testing.T, fs *fileStore, from, to int) {
	t.Helper()
	for i := from; i <= to; i++ {
		if seq, _, err := fs.StoreMsg("wal.entry", nil, preallocPayload(i), 0); err != nil {
			t.Fatalf("store %d: %v", i, err)
		} else if seq != uint64(i) {
			t.Fatalf("store %d: got seq %d", i, seq)
		}
	}
}

func checkPreallocMsgs(t *testing.T, fs *fileStore, n int) {
	t.Helper()
	if st := fs.State(); st.Msgs != uint64(n) || st.FirstSeq != 1 || st.LastSeq != uint64(n) {
		t.Fatalf("state: want %d msgs 1..%d, got msgs=%d first=%d last=%d", n, n, st.Msgs, st.FirstSeq, st.LastSeq)
	}
	var smv StoreMsg
	for i := 1; i <= n; i++ {
		sm, err := fs.LoadMsg(uint64(i), &smv)
		if err != nil {
			t.Fatalf("load %d: %v", i, err)
		}
		if string(sm.msg) != string(preallocPayload(i)) {
			t.Fatalf("msg %d differs", i)
		}
	}
}

// blockFiles returns each block file's size and the data end found by reading its records.
func blockFiles(t *testing.T, dir string) map[string][2]int {
	t.Helper()
	out := map[string][2]int{}
	files, _ := filepath.Glob(filepath.Join(dir, msgDir, "*.blk"))
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		end := len(b)
		if e, ok := zeroTailStart(b); ok {
			end = e
		}
		out[filepath.Base(f)] = [2]int{len(b), end}
	}
	return out
}

func preallocCopyDir(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		if info.IsDir() {
			return os.MkdirAll(filepath.Join(dst, rel), 0o755)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dst, rel), b, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// The core safety test: write, reopen, append more, reopen, and every message must still be there.
// If the write offset ever came from the padded file size, the second batch would land after the
// zero gap and be lost on the next recovery.
func TestFileStorePreallocRoundTripAndAppendAfterReopen(t *testing.T) {
	setPreallocForTest(t, true)
	dir := t.TempDir()
	fcfg := preallocWALConfig(dir, 256*1024) // small blocks so we also roll

	fs := openPreallocStore(t, fcfg)
	storePreallocMsgs(t, fs, 1, 3000)
	fs.mu.RLock()
	lmb := fs.lmb
	fs.mu.RUnlock()
	lmb.mu.RLock()
	psize, rbytes := lmb.psize.Load(), int64(lmb.rbytes)
	lmb.mu.RUnlock()
	if psize <= rbytes {
		t.Fatalf("expected the active block to carry a zero tail: psize=%d rbytes=%d", psize, rbytes)
	}
	if got := blockFiles(t, dir)[filepath.Base(lmb.mfn)]; got[0] != int(psize) || got[1] != int(rbytes) {
		t.Fatalf("file size/data end = %v, want [%d %d]", got, psize, rbytes)
	}
	checkPreallocMsgs(t, fs, 3000)
	if err := fs.Stop(); err != nil {
		t.Fatal(err)
	}

	fs = openPreallocStore(t, fcfg)
	for name, sz := range blockFiles(t, dir) {
		if sz[0] != sz[1] {
			t.Fatalf("block %s still has a zero tail after reopen: %v", name, sz)
		}
	}
	checkPreallocMsgs(t, fs, 3000)
	storePreallocMsgs(t, fs, 3001, 4500)
	checkPreallocMsgs(t, fs, 4500)
	if err := fs.Stop(); err != nil {
		t.Fatal(err)
	}

	fs = openPreallocStore(t, fcfg)
	defer fs.Stop()
	checkPreallocMsgs(t, fs, 4500)
}

// Crash image: copy the block files while the store is still running (a process kill), with the
// zero tail still in place, and recover from the copy.
func TestFileStorePreallocCrashImageRecovery(t *testing.T) {
	setPreallocForTest(t, true)
	dir, crash := t.TempDir(), t.TempDir()
	fs := openPreallocStore(t, preallocWALConfig(dir, 256*1024))
	defer fs.Stop()
	storePreallocMsgs(t, fs, 1, 2500)
	preallocCopyDir(t, dir, crash)

	withTail := false
	for _, sz := range blockFiles(t, crash) {
		if sz[0] > sz[1] {
			withTail = true
		}
	}
	if !withTail {
		t.Fatal("test setup: the crash image has no zero tail")
	}

	rfs := openPreallocStore(t, preallocWALConfig(crash, 256*1024))
	defer rfs.Stop()
	checkPreallocMsgs(t, rfs, 2500)
	storePreallocMsgs(t, rfs, 2501, 2600)
	checkPreallocMsgs(t, rfs, 2600)
}

// A torn last record (checksum wrong) followed by the zero tail: the record is dropped, everything
// before it is kept, and the store accepts new writes.
func TestFileStorePreallocTornTailRecovery(t *testing.T) {
	setPreallocForTest(t, true)
	dir, crash := t.TempDir(), t.TempDir()
	fs := openPreallocStore(t, preallocWALConfig(dir, 4*1024*1024))
	defer fs.Stop()
	storePreallocMsgs(t, fs, 1, 200)
	preallocCopyDir(t, dir, crash)

	files, _ := filepath.Glob(filepath.Join(crash, msgDir, "*.blk"))
	if len(files) != 1 {
		t.Fatalf("want 1 block, got %d", len(files))
	}
	b, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	end, ok := zeroTailStart(b)
	if !ok {
		t.Fatal("test setup: no zero tail found")
	}
	for i := end - 12; i < end; i++ { // damage the last record's checksum and body end
		b[i] = 0
	}
	if err := os.WriteFile(files[0], b, 0o644); err != nil {
		t.Fatal(err)
	}

	rfs := openPreallocStore(t, preallocWALConfig(crash, 4*1024*1024))
	defer rfs.Stop()
	checkPreallocMsgs(t, rfs, 199)
	for i := 200; i <= 260; i++ {
		if seq, _, err := rfs.StoreMsg("wal.entry", nil, preallocPayload(i), 0); err != nil || seq != uint64(i) {
			t.Fatalf("store %d after torn-tail recovery: seq=%d err=%v", i, seq, err)
		}
	}
	checkPreallocMsgs(t, rfs, 260)
}

// Raft truncates the WAL tail on a leader change: the file shrinks, then writes continue.
func TestFileStorePreallocTruncateThenAppend(t *testing.T) {
	setPreallocForTest(t, true)
	dir := t.TempDir()
	fcfg := preallocWALConfig(dir, 4*1024*1024)
	fs := openPreallocStore(t, fcfg)
	storePreallocMsgs(t, fs, 1, 400)
	if err := fs.Truncate(250); err != nil {
		t.Fatal(err)
	}
	checkPreallocMsgs(t, fs, 250)
	storePreallocMsgs(t, fs, 251, 330)
	checkPreallocMsgs(t, fs, 330)
	if err := fs.Stop(); err != nil {
		t.Fatal(err)
	}
	fs = openPreallocStore(t, fcfg)
	defer fs.Stop()
	checkPreallocMsgs(t, fs, 330)
}

// Flag off: no zero tail is ever written, and trimming on open leaves stock files alone.
func TestFileStorePreallocOffWritesNoTail(t *testing.T) {
	setPreallocForTest(t, false)
	dir := t.TempDir()
	fcfg := preallocWALConfig(dir, 4*1024*1024)
	fs := openPreallocStore(t, fcfg)
	storePreallocMsgs(t, fs, 1, 500)
	for name, sz := range blockFiles(t, dir) {
		if sz[0] != sz[1] {
			t.Fatalf("flag off but block %s has a tail: %v", name, sz)
		}
	}
	if err := fs.Stop(); err != nil {
		t.Fatal(err)
	}
	fs = openPreallocStore(t, fcfg)
	defer fs.Stop()
	checkPreallocMsgs(t, fs, 500)
}

// Rolling back: a block left with a zero tail by a flag-on run must open cleanly with the flag off.
func TestFileStorePreallocRollbackOpensWithFlagOff(t *testing.T) {
	setPreallocForTest(t, true)
	dir, crash := t.TempDir(), t.TempDir()
	fs := openPreallocStore(t, preallocWALConfig(dir, 4*1024*1024))
	defer fs.Stop()
	storePreallocMsgs(t, fs, 1, 300)
	preallocCopyDir(t, dir, crash)

	raftWALPrealloc = false
	rfs := openPreallocStore(t, preallocWALConfig(crash, 4*1024*1024))
	defer rfs.Stop()
	checkPreallocMsgs(t, rfs, 300)
	storePreallocMsgs(t, rfs, 301, 350)
	checkPreallocMsgs(t, rfs, 350)
}

// Every zero-tail length from 1 byte up must be found: a block that rolls a few bytes short of its
// size limit ends in a short tail, and that must not look like corruption.
func TestZeroTailStartEveryTailLength(t *testing.T) {
	rec := preallocRecord(emptyRecordLen + 33)
	data := append(append([]byte{}, rec...), rec...)
	for n := 1; n <= 3*msgHdrSize; n++ {
		buf := append(append([]byte{}, data...), make([]byte, n)...)
		end, ok := zeroTailStart(buf)
		if !ok || end != len(data) {
			t.Fatalf("tail %d: got (%d, %v), want (%d, true)", n, end, ok, len(data))
		}
	}
}

// Trimming at start must handle short tails too, including a tail shorter than the 8-byte checksum.
func TestNormalizePreallocTailAllLengths(t *testing.T) {
	rec := preallocRecord(emptyRecordLen + 33)
	for n := 1; n <= 40; n++ {
		path := filepath.Join(t.TempDir(), "1.blk")
		data := append(append([]byte{}, rec...), rec...)
		if err := os.WriteFile(path, append(append([]byte{}, data...), make([]byte, n)...), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := normalizePreallocTail(path); err != nil {
			t.Fatal(err)
		}
		if b, _ := os.ReadFile(path); len(b) != len(data) {
			t.Fatalf("tail %d: size after normalize = %d, want %d", n, len(b), len(data))
		}
	}
	// A block without a tail is left alone, whatever its last byte.
	path := filepath.Join(t.TempDir(), "1.blk")
	stock := append(append([]byte{}, rec...), rec...)
	stock[len(stock)-1] = 0 // a checksum that happens to end in a zero byte
	if err := os.WriteFile(path, stock, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := normalizePreallocTail(path); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(path); len(b) != len(stock) {
		t.Fatalf("stock block changed: %d -> %d", len(stock), len(b))
	}
}

// Many block rolls leave tails of many different lengths. Every message must survive a reopen,
// a crash image, and appends after both.
func TestFileStorePreallocManyRollsRandomTails(t *testing.T) {
	setPreallocForTest(t, true)
	dir, crash := t.TempDir(), t.TempDir()
	fcfg := preallocWALConfig(dir, 20000)
	fs := openPreallocStore(t, fcfg)
	defer fs.Stop()
	storePreallocMsgs(t, fs, 1, 3000)
	checkPreallocMsgs(t, fs, 3000)
	if n := len(blockFiles(t, dir)); n < 10 {
		t.Fatalf("test setup: want many blocks, got %d", n)
	}
	preallocCopyDir(t, dir, crash)

	rfs := openPreallocStore(t, preallocWALConfig(crash, 20000))
	defer rfs.Stop()
	checkPreallocMsgs(t, rfs, 3000)
	for name, sz := range blockFiles(t, crash) {
		if sz[0] != sz[1] {
			t.Fatalf("block %s still has a zero tail after recovery: %v", name, sz)
		}
	}
	storePreallocMsgs(t, rfs, 3001, 3400)
	checkPreallocMsgs(t, rfs, 3400)
}

// Runtime paths that used to read the file size must keep the tracked data size while a block has a
// zero tail, or the block would roll early and the saved last checksum would be wrong.
func TestFileStorePreallocLastChecksumKeepsDataSize(t *testing.T) {
	setPreallocForTest(t, true)
	dir := t.TempDir()
	fs := openPreallocStore(t, preallocWALConfig(dir, 4*1024*1024))
	defer fs.Stop()
	storePreallocMsgs(t, fs, 1, 50)
	fs.mu.RLock()
	lmb := fs.lmb
	fs.mu.RUnlock()

	lmb.mu.Lock()
	defer lmb.mu.Unlock()
	if lmb.psize.Load() == 0 {
		t.Fatal("test setup: no zero tail")
	}
	rbytes, wantChk := lmb.rbytes, lmb.lchk
	lmb.lchk = [8]byte{}
	lmb.ensureLastChecksumLoaded()
	if lmb.rbytes != rbytes {
		t.Fatalf("rbytes changed from %d to %d", rbytes, lmb.rbytes)
	}
	if lmb.lchk != wantChk {
		t.Fatalf("last checksum = %x, want %x", lmb.lchk, wantChk)
	}
	lmb.rbytes = 0
	if err := lmb.ensureRawBytesLoaded(); err != nil || lmb.rbytes != 0 {
		t.Fatalf("ensureRawBytesLoaded with a zero tail: rbytes=%d err=%v", lmb.rbytes, err)
	}
	lmb.rbytes = rbytes
}

func TestFileStorePreallocWriteFailureKeepsAckedData(t *testing.T) {
	setPreallocForTest(t, true)
	dir := t.TempDir()
	fcfg := preallocWALConfig(dir, 4*1024*1024)
	fs := openPreallocStore(t, fcfg)
	storePreallocMsgs(t, fs, 1, 1)

	fs.mu.RLock()
	mb := fs.lmb
	fs.mu.RUnlock()
	mb.mu.Lock()
	mb.waitPreallocLocked()
	room := int(mb.psize.Load()) - mb.cache.wp
	mb.mockPreallocErr = true
	mb.mu.Unlock()
	require_True(t, room > 0)

	// A record that runs past the zero-filled space, so extending it fails part way.
	big := []byte(strings.Repeat("b", room+1024))
	_, _, err := fs.StoreMsg("wal.entry", nil, big, 0)
	require_NoError(t, err)
	_, _, err = fs.StoreMsg("wal.entry", nil, preallocPayload(3), 0)
	require_NoError(t, err)

	check := func(fs *fileStore) {
		t.Helper()
		var smv StoreMsg
		require_Equal(t, fs.State().Msgs, 3)
		sm, err := fs.LoadMsg(2, &smv)
		require_NoError(t, err)
		require_True(t, string(sm.msg) == string(big))
		sm, err = fs.LoadMsg(3, &smv)
		require_NoError(t, err)
		require_True(t, string(sm.msg) == string(preallocPayload(3)))
	}
	check(fs)
	require_NoError(t, fs.Stop())

	// Recover from a copy: every acked message must come back.
	copyDir := t.TempDir()
	preallocCopyDir(t, dir, copyDir)
	rfs := openPreallocStore(t, preallocWALConfig(copyDir, 4*1024*1024))
	defer rfs.Stop()
	check(rfs)

	// And the failed zero-fill left no zero tail behind in the original.
	files := blockFiles(t, dir)
	require_Equal(t, len(files), 1)
	for _, sz := range files {
		require_Equal(t, sz[0], sz[1])
	}
}
