// Preallocated (zero-filled) Raft WAL blocks, so a sync-always write is one data flush.
//
// Why: appending to a file and syncing it costs the data write plus a journal commit (the file
// size changes). Overwriting already-allocated, already-written blocks and calling fdatasync
// costs only the data write. So a WAL block that has a zero-filled tail ahead of the write pointer
// can be synced much faster.
//
// Safety model:
//   - Off by default. Enabled with NATS_RAFT_WAL_PREALLOC=true, and only for stores that set
//     FileStoreConfig.Prealloc (the Raft group WALs).
//   - The zero tail is padding, never data. Data records are written at the write pointer exactly
//     as before, so record offsets and checksums are unchanged.
//   - The tail is made durable (zero-fill + fsync) before any fdatasync-only write relies on it.
//   - A block with a zero tail exists only while this process writes it. Every consumer that reads
//     a whole block (loadBlock) cuts at the first zero record header, and server start trims the
//     tail off every block file before anything else looks at it (normalizePreallocTails).
//     Non-zero garbage is never treated as a tail: it goes through the existing corruption path.
package server

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

const (
	// walPreallocChunk is how much zero-filled space we keep ahead of the write pointer.
	walPreallocChunk = 1 << 20
	// zeroFillStep is the size of one zero write.
	zeroFillStep = 256 * 1024
)

// raftWALPrealloc enables zero-filled WAL blocks. Read once at start. Default off.
var raftWALPrealloc = os.Getenv("NATS_RAFT_WAL_PREALLOC") == "true"

// preallocAllStores makes every file store behave like a Raft WAL store. Only set by tests.
var preallocAllStores bool

var zeroStepBuf [zeroFillStep]byte

// zeroTailStart finds where a block's data ends when the block ends in zero padding.
// It walks record by record. It returns (end, true) only when the first byte that is not
// part of a valid record is a zero record header and every byte from there on is zero.
// Anything else (no padding, a bad record, non-zero bytes in the padding) returns (0, false).
func zeroTailStart(buf []byte) (int, bool) {
	le := binary.LittleEndian
	lbuf := len(buf)
	for i := 0; i < lbuf; {
		if i+msgHdrSize > lbuf {
			// Too short for a header. All zeros is padding: a stock block never ends in zeros.
			if bytes.Count(buf[i:], []byte{0}) == lbuf-i {
				return i, true
			}
			return 0, false
		}
		rl := le.Uint32(buf[i:]) &^ hbit
		if rl == 0 {
			if bytes.Count(buf[i:], []byte{0}) == lbuf-i {
				return i, true
			}
			return 0, false
		}
		if rl < emptyRecordLen || rl > rlBadThresh || i+int(rl) > lbuf {
			return 0, false
		}
		i += int(rl)
	}
	return 0, false
}

// normalizePreallocTails trims the zero tail from every message block file in mdir.
// Cheap when there is nothing to do: one read of the last byte per block.
func normalizePreallocTails(mdir string) error {
	entries, err := os.ReadDir(mdir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".blk") {
			continue
		}
		if err := normalizePreallocTail(filepath.Join(mdir, name)); err != nil {
			return fmt.Errorf("normalize wal block %q: %w", name, err)
		}
	}
	return nil
}

func normalizePreallocTail(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	size := fi.Size()
	if size < emptyRecordLen {
		return nil
	}
	var last [1]byte
	if _, err := f.ReadAt(last[:], size-1); err != nil {
		return err
	}
	if last[0] != 0 {
		return nil // a block without a zero tail ends with the last byte of a record checksum
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(io.NewSectionReader(f, 0, size), buf); err != nil {
		return err
	}
	end, ok := zeroTailStart(buf)
	if !ok || int64(end) >= size {
		return nil
	}
	if err := f.Truncate(int64(end)); err != nil {
		return err
	}
	return f.Sync()
}

// preallocOnLocked reports whether this block uses a zero-filled tail.
// Lock should be held.
func (mb *msgBlock) preallocOnLocked() bool {
	fs := mb.fs
	if fs == nil || !(raftWALPrealloc && (fs.fcfg.Prealloc || preallocAllStores)) {
		return false
	}
	return !mb.pdis && fs.prf == nil && mb.bek == nil && mb.cmp == NoCompression && fs.fcfg.Compression == NoCompression
}

// waitPreallocLocked waits for a running background zero-fill. The filler never takes the block
// lock, so waiting with the lock held is safe.
// Lock should be held.
func (mb *msgBlock) waitPreallocLocked() {
	if ch := mb.pgrow; ch != nil {
		<-ch
		mb.pgrow = nil
	}
}

// zeroFill writes zeros to fd over [from, to).
func (mb *msgBlock) zeroFill(fd *os.File, from, to int64) error {
	for off := from; off < to; {
		// Used to mock a failure part way through, with some zeros already written.
		if mb.mockPreallocErr && off > from {
			mb.mockPreallocErr = false
			return errors.New("mock prealloc error")
		}
		n := int64(zeroFillStep)
		if to-off < n {
			n = to - off
		}
		mb.fs.dios.acquire()
		_, err := fd.WriteAt(zeroStepBuf[:n], off)
		mb.fs.dios.release()
		if err != nil {
			return err
		}
		off += n
	}
	return nil
}

// preallocTarget returns the new zero-filled size for a block that is zero-filled up to base and
// must hold data up to end. It stops at the block size so a full block carries no wasted tail.
func (mb *msgBlock) preallocTarget(base, end int64) int64 {
	target := base + walPreallocChunk
	if limit := int64(mb.fs.fcfg.BlockSize); target > limit {
		target = limit
	}
	if target < end {
		target = end
	}
	return target
}

// ensurePreallocLocked makes sure the file is zero-filled and durable up to end, so a write that
// ends at end only overwrites existing blocks.
// Lock should be held.
func (mb *msgBlock) ensurePreallocLocked(end int64) error {
	if mb.pgrow != nil {
		select {
		case <-mb.pgrow:
			mb.pgrow = nil
		default:
		}
	}
	if end <= mb.psize.Load() {
		return nil
	}
	// The filler has not got far enough: wait for it, then extend here if still needed.
	mb.waitPreallocLocked()
	base := mb.psize.Load()
	if end <= base {
		return nil
	}
	if base == 0 {
		// First extension: the file holds exactly the data written so far.
		fi, err := mb.mfd.Stat()
		if err != nil {
			return err
		}
		base = fi.Size()
	}
	first := mb.psize.Load() == 0
	target := mb.preallocTarget(base, end)
	if err := mb.zeroFill(mb.mfd, base, target); err != nil {
		return err
	}
	// The file size and block allocation must be durable before fdatasync-only writes rely on them.
	if err := mb.mfd.Sync(); err != nil {
		return err
	}
	if first {
		// New block file: also make its directory entry durable, once, before any fdatasync-only write.
		if err := syncDir(filepath.Dir(mb.mfn)); err != nil {
			return err
		}
	}
	mb.psize.Store(target)
	return nil
}

// growPreallocLocked starts a background zero-fill when less than one chunk is left ahead of the
// write pointer. The filler only touches the file past psize, which no data write reaches until
// ensurePreallocLocked has waited for it.
// Lock should be held.
func (mb *msgBlock) growPreallocLocked(wp int64) {
	if mb.pgrow != nil {
		select {
		case <-mb.pgrow:
			mb.pgrow = nil
		default:
			return // still running
		}
	}
	psize := mb.psize.Load()
	limit := int64(mb.fs.fcfg.BlockSize)
	if psize == 0 || psize >= limit || psize-wp >= walPreallocChunk || mb.mfd == nil {
		return
	}
	target := mb.preallocTarget(psize, 0)
	fd := mb.mfd
	done := make(chan struct{})
	mb.pgrow = done
	go func() {
		defer close(done)
		if err := mb.zeroFill(fd, psize, target); err != nil {
			return
		}
		if err := fd.Sync(); err != nil {
			return
		}
		mb.psize.Store(target)
	}()
}

// resetPreallocLocked forgets the zero tail after the file was truncated or replaced.
// Lock should be held, with the background filler already waited for.
func (mb *msgBlock) resetPreallocLocked() {
	mb.psize.Store(0)
}

// abandonPreallocLocked gives up the zero tail of this block after it could not be extended, for
// example because the disk is full. The failed fill may have used the space the pending record needs,
// and the record is about to be written past psize, so psize can no longer be trusted. Cut the file
// back to the data end wp and carry on as a plain block. If the cut fails the zero tail stays, which
// readers and start-up already handle, and psize keeps marking that the file is longer than its data.
// Lock should be held.
func (mb *msgBlock) abandonPreallocLocked(wp int64) {
	mb.waitPreallocLocked()
	mb.pdis = true
	size := wp
	if fi, err := mb.mfd.Stat(); err == nil && fi.Size() > wp {
		size = fi.Size()
		if mb.mfd.Truncate(wp) == nil {
			size = wp
		}
	}
	if size > wp {
		mb.psize.Store(size)
		return
	}
	mb.resetPreallocLocked()
}
