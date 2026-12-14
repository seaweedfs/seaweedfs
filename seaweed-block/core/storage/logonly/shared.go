package logonly

// Proof of concept, not for merge (R1b): many log-only receivers in one
// process writing ONE shared append-only stream, so one fsync serves every
// receiver's barrier (group commit across receivers). It measures barrier
// latency and resources only: no segment rotation, no trim, no reopen.

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

const sharedRecHeader = 4 + 4 + 8 + 4 + 4 // magic, volume, lsn, lba, len

// SharedLog is the one stream every SharedVolume appends to.
type SharedLog struct {
	mu        sync.Mutex
	f         *os.File
	w         *bufio.Writer
	seq       uint64 // records appended
	syncedSeq uint64 // records fsynced
	size      int64
	syncMu    sync.Mutex
	closed    bool
}

// OpenShared creates the shared stream file in dir.
func OpenShared(dir string) (*SharedLog, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "shared.wal"), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &SharedLog{f: f, w: bufio.NewWriterSize(f, 4<<20)}, nil
}

// append writes one record and returns its sequence number.
func (l *SharedLog) append(vol uint32, lsn uint64, lba uint32, data []byte) (uint64, error) {
	var hdr [sharedRecHeader]byte
	binary.LittleEndian.PutUint32(hdr[0:], recMagic)
	binary.LittleEndian.PutUint32(hdr[4:], vol)
	binary.LittleEndian.PutUint64(hdr[8:], lsn)
	binary.LittleEndian.PutUint32(hdr[16:], lba)
	binary.LittleEndian.PutUint32(hdr[20:], uint32(len(data)))
	sum := crc32.ChecksumIEEE(hdr[:])
	sum = crc32.Update(sum, crc32.IEEETable, data)
	var tr [recTrailer]byte
	binary.LittleEndian.PutUint32(tr[:], sum)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, os.ErrClosed
	}
	for _, b := range [][]byte{hdr[:], data, tr[:]} {
		if _, err := l.w.Write(b); err != nil {
			return 0, err
		}
	}
	l.seq++
	l.size += int64(sharedRecHeader + len(data) + recTrailer)
	return l.seq, nil
}

// syncTo makes every record through seq durable; one fsync covers every
// caller waiting behind it.
func (l *SharedLog) syncTo(seq uint64) error {
	l.mu.Lock()
	if l.syncedSeq >= seq {
		l.mu.Unlock()
		return nil
	}
	if err := l.w.Flush(); err != nil {
		l.mu.Unlock()
		return err
	}
	l.mu.Unlock()
	l.syncMu.Lock()
	defer l.syncMu.Unlock()
	l.mu.Lock()
	if l.syncedSeq >= seq {
		l.mu.Unlock()
		return nil
	}
	if err := l.w.Flush(); err != nil { // records appended since: covered too
		l.mu.Unlock()
		return err
	}
	covered := l.seq
	l.mu.Unlock()
	if err := l.f.Sync(); err != nil {
		return err
	}
	l.mu.Lock()
	if covered > l.syncedSeq {
		l.syncedSeq = covered
	}
	l.mu.Unlock()
	return nil
}

// Bytes is the stream's size.
func (l *SharedLog) Bytes() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.size
}

// Close flushes and closes the stream.
func (l *SharedLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	err := l.w.Flush()
	if cerr := l.f.Close(); err == nil {
		err = cerr
	}
	return err
}

// SharedVolume is one receiver's view of the shared stream.
type SharedVolume struct {
	log       *SharedLog
	vol       uint32
	numBlocks uint32
	blockSize int
	id        storage.StoreID

	mu       sync.Mutex
	anchor   uint64
	appended uint64
	lastSeq  uint64
	synced   uint64
}

// Volume returns receiver vol's view, anchored at anchor.
func (l *SharedLog) Volume(vol uint32, anchor uint64, numBlocks uint32, blockSize int) *SharedVolume {
	v := &SharedVolume{log: l, vol: vol, numBlocks: numBlocks, blockSize: blockSize, anchor: anchor, appended: anchor, synced: anchor}
	binary.LittleEndian.PutUint32(v.id[:], vol+1)
	return v
}

func (v *SharedVolume) ApplyEntry(lba uint32, data []byte, lsn uint64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if lsn <= v.appended {
		return fmt.Errorf("%w: replicated %d at or below %d", storage.ErrWALLSNOrder, lsn, v.appended)
	}
	if lsn != v.appended+1 {
		return fmt.Errorf("%w: %d above %d", storage.ErrInstallLSNGap, lsn, v.appended)
	}
	seq, err := v.log.append(v.vol, lsn, lba, data)
	if err != nil {
		return err
	}
	v.appended, v.lastSeq = lsn, seq
	return nil
}

func (v *SharedVolume) Sync() (uint64, error) {
	v.mu.Lock()
	target, seq := v.appended, v.lastSeq
	v.mu.Unlock()
	if err := v.log.syncTo(seq); err != nil {
		return 0, err
	}
	v.mu.Lock()
	if target > v.synced {
		v.synced = target
	}
	v.mu.Unlock()
	return target, nil
}

func (v *SharedVolume) Boundaries() (R, S, H uint64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.synced, v.anchor + 1, v.appended
}

func (v *SharedVolume) NextLSN() uint64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.appended + 1
}

func (v *SharedVolume) StoreID() storage.StoreID               { return v.id }
func (v *SharedVolume) NumBlocks() uint32                      { return v.numBlocks }
func (v *SharedVolume) BlockSize() int                         { return v.blockSize }
func (v *SharedVolume) RecoveryMode() storage.RecoveryMode     { return storage.RecoveryModeWALReplay }
func (v *SharedVolume) Recover() (uint64, error)               { _, _, h := v.Boundaries(); return h, nil }
func (v *SharedVolume) AdvanceFrontier(uint64)                 {}
func (v *SharedVolume) AdvanceWALTail(uint64)                  {}
func (v *SharedVolume) Write(uint32, []byte) (uint64, error)   { return 0, ErrNoData }
func (v *SharedVolume) Read(uint32) ([]byte, error)            { return nil, ErrNoData }
func (v *SharedVolume) WriteExtentDirect(uint32, []byte) error { return ErrNoData }
func (v *SharedVolume) AllBlocks() (map[uint32][]byte, error)  { return nil, ErrNoData }
func (v *SharedVolume) AppliedLSNs() (map[uint32]uint64, error) {
	return nil, storage.ErrAppliedLSNsNotTracked
}
func (v *SharedVolume) ScanLBAs(uint64, func(storage.RecoveryEntry) error) error {
	return fmt.Errorf("%w: the shared stream POC keeps no scan index", storage.ErrWALRecycled)
}
func (v *SharedVolume) Close() error { return nil }

var _ storage.LogicalStorage = (*SharedVolume)(nil)
