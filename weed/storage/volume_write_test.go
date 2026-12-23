package storage

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestSearchVolumesWithDeletedNeedles(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	count := 20

	for i := 1; i < count; i++ {
		n := newRandomNeedle(uint64(i))
		_, _, _, err := v.writeNeedle2(n, true, false, false)
		if err != nil {
			t.Fatalf("write needle %d: %v", i, err)
		}
	}

	for i := 1; i < 15; i++ {
		n := newEmptyNeedle(uint64(i))
		err := v.nm.Put(n.Id, types.Offset{}, types.TombstoneFileSize)
		if err != nil {
			t.Fatalf("delete needle %d: %v", i, err)
		}
	}

	ts1 := time.Now().UnixNano()

	for i := 15; i < count; i++ {
		n := newEmptyNeedle(uint64(i))
		_, err := v.doDeleteRequest(n)
		if err != nil {
			t.Fatalf("delete needle %d: %v", i, err)
		}
	}

	offset, isLast, err := v.BinarySearchByAppendAtNs(uint64(ts1))
	if err != nil {
		t.Fatalf("lookup by ts: %v", err)
	}
	fmt.Printf("offset: %v, isLast: %v\n", offset.ToActualOffset(), isLast)

}

// Records are not always in the order of their append times: a vacuum writes
// them in key order, and a repair copies them with their original time. A tail
// sends each one it has not covered, and nothing again before a vacuum.
func TestSearchTail(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.Version3, 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()
	write := func(id uint64) uint64 {
		t.Helper()
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(id), true, false, false); err != nil {
			t.Fatalf("write needle %d: %v", id, err)
		}
		return v.lastAppendAtNs
	}
	vacuum := func() {
		t.Helper()
		if err := v.CompactByIndex(nil); err != nil {
			t.Fatalf("compact: %v", err)
		}
		if err := v.CommitCompact(); err != nil {
			t.Fatalf("commit: %v", err)
		}
	}
	search := func(sinceNs uint64, position *TailPosition) TailScan {
		t.Helper()
		scan, err := v.SearchTail(sinceNs, position)
		if err != nil {
			t.Fatalf("search: %v", err)
		}
		return scan
	}
	expect := func(step string, scan TailScan, want ...types.NeedleId) {
		t.Helper()
		var got []types.NeedleId
		if err := scan.Visit(func() error { return nil }, func(n *needle.Needle, _, _ []byte) error {
			got = append(got, n.Id)
			return nil
		}); err != nil || !slices.Equal(got, want) {
			t.Errorf("%s: sent %v, err %v, want %v", step, got, err, want)
		}
	}

	var position TailPosition
	write(1)
	since := write(2)
	write(3)
	expect("append order", search(since, &position), 3)
	expect("nothing new", search(since, &position))

	since = write(2)
	nv, _ := v.nm.Get(1)
	oldRecord, err := v.ReadNeedleBlob(nv.Offset.ToActualOffset(), nv.Size)
	if err != nil {
		t.Fatalf("read the first record: %v", err)
	}
	write(1)
	expect("overwrites", search(since, &position), 2, 1)
	if err := v.WriteNeedleBlob(1, oldRecord, nv.Size); err != nil {
		t.Fatalf("write the old record back: %v", err)
	}
	expect("a record with an old append time", search(since, &position), 1)

	since = write(4)
	write(2)
	write(5)
	vacuum()
	expect("the first pass after a vacuum", search(since, &TailPosition{}), 2, 5)
	expect("a tail from before the vacuum", search(since, &position), 2, 5)
	expect("nothing new after it", search(since, &position))
	write(6)
	scan := search(since, &position)
	write(7)
	expect("only what was there at the search", scan, 6)
	expect("a write during the pass", search(since, &position), 7)
}

// A .dat cut at a record boundary reads like one that ends there.
func TestTailScanFailsOnShortDat(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.Version3, 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()
	for id := uint64(1); id <= 2; id++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(id), true, false, false); err != nil {
			t.Fatalf("write needle %d: %v", id, err)
		}
	}
	scan, err := v.SearchTail(0, &TailPosition{})
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	nv, _ := v.nm.Get(2)
	if err := os.Truncate(v.FileName(".dat"), nv.Offset.ToActualOffset()); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	visited := 0
	err = scan.Visit(func() error { return nil }, func(*needle.Needle, []byte, []byte) error {
		visited++
		return nil
	})
	if visited != 1 || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("visited %d records, err %v, want 1 and an unexpected EOF", visited, err)
	}
}

func isFileExist(path string) (bool, error) {
	if _, err := os.Stat(path); err == nil {
		return true, nil
	} else if errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else {
		return false, err
	}
}

func assertFileExist(t *testing.T, expected bool, path string) {
	exist, err := isFileExist(path)
	if err != nil {
		t.Fatalf("isFileExist: %v", err)
	}
	assert.Equal(t, expected, exist)
}

func TestDestroyEmptyVolumeWithOnlyEmpty(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	path := v.DataBackend.Name()

	// should can Destroy empty volume with onlyEmpty
	assertFileExist(t, true, path)
	err = v.Destroy(true, false, false)
	if err != nil {
		t.Fatalf("destroy volume: %v", err)
	}
	assertFileExist(t, false, path)
}

func TestDestroyEmptyVolumeWithoutOnlyEmpty(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	path := v.DataBackend.Name()

	// should can Destroy empty volume without onlyEmpty
	assertFileExist(t, true, path)
	err = v.Destroy(false, false, false)
	if err != nil {
		t.Fatalf("destroy volume: %v", err)
	}
	assertFileExist(t, false, path)
}

func TestDestroyNonemptyVolumeWithOnlyEmpty(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()
	path := v.DataBackend.Name()

	// should return "volume not empty" error and do not delete file when Destroy non-empty volume
	_, _, _, err = v.writeNeedle2(newRandomNeedle(1), true, false, false)
	if err != nil {
		t.Fatalf("write needle: %v", err)
	}
	assert.Equal(t, uint64(1), v.FileCount())

	assertFileExist(t, true, path)
	err = v.Destroy(true, false, false)
	assert.EqualError(t, err, "volume not empty")
	assertFileExist(t, true, path)

	// should keep working after "volume not empty"
	_, _, _, err = v.writeNeedle2(newRandomNeedle(2), true, false, false)
	if err != nil {
		t.Fatalf("write needle: %v", err)
	}

	assert.Equal(t, uint64(2), v.FileCount())
}

func TestDestroyNonemptyVolumeWithoutOnlyEmpty(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	path := v.DataBackend.Name()

	// should can Destroy non-empty volume without onlyEmpty
	_, _, _, err = v.writeNeedle2(newRandomNeedle(1), true, false, false)
	if err != nil {
		t.Fatalf("write needle: %v", err)
	}
	assert.Equal(t, uint64(1), v.FileCount())

	assertFileExist(t, true, path)
	err = v.Destroy(false, false, false)
	if err != nil {
		t.Fatalf("destroy volume: %v", err)
	}
	assertFileExist(t, false, path)
}

// Pre-fix: the blob was appended to .dat, then rejected by SortedFileNeedleMap.Put.
func TestWriteNeedleBlobRejectedOnReadOnlyVolume(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 7, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	n := newRandomNeedle(1)
	offset, _, _, err := v.writeNeedle2(n, true, false, false)
	if err != nil {
		t.Fatalf("write needle: %v", err)
	}
	blob, err := v.ReadNeedleBlob(int64(offset), n.Size)
	if err != nil {
		t.Fatalf("read needle blob: %v", err)
	}
	if err := v.PersistReadOnly(true, false); err != nil {
		t.Fatalf("persist read-only: %v", err)
	}
	v.Close()

	v, err = NewVolume(dir, dir, "", 7, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume reload: %v", err)
	}
	defer v.Close()
	if _, ok := v.nm.(*SortedFileNeedleMap); !ok {
		t.Fatalf("reloaded read-only volume should use SortedFileNeedleMap, got %T", v.nm)
	}

	datSizeBefore, _, _ := v.DataBackend.GetStat()

	err = v.WriteNeedleBlob(types.Uint64ToNeedleId(2), withNeedleId(blob, 2), n.Size)
	if err == nil {
		t.Fatalf("expected WriteNeedleBlob to be rejected on a read-only volume")
	}
	if errors.Is(err, os.ErrInvalid) {
		t.Errorf("WriteNeedleBlob should fail with a read-only error, not the needle map's os.ErrInvalid: %v", err)
	}

	datSizeAfter, _, _ := v.DataBackend.GetStat()
	if datSizeAfter != datSizeBefore {
		t.Errorf("read-only volume .dat grew from %d to %d, leaving an unindexed needle", datSizeBefore, datSizeAfter)
	}
}

// A size disagreeing with the blob's own header indexes the needle at the wrong
// length and, on v3, stamps the append timestamp into the middle of the needle.
func TestWriteNeedleBlobRejectsSizeMismatch(t *testing.T) {
	dir := t.TempDir()
	location := NewDiskLocation(dir, 10, util.MinFreeSpace{}, dir, "", nil, stats.DefaultDiskIOProbeConfig())
	defer location.Close()

	v, err := NewVolume(dir, dir, "", 7, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()
	location.SetVolume(7, v)

	n := newRandomNeedle(1)
	offset, _, _, err := v.writeNeedle2(n, true, false, false)
	if err != nil {
		t.Fatalf("write needle: %v", err)
	}
	blob, err := v.ReadNeedleBlob(int64(offset), n.Size)
	if err != nil {
		t.Fatalf("read needle blob: %v", err)
	}

	datSizeBefore, _, _ := v.DataBackend.GetStat()

	// types.Size(n.DataSize) is what needle.Append reports, and what a caller
	// following the payload-size convention would send.
	if err = v.WriteNeedleBlob(types.Uint64ToNeedleId(2), withNeedleId(blob, 2), types.Size(n.DataSize)); err == nil {
		t.Fatal("expected WriteNeedleBlob to reject a size that disagrees with the blob header")
	}

	datSizeAfter, _, _ := v.DataBackend.GetStat()
	if datSizeAfter != datSizeBefore {
		t.Errorf(".dat grew from %d to %d on a rejected blob", datSizeBefore, datSizeAfter)
	}

	if err = v.WriteNeedleBlob(types.Uint64ToNeedleId(2), withNeedleId(blob, 2), n.Size); err != nil {
		t.Fatalf("write needle blob with the header size: %v", err)
	}
}

// A negative size reaches make() in needle.ReadNeedleBlob, and the blob RPCs
// have no recover, so one request took down the volume server.
func TestReadNeedleBlobRejectsNegativeSize(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 7, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	n := newRandomNeedle(1)
	offset, _, _, err := v.writeNeedle2(n, true, false, false)
	if err != nil {
		t.Fatalf("write needle: %v", err)
	}

	for _, size := range []types.Size{types.TombstoneFileSize, -100, math.MinInt32} {
		t.Run(fmt.Sprintf("size %d", size), func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("ReadNeedleBlob panicked: %v", r)
				}
			}()
			if _, err := v.ReadNeedleBlob(int64(offset), size); err == nil {
				t.Error("expected ReadNeedleBlob to reject a negative size")
			}
		})
	}

	// Only negative sizes are rejected: size 0 is what a delete record carries.
	for _, size := range []types.Size{0, n.Size} {
		if _, err := v.ReadNeedleBlob(int64(offset), size); err != nil {
			t.Errorf("ReadNeedleBlob with size %d: %v", size, err)
		}
	}
}

// The blob header carries the same negative size, so only the sign is wrong.
func TestWriteNeedleBlobRejectsNegativeSize(t *testing.T) {
	for _, size := range []types.Size{types.TombstoneFileSize, -5} {
		t.Run(fmt.Sprintf("size %d", size), func(t *testing.T) {
			dir := t.TempDir()
			v, err := NewVolume(dir, dir, "", 7, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
			if err != nil {
				t.Fatalf("volume creation: %v", err)
			}
			defer v.Close()

			n := newRandomNeedle(1)
			offset, _, _, err := v.writeNeedle2(n, true, false, false)
			if err != nil {
				t.Fatalf("write needle: %v", err)
			}
			blob, err := v.ReadNeedleBlob(int64(offset), n.Size)
			if err != nil {
				t.Fatalf("read needle blob: %v", err)
			}
			// Make the header agree with the size, so only the sign is wrong.
			types.SizeToBytes(blob[types.NeedleHeaderSize-types.SizeSize:types.NeedleHeaderSize], size)

			datSizeBefore, _, _ := v.DataBackend.GetStat()

			if err = v.WriteNeedleBlob(types.Uint64ToNeedleId(2), withNeedleId(blob, 2), size); err == nil {
				t.Error("expected WriteNeedleBlob to reject a negative size")
			}

			datSizeAfter, _, _ := v.DataBackend.GetStat()
			if datSizeAfter != datSizeBefore {
				t.Errorf(".dat grew from %d to %d on a rejected blob", datSizeBefore, datSizeAfter)
			}
			if nv, ok := v.nm.Get(types.Uint64ToNeedleId(2)); ok {
				t.Errorf("needle 2 was indexed with size %d", nv.Size)
			}
		})
	}
}

// A blob shorter or longer than its record size leaves .dat off the record grid:
// later writes index at truncated offsets, or a scan reads the leftover bytes as
// the next record.
func TestWriteNeedleBlobRejectsLengthMismatch(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(blob []byte) []byte
	}{
		{"one byte too long", func(blob []byte) []byte { return append(blob, 0) }},
		{"one byte short", func(blob []byte) []byte { return blob[:len(blob)-1] }},
		{"8 bytes too long", func(blob []byte) []byte { return append(blob, make([]byte, 8)...) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			v, err := NewVolume(dir, dir, "", 7, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
			if err != nil {
				t.Fatalf("volume creation: %v", err)
			}
			defer v.Close()

			n := newRandomNeedle(1)
			offset, _, _, err := v.writeNeedle2(n, true, false, false)
			if err != nil {
				t.Fatalf("write needle: %v", err)
			}
			blob, err := v.ReadNeedleBlob(int64(offset), n.Size)
			if err != nil {
				t.Fatalf("read needle blob: %v", err)
			}
			datSizeBefore, _, _ := v.DataBackend.GetStat()

			if err = v.WriteNeedleBlob(types.Uint64ToNeedleId(2), tc.mutate(withNeedleId(blob, 2)), n.Size); err == nil {
				t.Error("expected WriteNeedleBlob to reject a blob whose length does not match its size")
			}

			datSizeAfter, _, _ := v.DataBackend.GetStat()
			if datSizeAfter != datSizeBefore {
				t.Errorf(".dat grew from %d to %d on a rejected blob", datSizeBefore, datSizeAfter)
			}

			next := newRandomNeedle(3)
			if _, _, _, err = v.writeNeedle2(next, true, false, false); err != nil {
				t.Fatalf("write needle 3: %v", err)
			}
			got := newEmptyNeedle(3)
			if _, err = v.readNeedle(got, nil, nil); err != nil {
				t.Fatalf("read back needle 3: %v", err)
			}
			if !bytes.Equal(got.Data, next.Data) {
				t.Error("needle 3 read back with different data")
			}
		})
	}
}

// The checks must pass what the real callers send: a needle's own record and the
// size-0 record a delete leaves.
func TestWriteNeedleBlobRoundTrip(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 7, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	n := newRandomNeedle(1)
	offset, _, _, err := v.writeNeedle2(n, true, false, false)
	if err != nil {
		t.Fatalf("write needle: %v", err)
	}
	blob, err := v.ReadNeedleBlob(int64(offset), n.Size)
	if err != nil {
		t.Fatalf("read needle blob: %v", err)
	}
	if err = v.WriteNeedleBlob(types.Uint64ToNeedleId(2), withNeedleId(blob, 2), n.Size); err != nil {
		t.Fatalf("write needle blob: %v", err)
	}
	got := newEmptyNeedle(2)
	if _, err = v.readNeedle(got, nil, nil); err != nil {
		t.Fatalf("read back needle 2: %v", err)
	}
	if !bytes.Equal(got.Data, n.Data) {
		t.Error("needle 2 read back with different data")
	}

	deleteOffset, _, _ := v.DataBackend.GetStat()
	if _, err = v.doDeleteRequest(newEmptyNeedle(1)); err != nil {
		t.Fatalf("delete needle 1: %v", err)
	}
	deleteRecord, err := v.ReadNeedleBlob(deleteOffset, 0)
	if err != nil {
		t.Fatalf("read delete record: %v", err)
	}
	if err = v.WriteNeedleBlob(types.Uint64ToNeedleId(3), withNeedleId(deleteRecord, 3), 0); err != nil {
		t.Fatalf("write size-0 needle blob: %v", err)
	}

	next := newRandomNeedle(4)
	if _, _, _, err = v.writeNeedle2(next, true, false, false); err != nil {
		t.Fatalf("write needle 4: %v", err)
	}
	got = newEmptyNeedle(4)
	if _, err = v.readNeedle(got, nil, nil); err != nil {
		t.Fatalf("read back needle 4: %v", err)
	}
	if !bytes.Equal(got.Data, next.Data) {
		t.Error("needle 4 read back with different data")
	}
}

// A write that already assembled the needle and holds the volume write lock
// must still refuse append once the volume is readonly — no 201/204, nothing
// in .dat/.idx.
func TestDoWriteRequestRefusesReadOnlyBeforeAppend(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 21, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	seed := newRandomNeedle(1)
	if _, _, _, err = v.writeNeedle2(seed, true, false, false); err != nil {
		t.Fatalf("seed write: %v", err)
	}
	datBefore, _, err := v.DataBackend.GetStat()
	if err != nil {
		t.Fatalf("stat dat: %v", err)
	}
	idxBefore := v.nm.IndexFileSize()

	n := newRandomNeedle(99)
	v.dataFileAccessLock.Lock()
	v.noWriteLock.Lock()
	v.noWriteOrDelete = true
	v.noWriteLock.Unlock()
	_, _, isUnchanged, writeErr := v.doWriteRequest(n, true, false)
	v.dataFileAccessLock.Unlock()

	if writeErr == nil {
		t.Fatal("expected read-only error")
	}
	if isUnchanged {
		t.Fatal("read-only write must not report unchanged (HTTP 204)")
	}
	if _, found := v.nm.Get(n.Id); found {
		t.Fatal("needle must not land in .idx")
	}
	datAfter, _, err := v.DataBackend.GetStat()
	if err != nil {
		t.Fatalf("stat dat after: %v", err)
	}
	if datAfter != datBefore {
		t.Fatalf("dat size %d -> %d; needle must not append", datBefore, datAfter)
	}
	if v.nm.IndexFileSize() != idxBefore {
		t.Fatalf("idx size changed; needle must not index")
	}
}

type syncCountingBackend struct {
	backend.BackendStorageFile
	syncs atomic.Int64
}

func (b *syncCountingBackend) Sync() error {
	b.syncs.Add(1)
	return b.BackendStorageFile.Sync()
}

// A drained queue used to flush whatever it held, turning durable writes into
// one fsync per request at low concurrency. With a batch window configured, a
// straggler that lands inside the window joins the same sync.
func TestSyncBatchDefersFlushForStragglers(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 7, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	counting := &syncCountingBackend{BackendStorageFile: v.DataBackend}
	v.DataBackend = counting
	writeBytes := int64(needle.GetActualSize(16, v.Version()))
	v.location = &DiskLocation{syncBatch: SyncBatchOption{
		MinBytes:    writeBytes * 2,
		MinRequests: syncBatchMaxRequests,
		Wait:        time.Minute,
	}}

	armed := make(chan chan time.Time, 4)
	prevAfter := syncBatchAfter
	syncBatchAfter = func(time.Duration) <-chan time.Time {
		window := make(chan time.Time, 1)
		armed <- window
		return window
	}
	defer func() { syncBatchAfter = prevAfter }()

	done := make(chan error, 3)
	writeAsync := func(id uint64) {
		n := new(needle.Needle)
		n.Data = make([]byte, 16)
		n.Checksum = needle.NewCRC(n.Data)
		n.Id = types.Uint64ToNeedleId(id)
		_, _, _, writeErr := v.writeNeedle2(n, true, true, false)
		done <- writeErr
	}
	windowFor := func(id uint64) chan time.Time {
		go writeAsync(id)
		window := <-armed
		select {
		case <-done:
			t.Fatalf("write %d flushed while its batch window was still open", id)
		default:
		}
		return window
	}

	windowFor(1)
	// the straggler fills the batch to MinBytes, closing the window early
	go writeAsync(2)
	for i := 0; i < 2; i++ {
		if writeErr := <-done; writeErr != nil {
			t.Fatalf("write needle: %v", writeErr)
		}
	}
	if syncs := counting.syncs.Load(); syncs != 1 {
		t.Fatalf("expected both writes to share one .dat sync, got %d", syncs)
	}

	window := windowFor(3)
	window <- time.Now()
	if writeErr := <-done; writeErr != nil {
		t.Fatalf("write needle: %v", writeErr)
	}
	if syncs := counting.syncs.Load(); syncs != 2 {
		t.Fatalf("expected a lone write to take its own sync, got %d total", syncs)
	}
}

// withNeedleId returns a copy of blob whose header names needle id.
func withNeedleId(blob []byte, id uint64) []byte {
	out := append([]byte(nil), blob...)
	types.NeedleIdToBytes(out[types.CookieSize:types.CookieSize+types.NeedleIdSize], types.Uint64ToNeedleId(id))
	return out
}

func TestWriteNeedleBlobRejectsAnotherNeedlesBlob(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 7, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	n := newRandomNeedle(1)
	offset, _, _, err := v.writeNeedle2(n, true, false, false)
	if err != nil {
		t.Fatalf("write needle: %v", err)
	}
	blob, err := v.ReadNeedleBlob(int64(offset), n.Size)
	if err != nil {
		t.Fatalf("read needle blob: %v", err)
	}
	datSizeBefore, _, _ := v.DataBackend.GetStat()
	if err = v.WriteNeedleBlob(types.Uint64ToNeedleId(2), blob, n.Size); err == nil {
		t.Fatal("needle 1's blob was stored under key 2")
	}
	if datSizeAfter, _, _ := v.DataBackend.GetStat(); datSizeAfter != datSizeBefore {
		t.Errorf("rejected blob grew .dat from %d to %d bytes", datSizeBefore, datSizeAfter)
	}
	if _, ok := v.nm.Get(types.Uint64ToNeedleId(2)); ok {
		t.Error("rejected blob was indexed under key 2")
	}
}

func TestIdenticalRewriteOfTtlNeedleAppends(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	ttl, _ := needle.ReadTTL("1m")
	newNeedle := func(id uint64, data []byte, withTtl bool) *needle.Needle {
		n := &needle.Needle{Id: types.Uint64ToNeedleId(id), Cookie: 0x1234, Data: data, Checksum: needle.NewCRC(data)}
		n.LastModified = uint64(time.Now().Unix())
		n.SetHasLastModifiedDate()
		if withTtl {
			n.Ttl = ttl
			n.SetHasTtl()
		}
		return n
	}
	tests := []struct {
		name          string
		first, second bool
		wantUnchanged bool
	}{
		{"same ttl", true, true, false},
		{"ttl added", false, true, false},
		{"ttl dropped", true, false, false},
		{"no ttl", false, false, true},
	}
	for i, tt := range tests {
		id := uint64(i + 1)
		data := []byte(fmt.Sprintf("payload %d", id))
		firstOffset, _, _, err := v.writeNeedle2(newNeedle(id, data, tt.first), true, false, false)
		if err != nil {
			t.Fatalf("%s: first write: %v", tt.name, err)
		}
		secondOffset, _, isUnchanged, err := v.writeNeedle2(newNeedle(id, data, tt.second), true, false, false)
		if err != nil {
			t.Fatalf("%s: second write: %v", tt.name, err)
		}
		if isUnchanged != tt.wantUnchanged {
			t.Errorf("%s: unchanged = %v, want %v", tt.name, isUnchanged, tt.wantUnchanged)
		}
		if !tt.wantUnchanged && secondOffset == firstOffset {
			t.Errorf("%s: rewrite did not append", tt.name)
		}
		got := &needle.Needle{Id: types.Uint64ToNeedleId(id)}
		if _, err := v.readNeedle(got, nil, nil); err != nil {
			t.Fatalf("%s: read: %v", tt.name, err)
		}
		if got.HasTtl() != tt.second {
			t.Errorf("%s: stored ttl flag = %v, want %v", tt.name, got.HasTtl(), tt.second)
		}
	}
}

func TestWriteNeedleBlobAppendsTtlChange(t *testing.T) {
	dir := t.TempDir()
	newVolume := func(id needle.VolumeId) *Volume {
		v, err := NewVolume(dir, dir, "", id, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
		if err != nil {
			t.Fatalf("volume creation: %v", err)
		}
		t.Cleanup(v.Close)
		return v
	}
	src, dst := newVolume(1), newVolume(2)

	data := []byte("payload")
	for _, ttlString := range []string{"1m", "1h"} {
		ttl, _ := needle.ReadTTL(ttlString)
		n := &needle.Needle{Id: 1, Cookie: 0x1234, Data: data, Checksum: needle.NewCRC(data), Ttl: ttl}
		n.LastModified = uint64(time.Now().Unix())
		n.SetHasLastModifiedDate()
		n.SetHasTtl()
		offset, _, _, err := src.writeNeedle2(n, true, false, false)
		if err != nil {
			t.Fatalf("write %s: %v", ttlString, err)
		}
		blob, err := src.ReadNeedleBlob(int64(offset), n.Size)
		if err != nil {
			t.Fatalf("read blob %s: %v", ttlString, err)
		}
		if err = dst.WriteNeedleBlob(n.Id, blob, n.Size); err != nil {
			t.Fatalf("write blob %s: %v", ttlString, err)
		}
	}

	got := &needle.Needle{Id: 1}
	if _, err := dst.readNeedle(got, nil, nil); err != nil {
		t.Fatalf("read: %v", err)
	}
	if got.Ttl.String() != "1h" {
		t.Errorf("stored ttl = %s, want 1h", got.Ttl.String())
	}
}
