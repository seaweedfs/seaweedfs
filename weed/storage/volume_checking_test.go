package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/idx"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestScrubVolumeData(t *testing.T) {
	testCases := []struct {
		name      string
		dataPath  string
		indexPath string
		version   needle.Version
		want      int64
		wantErrs  []error
	}{
		{
			name:      "healthy volume",
			dataPath:  "./test_files/healthy_volume.dat",
			indexPath: "./test_files/healthy_volume.idx",
			version:   needle.Version3,
			want:      27,
			wantErrs:  []error{},
		},
		{
			name:      "zero-size volume without index",
			dataPath:  "./test_files/empty_volume.dat",
			indexPath: "./test_files/empty_volume.idx",
			version:   needle.Version3,
			want:      0,
			wantErrs:  []error{},
		},
		{
			name:      "zero-size volume with index",
			dataPath:  "./test_files/empty_volume.dat",
			indexPath: "./test_files/healthy_volume.idx",
			version:   needle.Version3,
			want:      27,
			wantErrs: []error{
				fmt.Errorf("failed to read needle 3 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 4 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 8 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 9 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 11 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 18 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 20 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 21 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 25 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 29 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 31 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 33 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 35 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 39 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 45 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 46 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 48 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 20 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 31 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 25 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 11 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 33 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 45 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 18 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 29 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 35 on volume 0: EOF"),
				fmt.Errorf("failed to read needle 46 on volume 0: EOF"),
				fmt.Errorf("data file for volume 0 is smaller (8) than the 27 needles it contains (942856)"),
			},
		},
		{
			name:      "volume without index",
			dataPath:  "./test_files/healthy_volume.dat",
			indexPath: "./test_files/empty_volume.idx",
			version:   needle.Version3,
			want:      0,
			wantErrs: []error{
				fmt.Errorf("data file size for volume 0 (942856) doesn't match the size for 0 needles read (8)"),
			},
		},
		{
			name:      "bitrot volume",
			dataPath:  "./test_files/bitrot_volume.dat",
			indexPath: "./test_files/bitrot_volume.idx",
			version:   needle.Version3,
			want:      27,
			wantErrs: []error{
				fmt.Errorf("failed to read needle 3 on volume 0: invalid CRC for needle 3 (got 0b243a0d, want 4af853fb), data on disk corrupted: needle data corrupted"),
				fmt.Errorf("failed to read needle 48 on volume 0: invalid CRC for needle 30 (got 3c40e8d5, want 5077fea1), data on disk corrupted: needle data corrupted"),
				fmt.Errorf("data file size for volume 0 (942864) doesn't match the size for 27 needles read (942856)"),
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			datFile, err := os.OpenFile(tc.dataPath, os.O_RDONLY, 0)
			if err != nil {
				t.Fatalf("failed to open data file: %v", err)
			}
			defer datFile.Close()

			idxFile, err := os.OpenFile(tc.indexPath, os.O_RDONLY, 0)
			if err != nil {
				t.Fatalf("failed to open index file: %v", err)
			}
			defer idxFile.Close()

			idxStat, err := idxFile.Stat()
			if err != nil {
				t.Fatalf("failed to stat index file: %v", err)
			}

			dataBackend := backend.NewDiskFile(datFile)
			dataSize, _, err := dataBackend.GetStat()
			if err != nil {
				t.Fatalf("failed to stat data file: %v", err)
			}
			scrub := volumeScrub{version: tc.version, idxFile: idxFile, idxFileSize: idxStat.Size(), dataBackend: dataBackend, dataSize: dataSize}

			got, gotErrs := scrub.run()

			if got != tc.want {
				t.Errorf("expected %d files processed, got %d", tc.want, got)
			}
			if fmt.Sprint(gotErrs) != fmt.Sprint(tc.wantErrs) {
				t.Errorf("expected errors %v, got %v", tc.wantErrs, gotErrs)
			}
		})
	}
}

// TestScrubVolumeData_IgnoresOffset0Tombstone: a remote-tier delete appends an
// offset-0 tombstone to the .idx with no physical .dat bytes; a full scrub must
// not flag the volume — neither via the structural overlap check nor the size
// reconcile.
func TestScrubVolumeData_IgnoresOffset0Tombstone(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	if _, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, false, false); err != nil {
		t.Fatalf("write needle: %v", err)
	}
	if err := v.DataBackend.Sync(); err != nil {
		t.Fatalf("sync .dat: %v", err)
	}
	if err := v.nm.Sync(); err != nil {
		t.Fatalf("sync .idx: %v", err)
	}

	// Append an offset-0 logical tombstone, as a remote-tier delete would.
	entry := needle_map.NeedleValue{Key: types.NeedleId(99), Offset: types.ToOffset(0), Size: types.TombstoneFileSize}.ToBytes()
	f, err := os.OpenFile(v.FileName(".idx"), os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("open .idx: %v", err)
	}
	if _, err := f.Write(entry); err != nil {
		f.Close()
		t.Fatalf("append tombstone: %v", err)
	}
	f.Close()

	if errs := scrubVolumeErrors(t, v); len(errs) != 0 {
		t.Fatalf("offset-0 tombstone must not flag the volume, got %v", errs)
	}
}

func TestScrubVolumeDataChecksLocalDeletionTombstone(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	const deletedID = uint64(1)
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(deletedID), true, false, false); err != nil {
		t.Fatalf("write needle: %v", err)
	}
	if _, err := v.doDeleteRequest(newEmptyNeedle(deletedID)); err != nil {
		t.Fatalf("delete needle: %v", err)
	}
	// A later record keeps the tombstone mid-file rather than at the tail.
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(2), true, false, false); err != nil {
		t.Fatalf("write needle after deletion: %v", err)
	}
	syncVolumeFiles(t, v)

	tombstoneOffset := localTombstoneOffset(t, v, deletedID)
	if errs := scrubVolumeErrors(t, v); len(errs) != 0 {
		t.Fatalf("healthy local deletion tombstone must pass scrub, got %v", errs)
	}

	corruptedID := make([]byte, types.NeedleIdSize)
	types.NeedleIdToBytes(corruptedID, types.Uint64ToNeedleId(99))
	if _, err := v.DataBackend.WriteAt(corruptedID, tombstoneOffset.ToActualOffset()+types.CookieSize); err != nil {
		t.Fatalf("corrupt tombstone ID: %v", err)
	}
	if err := v.DataBackend.Sync(); err != nil {
		t.Fatalf("sync corrupted .dat: %v", err)
	}

	if errs := scrubVolumeErrors(t, v); !strings.Contains(fmt.Sprint(errs), "does not match needle's Id") {
		t.Fatalf("scrub should report the corrupted tombstone's Id, got %v", errs)
	}
}

// A live needle whose header id is damaged still reads clean — the data CRC
// does not cover the header — so the scrub must catch it by comparing the
// stored id with the index key, the same check already done for tombstones.
func TestScrubVolumeDataChecksLiveNeedleId(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	const liveID = uint64(1)
	offset, _, _, err := v.writeNeedle2(newRandomNeedle(liveID), true, false, false)
	if err != nil {
		t.Fatalf("write needle: %v", err)
	}
	syncVolumeFiles(t, v)

	if errs := scrubVolumeErrors(t, v); len(errs) != 0 {
		t.Fatalf("healthy needle must pass scrub, got %v", errs)
	}

	corruptedID := make([]byte, types.NeedleIdSize)
	types.NeedleIdToBytes(corruptedID, types.Uint64ToNeedleId(99))
	if _, err := v.DataBackend.WriteAt(corruptedID, int64(offset)+types.CookieSize); err != nil {
		t.Fatalf("corrupt live needle ID: %v", err)
	}
	if err := v.DataBackend.Sync(); err != nil {
		t.Fatalf("sync corrupted .dat: %v", err)
	}

	if errs := scrubVolumeErrors(t, v); !strings.Contains(fmt.Sprint(errs), "does not match needle's Id") {
		t.Fatalf("scrub should report the corrupted live needle's Id, got %v", errs)
	}
}

func TestScrubVolumeDataReportsTruncatedLocalDeletionTombstone(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	const deletedID = uint64(1)
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(deletedID), true, false, false); err != nil {
		t.Fatalf("write needle: %v", err)
	}
	if _, err := v.doDeleteRequest(newEmptyNeedle(deletedID)); err != nil {
		t.Fatalf("delete needle: %v", err)
	}
	syncVolumeFiles(t, v)

	tombstoneOffset := localTombstoneOffset(t, v, deletedID)
	if err := v.DataBackend.Truncate(tombstoneOffset.ToActualOffset() + int64(types.NeedleHeaderSize)); err != nil {
		t.Fatalf("truncate tombstone: %v", err)
	}
	if err := v.DataBackend.Sync(); err != nil {
		t.Fatalf("sync truncated .dat: %v", err)
	}

	if errs := scrubVolumeErrors(t, v); !strings.Contains(fmt.Sprint(errs), "failed to read needle 1 on volume 1: EOF") {
		t.Fatalf("scrub should report the truncated tombstone read, got %v", errs)
	}
}

// TestCheckVolumeDataIntegrityWithDeletionTombstone guards the size argument
// passed to ReadData when verifying a trailing deletion tombstone. The .idx
// entry carries TombstoneFileSize (-1) but the appended tombstone needle in
// .dat carries Size=0. Forwarding the .idx size into ReadData fails the size
// check, activates the 32GB 4-byte-offset wrap-around retry, and surfaces EOF;
// CheckVolumeDataIntegrity then treats the volume as corrupt and the loader
// marks every such volume read-only on startup.
func TestCheckVolumeDataIntegrityWithDeletionTombstone(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	for i := 1; i <= 3; i++ {
		n := newRandomNeedle(uint64(i))
		if _, _, _, err := v.writeNeedle2(n, true, false, false); err != nil {
			t.Fatalf("write needle %d: %v", i, err)
		}
	}
	// Delete a live needle so a tombstone (Size=0 on disk, -1 in idx) is the
	// last entry the integrity check examines.
	if _, err := v.doDeleteRequest(newEmptyNeedle(2)); err != nil {
		t.Fatalf("delete needle: %v", err)
	}
	if err := v.DataBackend.Sync(); err != nil {
		t.Fatalf("sync .dat: %v", err)
	}
	if err := v.nm.Sync(); err != nil {
		t.Fatalf("sync .idx: %v", err)
	}

	idxFile, err := os.OpenFile(v.FileName(".idx"), os.O_RDONLY, 0644)
	if err != nil {
		t.Fatalf("open .idx: %v", err)
	}
	defer idxFile.Close()

	lastAppendAtNs, err := CheckVolumeDataIntegrity(v, idxFile)
	if err != nil {
		t.Fatalf("CheckVolumeDataIntegrity should succeed with a trailing deletion tombstone: %v", err)
	}
	// V3 tombstones still record AppendAtNs; a zero return means ReadData
	// bailed out before populating the needle and would mask future regressions
	// that quietly skip the tombstone body.
	if lastAppendAtNs == 0 {
		t.Errorf("expected non-zero lastAppendAtNs for V3 deletion tombstone, got 0")
	}
}

// TestCheckVolumeDataIntegritySortedIndex covers the case where the
// .idx is rebuilt sorted by key — what weed fix and other rebuilds emitted via
// needle_map.AscendingVisit — the last file-position entry is the highest-key
// needle, not the needle at the .dat tail. The integrity check compared that
// mid-file needle's tail against the full .dat size, so fileSize > fileTailOffset
// tripped and flipped the volume read-only on every load even though the .dat
// was intact. The check must locate and verify the needle at the .dat tail
// (the maximum offset) regardless of .idx ordering.
func TestCheckVolumeDataIntegritySortedIndex(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	// Write keys in descending order so the highest key lands at the lowest
	// .dat offset; the last-written needle (lowest key) sits at the tail.
	for _, id := range []uint64{30, 20, 10} {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(id), true, false, false); err != nil {
			t.Fatalf("write needle %d: %v", id, err)
		}
	}
	if err := v.DataBackend.Sync(); err != nil {
		t.Fatalf("sync .dat: %v", err)
	}
	if err := v.nm.Sync(); err != nil {
		t.Fatalf("sync .idx: %v", err)
	}

	// Rebuild the .idx sorted ascending by key, the shape weed fix's SaveToIdx
	// emitted. The last entry is now key 30, which is physically first in the
	// .dat — far from the .dat tail.
	rewriteIdxSortedByKey(t, v.FileName(".idx"))

	idxFile, err := os.OpenFile(v.FileName(".idx"), os.O_RDONLY, 0644)
	if err != nil {
		t.Fatalf("open .idx: %v", err)
	}
	defer idxFile.Close()

	if _, err := CheckVolumeDataIntegrity(v, idxFile); err != nil {
		t.Fatalf("CheckVolumeDataIntegrity should pass for a key-sorted .idx: %v", err)
	}
}

// TestCheckVolumeDataIntegrityVerifiesDeletionTail ensures a deletion tombstone
// at the .dat tail is verified rather than skipped: unindexed bytes appended
// past it must flip the volume read-only, not be silently tolerated.
func TestCheckVolumeDataIntegrityVerifiesDeletionTail(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	for i := 1; i <= 3; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(uint64(i)), true, false, false); err != nil {
			t.Fatalf("write needle %d: %v", i, err)
		}
	}
	// Delete a needle so a tombstone is the last (highest-offset) record.
	if _, err := v.doDeleteRequest(newEmptyNeedle(2)); err != nil {
		t.Fatalf("delete needle: %v", err)
	}
	// Append unindexed bytes past the tombstone tail.
	datSize, _, err := v.DataBackend.GetStat()
	if err != nil {
		t.Fatalf("stat .dat: %v", err)
	}
	if _, err := v.DataBackend.WriteAt(make([]byte, 64), datSize); err != nil {
		t.Fatalf("append trailing bytes: %v", err)
	}
	if err := v.DataBackend.Sync(); err != nil {
		t.Fatalf("sync .dat: %v", err)
	}
	if err := v.nm.Sync(); err != nil {
		t.Fatalf("sync .idx: %v", err)
	}

	idxFile, err := os.OpenFile(v.FileName(".idx"), os.O_RDONLY, 0644)
	if err != nil {
		t.Fatalf("open .idx: %v", err)
	}
	defer idxFile.Close()

	// A read-only volume keeps its tail: the check must report it.
	v.noWriteOrDelete = true
	if _, err := CheckVolumeDataIntegrity(v, idxFile); err == nil {
		t.Fatal("CheckVolumeDataIntegrity should detect bytes past a deletion-tombstone tail")
	}

	// A writable volume would have a torn needle re-indexed or cut, but 64 zero
	// bytes are no needle (id 0): they are reported and left in place.
	v.noWriteOrDelete = false
	if _, err := CheckVolumeDataIntegrity(v, idxFile); err == nil {
		t.Fatal("CheckVolumeDataIntegrity should detect zero bytes past a deletion-tombstone tail on a writable volume")
	}
	if got, _, _ := v.DataBackend.GetStat(); got != datSize+64 {
		t.Fatalf(".dat is %d bytes after the check, want %d (nothing cut)", got, datSize+64)
	}
}

// TestVolumeLoadStaysWritableWithKeySortedIndex exercises end to
// end through the real volume load path: a volume whose .idx is sorted by key
// (the on-disk state weed fix left behind) must reload writable, not flip to
// read-only — and a live needle must still be readable afterward.
func TestVolumeLoadStaysWritableWithKeySortedIndex(t *testing.T) {
	dir := t.TempDir()

	// Build a volume: keys written descending so the highest key (30) lands at
	// the lowest .dat offset, then delete one so a tombstone sits at the tail —
	// the layout in the bug report (highest-key needle mid-file, tombstone last).
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	wanted := newRandomNeedle(10)
	for _, n := range []*needle.Needle{newRandomNeedle(30), newRandomNeedle(20), wanted} {
		if _, _, _, err := v.writeNeedle2(n, true, false, false); err != nil {
			t.Fatalf("write needle %d: %v", n.Id, err)
		}
	}
	if _, err := v.doDeleteRequest(newEmptyNeedle(20)); err != nil {
		t.Fatalf("delete needle: %v", err)
	}
	idxName := v.FileName(".idx")
	v.Close()

	// Rewrite the .idx sorted by key — the shape old weed fix produced.
	rewriteIdxSortedByKey(t, idxName)

	// Reload through the real load path; the integrity check must not flip it.
	reloaded, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	defer reloaded.Close()
	if reloaded.noWriteOrDelete {
		t.Fatal("volume flipped read-only after reload with a key-sorted .idx")
	}

	// The surviving needle is still readable, and new writes still succeed.
	rn := &needle.Needle{Id: wanted.Id}
	if _, err := reloaded.readNeedle(rn, nil, nil); err != nil {
		t.Fatalf("read surviving needle after reload: %v", err)
	}
	if _, _, _, err := reloaded.writeNeedle2(newRandomNeedle(40), true, false, false); err != nil {
		t.Fatalf("write after reload should succeed: %v", err)
	}
}

// rewriteIdxSortedByKey rewrites the .idx in ascending key order — the on-disk
// shape weed fix's SaveToIdx emitted (needle_map.AscendingVisit) — so a test can
// exercise an .idx whose file order differs from .dat append order.
func rewriteIdxSortedByKey(t *testing.T, idxPath string) {
	t.Helper()
	f, err := os.OpenFile(idxPath, os.O_RDONLY, 0644)
	if err != nil {
		t.Fatalf("open .idx for read: %v", err)
	}
	var entries []needle_map.NeedleValue
	if walkErr := idx.WalkIndexFile(f, 0, func(key types.NeedleId, offset types.Offset, size types.Size) error {
		entries = append(entries, needle_map.NeedleValue{Key: key, Offset: offset, Size: size})
		return nil
	}); walkErr != nil {
		f.Close()
		t.Fatalf("walk .idx: %v", walkErr)
	}
	f.Close()

	// Sort by key, then by offset, so a key's live entry precedes its tombstone
	// — the order weed fix's AscendingVisit emitted.
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Key != entries[j].Key {
			return entries[i].Key < entries[j].Key
		}
		return entries[i].Offset.ToActualOffset() < entries[j].Offset.ToActualOffset()
	})

	out, err := os.OpenFile(idxPath, os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		t.Fatalf("open .idx for rewrite: %v", err)
	}
	defer out.Close()
	for _, e := range entries {
		if _, err := out.Write(e.ToBytes()); err != nil {
			t.Fatalf("write idx entry: %v", err)
		}
	}
}

// localTombstoneOffset returns the .dat offset a local delete's .idx row
// points at: the physical tombstone record.
func localTombstoneOffset(t *testing.T, v *Volume, id uint64) types.Offset {
	t.Helper()
	idxFile, err := os.OpenFile(v.FileName(".idx"), os.O_RDONLY, 0644)
	if err != nil {
		t.Fatalf("open .idx: %v", err)
	}
	defer idxFile.Close()

	var offset types.Offset
	if err := idx.WalkIndexFile(idxFile, 0, func(key types.NeedleId, o types.Offset, size types.Size) error {
		if key == types.Uint64ToNeedleId(id) && !o.IsZero() && size.IsDeleted() {
			offset = o
		}
		return nil
	}); err != nil {
		t.Fatalf("walk .idx: %v", err)
	}
	if offset.IsZero() {
		t.Fatalf("expected a local deletion tombstone for needle %d in .idx", id)
	}
	return offset
}

// scrubVolumeErrors runs a full scrub over the volume's current .idx.
func scrubVolumeErrors(t *testing.T, v *Volume) []error {
	t.Helper()
	_, errs := v.Scrub()
	return errs
}

func syncVolumeFiles(t *testing.T, v *Volume) {
	t.Helper()
	if err := v.DataBackend.Sync(); err != nil {
		t.Fatalf("sync .dat: %v", err)
	}
	if err := v.nm.Sync(); err != nil {
		t.Fatalf("sync .idx: %v", err)
	}
}

// TestMaxNeedleEnd ensures the needle map's MaxNeedleEnd accumulator lets
// volume.load() detect an .idx that references bytes past the end of the .dat
// — the deeper-than-tail corruption shape that the existing
// last-10-entries scan cannot see. The check is populated by the load walk
// and read by volume.load() to flip the volume read-only.
func TestMaxNeedleEnd(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	// A handful of healthy needles establishes a baseline .dat/.idx.
	for i := 1; i <= 4; i++ {
		n := newRandomNeedle(uint64(i))
		if _, _, _, err := v.writeNeedle2(n, true, false, false); err != nil {
			t.Fatalf("write needle %d: %v", i, err)
		}
	}
	if err := v.DataBackend.Sync(); err != nil {
		t.Fatalf("sync .dat: %v", err)
	}
	if err := v.nm.Sync(); err != nil {
		t.Fatalf("sync .idx: %v", err)
	}

	datSize, _, err := v.DataBackend.GetStat()
	if err != nil {
		t.Fatalf("stat .dat: %v", err)
	}

	// Sanity: a fresh load over the healthy .idx puts MaxNeedleEnd inside
	// the .dat.
	idxFile, err := os.OpenFile(v.FileName(".idx"), os.O_RDONLY, 0644)
	if err != nil {
		t.Fatalf("open .idx: %v", err)
	}
	healthyNm, err := LoadCompactNeedleMap(idxFile, v.Version())
	idxFile.Close()
	if err != nil {
		t.Fatalf("load healthy .idx: %v", err)
	}
	healthyEnd := healthyNm.MaxNeedleEnd()
	if healthyEnd <= 0 || healthyEnd > datSize {
		t.Fatalf("healthy volume should have MaxNeedleEnd (%d) in (0, dat_size=%d]", healthyEnd, datSize)
	}

	// Inject a dangling entry by appending to the .idx, then reload. The
	// walk should observe MaxNeedleEnd past dat_size — exactly the signal
	// volume.load uses to mark the volume read-only.
	bogusOffset := types.ToOffset(datSize + 4*1024*1024)
	if err := v.nm.Put(types.Uint64ToNeedleId(9999), bogusOffset, types.Size(1024)); err != nil {
		t.Fatalf("inject dangling idx entry: %v", err)
	}
	if err := v.nm.Sync(); err != nil {
		t.Fatalf("sync .idx after inject: %v", err)
	}

	idxFile, err = os.OpenFile(v.FileName(".idx"), os.O_RDONLY, 0644)
	if err != nil {
		t.Fatalf("reopen .idx: %v", err)
	}
	defer idxFile.Close()
	badNm, err := LoadCompactNeedleMap(idxFile, v.Version())
	if err != nil {
		t.Fatalf("reload .idx after inject: %v", err)
	}
	badEnd := badNm.MaxNeedleEnd()
	if badEnd <= datSize {
		t.Fatalf("after dangling-entry inject MaxNeedleEnd (%d) should exceed dat_size (%d)", badEnd, datSize)
	}
}

// A scrub leaves the volume to writes, deletes and a vacuum, and checks it as it
// was when the scrub began.
func TestScrubGoesOnWhileTheVolumeChanges(t *testing.T) {
	if scrubHoldsLock {
		t.Skip("a vacuum waits for a scrub here")
	}
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	write := func(id uint64) {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(id), true, false, false); err != nil {
			t.Fatal(err)
		}
	}
	for id := uint64(1); id <= 10; id++ {
		write(id)
	}

	v.dataFileAccessLock.RLock()
	scrub, err := v.openScrub()
	v.dataFileAccessLock.RUnlock()
	if err != nil {
		t.Fatal(err)
	}
	defer scrub.close()
	check := func(when string) {
		if count, errs := scrub.run(); count != 10 || len(errs) != 0 {
			t.Errorf("%s: %d files, errors %v", when, count, errs)
		}
	}
	check("unchanged")
	write(3)
	write(11)
	if _, err := v.deleteNeedle2(newEmptyNeedle(5), false); err != nil {
		t.Fatal(err)
	}
	check("after writes and a delete")
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatal(err)
	}
	if err := v.CommitCompact(); err != nil {
		t.Fatal(err)
	}
	check("after a vacuum")
	if count, errs := v.Scrub(); count != 10 || len(errs) != 0 {
		t.Errorf("a new scrub: %d files, errors %v", count, errs)
	}
}

type scrubOnSyncBackend struct {
	backend.BackendStorageFile
	onSync func()
}

func (b *scrubOnSyncBackend) Sync() error {
	b.onSync()
	return b.BackendStorageFile.Sync()
}

// A write that is synced is in the .dat before it is in the index.
func TestScrubWaitsForAWriteThatIsSynced(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()

	var count int64
	var errs []error
	done := make(chan struct{})
	v.DataBackend = &scrubOnSyncBackend{v.DataBackend, sync.OnceFunc(func() {
		go func() {
			defer close(done)
			count, errs = v.Scrub()
		}()
		select {
		case <-done:
		case <-time.After(300 * time.Millisecond):
		}
	})}
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, true, false); err != nil {
		t.Fatal(err)
	}
	<-done
	if count != 1 || len(errs) != 0 {
		t.Errorf("%d files, errors %v", count, errs)
	}
}

// What was appended since does not complete a record that was cut short when the
// scrub began.
func TestScrubDoesNotReadPastTheDataItOpened(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	for id := uint64(1); id <= 2; id++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(id), true, false, false); err != nil {
			t.Fatal(err)
		}
	}

	scrub, err := v.openScrub()
	if err != nil {
		t.Fatal(err)
	}
	defer scrub.close()
	scrub.dataSize -= types.NeedlePaddingSize
	_, errs := scrub.run()
	if len(errs) != 2 || errs[0].Error() != "failed to read needle 2 on volume 1: EOF" {
		t.Errorf("errors %v", errs)
	}
}

// A damaged needle that was deleted or written again since is not one whose reads fail.
// The others are read again once the record of an intact replica is written.
func TestScrubTellsWhichDamagedNeedlesAreRead(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()
	needles, blobs := map[uint64]*needle.Needle{}, map[uint64][]byte{}
	for id := uint64(1); id <= 5; id++ {
		needles[id] = newRandomNeedle(id)
		if _, _, _, err := v.writeNeedle2(needles[id], true, false, false); err != nil {
			t.Fatalf("write needle %d: %v", id, err)
		}
	}
	damage := func(id uint64, at int64) {
		nv, _ := v.nm.Get(types.NeedleId(id))
		if blobs[id], err = v.ReadNeedleBlob(nv.Offset.ToActualOffset(), nv.Size); err != nil {
			t.Fatal(err)
		}
		if _, err := v.DataBackend.WriteAt([]byte{^blobs[id][at]}, nv.Offset.ToActualOffset()+at); err != nil {
			t.Fatal(err)
		}
	}
	const dataAt, idAt = types.NeedleHeaderSize + 4, types.CookieSize
	damage(1, dataAt)
	damage(2, idAt)
	damage(3, dataAt)
	damage(4, dataAt)
	if _, _, _, err := v.writeNeedle2(&needle.Needle{Id: 3, Data: []byte("written again"), Checksum: needle.NewCRC([]byte("written again"))}, true, false, false); err != nil {
		t.Fatalf("write needle 3 again: %v", err)
	}
	if _, err := v.deleteNeedle2(&needle.Needle{Id: 4}, false); err != nil {
		t.Fatalf("delete needle 4: %v", err)
	}
	syncVolumeFiles(t, v)

	scrub := func() (damaged, read []uint64) {
		for _, err := range scrubVolumeErrors(t, v) {
			if d, ok := err.(*DamagedNeedle); !ok {
				t.Errorf("scrub: %v", err)
			} else {
				damaged = append(damaged, uint64(d.Id))
				if reads, err := v.ReadsRecordOf(d); err != nil {
					t.Error(err)
				} else if reads {
					read = append(read, uint64(d.Id))
				}
			}
		}
		return damaged, read
	}
	if damaged, read := scrub(); fmt.Sprint(damaged, read) != "[1 2 3 4] [1 2]" {
		t.Fatalf("damaged needles %v, those that are read %v; want 1 to 4, and 1 and 2", damaged, read)
	}

	for _, id := range []uint64{1, 2} {
		if err := v.RepairNeedle(types.NeedleId(id), blobs[id], needles[id].Size); err != nil {
			t.Fatalf("repair needle %d: %v", id, err)
		}
		n := &needle.Needle{Id: types.NeedleId(id)}
		if _, err := v.readNeedle(n, nil, nil); err != nil || !bytes.Equal(n.Data, needles[id].Data) {
			t.Errorf("read needle %d after its repair: %d bytes, %v", id, len(n.Data), err)
		}
	}
	syncVolumeFiles(t, v)
	if damaged, read := scrub(); fmt.Sprint(damaged, read) != "[1 2 3 4] []" {
		t.Fatalf("after the repair: damaged records of needles %v, those that are read %v; want the old records only", damaged, read)
	}
}

// The index of a volume can have the delete marker of a needle, which is a record, too.
// Nobody reads that.
func TestReadsRecordOfADeletedNeedle(t *testing.T) {
	for _, kind := range []NeedleMapKind{NeedleMapInMemory, NeedleMapLevelDb} {
		dir := t.TempDir()
		v, err := NewVolume(dir, dir, "", 1, kind, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
		if err != nil {
			t.Fatalf("volume creation: %v", err)
		}
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, false, false); err != nil {
			t.Fatal(err)
		}
		marker, _, err := v.DataBackend.GetStat()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := v.deleteNeedle2(&needle.Needle{Id: 1}, false); err != nil {
			t.Fatal(err)
		}
		if _, err := v.DataBackend.WriteAt([]byte{0xff}, marker+types.CookieSize); err != nil {
			t.Fatal(err)
		}
		syncVolumeFiles(t, v)
		errs := scrubVolumeErrors(t, v)
		if len(errs) != 1 {
			t.Fatalf("scrub: %v, want the delete marker reported", errs)
		}
		d, ok := errs[0].(*DamagedNeedle)
		if !ok {
			t.Fatalf("scrub: %v, want the delete marker reported", errs)
		}
		if reads, err := v.ReadsRecordOf(d); err != nil || reads {
			t.Errorf("needle map %d: %v is taken for the record of a needle that is read (%v)", kind, d, err)
		}
		v.Close()
		if reads, err := v.ReadsRecordOf(d); err != nil || reads {
			t.Errorf("a closed volume has the record of a needle that is read (%v)", err)
		}
	}
}

// A repair is asked for some time after the scrub that found the damage. It takes the
// place of the damaged record of the same needle only.
func TestRepairNeedle(t *testing.T) {
	const content, asLong, longer = "the content of the needle", "the CONTENT of the needle", "other content of another length"
	newNeedle := func(data string) *needle.Needle {
		return &needle.Needle{Id: 1, Cookie: 7, Data: []byte(data), Checksum: needle.NewCRC([]byte(data))}
	}
	for _, tc := range []struct {
		name    string
		prepare func(t *testing.T, v *Volume, record []byte, flip func(at int))
		refused string // "" for a needle that is repaired
	}{
		{"data", func(t *testing.T, v *Volume, record []byte, flip func(at int)) { flip(types.NeedleHeaderSize + 4) }, ""},
		{"checksum", func(t *testing.T, v *Volume, record []byte, flip func(at int)) {
			flip(types.NeedleHeaderSize + int(sizeInHeader(t, record)))
		}, ""},
		{"id", func(t *testing.T, v *Volume, record []byte, flip func(at int)) { flip(types.CookieSize) }, ""},
		{"size", func(t *testing.T, v *Volume, record []byte, flip func(at int)) { flip(types.NeedleHeaderSize - 1) }, ""},
		{"not damaged", func(t *testing.T, v *Volume, record []byte, flip func(at int)) {}, "it is not damaged"},
		{"deleted", func(t *testing.T, v *Volume, record []byte, flip func(at int)) {
			flip(types.NeedleHeaderSize + 4)
			if _, err := v.deleteNeedle2(newNeedle(""), false); err != nil {
				t.Fatal(err)
			}
		}, "it was deleted"},
		{"written again", func(t *testing.T, v *Volume, record []byte, flip func(at int)) {
			flip(types.NeedleHeaderSize + 4)
			if _, _, _, err := v.writeNeedle2(newNeedle(longer), true, false, false); err != nil {
				t.Fatal(err)
			}
		}, "it was written again"},
		{"another version", func(t *testing.T, v *Volume, record []byte, flip func(at int)) {
			if _, _, _, err := v.writeNeedle2(newNeedle(asLong), true, false, false); err != nil {
				t.Fatal(err)
			}
			flip(types.NeedleHeaderSize + 4)
		}, "may be another version"},
		{"both damaged", func(t *testing.T, v *Volume, record []byte, flip func(at int)) {
			flip(types.NeedleHeaderSize + 4)
			record[types.NeedleHeaderSize+5] ^= 1
		}, "the other record is damaged, too"},
		{"no record", func(t *testing.T, v *Volume, record []byte, flip func(at int)) {
			if err := v.nm.Put(1, types.ToOffset(1024*1024), sizeInHeader(t, record)); err != nil {
				t.Fatal(err)
			}
		}, "the volume ends before its record"},
		{"unreadable", func(t *testing.T, v *Volume, record []byte, flip func(at int)) {
			dat := v.DataBackend
			t.Cleanup(func() { dat.Close() })
			v.DataBackend = eioBackend{}
		}, "its record cannot be read"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
			if err != nil {
				t.Fatalf("volume creation: %v", err)
			}
			defer v.Close()
			n := newNeedle(content)
			if _, _, _, err := v.writeNeedle2(n, true, false, false); err != nil {
				t.Fatal(err)
			}
			nv, _ := v.nm.Get(1)
			record, err := v.ReadNeedleBlob(nv.Offset.ToActualOffset(), nv.Size)
			if err != nil {
				t.Fatal(err)
			}
			flip := func(at int) {
				nv, _ := v.nm.Get(1)
				b := make([]byte, 1)
				if _, err := v.DataBackend.ReadAt(b, nv.Offset.ToActualOffset()+int64(at)); err != nil {
					t.Fatal(err)
				}
				if _, err := v.DataBackend.WriteAt([]byte{b[0] ^ 1}, nv.Offset.ToActualOffset()+int64(at)); err != nil {
					t.Fatal(err)
				}
			}

			if tc.refused != "" {
				tc.prepare(t, v, record, flip)
				before, _ := v.nm.Get(1)
				err = v.RepairNeedle(1, record, n.Size)
				if !errors.Is(err, ErrNotRepaired) || !strings.Contains(err.Error(), tc.refused) {
					t.Errorf("got %v, want it refused: %s", err, tc.refused)
				}
				if after, _ := v.nm.Get(1); *after != *before {
					t.Errorf("the index has %v now, and had %v", after, before)
				}
				return
			}
			for name, write := range map[string]func(types.NeedleId, []byte, types.Size) error{"repair": v.RepairNeedle, "write": v.WriteNeedleBlob, "upload": func(types.NeedleId, []byte, types.Size) error {
				_, _, _, err := v.writeNeedle2(newNeedle(content), true, false, false)
				return err
			}} {
				tc.prepare(t, v, record, flip)
				if err := write(1, record, n.Size); err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				nv, _ := v.nm.Get(1)
				read := new(needle.Needle)
				if err := read.ReadData(v.DataBackend, nv.Offset.ToActualOffset(), nv.Size, v.Version()); err != nil || read.Id != 1 || string(read.Data) != content {
					t.Errorf("%s: read needle %v, %q, %v", name, read.Id, read.Data, err)
				}
			}
		})
	}
}

func TestRepairNeedleWithTtl(t *testing.T) {
	for _, tc := range []struct {
		age     time.Duration
		refused string
	}{{30 * time.Second, ""}, {90 * time.Second, "its TTL has passed"}} {
		dir := t.TempDir()
		v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
		if err != nil {
			t.Fatalf("volume creation: %v", err)
		}
		defer v.Close()
		written := time.Now().Add(-tc.age)
		n := newRandomNeedle(1)
		n.LastModified = uint64(written.Unix())
		n.SetHasLastModifiedDate()
		n.Ttl, _ = needle.ReadTTL("1m")
		n.SetHasTtl()
		if _, _, _, err := v.writeNeedle2(n, true, false, false); err != nil {
			t.Fatal(err)
		}
		nv, _ := v.nm.Get(1)
		record, err := v.ReadNeedleBlob(nv.Offset.ToActualOffset(), nv.Size)
		if err != nil {
			t.Fatal(err)
		}
		util.Uint64toBytes(record[types.NeedleHeaderSize+int(nv.Size)+needle.NeedleChecksumSize:], uint64(written.UnixNano()))
		if _, err := v.DataBackend.WriteAt([]byte{^n.Data[0]}, nv.Offset.ToActualOffset()+types.NeedleHeaderSize+4); err != nil {
			t.Fatal(err)
		}

		err = v.RepairNeedle(1, record, nv.Size)
		if tc.refused == "" && err != nil || tc.refused != "" && (!errors.Is(err, ErrNotRepaired) || !strings.Contains(err.Error(), tc.refused)) {
			t.Errorf("a needle with a TTL of 1m that was written %v ago: %v, want refused: %q", tc.age, err, tc.refused)
		}
	}
}

// A volume can be unmounted while a caller has a hold of it.
func TestWriteNeedleBlobToAClosedVolume(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, false, false); err != nil {
		t.Fatal(err)
	}
	nv, _ := v.nm.Get(1)
	record, err := v.ReadNeedleBlob(nv.Offset.ToActualOffset(), nv.Size)
	if err != nil {
		t.Fatal(err)
	}
	v.Close()
	for name, write := range map[string]func(types.NeedleId, []byte, types.Size) error{"repair": v.RepairNeedle, "write": v.WriteNeedleBlob} {
		if err := write(1, record, nv.Size); err == nil || !strings.Contains(err.Error(), "closed") {
			t.Errorf("%s: %v, want that the volume is closed", name, err)
		}
	}
}

func sizeInHeader(t *testing.T, record []byte) types.Size {
	t.Helper()
	n := new(needle.Needle)
	n.ParseNeedleHeader(record)
	return n.Size
}
