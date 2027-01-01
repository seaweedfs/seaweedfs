package storage

import (
	"math"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// TestVolumeTtlClockSurvivesDeletes reproduces the delete-traffic TTL bug:
// deletes append a tombstone to the .dat, which moves the file's mtime, and
// the loader read the TTL clock back from that mtime. A volume taking delete
// traffic therefore had expired() re-armed for another full TTL on every
// restart and was never reclaimed. The clock has to come from the newest
// write instead.
func TestVolumeTtlClockSurvivesDeletes(t *testing.T) {
	dir := t.TempDir()
	ttl, err := needle.ReadTTL("5m")
	if err != nil {
		t.Fatalf("read ttl: %v", err)
	}

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, ttl, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}

	// Backdate the writes on disk so the last one sits well outside the TTL,
	// while the tombstones below leave the .dat mtime at now.
	lastWriteNs := uint64(time.Now().Add(-2 * time.Hour).UnixNano())
	for i := 1; i <= 3; i++ {
		n := newRandomNeedle(uint64(i))
		offset, _, _, err := v.writeNeedle2(n, true, false, false)
		if err != nil {
			t.Fatalf("write needle %d: %v", i, err)
		}
		backdateAppendAtNs(t, v, int64(offset), n.Size, lastWriteNs)
	}
	// More than one tombstone: the scan has to walk back over the whole run of
	// them to reach a write.
	for _, id := range []uint64{2, 3} {
		if _, err := v.doDeleteRequest(newEmptyNeedle(id)); err != nil {
			t.Fatalf("delete needle %d: %v", id, err)
		}
	}
	contentSize := v.ContentSize()
	v.Close()

	reloaded, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, ttl, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	defer reloaded.Close()

	if got, want := reloaded.lastModifiedTsSeconds, lastWriteNs/uint64(time.Second); got != want {
		t.Errorf("TTL clock recovered as %d, want the last write at %d", got, want)
	}
	if !reloaded.expired(contentSize, 1024*1024) {
		t.Error("a TTL volume whose last write is 2h old must be expired after a reload")
	}
}

// TestVolumeTtlClockKeepsMtimeWithoutRecoverableWrite covers a TTL volume whose
// needles carry no append timestamp: the loader must stay on the .dat mtime
// rather than treat the volume as written at the epoch and drop it on sight.
func TestVolumeTtlClockKeepsMtimeWithoutRecoverableWrite(t *testing.T) {
	dir := t.TempDir()
	ttl, err := needle.ReadTTL("5m")
	if err != nil {
		t.Fatalf("read ttl: %v", err)
	}

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, ttl, 0, needle.Version2, 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, false, false); err != nil {
		t.Fatalf("write needle: %v", err)
	}
	contentSize := v.ContentSize()
	v.Close()

	reloaded, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, ttl, 0, needle.Version2, 0, 0)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	defer reloaded.Close()

	if reloaded.expired(contentSize, 1024*1024) {
		t.Error("a just-written volume must not be expired after a reload")
	}
}

// TestVolumeTtlClockAfterVacuumTakesNewestWrite covers the one layout where a
// .dat's order does not track its write order: vacuum rewrites it by key, and
// an overwrite keeps its original, lower key. Reading the position rather than
// the timestamps would recover the highest-key needle's older write time and
// expire the volume before the overwrite has lived out its TTL.
func TestVolumeTtlClockAfterVacuumTakesNewestWrite(t *testing.T) {
	dir := t.TempDir()
	ttl, err := needle.ReadTTL("5m")
	if err != nil {
		t.Fatalf("read ttl: %v", err)
	}

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, ttl, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}

	// Needle 1 is overwritten last but sorts first, so vacuum leaves it at the
	// head of the .dat with the newest timestamp of the three.
	oldWriteNs := uint64(time.Now().Add(-2 * time.Hour).UnixNano())
	newWriteNs := uint64(time.Now().Add(-time.Minute).UnixNano())
	for _, w := range []struct {
		id uint64
		ns uint64
	}{{2, oldWriteNs}, {3, oldWriteNs}, {1, newWriteNs}} {
		n := newRandomNeedle(w.id)
		offset, _, _, err := v.writeNeedle2(n, true, false, false)
		if err != nil {
			t.Fatalf("write needle %d: %v", w.id, err)
		}
		backdateAppendAtNs(t, v, int64(offset), n.Size, w.ns)
	}
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := v.CommitCompact(); err != nil {
		t.Fatalf("commit compact: %v", err)
	}
	contentSize := v.ContentSize()
	v.Close()

	reloaded, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, ttl, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	defer reloaded.Close()

	if got, want := reloaded.lastModifiedTsSeconds, newWriteNs/uint64(time.Second); got != want {
		t.Errorf("TTL clock recovered as %d, want the newest write at %d", got, want)
	}
	if reloaded.expired(contentSize, 1024*1024) {
		t.Error("a volume overwritten a minute ago must not be expired after a vacuum and reload")
	}
}

// TestVolumeTtlClockDeclinesUnaffordableScan covers the budget the vacuumed
// path runs under. Reading a subset of a key-ordered volume's writes could
// recover a timestamp older than the newest write and expire live data, so a
// scan that does not fit has to leave the clock on the mtime instead.
func TestVolumeTtlClockDeclinesUnaffordableScan(t *testing.T) {
	dir := t.TempDir()
	ttl, err := needle.ReadTTL("5m")
	if err != nil {
		t.Fatalf("read ttl: %v", err)
	}

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, ttl, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	oldWriteNs := uint64(time.Now().Add(-2 * time.Hour).UnixNano())
	for i := 1; i <= 3; i++ {
		n := newRandomNeedle(uint64(i))
		offset, _, _, err := v.writeNeedle2(n, true, false, false)
		if err != nil {
			t.Fatalf("write needle %d: %v", i, err)
		}
		backdateAppendAtNs(t, v, int64(offset), n.Size, oldWriteNs)
	}
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := v.CommitCompact(); err != nil {
		t.Fatalf("commit compact: %v", err)
	}
	contentSize := v.ContentSize()
	v.Close()

	defer func(budget int) { vacuumedLastWriteScanEntries = budget }(vacuumedLastWriteScanEntries)
	vacuumedLastWriteScanEntries = 2

	reloaded, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, ttl, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	defer reloaded.Close()

	if reloaded.lastModifiedTsSeconds == oldWriteNs/uint64(time.Second) {
		t.Error("a scan that ran out of budget must not report a partial maximum as the last write")
	}
	if reloaded.expired(contentSize, 1024*1024) {
		t.Error("declining the scan must leave the volume on its mtime, not expire it")
	}
}

// TestVolumeTtlClockSkipsUnaffordableScanWithoutDatReads is the regression test
// for https://github.com/seaweedfs/seaweedfs/issues/11469: a vacuumed volume
// holding more live needles than the scan budget must decline recovery before
// doing any .dat I/O, instead of spending up to two random reads per needle
// and then keeping the mtime anyway.
func TestVolumeTtlClockSkipsUnaffordableScanWithoutDatReads(t *testing.T) {
	dir := t.TempDir()
	ttl, err := needle.ReadTTL("5m")
	if err != nil {
		t.Fatalf("read ttl: %v", err)
	}

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, ttl, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	for i := 1; i <= 5; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(uint64(i)), true, false, false); err != nil {
			t.Fatalf("write needle %d: %v", i, err)
		}
	}
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := v.CommitCompact(); err != nil {
		t.Fatalf("commit compact: %v", err)
	}
	if v.SuperBlock.CompactionRevision == 0 {
		t.Fatal("vacuum must bump CompactionRevision for this test to exercise the vacuumed path")
	}

	indexFile, err := os.Open(v.FileName(".idx"))
	if err != nil {
		t.Fatalf("open .idx: %v", err)
	}
	defer indexFile.Close()
	indexStat, err := indexFile.Stat()
	if err != nil {
		t.Fatalf("stat .idx: %v", err)
	}

	var reads countingBackend
	reads.BackendStorageFile = v.DataBackend
	v.DataBackend = &reads

	defer func(budget int) { vacuumedLastWriteScanEntries = budget }(vacuumedLastWriteScanEntries)
	vacuumedLastWriteScanEntries = 2

	appendAtNs, _, err := findLastWriteAppendAtNs(v, indexFile, indexStat.Size())
	if err != nil {
		t.Fatalf("recover last write: %v", err)
	}
	if appendAtNs != 0 {
		t.Errorf("over-budget scan must decline with 0, got %d", appendAtNs)
	}
	if got := reads.readCount; got != 0 {
		t.Errorf("over-budget scan did %d .dat reads before declining, want 0", got)
	}
}

// TestVolumeTtlClockCarriedAcrossVacuumCommit covers the reload that ends a
// vacuum commit: the clock must keep the last write's append time rather than
// be re-derived, and the intervening delete's tombstone must not freshen it.
func TestVolumeTtlClockCarriedAcrossVacuumCommit(t *testing.T) {
	dir := t.TempDir()
	ttl, err := needle.ReadTTL("5m")
	if err != nil {
		t.Fatalf("read ttl: %v", err)
	}

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, ttl, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	lastWriteNs := uint64(time.Now().Add(-2 * time.Hour).UnixNano())
	for i := 1; i <= 3; i++ {
		n := newRandomNeedle(uint64(i))
		offset, _, _, err := v.writeNeedle2(n, true, false, false)
		if err != nil {
			t.Fatalf("write needle %d: %v", i, err)
		}
		backdateAppendAtNs(t, v, int64(offset), n.Size, lastWriteNs)
	}
	if _, err := v.doDeleteRequest(newEmptyNeedle(2)); err != nil {
		t.Fatalf("delete needle 2: %v", err)
	}
	// Where a restart's recovery would have left the clock. The delete above
	// pushed lastAppendAtNs to ~now; the commit must not consult it.
	v.lastModifiedTsSeconds = lastWriteNs / uint64(time.Second)
	v.lastWriteAppendAtNs = lastWriteNs

	defer func(budget int) { vacuumedLastWriteScanEntries = budget }(vacuumedLastWriteScanEntries)
	vacuumedLastWriteScanEntries = 1

	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := v.CommitCompact(); err != nil {
		t.Fatalf("commit compact: %v", err)
	}
	if v.SuperBlock.CompactionRevision == 0 {
		t.Fatal("vacuum must bump CompactionRevision for this test to exercise the vacuumed path")
	}

	if got, want := v.lastModifiedTsSeconds, lastWriteNs/uint64(time.Second); got != want {
		t.Errorf("TTL clock after commit is %d, want the last write at %d", got, want)
	}
	if !v.expired(v.ContentSize(), 1024*1024) {
		t.Error("a TTL volume whose last write is 2h old must stay expired across a vacuum commit")
	}
}

// TestVolumeTtlClockAtCommitUsesAppendTime covers a clock that has drifted
// from when the last write was appended: the commit keeps the server-side
// append watermark the recovery scan would recompute.
func TestVolumeTtlClockAtCommitUsesAppendTime(t *testing.T) {
	dir := t.TempDir()
	ttl, err := needle.ReadTTL("5m")
	if err != nil {
		t.Fatalf("read ttl: %v", err)
	}

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, ttl, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	if _, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, false, false); err != nil {
		t.Fatalf("write needle: %v", err)
	}
	v.lastModifiedTsSeconds = uint64(time.Now().Add(24 * time.Hour).Unix())
	appendWatermarkSec := v.lastWriteAppendAtNs / uint64(time.Second)

	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := v.CommitCompact(); err != nil {
		t.Fatalf("commit compact: %v", err)
	}

	if got := v.lastModifiedTsSeconds; got != appendWatermarkSec {
		t.Errorf("TTL clock after commit is %d, want the append watermark %d", got, appendWatermarkSec)
	}
}

// The expiry of a volume counts from when its last needle was appended, not
// from the modified time that came with the upload.
func TestVolumeTtlClockIgnoresClientModifiedTime(t *testing.T) {
	ttl, err := needle.ReadTTL("1y")
	if err != nil {
		t.Fatalf("read ttl: %v", err)
	}
	future := uint64(time.Now().Add(24 * time.Hour).Unix())

	for _, fsync := range []bool{false, true} {
		for _, lastModified := range []uint64{1, future, 1 << 63, math.MaxUint64} {
			dir := t.TempDir()
			v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, ttl, 0, needle.GetCurrentVersion(), 0, 0)
			if err != nil {
				t.Fatalf("volume creation: %v", err)
			}
			t.Cleanup(v.Close)

			n := newRandomNeedle(1)
			n.LastModified = lastModified
			if _, _, _, err := v.writeNeedle2(n, true, fsync, false); err != nil {
				t.Fatalf("write needle: %v", err)
			}
			if got, want := v.ExpireAtSec(), n.AppendAtNs/uint64(time.Second)+ttl.ToSeconds(); got != want {
				t.Errorf("ts %d fsync %v: expires at %d, want %d counted from the append", lastModified, fsync, got, want)
			}
			if v.expired(super_block.SuperBlockSize+1, 1024*1024) || v.expiredLongEnough(MAX_TTL_VOLUME_REMOVAL_DELAY) {
				t.Errorf("ts %d fsync %v: a volume written just now must not be expired", lastModified, fsync)
			}
		}
	}
}

// volume.merge fills a new volume with copied needles only.
func TestVolumeTtlClockFollowsCopiedNeedles(t *testing.T) {
	ttl, err := needle.ReadTTL("5m")
	if err != nil {
		t.Fatalf("read ttl: %v", err)
	}
	newVolume := func() *Volume {
		dir := t.TempDir()
		v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, ttl, 0, needle.GetCurrentVersion(), 0, 0)
		if err != nil {
			t.Fatalf("volume creation: %v", err)
		}
		t.Cleanup(v.Close)
		return v
	}
	source, target := newVolume(), newVolume()
	if _, _, _, err := source.writeNeedle2(newRandomNeedle(1), true, false, false); err != nil {
		t.Fatalf("write needle: %v", err)
	}
	nv, ok := source.nm.Get(1)
	if !ok {
		t.Fatal("needle is not indexed")
	}
	blob, err := source.ReadNeedleBlob(nv.Offset.ToActualOffset(), nv.Size)
	if err != nil {
		t.Fatalf("read blob: %v", err)
	}
	if err := target.WriteNeedleBlob(1, blob, nv.Size); err != nil {
		t.Fatalf("write blob: %v", err)
	}
	if got, want := target.ExpireAtSec(), target.lastWriteAppendAtNs/uint64(time.Second)+ttl.ToSeconds(); got != want {
		t.Errorf("expires at %d, want %d counted from the append", got, want)
	}
	if target.expired(super_block.SuperBlockSize+1, 1024*1024) || target.expiredLongEnough(MAX_TTL_VOLUME_REMOVAL_DELAY) {
		t.Error("a volume written just now must not be expired")
	}
}

// TestVolumeTtlClockAtCommitSkipsDeletedWrite covers a vacuum commit whose
// newest write was deleted first: the carried watermark belonged to that
// write, so the commit has to let the reload rescan and land on the newest
// surviving write rather than keep the volume alive on a deleted write's time.
func TestVolumeTtlClockAtCommitSkipsDeletedWrite(t *testing.T) {
	dir := t.TempDir()
	ttl, err := needle.ReadTTL("5m")
	if err != nil {
		t.Fatalf("read ttl: %v", err)
	}

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, ttl, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	oldWriteNs := uint64(time.Now().Add(-2 * time.Hour).UnixNano())
	newWriteNs := uint64(time.Now().Add(-time.Hour).UnixNano())
	for _, w := range []struct {
		id uint64
		ns uint64
	}{{1, oldWriteNs}, {2, newWriteNs}} {
		n := newRandomNeedle(w.id)
		offset, _, _, err := v.writeNeedle2(n, true, false, false)
		if err != nil {
			t.Fatalf("write needle %d: %v", w.id, err)
		}
		backdateAppendAtNs(t, v, int64(offset), n.Size, w.ns)
	}
	// The delete lands inside the commit window: makeupDiff replays its
	// tombstone into the new .idx behind the write row the copy carried.
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if _, err := v.doDeleteRequest(newEmptyNeedle(2)); err != nil {
		t.Fatalf("delete needle 2: %v", err)
	}
	if !v.lastWriteDeleted {
		t.Fatal("deleting the newest write must mark the watermark dead")
	}
	if err := v.CommitCompact(); err != nil {
		t.Fatalf("commit compact: %v", err)
	}

	if got, want := v.lastModifiedTsSeconds, oldWriteNs/uint64(time.Second); got != want {
		t.Errorf("TTL clock after commit is %d, want the surviving write at %d", got, want)
	}
	if v.lastWriteDeleted {
		t.Error("the reload's rescan must reseed the watermark off the surviving write")
	}
}

// TestVolumeExpireAtSecCountsFromLastWrite guards the destroy time an EC volume
// is reclaimed on (erasure_coding.EcVolume.IsTimeToDestroy). It was recomputed
// as now+TTL on every .vif write, so a read-only mark, a tier upload or an EC
// encode handed an already expiring volume another full TTL.
func TestVolumeExpireAtSecCountsFromLastWrite(t *testing.T) {
	dir := t.TempDir()
	ttl, err := needle.ReadTTL("5m")
	if err != nil {
		t.Fatalf("read ttl: %v", err)
	}

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, ttl, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	// A volume with nothing written yet has no last write to count from, and
	// must not land in 1970 with its data due for destruction on sight.
	if got := v.GetVolumeInfo().ExpireAtSec; got < uint64(time.Now().Unix()) {
		t.Errorf("a fresh volume expires at %d, already in the past", got)
	}

	if _, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, false, false); err != nil {
		t.Fatalf("write needle: %v", err)
	}
	v.lastModifiedTsSeconds = uint64(time.Now().Add(-time.Hour).Unix())
	want := v.lastModifiedTsSeconds + ttl.ToSeconds()

	for i := 0; i < 2; i++ {
		if err := v.SaveVolumeInfo(); err != nil {
			t.Fatalf("save .vif: %v", err)
		}
		if got := v.GetVolumeInfo().ExpireAtSec; got != want {
			t.Fatalf(".vif save %d put ExpireAtSec at %d, want %d counted from the last write", i, got, want)
		}
	}
}

func backdateAppendAtNs(t *testing.T, v *Volume, offset int64, size types.Size, appendAtNs uint64) {
	t.Helper()
	stamp := make([]byte, types.TimestampSize)
	util.Uint64toBytes(stamp, appendAtNs)
	tsOffset := offset + types.NeedleHeaderSize + int64(size) + needle.NeedleChecksumSize
	if _, err := v.DataBackend.WriteAt(stamp, tsOffset); err != nil {
		t.Fatalf("backdate the needle at offset %d: %v", offset, err)
	}
}
