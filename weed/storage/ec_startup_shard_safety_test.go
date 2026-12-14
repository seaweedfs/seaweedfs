package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
)

func writeSizedFile(t *testing.T, path string, size int64) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	if size > 0 {
		if err := f.Truncate(size); err != nil {
			f.Close()
			t.Fatalf("truncate %s: %v", path, err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
}

// TestValidateEcVolume_PartialDatNextToFullShardsKeeps reproduces the headline
// data-loss geometry: an interrupted decode (or any stale/partial .dat) leaves
// a .dat SMALLER than the volume's real source next to the full-size EC shards
// that are the only copy. validateEcVolume must keep the shards, not delete
// them in favor of the partial .dat.
func TestValidateEcVolume_PartialDatNextToFullShardsKeeps(t *testing.T) {
	l := newTestDiskLocation(t.TempDir())
	base := erasure_coding.EcShardFileName("", l.Directory, 70)

	// Real shards sized for a 30 MB source volume.
	fullShardSize := calculateExpectedShardSize(30*1024*1024, erasure_coding.DataShardsCount)
	for i := 0; i < erasure_coding.DataShardsCount; i++ {
		writeSizedFile(t, base+erasure_coding.ToExt(i), fullShardSize)
	}
	// A partial .dat (e.g. a decode crashed mid-write) far smaller than the
	// shards' real source — bigger than a superblock so it is not swept as a
	// stub, but smaller than what these shards encode.
	writeSizedFile(t, base+".dat", 5*1024*1024)

	if !l.validateEcVolume("", 70) {
		t.Fatal("validateEcVolume deleted full-size shards beside a smaller (stale/partial) .dat; the shards may be the only copy")
	}
}

// TestValidateEcVolume_InterruptedEncodeReclaimsDat is the legitimate cleanup:
// a full source .dat next to shards SMALLER than it would encode (an encode
// interrupted mid-shard-write). The .dat is the complete source, so reclaiming
// it (deleting the partial shards) loses no data.
func TestValidateEcVolume_InterruptedEncodeReclaimsDat(t *testing.T) {
	l := newTestDiskLocation(t.TempDir())
	base := erasure_coding.EcShardFileName("", l.Directory, 71)

	datSize := int64(30 * 1024 * 1024)
	writeSizedFile(t, base+".dat", datSize)
	// Shards truncated well below the .dat's full encode (partial writes).
	partialShardSize := calculateExpectedShardSize(datSize, erasure_coding.DataShardsCount) / 3
	if partialShardSize <= 0 {
		t.Fatal("test setup: partial shard size must be positive")
	}
	for i := 0; i < erasure_coding.DataShardsCount; i++ {
		writeSizedFile(t, base+erasure_coding.ToExt(i), partialShardSize)
	}

	if l.validateEcVolume("", 71) {
		t.Fatal("validateEcVolume kept shards smaller than the full source .dat; an interrupted local encode should be reclaimable")
	}
}

// TestValidateEcVolume_TransientStatErrorKeeps confirms a non-ENOENT stat error
// never authorizes deletion: a shard directory that cannot be read (EACCES)
// must keep the data, not delete it.
func TestValidateEcVolume_TransientStatErrorKeeps(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root bypasses directory permission checks")
	}
	parent := t.TempDir()
	sub := filepath.Join(parent, "locked")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	base := erasure_coding.EcShardFileName("", sub, 73)
	writeSizedFile(t, base+".dat", int64(super_block.SuperBlockSize)+1024)
	writeSizedFile(t, base+erasure_coding.ToExt(0), 1024)
	if err := os.Chmod(sub, 0o000); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	t.Cleanup(func() { os.Chmod(sub, 0o755) })

	l := newTestDiskLocation(sub)
	// stat under the 0000 dir fails with EACCES (not ENOENT); validateEcVolume
	// must keep (return true), never delete on a transient error.
	if !l.validateEcVolume("", 73) {
		t.Fatal("validateEcVolume returned delete on a transient stat error; must keep on ambiguity")
	}
}

func writeEcVif(t *testing.T, base string, datFileSize int64) {
	t.Helper()
	vi := &volume_server_pb.VolumeInfo{
		Version:     uint32(needle.GetCurrentVersion()),
		DatFileSize: datFileSize,
		EcShardConfig: &volume_server_pb.EcShardConfig{
			DataShards:   uint32(erasure_coding.DataShardsCount),
			ParityShards: uint32(erasure_coding.ParityShardsCount),
		},
	}
	if err := volume_info.SaveVolumeInfo(base+".vif", vi); err != nil {
		t.Fatalf("save .vif: %v", err)
	}
}

// A .dat larger than the source the .vif records sits beside a full-size
// shard of that encode: it is not the shards' source, so the shards stay, the
// .dat is not loaded, and nothing on disk is touched.
func TestLoadExistingVolume_ForeignDatBesideEcShardsKeepsBoth(t *testing.T) {
	store := newTestStore(t, 1)
	l := store.Locations[0]
	const vid = needle.VolumeId(74)
	mountTestVolume(t, l, vid, "")
	l.UnloadVolume(vid)
	base := erasure_coding.EcShardFileName("", l.Directory, int(vid))

	sourceSize := int64(30 * 1024 * 1024)
	writeEcVif(t, base, sourceSize)
	shardSize := calculateExpectedShardSize(sourceSize, erasure_coding.DataShardsCount)
	writeSizedFile(t, base+erasure_coding.ToExt(9), shardSize)
	// The .ecx indexes a needle ending exactly at the source size.
	writeEcxEndingAt(t, base, sourceSize)
	writeSizedFile(t, base+".ecj", 0)
	// Grown past the source by later writes: its full encode would be larger
	// than the shard, which used to read as an interrupted local encode.
	foreignSize := sourceSize + 10*1024*1024
	if calculateExpectedShardSize(foreignSize, erasure_coding.DataShardsCount) <= shardSize {
		t.Fatal("test setup: the foreign .dat must encode to larger shards")
	}
	if err := os.Truncate(base+".dat", foreignSize); err != nil {
		t.Fatal(err)
	}

	want := map[string]int64{}
	for _, ext := range []string{".dat", ".idx", ".vif", ".ecx", ".ecj", erasure_coding.ToExt(9)} {
		fi, err := os.Stat(base + ext)
		if err != nil {
			t.Fatalf("stat %s: %v", ext, err)
		}
		want[ext] = fi.Size()
	}
	vifBefore, err := os.ReadFile(base + ".vif")
	if err != nil {
		t.Fatal(err)
	}

	if !l.validateEcVolume("", vid) {
		t.Fatal("validateEcVolume would delete shards whose .vif names a different source size than the .dat beside them")
	}
	l.loadExistingVolume(filepath.Base(base)+".idx", NeedleMapInMemory, true, 0, 0, false)
	if _, found := l.FindVolume(vid); found {
		t.Fatal("a .dat that is not the encode source was loaded beside its EC shards")
	}
	for ext, size := range want {
		fi, err := os.Stat(base + ext)
		if err != nil {
			t.Fatalf("%s is gone: %v", ext, err)
		}
		if fi.Size() != size {
			t.Fatalf("%s size changed: %d -> %d", ext, size, fi.Size())
		}
	}
	if vifAfter, _ := os.ReadFile(base + ".vif"); string(vifAfter) != string(vifBefore) {
		t.Fatal(".vif was rewritten")
	}
}

// The .dat matches the recorded source size and the shards are short of its
// full encode: an interrupted local encode, still reclaimed.
func TestValidateEcVolume_InterruptedEncodeWithRecordedSizeReclaims(t *testing.T) {
	l := newTestDiskLocation(t.TempDir())
	base := erasure_coding.EcShardFileName("", l.Directory, 75)

	datSize := int64(30 * 1024 * 1024)
	writeSizedFile(t, base+".dat", datSize)
	writeEcVif(t, base, datSize)
	partialShardSize := calculateExpectedShardSize(datSize, erasure_coding.DataShardsCount) / 3
	for i := 0; i < erasure_coding.TotalShardsCount; i++ {
		writeSizedFile(t, base+erasure_coding.ToExt(i), partialShardSize)
	}

	if l.validateEcVolume("", 75) {
		t.Fatal("validateEcVolume kept partial shards beside the recorded source .dat")
	}
}

// The .vif is written after the shards, so an interrupted re-encode of a
// volume that was once EC-decoded still has the old encode's .vif. Shards that
// are not that encode's full size are not described by it: reclaim as before.
func TestValidateEcVolume_InterruptedReEncodeWithStaleVifReclaims(t *testing.T) {
	l := newTestDiskLocation(t.TempDir())
	base := erasure_coding.EcShardFileName("", l.Directory, 76)

	oldSourceSize := int64(20 * 1024 * 1024)
	datSize := int64(60 * 1024 * 1024)
	writeSizedFile(t, base+".dat", datSize)
	writeEcVif(t, base, oldSourceSize)
	partialShardSize := calculateExpectedShardSize(datSize, erasure_coding.DataShardsCount) / 2
	if partialShardSize == calculateExpectedShardSize(oldSourceSize, erasure_coding.DataShardsCount) {
		t.Fatal("test setup: partial shards must not match the stale encode's size")
	}
	for i := 0; i < erasure_coding.TotalShardsCount; i++ {
		writeSizedFile(t, base+erasure_coding.ToExt(i), partialShardSize)
	}

	if l.validateEcVolume("", 76) {
		t.Fatal("validateEcVolume kept partial shards of an interrupted re-encode because of a stale .vif")
	}
}

// A .vif without a recorded source size keeps the old size check against the
// .dat, in both directions.
func TestValidateEcVolume_NoRecordedSizeKeepsOldRule(t *testing.T) {
	l := newTestDiskLocation(t.TempDir())
	base := erasure_coding.EcShardFileName("", l.Directory, 77)

	shardSize := calculateExpectedShardSize(30*1024*1024, erasure_coding.DataShardsCount)
	writeEcVif(t, base, 0)
	writeSizedFile(t, base+erasure_coding.ToExt(0), shardSize)

	writeSizedFile(t, base+".dat", 40*1024*1024)
	if l.validateEcVolume("", 77) {
		t.Fatal("without a recorded size, shards smaller than the .dat's full encode should be reclaimable")
	}
	writeSizedFile(t, base+".dat", 30*1024*1024)
	if !l.validateEcVolume("", 77) {
		t.Fatal("without a recorded size, shards matching the .dat's full encode must be kept")
	}
}

// Under a shared -dir.idx the encode's .vif can sit on a sibling data disk,
// where the mount also takes it from. The recorded source size must be read
// from there too, or the shards fall back to the .dat size check and go.
func TestValidateEcVolume_ForeignDatKeepsShardsWithSiblingVif(t *testing.T) {
	root := t.TempDir()
	dataA, dataB, idx := filepath.Join(root, "a"), filepath.Join(root, "b"), filepath.Join(root, "idx")
	for _, d := range []string{dataA, dataB, idx} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	l := newTestDiskLocation(dataA)
	l.IdxDirectory = idx
	l.storeDirs = []string{dataA, dataB}
	const vid = 78
	baseA := erasure_coding.EcShardFileName("", dataA, vid)

	sourceSize := int64(30 * 1024 * 1024)
	writeEcVif(t, erasure_coding.EcShardFileName("", dataB, vid), sourceSize)
	writeSizedFile(t, erasure_coding.EcShardFileName("", idx, vid)+".ecx", 0)
	writeSizedFile(t, baseA+erasure_coding.ToExt(9), calculateExpectedShardSize(sourceSize, erasure_coding.DataShardsCount))
	writeSizedFile(t, baseA+".dat", sourceSize+10*1024*1024)

	if !l.validateEcVolume("", vid) {
		t.Fatal("validateEcVolume ignored the sibling .vif's source size and would delete the shards")
	}
}

// writeEcxEndingAt writes an .ecx with one live needle ending at end in a
// current-version .dat.
func writeEcxEndingAt(t *testing.T, base string, end int64) {
	t.Helper()
	writeEcxEndingAtVersion(t, base, end, needle.GetCurrentVersion())
}

func writeEcxEndingAtVersion(t *testing.T, base string, end int64, version needle.Version) {
	t.Helper()
	size := types.Size(1000)
	offset := end - needle.GetActualSize(size, version)
	entry := needle_map.ToBytes(1, types.ToOffset(offset), size)
	if err := os.WriteFile(base+".ecx", entry, 0o644); err != nil {
		t.Fatalf("write .ecx: %v", err)
	}
}

// writeSizedDat writes a .dat of size whose superblock names the current
// needle version.
func writeSizedDat(t *testing.T, path string, size int64) {
	t.Helper()
	writeSizedFile(t, path, size)
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteAt([]byte{byte(needle.GetCurrentVersion())}, 0); err != nil {
		t.Fatal(err)
	}
}

// A re-encode of a grown .dat interrupted under an earlier encode's .vif,
// with every partial shard exactly as long as that earlier encode's full
// shards. The re-encode wrote the .ecx of the grown .dat first, so it indexes
// needles past the recorded size: the shards are not that encode's, and the
// complete .dat is reclaimed.
func TestValidateEcVolume_InterruptedReEncodeMatchingStaleLengthReclaims(t *testing.T) {
	l := newTestDiskLocation(t.TempDir())
	const vid = 79
	base := erasure_coding.EcShardFileName("", l.Directory, vid)

	oldSourceSize := int64(20 * 1024 * 1024)
	datSize := int64(60 * 1024 * 1024)
	writeSizedDat(t, base+".dat", datSize)
	writeEcVif(t, base, oldSourceSize)
	writeEcxEndingAt(t, base, datSize)
	for i := 0; i < erasure_coding.TotalShardsCount; i++ {
		writeSizedFile(t, base+erasure_coding.ToExt(i), calculateExpectedShardSize(oldSourceSize, erasure_coding.DataShardsCount))
	}

	if l.validateEcVolume("", vid) {
		t.Fatal("validateEcVolume trusted a stale .vif for partial shards under an .ecx of the grown .dat")
	}

	// The same shards under an .ecx that stays within the recorded size are
	// that encode's: keep them.
	writeEcxEndingAt(t, base, oldSourceSize)
	if !l.validateEcVolume("", vid) {
		t.Fatal("validateEcVolume dropped shards whose .ecx and length match the recorded source")
	}
}

// Only the .ecx the mount opens speaks for the shards: a non-empty data-dir
// .ecx within the recorded size wins over an older shared-idx .ecx pointing
// past it, and the shards stay.
func TestValidateEcVolume_ChecksTheEcxTheMountOpens(t *testing.T) {
	root := t.TempDir()
	data, idx := filepath.Join(root, "data"), filepath.Join(root, "idx")
	for _, d := range []string{data, idx} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	l := newTestDiskLocation(data)
	l.IdxDirectory = idx
	const vid = 80
	base := erasure_coding.EcShardFileName("", data, vid)
	idxBase := erasure_coding.EcShardFileName("", idx, vid)

	sourceSize := int64(30 * 1024 * 1024)
	writeEcVif(t, base, sourceSize)
	writeEcxEndingAt(t, base, sourceSize)
	writeEcxEndingAt(t, idxBase, sourceSize+20*1024*1024)
	writeSizedFile(t, base+erasure_coding.ToExt(9), calculateExpectedShardSize(sourceSize, erasure_coding.DataShardsCount))
	writeSizedDat(t, base+".dat", sourceSize+10*1024*1024)

	if !l.validateEcVolume("", vid) {
		t.Fatal("an .ecx the mount ignores decided against the shards")
	}

	// With no data-dir .ecx the mount opens the shared one, which indexes
	// past the recorded size: the old rule applies and reclaims.
	if err := os.Remove(base + ".ecx"); err != nil {
		t.Fatal(err)
	}
	if l.validateEcVolume("", vid) {
		t.Fatal("the shared .ecx the mount opens was not checked")
	}
}

// The .ecx extent is sized with the needle version the encode's .vif records,
// as the mount reads it, not the version of the foreign .dat beside it.
func TestValidateEcVolume_SizesTheEcxWithTheEncodeVersion(t *testing.T) {
	l := newTestDiskLocation(t.TempDir())
	const vid = 81
	base := erasure_coding.EcShardFileName("", l.Directory, vid)

	sourceSize := int64(30 * 1024 * 1024)
	vi := &volume_server_pb.VolumeInfo{
		Version:     uint32(needle.Version2),
		DatFileSize: sourceSize,
		EcShardConfig: &volume_server_pb.EcShardConfig{
			DataShards:   uint32(erasure_coding.DataShardsCount),
			ParityShards: uint32(erasure_coding.ParityShardsCount),
		},
	}
	if err := volume_info.SaveVolumeInfo(base+".vif", vi); err != nil {
		t.Fatal(err)
	}
	// Ends exactly at the source under version 2; version 3 would put it
	// 8 bytes past.
	writeEcxEndingAtVersion(t, base, sourceSize, needle.Version2)
	writeSizedFile(t, base+erasure_coding.ToExt(9), calculateExpectedShardSize(sourceSize, erasure_coding.DataShardsCount))
	writeSizedDat(t, base+".dat", sourceSize+10*1024*1024)

	if !l.validateEcVolume("", vid) {
		t.Fatal("the .ecx was sized with the foreign .dat's needle version, not the encode's")
	}
}

// An interrupted write leaves a torn .ecx tail; the whole entries before it
// still show the re-encode's .ecx indexing past the stale recorded size.
func TestValidateEcVolume_TornEcxTailStillReclaimsReEncode(t *testing.T) {
	l := newTestDiskLocation(t.TempDir())
	const vid = 82
	base := erasure_coding.EcShardFileName("", l.Directory, vid)

	oldSourceSize := int64(20 * 1024 * 1024)
	datSize := int64(60 * 1024 * 1024)
	writeSizedDat(t, base+".dat", datSize)
	writeEcVif(t, base, oldSourceSize)
	writeEcxEndingAt(t, base, datSize)
	f, err := os.OpenFile(base+".ecx", os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	f.Close()
	for i := 0; i < erasure_coding.TotalShardsCount; i++ {
		writeSizedFile(t, base+erasure_coding.ToExt(i), calculateExpectedShardSize(oldSourceSize, erasure_coding.DataShardsCount))
	}

	if l.validateEcVolume("", vid) {
		t.Fatal("a torn .ecx tail hid the entries past the stale recorded size")
	}
}
