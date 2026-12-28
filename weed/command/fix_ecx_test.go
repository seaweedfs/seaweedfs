package command

import (
	"bytes"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
)

// buildAndEncodeTestEcVolume writes a volume of needleCount needles of about
// needleSize bytes (.dat + .idx), EC-encodes it into .ec00..ec13, and produces
// the canonical sorted .ecx. It returns the base path, the canonical .ecx
// bytes, the original .dat size, and the encode's bitrot protection. A couple
// of needles are deleted so the .ecx must exclude them (live entries only).
func buildAndEncodeTestEcVolume(t *testing.T, dir, baseName string, needleCount, needleSize int) (base string, canonicalEcx []byte, origDatSize int64, prot *volume_server_pb.EcBitrotProtection) {
	t.Helper()
	base = filepath.Join(dir, baseName)
	version := needle.GetCurrentVersion()

	df, err := os.OpenFile(base+".dat", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		t.Fatal(err)
	}
	datBackend := backend.NewDiskFile(df)
	sb := super_block.SuperBlock{
		Version:          version,
		ReplicaPlacement: &super_block.ReplicaPlacement{},
		Ttl:              &needle.TTL{},
	}
	if _, err := datBackend.WriteAt(sb.Bytes(), 0); err != nil {
		t.Fatal(err)
	}

	nm := needle_map.NewMemDb()
	for i := uint64(1); i <= uint64(needleCount); i++ {
		n := new(needle.Needle)
		n.Id = types.Uint64ToNeedleId(i)
		n.Data = make([]byte, needleSize+int(i))
		rand.Read(n.Data)
		n.Checksum = needle.NewCRC(n.Data)
		offset, _, _, err := n.Append(datBackend, version)
		if err != nil {
			t.Fatalf("append needle %d: %v", i, err)
		}
		// Store n.Size (the on-disk header size), exactly what the volume
		// server records in its .idx (volume_write.go: nm.Put(..., n.Size)).
		if err := nm.Set(n.Id, types.ToOffset(int64(offset)), n.Size); err != nil {
			t.Fatal(err)
		}
	}
	// Delete ids 3 and 8: append an empty needle (delete record) and drop them
	// from the index, exactly as the encode-time .ecx would reflect.
	for _, id := range []uint64{3, 8} {
		n := new(needle.Needle)
		n.Id = types.Uint64ToNeedleId(id)
		if _, _, _, err := n.Append(datBackend, version); err != nil {
			t.Fatalf("append delete record %d: %v", id, err)
		}
		if err := nm.Delete(types.Uint64ToNeedleId(id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := datBackend.Sync(); err != nil {
		t.Fatal(err)
	}
	datInfo, err := df.Stat()
	if err != nil {
		t.Fatal(err)
	}
	origDatSize = datInfo.Size()
	datBackend.Close()

	idxFile, err := os.OpenFile(base+".idx", os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		t.Fatal(err)
	}
	if err := nm.AscendingVisit(func(v needle_map.NeedleValue) error {
		_, e := idxFile.Write(v.ToBytes())
		return e
	}); err != nil {
		t.Fatal(err)
	}
	idxFile.Close()
	nm.Close()

	prot, err = erasure_coding.WriteEcFiles(base, erasure_coding.BackgroundECContext())
	if err != nil {
		t.Fatalf("WriteEcFiles: %v", err)
	}
	if err := erasure_coding.WriteSortedFileFromIdx(base, ".ecx"); err != nil {
		t.Fatalf("WriteSortedFileFromIdx: %v", err)
	}
	canonicalEcx, err = os.ReadFile(base + ".ecx")
	if err != nil {
		t.Fatal(err)
	}
	if len(canonicalEcx) == 0 {
		t.Fatal("canonical .ecx is empty")
	}
	return base, canonicalEcx, origDatSize, prot
}

// TestFixEcxFromShards verifies the .ecx and .vif are rebuilt purely from the
// data shards when every index/metadata file has been lost.
func TestFixEcxFromShards(t *testing.T) {
	oldData, oldParity := *fixEcDataShards, *fixEcParityShards
	*fixEcDataShards, *fixEcParityShards = 0, 0
	*fixIgnoreError = true
	t.Cleanup(func() {
		*fixIgnoreError = false
		*fixEcDataShards, *fixEcParityShards = oldData, oldParity
	})

	dir := t.TempDir()
	const volumeId = 7
	base, canonical, origDatSize, _ := buildAndEncodeTestEcVolume(t, dir, "7", 12, 200)

	// Disaster: keep only the shards.
	for _, ext := range []string{".ecx", ".ecj", ".idx", ".dat", ".vif"} {
		if err := os.Remove(base + ext); err != nil && !os.IsNotExist(err) {
			t.Fatalf("remove %s: %v", base+ext, err)
		}
	}

	doFixEcxFromShards(dir, "7", "", volumeId)

	recovered, err := os.ReadFile(base + ".ecx")
	if err != nil {
		t.Fatalf("recovered .ecx not written: %v", err)
	}
	if !bytes.Equal(canonical, recovered) {
		t.Fatalf(".ecx mismatch: canonical %d bytes, recovered %d bytes", len(canonical), len(recovered))
	}

	// The reconstructed temporary .dat must not be left behind.
	if _, err := os.Stat(base + ".ecxrecover.dat"); !os.IsNotExist(err) {
		t.Fatalf("temporary reconstructed .dat was not cleaned up")
	}

	// .vif must be regenerated with the default ratio and the original .dat size.
	vi, _, found, err := volume_info.MaybeLoadVolumeInfo(base + ".vif")
	if err != nil || !found {
		t.Fatalf(".vif not regenerated: found=%v err=%v", found, err)
	}
	if got := int(vi.GetEcShardConfig().GetDataShards()); got != erasure_coding.DataShardsCount {
		t.Fatalf("data shards = %d, want %d", got, erasure_coding.DataShardsCount)
	}
	if got := int(vi.GetEcShardConfig().GetParityShards()); got != erasure_coding.ParityShardsCount {
		t.Fatalf("parity shards = %d, want %d", got, erasure_coding.ParityShardsCount)
	}
	if vi.GetDatFileSize() != origDatSize {
		t.Fatalf("dat size = %d, want %d", vi.GetDatFileSize(), origDatSize)
	}
}

// TestFixEcxFromShardsWithVif verifies that when the .vif survives (recording
// the exact .dat size and EC ratio) the .ecx is rebuilt from it and the .vif is
// left untouched.
func TestFixEcxFromShardsWithVif(t *testing.T) {
	oldData, oldParity := *fixEcDataShards, *fixEcParityShards
	*fixEcDataShards, *fixEcParityShards = 0, 0
	*fixIgnoreError = true
	t.Cleanup(func() {
		*fixIgnoreError = false
		*fixEcDataShards, *fixEcParityShards = oldData, oldParity
	})

	dir := t.TempDir()
	const volumeId = 9
	base, canonical, origDatSize, _ := buildAndEncodeTestEcVolume(t, dir, "9", 12, 200)

	// Write a .vif as the volume server would after encoding.
	if err := volume_info.SaveVolumeInfo(base+".vif", &volume_server_pb.VolumeInfo{
		Version:     uint32(needle.GetCurrentVersion()),
		DatFileSize: origDatSize,
		EcShardConfig: &volume_server_pb.EcShardConfig{
			DataShards:   uint32(erasure_coding.DataShardsCount),
			ParityShards: uint32(erasure_coding.ParityShardsCount),
		},
	}); err != nil {
		t.Fatal(err)
	}
	vifBefore, err := os.ReadFile(base + ".vif")
	if err != nil {
		t.Fatal(err)
	}

	// Lose the index but keep the surviving .vif and shards.
	for _, ext := range []string{".ecx", ".ecj", ".idx", ".dat"} {
		if err := os.Remove(base + ext); err != nil && !os.IsNotExist(err) {
			t.Fatalf("remove %s: %v", base+ext, err)
		}
	}

	doFixEcxFromShards(dir, "9", "", volumeId)

	recovered, err := os.ReadFile(base + ".ecx")
	if err != nil {
		t.Fatalf("recovered .ecx not written: %v", err)
	}
	if !bytes.Equal(canonical, recovered) {
		t.Fatalf(".ecx mismatch: canonical %d bytes, recovered %d bytes", len(canonical), len(recovered))
	}

	// An existing .vif must be left untouched.
	vifAfter, err := os.ReadFile(base + ".vif")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(vifBefore, vifAfter) {
		t.Fatalf("existing .vif was modified")
	}
}

// TestFixEcxFromShardsMissingShards verifies that when some shards (including a
// couple of data shards) are lost but at least dataShards survive, the missing
// shards are reconstructed from parity and the .ecx is still rebuilt correctly.
func TestFixEcxFromShardsMissingShards(t *testing.T) {
	oldData, oldParity := *fixEcDataShards, *fixEcParityShards
	*fixEcDataShards, *fixEcParityShards = 0, 0
	*fixIgnoreError = true
	t.Cleanup(func() {
		*fixIgnoreError = false
		*fixEcDataShards, *fixEcParityShards = oldData, oldParity
	})

	dir := t.TempDir()
	const volumeId = 11
	base, canonical, origDatSize, _ := buildAndEncodeTestEcVolume(t, dir, "11", 12, 200)

	// Lose every index/metadata file plus three shards (two data: .ec02, .ec05;
	// one parity: .ec11), keeping 11 of 14 — enough to reconstruct. The highest
	// shard (.ec13) is kept so the default 10+4 ratio is inferred without a .vif.
	for _, ext := range []string{".ecx", ".ecj", ".idx", ".dat", ".vif",
		erasure_coding.ToExt(2), erasure_coding.ToExt(5), erasure_coding.ToExt(11)} {
		if err := os.Remove(base + ext); err != nil && !os.IsNotExist(err) {
			t.Fatalf("remove %s: %v", base+ext, err)
		}
	}

	doFixEcxFromShards(dir, "11", "", volumeId)

	recovered, err := os.ReadFile(base + ".ecx")
	if err != nil {
		t.Fatalf("recovered .ecx not written: %v", err)
	}
	if !bytes.Equal(canonical, recovered) {
		t.Fatalf(".ecx mismatch: canonical %d bytes, recovered %d bytes", len(canonical), len(recovered))
	}

	// The missing shards must have been reconstructed on disk.
	for _, idx := range []int{2, 5, 11} {
		if info, err := os.Stat(base + erasure_coding.ToExt(idx)); err != nil || info.Size() == 0 {
			t.Fatalf("missing shard %d was not reconstructed: err=%v", idx, err)
		}
	}

	vi, _, found, err := volume_info.MaybeLoadVolumeInfo(base + ".vif")
	if err != nil || !found {
		t.Fatalf(".vif not regenerated: found=%v err=%v", found, err)
	}
	if vi.GetDatFileSize() != origDatSize {
		t.Fatalf("dat size = %d, want %d", vi.GetDatFileSize(), origDatSize)
	}
}

// TestFixEcxFromShardsUniformLayout loses the .vif of a volume big enough that
// the uniform and legacy layouts place bytes differently, and verifies the
// layout is recovered — from the bitrot sidecar when it survives, and by
// de-striping under both candidate layouts when it does not.
func TestFixEcxFromShardsUniformLayout(t *testing.T) {
	oldData, oldParity := *fixEcDataShards, *fixEcParityShards
	*fixEcDataShards, *fixEcParityShards = 0, 0
	*fixIgnoreError = true
	t.Cleanup(func() {
		*fixIgnoreError = false
		*fixEcDataShards, *fixEcParityShards = oldData, oldParity
	})

	for _, withSidecar := range []bool{true, false} {
		name := "from-sidecar"
		if !withSidecar {
			name = "dual-scan"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			const volumeId = 13
			base, canonical, _, prot := buildAndEncodeTestEcVolume(t, dir, "13", 13, 2*1024*1024)
			if got := prot.GetEcShardConfig().GetBlockSize(); got <= erasure_coding.ErasureCodingSmallBlockSize {
				t.Fatalf("fixture block size %d does not diverge from the legacy layout", got)
			}
			if withSidecar {
				if err := erasure_coding.SaveBitrotSidecar(erasure_coding.BitrotSidecarPath(base, 0), prot); err != nil {
					t.Fatal(err)
				}
			}

			for _, ext := range []string{".ecx", ".ecj", ".idx", ".dat", ".vif"} {
				if err := os.Remove(base + ext); err != nil && !os.IsNotExist(err) {
					t.Fatalf("remove %s: %v", base+ext, err)
				}
			}

			doFixEcxFromShards(dir, "13", "", volumeId)

			recovered, err := os.ReadFile(base + ".ecx")
			if err != nil {
				t.Fatalf("recovered .ecx not written: %v", err)
			}
			if !bytes.Equal(canonical, recovered) {
				t.Fatalf(".ecx mismatch: canonical %d bytes, recovered %d bytes", len(canonical), len(recovered))
			}
			vi, _, found, err := volume_info.MaybeLoadVolumeInfo(base + ".vif")
			if err != nil || !found {
				t.Fatalf(".vif not regenerated: found=%v err=%v", found, err)
			}
			if got, want := vi.GetEcShardConfig().GetBlockSize(), prot.GetEcShardConfig().GetBlockSize(); got != want {
				t.Fatalf("regenerated .vif block size = %d, want %d", got, want)
			}
		})
	}
}

// TestFixEcxFromShardsInDirCollection: -collection=a must leave the EC volumes
// of collection a_b alone.
func TestFixEcxFromShardsInDirCollection(t *testing.T) {
	oldCollection := *fixVolumeCollection
	t.Cleanup(func() { *fixVolumeCollection = oldCollection })

	dir := t.TempDir()
	base, _, _, _ := buildAndEncodeTestEcVolume(t, dir, "a_b_7", 12, 200)
	if err := os.Remove(base + ".ecx"); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		collection string
		rebuilt    bool
	}{
		{collection: "a"},
		{collection: "a_b", rebuilt: true},
	} {
		*fixVolumeCollection = tc.collection
		files, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if !fixEcxFromShardsInDir(dir, files) {
			t.Fatalf("-collection=%s failed", tc.collection)
		}
		_, err = os.Stat(base + ".ecx")
		if rebuilt := err == nil; rebuilt != tc.rebuilt {
			t.Errorf("-collection=%s: .ecx rebuilt = %v, want %v", tc.collection, rebuilt, tc.rebuilt)
		}
	}
}

// TestFixEcxFromShardsInDirBadName: with -ignoreError, a shard whose name has
// no volume id fails the run's status but not the other volumes.
func TestFixEcxFromShardsInDirBadName(t *testing.T) {
	oldStatus := commandExitStatus
	*fixIgnoreError = true
	t.Cleanup(func() { *fixIgnoreError, commandExitStatus = false, oldStatus })
	commandExitStatus = 0

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "1_x.ec00"), []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	base, _, _, _ := buildAndEncodeTestEcVolume(t, dir, "2", 12, 200)
	if err := os.Remove(base + ".ecx"); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !fixEcxFromShardsInDir(dir, files) {
		t.Fatal("fixEcxFromShardsInDir stopped at the bad name")
	}
	if _, err := os.Stat(base + ".ecx"); err != nil {
		t.Fatalf(".ecx not rebuilt: %v", err)
	}
	if got := CommandExitStatus(); got != 1 {
		t.Fatalf("exit status = %d, want 1", got)
	}
}

// TestFixEcxFromShardsVifWriteFails: the .ecx is published only after the
// .vif, so a run that cannot write the .vif leaves the volume for the next.
func TestFixEcxFromShardsVifWriteFails(t *testing.T) {
	oldData, oldParity, oldStatus := *fixEcDataShards, *fixEcParityShards, commandExitStatus
	*fixEcDataShards, *fixEcParityShards = 0, 0
	*fixIgnoreError = true
	t.Cleanup(func() {
		*fixIgnoreError, commandExitStatus = false, oldStatus
		*fixEcDataShards, *fixEcParityShards = oldData, oldParity
	})

	dir := t.TempDir()
	base, canonical, _, _ := buildAndEncodeTestEcVolume(t, dir, "5", 12, 200)
	for _, ext := range []string{".ecx", ".ecj", ".idx", ".dat", ".vif"} {
		if err := os.Remove(base + ext); err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
	}
	// an empty stub describes no layout, and SaveVolumeInfo refuses to replace it
	if err := os.WriteFile(base+".vif", nil, 0444); err != nil {
		t.Fatal(err)
	}

	doFixEcxFromShards(dir, "5", "", 5)
	if _, err := os.Stat(base + ".ecx"); !os.IsNotExist(err) {
		t.Fatalf(".ecx published without its .vif: %v", err)
	}

	if err := os.Chmod(base+".vif", 0644); err != nil {
		t.Fatal(err)
	}
	doFixEcxFromShards(dir, "5", "", 5)
	recovered, err := os.ReadFile(base + ".ecx")
	if err != nil {
		t.Fatalf(".ecx not rebuilt on the second run: %v", err)
	}
	if !bytes.Equal(canonical, recovered) {
		t.Fatalf(".ecx mismatch: canonical %d bytes, recovered %d bytes", len(canonical), len(recovered))
	}
	if _, _, found, err := volume_info.MaybeLoadVolumeInfo(base + ".vif"); err != nil || !found {
		t.Fatalf(".vif not written: found=%v err=%v", found, err)
	}
}

// Shard 0 is one of those parity can rebuild, so the volume is found by the
// shards that are left.
func TestFixEcxFromShardsInDirWithoutShardZero(t *testing.T) {
	oldStatus := commandExitStatus
	t.Cleanup(func() { commandExitStatus = oldStatus })
	commandExitStatus = 0
	dir := t.TempDir()
	base, canonical, _, _ := buildAndEncodeTestEcVolume(t, dir, "7", 12, 200)
	for _, ext := range []string{".ecx", ".idx", ".dat", erasure_coding.ToExt(0)} {
		if err := os.Remove(base + ext); err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
	}
	// not a shard: the numbers end below MaxShardCount
	if err := os.WriteFile(filepath.Join(dir, "8.ec32"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	// volumes without shard 0 that cannot be repaired here do not stop the others
	for name, data := range map[string]string{
		"1_x.ec01": "x",     // no volume id
		"4.ec03":   "",      // no shard with data
		"5.ec01":   "shard", // sizes differ
		"5.ec02":   "shards",
		"6.ec01":   "shard", // too few shards
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !fixEcxFromShardsInDir(dir, files) {
		t.Fatal("fixEcxFromShardsInDir failed")
	}
	got, err := os.ReadFile(base + ".ecx")
	if err != nil {
		t.Fatalf(".ecx not rebuilt: %v", err)
	}
	if !bytes.Equal(canonical, got) {
		t.Fatalf(".ecx differs: %d bytes, want %d", len(got), len(canonical))
	}
	if _, err := os.Stat(base + erasure_coding.ToExt(0)); err != nil {
		t.Fatalf("shard 0 not reconstructed: %v", err)
	}
	if got := CommandExitStatus(); got != 1 {
		t.Fatalf("exit status = %d, want 1", got)
	}
}
