package erasure_coding_test

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// setupScrubLocalVolume seeds one live .ecx entry and a shard 0 whose bytes form
// the needle's on-disk header, then returns a loaded EcVolume with shard 0 added.
// Two more needles are in shard 1, which is not there.
func setupScrubLocalVolume(t *testing.T, shard0 []byte) *erasure_coding.EcVolume {
	t.Helper()
	dir := t.TempDir()
	collection := "test"
	vid := needle.VolumeId(1)
	base := filepath.Join(dir, collection+"_1")

	ecx := makeNeedleMapEntry(types.NeedleId(1), types.ToOffset(0), types.Size(100))
	for i := range 2 {
		offset := types.ToOffset(erasure_coding.ErasureCodingSmallBlockSize + int64(i)*136)
		ecx = append(ecx, makeNeedleMapEntry(types.NeedleId(2+i), offset, types.Size(100))...)
	}
	if err := os.WriteFile(base+".ecx", ecx, 0644); err != nil {
		t.Fatalf("write ecx: %v", err)
	}
	if err := os.WriteFile(base+".ecj", []byte{}, 0644); err != nil {
		t.Fatalf("write ecj: %v", err)
	}
	if err := os.WriteFile(base+".vif", []byte{}, 0644); err != nil {
		t.Fatalf("write vif: %v", err)
	}
	if err := os.WriteFile(base+".ec00", shard0, 0644); err != nil {
		t.Fatalf("write ec00: %v", err)
	}

	ecv, err := erasure_coding.NewEcVolume("hdd", dir, dir, collection, vid)
	if err != nil {
		t.Fatalf("NewEcVolume: %v", err)
	}
	shard, err := erasure_coding.NewEcVolumeShard("hdd", dir, collection, vid, 0)
	if err != nil {
		t.Fatalf("NewEcVolumeShard: %v", err)
	}
	if _, err := ecv.AddEcVolumeShard(shard); err != nil {
		t.Fatalf("AddEcVolumeShard: %v", err)
	}
	return ecv
}

// A needle the .ecx still reports as live (size 100) but whose reassembled
// on-disk header carries size 0 is a delete-state disagreement, not corruption.
func TestScrubLocal_SuppressesDeleteStateDisagreement(t *testing.T) {
	ecv := setupScrubLocalVolume(t, make([]byte, 256)) // all-zero header => size 0
	if _, _, errs := ecv.ScrubLocal(); len(errs) != 0 {
		t.Fatalf("delete-state disagreement must be suppressed, got %v", errs)
	}
}

// A non-zero on-disk header size that disagrees with the index is genuine
// corruption and must still be reported.
func TestScrubLocal_ReportsGenuineSizeCorruption(t *testing.T) {
	shard0 := make([]byte, 256)
	shard0[15] = 50 // header size field (big-endian uint32) = 50, != index 100 and != 0
	ecv := setupScrubLocalVolume(t, shard0)
	if _, _, errs := ecv.ScrubLocal(); len(errs) == 0 {
		t.Fatal("a non-zero size mismatch is genuine corruption and must be reported")
	}
}

func TestScrubLocal_DoesNotBlameAShardOfADiskThatHangs(t *testing.T) {
	hangTime := backend.DiskHangTime
	backend.DiskHangTime = 20 * time.Millisecond
	defer func() { backend.DiskHangTime = hangTime }()
	ecv := setupScrubLocalVolume(t, make([]byte, 256))
	reads := backend.DiskReadsOf(filepath.Dir(ecv.Shards[0].FileName()))
	for range backend.MaxDiskReads {
		if err := reads.Begin(); err != nil {
			t.Fatal(err)
		}
		defer reads.End()
	}
	_, broken, errs := ecv.ScrubLocal()
	if len(broken) != 0 {
		t.Fatalf("a refused read says nothing about the shard, got %v", broken)
	}
	if !errors.Is(errors.Join(errs...), backend.ErrDiskHangs) {
		t.Fatalf("the refused read must be reported, got %v", errs)
	}
}

// A needle that cannot be read does not end the scrub: the shards of the needles
// after it are looked at too, and each broken one is reported once.
func TestScrubLocal_ReportsEveryBrokenShard(t *testing.T) {
	short := make([]byte, 8)
	ecv := setupScrubLocalVolume(t, short)
	base := ecv.Shards[0].FileName()
	if err := os.WriteFile(base+".ec01", short, 0644); err != nil {
		t.Fatal(err)
	}
	shard, err := erasure_coding.NewEcVolumeShard("hdd", filepath.Dir(base), "test", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ecv.AddEcVolumeShard(shard); err != nil {
		t.Fatal(err)
	}
	needles, broken, errs := ecv.ScrubLocal()
	if needles != 3 || len(broken) != 2 || len(errs) != 2 {
		t.Fatalf("scrubbed %d needles and found the broken shards %v, want 3 and both: %v", needles, broken, errs)
	}
}

// An index entry with a size that no needle can have has no part in any shard, so
// no shard is to blame: the entry itself is reported.
func TestScrubLocal_ReportsAnEntryOfImpossibleSize(t *testing.T) {
	ecv := setupScrubLocalVolume(t, make([]byte, 8))
	ecx := makeNeedleMapEntry(types.NeedleId(1), types.ToOffset(0), types.Size(math.MaxInt32))
	if err := os.WriteFile(ecv.IndexBaseFileName()+".ecx", ecx, 0644); err != nil {
		t.Fatal(err)
	}
	_, broken, errs := ecv.ScrubLocal()
	if len(broken) != 0 || !strings.Contains(fmt.Sprint(errs), "for needle 1 on volume 1, got 0") {
		t.Fatalf("broken shards %v, errors %v", broken, errs)
	}
}
