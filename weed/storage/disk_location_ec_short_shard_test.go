package storage

import (
	"errors"
	"os"
	"path"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func loadShortShardFixture(t *testing.T, vid needle.VolumeId, datFileSize int64, shardSizes map[int]int64) (*DiskLocation, string) {
	t.Helper()
	dir := t.TempDir()
	l := NewDiskLocation(dir, 10, util.MinFreeSpace{}, dir, types.HardDriveType, nil, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(l.Close)
	base := erasure_coding.EcShardFileName("", dir, int(vid))
	writeEcVif(t, base, datFileSize)
	writeSizedFile(t, base+".ecx", 0)
	for shardId, size := range shardSizes {
		writeSizedFile(t, base+erasure_coding.ToExt(shardId), size)
	}
	if err := l.loadAllEcShards(nil); err != nil {
		t.Fatalf("loadAllEcShards: %v", err)
	}
	return l, base
}

func assertEcShardsMounted(t *testing.T, l *DiskLocation, vid needle.VolumeId, base string, mounted, unmounted []int) {
	t.Helper()
	for _, shardId := range mounted {
		if _, found := l.FindEcShard(vid, erasure_coding.ShardId(shardId)); !found {
			t.Errorf("shard %d of a consistent encode was not mounted", shardId)
		}
	}
	for _, shardId := range unmounted {
		if _, found := l.FindEcShard(vid, erasure_coding.ShardId(shardId)); found {
			t.Errorf("short shard %d was mounted", shardId)
		}
		if _, err := os.Stat(base + erasure_coding.ToExt(shardId)); err != nil {
			t.Errorf("short shard %d must stay on disk: %v", shardId, err)
		}
	}
}

func TestLoadAllEcShardsSkipsShardShortOfVifSize(t *testing.T) {
	const vid = needle.VolumeId(81)
	datFileSize := int64(25*1024*1024 + 100)
	shardSize := calculateLegacyShardSize(datFileSize)
	l, base := loadShortShardFixture(t, vid, datFileSize, map[int]int64{
		0: shardSize, 1: shardSize, 2: shardSize / 2, 3: shardSize,
	})
	assertEcShardsMounted(t, l, vid, base, []int{0, 1, 3}, []int{2})

	if _, err := l.LoadEcShard("", vid, 2); !errors.Is(err, erasure_coding.ErrShortShard) {
		t.Fatalf("mounting the short shard directly: got %v, want ErrShortShard", err)
	}
	if _, found := l.FindEcShard(vid, 2); found {
		t.Fatal("a refused mount left the short shard registered")
	}
}

func TestLoadAllEcShardsSkipsShortShardByMajorityWithoutVifSize(t *testing.T) {
	const vid = needle.VolumeId(82)
	const shardSize = int64(3 * 1024 * 1024)
	l, base := loadShortShardFixture(t, vid, 0, map[int]int64{
		0: shardSize, 4: shardSize / 3, 7: shardSize, 11: shardSize,
	})
	assertEcShardsMounted(t, l, vid, base, []int{0, 7, 11}, []int{4})

	short := path.Base(base + erasure_coding.ToExt(4))
	if err := l.loadEcShards([]string{short}, "", vid, nil); err != nil {
		t.Fatalf("loadEcShards: %v", err)
	}
	if err := l.loadEcShardsWithIdxDir([]string{short}, "", vid, l.IdxDirectory, nil); err != nil {
		t.Fatalf("loadEcShardsWithIdxDir: %v", err)
	}
	assertEcShardsMounted(t, l, vid, base, []int{0, 7, 11}, []int{4})
}

func TestLoadAllEcShardsMajorityIgnoresEmptyShardFiles(t *testing.T) {
	const vid = needle.VolumeId(84)
	const shardSize = int64(3 * 1024 * 1024)
	l, base := loadShortShardFixture(t, vid, 0, map[int]int64{
		0: shardSize, 1: shardSize, 2: shardSize / 3, 3: 0,
	})
	assertEcShardsMounted(t, l, vid, base, []int{0, 1}, []int{2})
}

func TestLoadAllEcShardsKeepsShardsWithoutVifSizeOrMajority(t *testing.T) {
	const vid = needle.VolumeId(83)
	const shardSize = int64(3 * 1024 * 1024)
	l, base := loadShortShardFixture(t, vid, 0, map[int]int64{
		0: shardSize, 1: shardSize / 3,
	})
	assertEcShardsMounted(t, l, vid, base, []int{0, 1}, nil)
}

func calculateLegacyShardSize(datFileSize int64) int64 {
	row := int64(erasure_coding.DataShardsCount) * erasure_coding.ErasureCodingSmallBlockSize
	return (datFileSize + row - 1) / row * erasure_coding.ErasureCodingSmallBlockSize
}

func TestLoadEcShardsWithIdxDirUsesOwnerVifSize(t *testing.T) {
	const vid = needle.VolumeId(85)
	datFileSize := int64(25*1024*1024 + 100)
	shardSize := calculateLegacyShardSize(datFileSize)

	ownerDir := t.TempDir()
	ownerBase := erasure_coding.EcShardFileName("", ownerDir, int(vid))
	writeEcVif(t, ownerBase, datFileSize)
	writeSizedFile(t, ownerBase+".ecx", 0)

	dir := t.TempDir()
	l := NewDiskLocation(dir, 10, util.MinFreeSpace{}, dir, types.HardDriveType, nil, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(l.Close)
	base := erasure_coding.EcShardFileName("", dir, int(vid))
	writeSizedFile(t, base+erasure_coding.ToExt(0), shardSize)
	writeSizedFile(t, base+erasure_coding.ToExt(1), 2*shardSize)
	writeSizedFile(t, base+erasure_coding.ToExt(2), 2*shardSize)

	if err := l.loadEcShardsWithIdxDir([]string{path.Base(base + erasure_coding.ToExt(0))}, "", vid, ownerDir, nil); err != nil {
		t.Fatalf("loadEcShardsWithIdxDir: %v", err)
	}
	assertEcShardsMounted(t, l, vid, base, []int{0}, nil)
}
