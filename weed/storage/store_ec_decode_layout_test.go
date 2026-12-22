package storage

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func mountEcShardOnNewDisk(t *testing.T, vid needle.VolumeId, shardId int, shardSize int64, vif *volume_server_pb.VolumeInfo) *DiskLocation {
	t.Helper()
	dir := t.TempDir()
	l := NewDiskLocation(dir, 10, util.MinFreeSpace{}, dir, types.HardDriveType, nil, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(l.Close)
	base := erasure_coding.EcShardFileName("", dir, int(vid))
	if vif != nil {
		if err := volume_info.SaveVolumeInfo(base+".vif", vif); err != nil {
			t.Fatalf("save .vif: %v", err)
		}
	}
	writeSizedFile(t, base+".ecx", 0)
	writeSizedFile(t, base+erasure_coding.ToExt(shardId), shardSize)
	if _, err := l.LoadEcShard("", vid, erasure_coding.ShardId(shardId)); err != nil {
		t.Fatalf("mount shard %d in %s: %v", shardId, dir, err)
	}
	return l
}

func uniformLayoutVif(datFileSize, blockSize int64) *volume_server_pb.VolumeInfo {
	return &volume_server_pb.VolumeInfo{
		Version:     uint32(needle.GetCurrentVersion()),
		DatFileSize: datFileSize,
		EcShardConfig: &volume_server_pb.EcShardConfig{
			DataShards:   uint32(erasure_coding.DataShardsCount),
			ParityShards: uint32(erasure_coding.ParityShardsCount),
			BlockSize:    blockSize,
		},
	}
}

func TestEcLayoutVolumeTakesTheRecordedLayout(t *testing.T) {
	const vid = needle.VolumeId(91)
	datFileSize := int64(25*1024*1024 + 100)
	blockSize := erasure_coding.UniformBlockSize(datFileSize, erasure_coding.DataShardsCount)

	recorded := mountEcShardOnNewDisk(t, vid, 0, blockSize, uniformLayoutVif(datFileSize, blockSize))
	defaulted := mountEcShardOnNewDisk(t, vid, 10, blockSize, nil)
	want, _ := recorded.FindEcVolume(vid)
	if other, _ := defaulted.FindEcVolume(vid); other.ECContext.BlockSize != 0 || other.LayoutRecorded() {
		t.Fatalf("the disk without a .vif should mount on the defaults, got block size %d", other.ECContext.BlockSize)
	}

	for _, order := range [][]*DiskLocation{{recorded, defaulted}, {defaulted, recorded}} {
		store := &Store{Locations: order}
		layout, err := store.EcLayoutVolume(vid)
		if err != nil {
			t.Fatalf("EcLayoutVolume: %v", err)
		}
		if layout != want {
			t.Fatalf("decode would read with block size %d, want the recorded %d", layout.ECContext.BlockSize, blockSize)
		}
		if layout.DatFileSize() != datFileSize {
			t.Fatalf("dat size %d, want %d", layout.DatFileSize(), datFileSize)
		}
	}
}

func TestEcLayoutVolumeRefusesDisagreeingRecords(t *testing.T) {
	datFileSize := int64(25*1024*1024 + 100)
	blockSize := erasure_coding.UniformBlockSize(datFileSize, erasure_coding.DataShardsCount)
	otherRun := uniformLayoutVif(datFileSize, blockSize)
	otherRun.EcShardConfig.EncodeTsNs = 2

	for name, other := range map[string]*volume_server_pb.VolumeInfo{
		"block size": uniformLayoutVif(datFileSize, 0),
		"encode run": otherRun,
	} {
		t.Run(name, func(t *testing.T) {
			const vid = needle.VolumeId(92)
			first := uniformLayoutVif(datFileSize, blockSize)
			first.EcShardConfig.EncodeTsNs = 1
			a := mountEcShardOnNewDisk(t, vid, 0, blockSize, first)
			b := mountEcShardOnNewDisk(t, vid, 10, blockSize, other)
			store := &Store{Locations: []*DiskLocation{a, b}}
			if _, err := store.EcLayoutVolume(vid); err == nil {
				t.Fatal("disks recording different layouts must not be decoded")
			}
		})
	}
}
