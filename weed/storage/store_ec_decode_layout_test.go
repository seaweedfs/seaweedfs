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
		layout, size, err := store.EcLayoutVolume(vid)
		if err != nil {
			t.Fatalf("EcLayoutVolume: %v", err)
		}
		if layout != want {
			t.Fatalf("decode would read with block size %d, want the recorded %d", layout.ECContext.BlockSize, blockSize)
		}
		if size != datFileSize {
			t.Fatalf("dat size %d, want %d", size, datFileSize)
		}
	}
}

func TestEcLayoutVolumeKeepsADefaultDisksDatSize(t *testing.T) {
	const vid = needle.VolumeId(93)
	const datFileSize = int64(10*1024*1024 + 100)
	const shardSize = 2 * 1024 * 1024
	configFree := &volume_server_pb.VolumeInfo{Version: uint32(needle.GetCurrentVersion()), DatFileSize: datFileSize}
	noVif := mountEcShardOnNewDisk(t, vid, 0, shardSize, nil)
	sized := mountEcShardOnNewDisk(t, vid, 10, shardSize, configFree)

	for _, order := range [][]*DiskLocation{{noVif, sized}, {sized, noVif}} {
		store := &Store{Locations: order}
		layout, size, err := store.EcLayoutVolume(vid)
		if err != nil {
			t.Fatalf("EcLayoutVolume: %v", err)
		}
		if layout.ECContext.BlockSize != 0 || size != datFileSize {
			t.Fatalf("got block size %d dat size %d, want the legacy layout with dat size %d", layout.ECContext.BlockSize, size, datFileSize)
		}
	}
}

func TestEcLayoutVolumeRefusesDisagreeingRecords(t *testing.T) {
	datFileSize := int64(25*1024*1024 + 100)
	blockSize := erasure_coding.UniformBlockSize(datFileSize, erasure_coding.DataShardsCount)
	run := func(encodeTsNs int64) *volume_server_pb.VolumeInfo {
		vif := uniformLayoutVif(datFileSize, blockSize)
		vif.EcShardConfig.EncodeTsNs = encodeTsNs
		return vif
	}
	otherSize := uniformLayoutVif(datFileSize+1, blockSize)

	for name, vifs := range map[string][]*volume_server_pb.VolumeInfo{
		"block size":             {run(1), uniformLayoutVif(datFileSize, 0)},
		"encode run":             {run(1), run(2)},
		"encode run past a zero": {run(0), run(1), run(2)},
		"dat size":               {run(1), otherSize},
		"dat size past a zero":   {uniformLayoutVif(0, blockSize), run(1), otherSize},
	} {
		t.Run(name, func(t *testing.T) {
			const vid = needle.VolumeId(92)
			var disks []*DiskLocation
			for i, vif := range vifs {
				disks = append(disks, mountEcShardOnNewDisk(t, vid, i, blockSize, vif))
			}
			for range disks {
				store := &Store{Locations: disks}
				if _, _, err := store.EcLayoutVolume(vid); err == nil {
					t.Fatal("disks recording different encodes must not be decoded")
				}
				disks = append(disks[1:], disks[0])
			}
		})
	}
}
