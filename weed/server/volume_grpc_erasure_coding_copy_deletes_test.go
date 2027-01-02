package weed_server

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// An ec.rebuild leaves deletes in the .ecx of the rebuilder only. The .ecx that
// comes with a shard must not undo them.
func TestVolumeEcShardsCopyKeepsTheDeletesInTheIndex(t *testing.T) {
	index := func(deleted ...types.NeedleId) (content []byte) {
		for id := types.NeedleId(1); id <= 5; id++ {
			size := types.Size(100)
			for _, d := range deleted {
				if d == id {
					size = types.TombstoneFileSize
				}
			}
			content = append(content, needle_map.ToBytes(id, types.ToOffset(int64(id)*128), size)...)
		}
		return content
	}
	const collection, vid = "c", 7
	srcDir := filepath.Join(t.TempDir(), "src")
	source := startEcCopySource(t, srcDir)
	srcBase := erasure_coding.EcShardFileName(collection, srcDir, vid)
	writeFile(t, srcBase+".ecx", index(1))
	writeFile(t, srcBase+".ec02", []byte("s"))
	writeFile(t, srcBase+".vif", []byte("{}"))

	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	store := newMultiDiskEcScrubStore(t, dirs...)
	for _, location := range store.Locations {
		location.IdxDirectory = location.Directory
	}
	rewritten := index(3)
	for _, id := range []types.NeedleId{2, 4} {
		copy(rewritten[(id-1)*types.NeedleMapEntrySize:], needle_map.ToBytes(id, types.ToOffset(4096), types.TombstoneFileSize))
	}
	for i, content := range [][]byte{index(2), rewritten} {
		seedEcShardOnDisk(t, store, vid, collection, dirs[i], i, 0, 10, 4, 0)
		writeFile(t, erasure_coding.EcShardFileName(collection, dirs[i], vid)+".ecx", content)
	}
	vs := &VolumeServer{store: store, grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()), AllowUntrustedRemoteEndpoints: true}

	copyTo := func(disk uint32) error {
		_, err := vs.VolumeEcShardsCopy(context.Background(), &volume_server_pb.VolumeEcShardsCopyRequest{
			VolumeId:       vid,
			Collection:     collection,
			ShardIds:       []uint32{2},
			CopyEcxFile:    true,
			CopyEcjFile:    true,
			SourceDataNode: source,
			DiskId:         disk,
		})
		return err
	}
	onFailedDisk, found := store.Locations[0].FindEcVolume(vid)
	require.True(t, found)
	onFailedDisk.MarkIoQuarantined()

	// To a disk that has the volume, and to one that does not.
	for _, disk := range []uint32{1, 2} {
		require.NoError(t, copyTo(disk))
		got, err := os.ReadFile(erasure_coding.EcShardFileName(collection, dirs[disk], vid) + ".ecx")
		require.NoError(t, err)
		require.Equal(t, index(1, 2, 3), got, "disk %d", disk)
	}

	require.NoError(t, os.Remove(erasure_coding.EcShardFileName(collection, dirs[0], vid)+".ecx"))
	require.NoError(t, copyTo(2), "the index of a quarantined volume is unreadable")
	require.NoError(t, os.Remove(erasure_coding.EcShardFileName(collection, dirs[1], vid)+".ecx"))
	require.Error(t, copyTo(2), "the index of a healthy volume is unreadable")
}
