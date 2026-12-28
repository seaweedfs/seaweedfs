package weed_server

import (
	"bytes"
	"context"
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The shard of a failing disk is rebuilt and served from another disk of the
// same server, which reads nothing from the failing one.
func TestVolumeEcShardsRebuild_LeavesOutAnUnavailableDisk(t *testing.T) {
	tempDir := t.TempDir()
	failing, working := filepath.Join(tempDir, "failing"), filepath.Join(tempDir, "working")
	require.NoError(t, os.MkdirAll(failing, 0o755))
	require.NoError(t, os.MkdirAll(working, 0o755))
	store := storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{failing, working}, []int32{100, 100}, []util.MinFreeSpace{{}, {}}, "",
		storage.NeedleMapInMemory, []types.DiskType{types.HardDriveType, types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(store.Close)
	st, err := storage.NewState(t.TempDir())
	require.NoError(t, err)
	store.State = st
	vs := &VolumeServer{store: store}

	const collection, vid = "col", needle.VolumeId(42)
	onFailing := erasure_coding.EcShardFileName(collection, failing, int(vid))
	onWorking := erasure_coding.EcShardFileName(collection, working, int(vid))
	dat := make([]byte, 7000)
	_, err = rand.Read(dat)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(onWorking+".dat", dat, 0o644))
	prot, err := erasure_coding.WriteEcFiles(onWorking, nil)
	require.NoError(t, err)
	require.NoError(t, erasure_coding.SaveBitrotSidecar(erasure_coding.BitrotSidecarPath(onWorking, 0), prot))
	for _, base := range []string{onFailing, onWorking} {
		require.NoError(t, os.WriteFile(base+".ecx", make([]byte, 16), 0o644))
	}
	shardName := erasure_coding.ToExt(0)
	original, err := os.ReadFile(onWorking + shardName)
	require.NoError(t, err)
	require.NoError(t, os.Rename(onWorking+shardName, onFailing+shardName))
	require.NoError(t, store.MountEcShards(collection, vid, 0, ""))

	require.NoError(t, os.Rename(failing, failing+".gone"))
	store.Locations[0].CheckDiskSpace(stats.DiskIOProbeConfig{MaxStatFailures: 1})
	require.True(t, store.Locations[0].IsUnavailable())

	resp, err := vs.VolumeEcShardsRebuild(context.Background(), &volume_server_pb.VolumeEcShardsRebuildRequest{
		VolumeId:   uint32(vid),
		Collection: collection,
	})
	require.NoError(t, err)
	require.Equal(t, []uint32{0}, resp.RebuiltShardIds)

	diskId, shard, found := store.FindEcShard(vid, 0)
	require.True(t, found)
	require.Equal(t, uint32(1), diskId, "disk the rebuilt shard is served from")
	buf := make([]byte, shard.Size())
	_, err = shard.ReadAt(buf, 0)
	require.NoError(t, err)
	require.True(t, bytes.Equal(original, buf))

	// The only index is on the failing disk: nothing can be rebuilt, which must
	// not pass for nothing to rebuild.
	require.NoError(t, os.Remove(onWorking+".ecx"))
	_, err = vs.VolumeEcShardsRebuild(context.Background(), &volume_server_pb.VolumeEcShardsRebuildRequest{
		VolumeId:   uint32(vid),
		Collection: collection,
	})
	require.ErrorContains(t, err, failing)

	// nor does the failing disk take a shard when the caller names it
	store.Locations[0], store.Locations[1] = store.Locations[1], store.Locations[0]
	vs.AllowUntrustedRemoteEndpoints = true
	_, err = vs.VolumeEcShardsCopy(context.Background(), &volume_server_pb.VolumeEcShardsCopyRequest{
		VolumeId: uint32(vid), Collection: collection, ShardIds: []uint32{1}, DiskId: 1, SourceDataNode: "127.0.0.1:1.1",
	})
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
}

// A sidecar on a failing disk is not read, so the rebuild cannot tell that the
// volume has none and must not write a new one over it.
func TestVolumeEcShardsRebuild_NoBitrotBackfillPastAnUnavailableDisk(t *testing.T) {
	tempDir := t.TempDir()
	failing, working := filepath.Join(tempDir, "failing"), filepath.Join(tempDir, "working")
	require.NoError(t, os.MkdirAll(failing, 0o755))
	require.NoError(t, os.MkdirAll(working, 0o755))
	store := storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{failing, working}, []int32{100, 100}, []util.MinFreeSpace{{}, {}}, "",
		storage.NeedleMapInMemory, []types.DiskType{types.HardDriveType, types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(store.Close)
	st, err := storage.NewState(t.TempDir())
	require.NoError(t, err)
	store.State = st
	vs := &VolumeServer{store: store}

	const collection, vid = "col", needle.VolumeId(43)
	onFailing := erasure_coding.EcShardFileName(collection, failing, int(vid))
	onWorking := erasure_coding.EcShardFileName(collection, working, int(vid))
	dat := make([]byte, 7000)
	_, err = rand.Read(dat)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(onWorking+".dat", dat, 0o644))
	prot, err := erasure_coding.WriteEcFiles(onWorking, nil)
	require.NoError(t, err)
	require.NoError(t, erasure_coding.SaveBitrotSidecar(erasure_coding.BitrotSidecarPath(onFailing, 0), prot))
	require.NoError(t, os.WriteFile(onWorking+".ecx", make([]byte, 16), 0o644))
	shardName := erasure_coding.ToExt(0)
	require.NoError(t, os.Rename(onWorking+shardName, onFailing+shardName))

	require.NoError(t, os.Rename(failing, failing+".gone"))
	store.Locations[0].CheckDiskSpace(stats.DiskIOProbeConfig{MaxStatFailures: 1})
	require.True(t, store.Locations[0].IsUnavailable())
	require.NoError(t, os.Rename(failing+".gone", failing))

	resp, err := vs.VolumeEcShardsRebuild(context.Background(), &volume_server_pb.VolumeEcShardsRebuildRequest{
		VolumeId:   uint32(vid),
		Collection: collection,
	})
	require.NoError(t, err)
	require.Equal(t, []uint32{0}, resp.RebuiltShardIds)
	require.NoFileExists(t, erasure_coding.BitrotSidecarPath(onWorking, 0))
}
