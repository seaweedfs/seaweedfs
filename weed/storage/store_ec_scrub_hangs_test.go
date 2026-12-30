package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// refusingEcShardPeer has every shard, on a disk that hangs.
type refusingEcShardPeer struct {
	volume_server_pb.UnimplementedVolumeServerServer
}

func (refusingEcShardPeer) VolumeEcShardRead(req *volume_server_pb.VolumeEcShardReadRequest, stream volume_server_pb.VolumeServer_VolumeEcShardReadServer) error {
	return fmt.Errorf("read shard %d: %w", req.ShardId, backend.ErrDiskHangs)
}

var walkScrubModes = []volume_server_pb.VolumeScrubMode{
	volume_server_pb.VolumeScrubMode_FULL,
	volume_server_pb.VolumeScrubMode_READS,
}

func TestScrubEcVolumeWhileALocalDiskHangs(t *testing.T) {
	store := newTestStore(t, 2)
	const vid = needle.VolumeId(7)
	good, hanging := store.Locations[0].Directory, store.Locations[1].Directory
	baseFileName, _ := writeEcVolumeFiles(t, good, vid)
	for _, ext := range []string{".ecx", ".ecj", ".vif"} {
		data, err := os.ReadFile(baseFileName + ext)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(hanging, "7"+ext), data, 0o644))
	}
	require.NoError(t, os.Rename(baseFileName+".ec00", filepath.Join(hanging, "7.ec00")))
	for id := erasure_coding.ShardId(0); id < erasure_coding.TotalShardsCount; id++ {
		require.NoError(t, store.MountEcShards("", vid, id, ""))
	}
	ecVolume, _ := store.Locations[0].FindEcVolume(vid)
	seedShardLocations(ecVolume, pb.ServerAddress("127.0.0.1:1.1"))
	ecVolume.ShardLocations[0] = nil

	hangDisk(t, hanging)
	for _, mode := range walkScrubModes {
		_, brokenShards, errs := store.ScrubEcVolume(vid, mode, false)
		require.Empty(t, brokenShards, mode)
		require.NotEmpty(t, errs, mode)
		require.ErrorContains(t, errs[0], backend.ErrDiskHangs.Error(), mode)
	}
}

func TestScrubEcVolumeWhileThePeerDiskHangs(t *testing.T) {
	store := newTestStore(t, 1)
	store.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	const vid = needle.VolumeId(7)
	_, ecVolume, _ := mountEcShardRange(t, store, vid, 1, erasure_coding.TotalShardsCount)
	refusing := startEcShardPeer(t, refusingEcShardPeer{})
	without := startEcShardPeer(t, volume_server_pb.UnimplementedVolumeServerServer{})
	for _, holders := range [][]pb.ServerAddress{{refusing}, {refusing, without}, {without, refusing}} {
		seedShardLocations(ecVolume, without)
		ecVolume.ShardLocations[0] = holders
		for _, mode := range walkScrubModes {
			_, brokenShards, errs := store.ScrubEcVolume(vid, mode, false)
			require.Empty(t, brokenShards, mode)
			require.NotEmpty(t, errs, mode)
			require.ErrorContains(t, errs[0], backend.ErrDiskHangs.Error(), mode)
		}
	}

	seedShardLocations(ecVolume, without)
	for _, mode := range walkScrubModes {
		_, brokenShards, _ := store.ScrubEcVolume(vid, mode, false)
		assertOnlyBrokenShard(t, mode.String(), brokenShards, 0)
	}
}

// A recovery that a peer refuses a shard leaves its location to the reads after it.
func TestRecoverKeepsTheLocationOfARefusedShard(t *testing.T) {
	store := newTestStore(t, 1)
	store.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	const vid = needle.VolumeId(7)
	_, ecVolume, n := mountEcShardRange(t, store, vid, 5, erasure_coding.TotalShardsCount)
	seedShardLocations(ecVolume, startEcShardPeer(t, refusingEcShardPeer{}))

	_, _, err := store.recoverOneRemoteEcShardInterval(n.Id, ecVolume, 0, make([]byte, 8), 0)
	require.Error(t, err)
	require.False(t, errors.Is(err, backend.ErrDiskHangs))
	require.Len(t, ecVolume.ShardLocations, erasure_coding.TotalShardsCount)
	require.True(t, ecVolume.ShardLocationsStale)

	_, brokenShards, errs := store.ScrubEcVolume(vid, volume_server_pb.VolumeScrubMode_READS, false)
	require.Empty(t, brokenShards)
	require.NotEmpty(t, errs)
}
