package storage

import (
	"context"
	"errors"
	"fmt"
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

// refusingDeleteEcShardPeer reads the needle as deleted, and has another disk,
// which hangs, to record the delete on.
type refusingDeleteEcShardPeer struct {
	deletingEcShardPeer
}

func (*refusingDeleteEcShardPeer) VolumeEcBlobDelete(context.Context, *volume_server_pb.VolumeEcBlobDeleteRequest) (*volume_server_pb.VolumeEcBlobDeleteResponse, error) {
	return nil, fmt.Errorf("locate in local ec volume: %w", backend.ErrDiskHangs)
}

// failingDeleteEcShardPeer reads the needle as deleted, and fails to delete it.
type failingDeleteEcShardPeer struct {
	deletingEcShardPeer
}

func (*failingDeleteEcShardPeer) VolumeEcBlobDelete(context.Context, *volume_server_pb.VolumeEcBlobDeleteRequest) (*volume_server_pb.VolumeEcBlobDeleteResponse, error) {
	return nil, errors.New("ec volume 7 closed")
}

// A delete that a peer refuses is not over, also when the needle reads as deleted.
func TestDeleteEcShardNeedleWhileThePeerDiskHangs(t *testing.T) {
	store := newTestStore(t, 1)
	store.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	const vid = needle.VolumeId(7)
	_, ecVolume, n := mountEcShardRange(t, store, vid, 1, erasure_coding.TotalShardsCount)
	refusing := startEcShardPeer(t, &refusingDeleteEcShardPeer{})
	failing := startEcShardPeer(t, &failingDeleteEcShardPeer{})
	unreadable := startEcShardPeer(t, refusingEcShardPeer{})

	for _, tc := range []struct {
		name    string
		holders []pb.ServerAddress
		want    error
	}{
		{"refused", []pb.ServerAddress{refusing}, backend.ErrDiskHangs},
		{"refused, then failed", []pb.ServerAddress{refusing, failing}, backend.ErrDiskHangs},
		{"failed, with a refused read", []pb.ServerAddress{unreadable, failing}, backend.ErrDiskHangs},
		{"failed", []pb.ServerAddress{failing}, ErrorDeleted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seedShardLocations(ecVolume, failing)
			ecVolume.ShardLocations[0] = tc.holders
			_, err := store.DeleteEcShardNeedle(ecVolume, &needle.Needle{Id: n.Id}, nil)
			require.ErrorIs(t, err, tc.want)
		})
	}

	// no holder of the first shard is known, and one of the others refuses
	seedShardLocations(ecVolume, failing)
	delete(ecVolume.ShardLocations, 0)
	ecVolume.ShardLocations[1] = []pb.ServerAddress{refusing, failing}
	require.ErrorIs(t, store.doDeleteNeedleFromAtLeastOneRemoteEcShards(ecVolume, n.Id), backend.ErrDiskHangs)
}
