package storage

import (
	"errors"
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

// A read that lacks a shard on a disk that hangs is refused as well, so that the
// filer repeats a delete that begins with it. Nine shards can be read, one too few
// to rebuild shard 0 without the disk that hangs.
func TestReadOfAnEcShardWhileADiskHangs(t *testing.T) {
	for _, tc := range []struct {
		name        string
		refused     erasure_coding.ShardId
		onAPeer     bool
		quarantined bool
	}{
		{"the shard on a peer", 0, true, false},
		{"another shard on a peer", 1, true, false},
		{"the shard here", 0, false, false},
		{"another shard here", 1, false, false},
		{"the shard on a quarantined disk", 0, false, true},
		{"another shard on a quarantined disk", 1, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newTestStore(t, 2)
			store.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
			const vid = needle.VolumeId(7)
			good, hanging := store.Locations[0].Directory, store.Locations[1].Directory
			baseFileName, n := writeEcVolumeFiles(t, good, vid)
			if !tc.onAPeer {
				for _, ext := range []string{".ecx", ".ecj", ".vif"} {
					data, err := os.ReadFile(baseFileName + ext)
					require.NoError(t, err)
					require.NoError(t, os.WriteFile(filepath.Join(hanging, "7"+ext), data, 0o644))
				}
				ext := erasure_coding.ToExt(int(tc.refused))
				require.NoError(t, os.Rename(baseFileName+ext, filepath.Join(hanging, "7"+ext)))
				require.NoError(t, store.MountEcShards("", vid, tc.refused, ""))
			}
			for id := erasure_coding.ShardId(5); id < erasure_coding.TotalShardsCount; id++ {
				require.NoError(t, store.MountEcShards("", vid, id, ""))
			}
			ecVolume, _ := store.Locations[0].FindEcVolume(vid)
			seedShardLocations(ecVolume, "")
			clear(ecVolume.ShardLocations)
			if tc.onAPeer {
				ecVolume.ShardLocations[tc.refused] = []pb.ServerAddress{startEcShardPeer(t, refusingEcShardPeer{})}
			} else {
				if tc.quarantined {
					onHanging, _ := store.Locations[1].FindEcVolume(vid)
					onHanging.MarkIoQuarantined()
				}
				hangDisk(t, hanging)
			}

			_, _, intervals, err := ecVolume.LocateEcShardNeedle(n.Id, ecVolume.Version)
			require.NoError(t, err)
			_, err = store.readOneEcShardInterval(n.Id, ecVolume, intervals[0], make([]byte, intervals[0].Size))
			require.ErrorIs(t, err, backend.ErrDiskHangs)
			_, err = store.DeleteEcShardNeedle(ecVolume, &needle.Needle{Id: n.Id}, nil)
			require.ErrorIs(t, err, backend.ErrDiskHangs)
		})
	}
}

// movingEcShardPeer refuses a read, and the shard is on moveTo from then on.
type movingEcShardPeer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	ecVolume *erasure_coding.EcVolume
	moveTo   pb.ServerAddress
}

func (p *movingEcShardPeer) VolumeEcShardRead(req *volume_server_pb.VolumeEcShardReadRequest, _ volume_server_pb.VolumeServer_VolumeEcShardReadServer) error {
	p.ecVolume.ShardLocationsLock.Lock()
	defer p.ecVolume.ShardLocationsLock.Unlock()
	p.ecVolume.ShardLocations[erasure_coding.ShardId(req.ShardId)] = []pb.ServerAddress{p.moveTo}
	return backend.ErrDiskHangs
}

// The rebuild is tried again where the shards are now, and fails there in another way.
func TestReadOfAnEcShardKeepsTheRefusalOfAnEarlierAttempt(t *testing.T) {
	store := newTestStore(t, 1)
	store.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	const vid = needle.VolumeId(7)
	_, ecVolume, n := mountEcShardRange(t, store, vid, 5, erasure_coding.TotalShardsCount)
	moving := &movingEcShardPeer{ecVolume: ecVolume}
	moving.moveTo = startEcShardPeer(t, volume_server_pb.UnimplementedVolumeServerServer{})
	seedShardLocations(ecVolume, "")
	clear(ecVolume.ShardLocations)
	ecVolume.ShardLocations[1] = []pb.ServerAddress{startEcShardPeer(t, moving)}

	_, _, intervals, err := ecVolume.LocateEcShardNeedle(n.Id, ecVolume.Version)
	require.NoError(t, err)
	_, err = store.readOneEcShardInterval(n.Id, ecVolume, intervals[0], make([]byte, intervals[0].Size))
	require.ErrorIs(t, err, backend.ErrDiskHangs)
}

// refusingShortReadsPeer fails the reads of whole blocks and refuses the others.
type refusingShortReadsPeer struct {
	volume_server_pb.UnimplementedVolumeServerServer
}

func (refusingShortReadsPeer) VolumeEcShardRead(req *volume_server_pb.VolumeEcShardReadRequest, _ volume_server_pb.VolumeServer_VolumeEcShardReadServer) error {
	if req.Size < erasure_coding.ErasureCodingSmallBlockSize-1024 {
		return backend.ErrDiskHangs
	}
	return errors.New("no such shard")
}

func TestReadEcShardNeedleWithCorruptBytesWhileADiskHangs(t *testing.T) {
	const block = erasure_coding.ErasureCodingSmallBlockSize
	refusing := startEcShardPeer(t, refusingEcShardPeer{})
	failing := startEcShardPeer(t, volume_server_pb.UnimplementedVolumeServerServer{})
	refusingShort := startEcShardPeer(t, refusingShortReadsPeer{})
	for _, tc := range []struct {
		name       string
		size       int
		corrupt    []erasure_coding.ShardId
		onThePeer  erasure_coding.ShardId // and the ones after it
		noSetsLeft bool                   // the budget rules out the search of corrupt sets
	}{
		{"all shards of the needle rebuilt at once", 3*block + 1234, []erasure_coding.ShardId{0}, 9, true},
		{"an input dropped", 1024, []erasure_coding.ShardId{0, 1}, 11, true},
		{"sets of corrupt shards", 4*block + 1234, []erasure_coding.ShardId{0, 1}, 11, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.noSetsLeft {
				setEcRecoverBudget(t, 1)
			}
			store := newTestStore(t, 1)
			store.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
			const vid = needle.VolumeId(7)
			n := randomNeedleOfSize(77, tc.size)
			ecVolume := encodeAndMountEcVolume(t, store, vid, []*needle.Needle{n})
			for _, id := range tc.corrupt {
				corruptEcShardRange(t, ecVolume, id, 100, 200)
			}
			for id := tc.onThePeer; id < erasure_coding.TotalShardsCount; id++ {
				require.NoError(t, store.UnmountEcShards(vid, id, 0))
			}
			seedShardLocations(ecVolume, refusing)
			require.ErrorIs(t, readEcNeedleBack(t, store, vid, n), backend.ErrDiskHangs)

			seedShardLocations(ecVolume, failing)
			err := readEcNeedleBack(t, store, vid, n)
			require.Error(t, err)
			require.NotErrorIs(t, err, backend.ErrDiskHangs)
		})
	}

	// The first intervals of the needle fail and the last one is refused.
	store := newTestStore(t, 1)
	store.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	n := randomNeedleOfSize(77, 3*block+1234)
	ecVolume := encodeAndMountEcVolume(t, store, 7, []*needle.Needle{n})
	for id := erasure_coding.ShardId(0); id < 5; id++ {
		require.NoError(t, store.UnmountEcShards(7, id, 0))
	}
	seedShardLocations(ecVolume, refusingShort)
	require.ErrorIs(t, readEcNeedleBack(t, store, 7, n), backend.ErrDiskHangs)
}
