package volume_replica_test

import (
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_replica"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/stretchr/testify/require"
)

// replicateNeedles writes the needles to every replica as one replicated write
// does, with the same last-modified time.
func replicateNeedles(t *testing.T, cluster *framework.MultiVolumeCluster, replicas int, volumeID uint32, ids []uint64) {
	t.Helper()
	ts := time.Now().Unix()
	for i := 0; i < replicas; i++ {
		for _, id := range ids {
			fid := fmt.Sprintf("%s?type=replicate&ts=%d", framework.NewFileID(volumeID, id, 0x5c000000+uint32(id)), ts)
			resp := framework.UploadBytes(t, framework.NewHTTPClient(), cluster.VolumeAdminURL(i), fid, []byte(fmt.Sprintf("payload-%d", id)))
			_ = framework.ReadAllAndClose(t, resp)
			require.Equal(t, http.StatusCreated, resp.StatusCode)
		}
	}
}

func serverAddresses(locs []wdclient.Location) (servers []pb.ServerAddress) {
	for _, loc := range locs {
		servers = append(servers, loc.ServerAddress())
	}
	return servers
}

func TestSyncMissedDeletesKeepsReplicasEqualThroughAVacuum(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9650), "sync-deletes"
	cluster, locs, clients := twoReplicas(t, volumeID, collection)
	replicateNeedles(t, cluster, 2, volumeID, []uint64{1, 2, 3, 4})
	deleteNeedles(t, framework.NewHTTPClient(), cluster.VolumeAdminURL(0), volumeID, []uint64{2, 3})
	deleteNeedles(t, framework.NewHTTPClient(), cluster.VolumeAdminURL(1), volumeID, []uint64{4})

	servers := serverAddresses(locs)
	deleted, safe, err := volume_replica.SyncMissedDeletes(context.Background(), syncDialOption, needle.VolumeId(volumeID), collection, servers)
	require.NoError(t, err)
	require.Equal(t, 3, deleted)
	require.Equal(t, servers, safe)
	vacuum(t, clients[0], volumeID)

	for i := range locs {
		idxPath := filepath.Join(cluster.VolumeDiskDir(i, 0), fmt.Sprintf("%s_%d.idx", collection, volumeID))
		for id, live := range map[uint64]bool{1: true, 2: false, 3: false, 4: false} {
			require.Equal(t, live, idxHasNeedle(t, idxPath, id), "needle %d on replica %d", id, i)
		}
	}
}

func TestSyncMissedDeletesComparesReplicasWithEqualCounts(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9656), "sync-equal-counts"
	cluster, locs, _ := twoReplicas(t, volumeID, collection)
	replicateNeedles(t, cluster, 2, volumeID, []uint64{1, 2, 3})
	deleteNeedles(t, framework.NewHTTPClient(), cluster.VolumeAdminURL(0), volumeID, []uint64{2})
	deleteNeedles(t, framework.NewHTTPClient(), cluster.VolumeAdminURL(1), volumeID, []uint64{3})

	deleted, _, err := volume_replica.SyncMissedDeletes(context.Background(), syncDialOption, needle.VolumeId(volumeID), collection, serverAddresses(locs))
	require.NoError(t, err)
	require.Equal(t, 2, deleted)
	for i := range locs {
		idxPath := filepath.Join(cluster.VolumeDiskDir(i, 0), fmt.Sprintf("%s_%d.idx", collection, volumeID))
		for id, live := range map[uint64]bool{1: true, 2: false, 3: false} {
			require.Equal(t, live, idxHasNeedle(t, idxPath, id), "needle %d on replica %d", id, i)
		}
	}
}

func TestSyncMissedDeletesLeavesAnUnprovenNeedle(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9651), "sync-unproven"
	cluster, locs, _ := twoReplicas(t, volumeID, collection)
	replicateNeedles(t, cluster, 2, volumeID, []uint64{1, 2})
	replicateNeedles(t, cluster, 1, volumeID, []uint64{3})
	deleteNeedles(t, framework.NewHTTPClient(), cluster.VolumeAdminURL(0), volumeID, []uint64{2})
	// written again after the delete, on the second replica only
	rewritten := framework.NewFileID(volumeID, 2, 0x5c000002)
	resp := framework.UploadBytes(t, framework.NewHTTPClient(), cluster.VolumeAdminURL(1), rewritten, []byte("rewritten"))
	_ = framework.ReadAllAndClose(t, resp)
	require.Equal(t, http.StatusCreated, resp.StatusCode)

	deleted, _, err := volume_replica.SyncMissedDeletes(context.Background(), syncDialOption, needle.VolumeId(volumeID), collection, serverAddresses(locs))
	require.NoError(t, err)
	require.Zero(t, deleted)
	base := fmt.Sprintf("%s_%d.idx", collection, volumeID)
	require.True(t, idxHasNeedle(t, filepath.Join(cluster.VolumeDiskDir(1, 0), base), 2), "the rewrite must stay")
	require.True(t, idxHasNeedle(t, filepath.Join(cluster.VolumeDiskDir(0, 0), base), 3), "a write the other replica missed must stay")
}

func TestSyncMissedDeletesHoldsBackTheReplicaWithTheProof(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9652), "sync-refused"
	cluster, locs, clients := twoReplicas(t, volumeID, collection)
	replicateNeedles(t, cluster, 2, volumeID, []uint64{1, 2})
	deleteNeedles(t, framework.NewHTTPClient(), cluster.VolumeAdminURL(0), volumeID, []uint64{2})
	_, err := clients[1].VolumeMarkReadonly(context.Background(), &volume_server_pb.VolumeMarkReadonlyRequest{VolumeId: volumeID})
	require.NoError(t, err)

	servers := serverAddresses(locs)
	_, safe, err := volume_replica.SyncMissedDeletes(context.Background(), syncDialOption, needle.VolumeId(volumeID), collection, servers)
	require.Error(t, err)
	require.Equal(t, servers[1:], safe, "only the replica that missed the delete may be vacuumed")
}

func TestSyncMissedDeletesFromAReadOnlyReplica(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9654), "sync-from-readonly"
	cluster, locs, clients := twoReplicas(t, 9653, collection)
	for _, client := range clients {
		_, err := client.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{
			VolumeId: volumeID, Collection: collection, Replication: "001", Version: uint32(needle.GetCurrentVersion()),
		})
		require.NoError(t, err)
	}
	replicateNeedles(t, cluster, 2, volumeID, []uint64{1, 2})
	req, err := http.NewRequest(http.MethodDelete, cluster.VolumeAdminURL(0)+"/"+framework.NewFileID(volumeID, 2, 0x5c000002)+"?type=replicate", nil)
	require.NoError(t, err)
	resp := framework.DoRequest(t, framework.NewHTTPClient(), req)
	_ = framework.ReadAllAndClose(t, resp)
	require.Equal(t, http.StatusAccepted, resp.StatusCode)
	_, err = clients[0].VolumeMarkReadonly(context.Background(), &volume_server_pb.VolumeMarkReadonlyRequest{VolumeId: volumeID})
	require.NoError(t, err)

	deleted, _, err := volume_replica.SyncMissedDeletes(context.Background(), syncDialOption, needle.VolumeId(volumeID), collection, serverAddresses(locs))
	require.NoError(t, err, "the replica that missed the delete takes it, whatever the other one does")
	require.Equal(t, 1, deleted)
	require.False(t, idxHasNeedle(t, filepath.Join(cluster.VolumeDiskDir(1, 0), fmt.Sprintf("%s_%d.idx", collection, volumeID)), 2))
}

func TestBatchDeleteKeepsANeedleAppendedLater(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9655), "appended-by"
	cluster, _, clients := twoReplicas(t, volumeID, collection)
	replicateNeedles(t, cluster, 1, volumeID, []uint64{1})
	for _, step := range []struct {
		appendedBy uint64
		status     int32
	}{{1, http.StatusNotModified}, {uint64(time.Now().UnixNano()), http.StatusAccepted}} {
		resp, err := clients[0].BatchDelete(context.Background(), &volume_server_pb.BatchDeleteRequest{
			FileIds: []string{framework.NewFileID(volumeID, 1, 0)}, SkipCookieCheck: true, AppendedByNs: step.appendedBy,
		})
		require.NoError(t, err)
		require.Equal(t, step.status, resp.Results[0].Status)
	}
}
