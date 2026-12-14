package volume_replica_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/test/volume_server/matrix"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/idx"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_replica"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var syncDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())

func TestSyncAndSelectBestReplicaFailsWhenANeedleCannotBeCopied(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9630), "sync-readonly"
	cluster, locs, clients := twoReplicas(t, volumeID, collection)
	httpClient := framework.NewHTTPClient()
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(0), volumeID, []uint64{1, 2, 3})
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(1), volumeID, []uint64{1, 4})
	_, err := clients[0].VolumeMarkReadonly(context.Background(), &volume_server_pb.VolumeMarkReadonlyRequest{VolumeId: volumeID})
	require.NoError(t, err)

	_, err = volume_replica.SyncAndSelectBestReplica(syncDialOption, needle.VolumeId(volumeID), collection, locs, "", "", true, &bytes.Buffer{})
	require.Error(t, err, "the largest replica is read-only, so needle 4, held only by the other replica, cannot join it")
	require.Contains(t, err.Error(), "copy needle 4")

	base := fmt.Sprintf("%s_%d.idx", collection, volumeID)
	require.False(t, idxHasNeedle(t, filepath.Join(cluster.VolumeDiskDir(0, 0), base), 4))
	require.True(t, idxHasNeedle(t, filepath.Join(cluster.VolumeDiskDir(1, 0), base), 4))
}

func TestSyncAndSelectBestReplicaComparesReplicasWithEqualFileCounts(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9631), "sync-equal-count"
	cluster, locs, _ := twoReplicas(t, volumeID, collection)
	httpClient := framework.NewHTTPClient()
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(0), volumeID, []uint64{1, 2, 3})
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(1), volumeID, []uint64{1, 2, 4})

	got, err := volume_replica.SyncAndSelectBestReplica(syncDialOption, needle.VolumeId(volumeID), collection, locs, "", "", true, &bytes.Buffer{})
	require.NoError(t, err)

	chosen := -1
	for i, loc := range locs {
		if loc.Url == got.Url {
			chosen = i
		}
	}
	require.NotEqual(t, -1, chosen)
	chosenIdx := filepath.Join(cluster.VolumeDiskDir(chosen, 0), fmt.Sprintf("%s_%d.idx", collection, volumeID))
	require.True(t, idxHasNeedle(t, chosenIdx, 3), "the chosen replica must hold both replicas' needles")
	require.True(t, idxHasNeedle(t, chosenIdx, 4), "the chosen replica must hold both replicas' needles")
}

func TestSyncAndSelectBestReplicaFailsWhenAReplicaIsUnreachable(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9632), "sync-unreachable"
	cluster, locs, _ := twoReplicas(t, volumeID, collection)
	httpClient := framework.NewHTTPClient()
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(0), volumeID, []uint64{1, 2})
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(1), volumeID, []uint64{1, 2})

	unreachable := wdclient.Location{Url: closedAddress}
	_, err := volume_replica.SyncAndSelectBestReplica(syncDialOption, needle.VolumeId(volumeID), collection, append(locs, unreachable), "", "", true, &bytes.Buffer{})
	require.Error(t, err, "a replica that cannot be compared may hold needles the others lack")
	require.Contains(t, err.Error(), unreachable.Url)
}

func TestSyncAndSelectBestReplicaRefusesNeedlesAVacuumMayHaveErased(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9633), "sync-vacuumed"
	cluster, locs, clients := twoReplicas(t, volumeID, collection)
	httpClient := framework.NewHTTPClient()
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(0), volumeID, []uint64{1, 2, 3, 4, 5})
	deleteNeedles(t, httpClient, cluster.VolumeAdminURL(0), volumeID, []uint64{2})
	vacuum(t, clients[0], volumeID)
	// the second replica missed the delete of needle 2
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(1), volumeID, []uint64{1, 2})

	_, err := volume_replica.SyncAndSelectBestReplica(syncDialOption, needle.VolumeId(volumeID), collection, locs, "", "", true, &bytes.Buffer{})
	require.Error(t, err, "the vacuum erased the first replica's row for needle 2, so it may be a delete as well as a missed write")
	require.Contains(t, err.Error(), "may have deleted before a vacuum")
	require.False(t, idxHasNeedle(t, filepath.Join(cluster.VolumeDiskDir(0, 0), fmt.Sprintf("%s_%d.idx", collection, volumeID)), 2), "a deleted needle must not come back")
}

func TestSyncAndSelectBestReplicaCopiesNeedlesNewerThanTheVacuum(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9634), "sync-after-vacuum"
	cluster, locs, clients := twoReplicas(t, volumeID, collection)
	httpClient := framework.NewHTTPClient()
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(0), volumeID, []uint64{1, 2, 3, 4, 5})
	deleteNeedles(t, httpClient, cluster.VolumeAdminURL(0), volumeID, []uint64{2})
	vacuum(t, clients[0], volumeID)
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(1), volumeID, []uint64{1, 9})

	got, err := volume_replica.SyncAndSelectBestReplica(syncDialOption, needle.VolumeId(volumeID), collection, locs, "", "", true, &bytes.Buffer{})
	require.NoError(t, err, "needle 9 is newer than anything the vacuum could have erased, so it is a write the first replica missed")
	require.Equal(t, locs[0].Url, got.Url)
	require.True(t, idxHasNeedle(t, filepath.Join(cluster.VolumeDiskDir(0, 0), fmt.Sprintf("%s_%d.idx", collection, volumeID)), 9))
}

func TestSyncAndSelectBestReplicaWithoutApplyCopiesNothing(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9635), "sync-dry-run"
	cluster, locs, clients := twoReplicas(t, volumeID, collection)
	httpClient := framework.NewHTTPClient()
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(0), volumeID, []uint64{1, 2, 3})
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(1), volumeID, []uint64{1, 2, 4})
	firstIdx := filepath.Join(cluster.VolumeDiskDir(0, 0), fmt.Sprintf("%s_%d.idx", collection, volumeID))

	var out bytes.Buffer
	got, err := volume_replica.SyncAndSelectBestReplica(syncDialOption, needle.VolumeId(volumeID), collection, locs, "", "", false, &out)
	require.NoError(t, err)
	require.Equal(t, locs[0].Url, got.Url)
	require.Contains(t, out.String(), "would copy 1 entries")
	require.False(t, idxHasNeedle(t, firstIdx, 4), "a run without apply must not write")

	_, err = clients[0].VolumeMarkReadonly(context.Background(), &volume_server_pb.VolumeMarkReadonlyRequest{VolumeId: volumeID})
	require.NoError(t, err)
	_, err = volume_replica.SyncAndSelectBestReplica(syncDialOption, needle.VolumeId(volumeID), collection, locs, "", "", false, &bytes.Buffer{})
	require.Error(t, err, "without apply the sync still reports that the read-only replica would refuse the copy")
	require.Contains(t, err.Error(), "read-only")
	require.False(t, idxHasNeedle(t, firstIdx, 4))
}

func TestSyncAndSelectBestReplicaKeepsADeleteTheOtherReplicaMissed(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9636), "sync-missed-delete"
	cluster, locs, _ := twoReplicas(t, volumeID, collection)
	httpClient := framework.NewHTTPClient()
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(0), volumeID, []uint64{1, 2, 3})
	deleteNeedles(t, httpClient, cluster.VolumeAdminURL(0), volumeID, []uint64{2})
	// the second replica missed the delete of needle 2
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(1), volumeID, []uint64{1, 2})

	got, err := volume_replica.SyncAndSelectBestReplica(syncDialOption, needle.VolumeId(volumeID), collection, locs, "", "", true, &bytes.Buffer{})
	require.NoError(t, err)
	require.Equal(t, locs[0].Url, got.Url)
	require.False(t, idxHasNeedle(t, filepath.Join(cluster.VolumeDiskDir(0, 0), fmt.Sprintf("%s_%d.idx", collection, volumeID)), 2), "the tombstone must keep the deleted needle out")
}

func TestSyncAndSelectBestReplicaMergesEveryOtherReplica(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9637), "sync-three"
	cluster, locs, _ := replicas(t, 3, volumeID, collection)
	httpClient := framework.NewHTTPClient()
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(0), volumeID, []uint64{1, 2, 3, 4})
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(1), volumeID, []uint64{1, 5})
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(2), volumeID, []uint64{1, 6})

	got, err := volume_replica.SyncAndSelectBestReplica(syncDialOption, needle.VolumeId(volumeID), collection, locs, "", "", true, &bytes.Buffer{})
	require.NoError(t, err)
	require.Equal(t, locs[0].Url, got.Url)
	firstIdx := filepath.Join(cluster.VolumeDiskDir(0, 0), fmt.Sprintf("%s_%d.idx", collection, volumeID))
	require.True(t, idxHasNeedle(t, firstIdx, 5))
	require.True(t, idxHasNeedle(t, firstIdx, 6))
}

func TestSyncAndSelectBestReplicaReconcilesIntoTheNamedReplica(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9638), "sync-into"
	cluster, locs, _ := twoReplicas(t, volumeID, collection)
	httpClient := framework.NewHTTPClient()
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(0), volumeID, []uint64{1, 2, 3})
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(1), volumeID, []uint64{1, 4})

	got, err := volume_replica.SyncAndSelectBestReplica(syncDialOption, needle.VolumeId(volumeID), collection, locs, "", locs[1].Url, true, &bytes.Buffer{})
	require.NoError(t, err)
	require.Equal(t, locs[1].Url, got.Url, "the named replica receives the union even though it is the smaller one")
	base := fmt.Sprintf("%s_%d.idx", collection, volumeID)
	require.True(t, idxHasNeedle(t, filepath.Join(cluster.VolumeDiskDir(1, 0), base), 2))
	require.True(t, idxHasNeedle(t, filepath.Join(cluster.VolumeDiskDir(1, 0), base), 3))
	require.False(t, idxHasNeedle(t, filepath.Join(cluster.VolumeDiskDir(0, 0), base), 4), "only the named replica is written")
}

func TestSyncAndSelectBestReplicaKeepsNeedlesTheNamedReplicaMayHaveDeleted(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9639), "sync-into-vacuumed"
	cluster, locs, clients := twoReplicas(t, volumeID, collection)
	httpClient := framework.NewHTTPClient()
	// the named replica deleted needle 2 and was vacuumed; the other missed the delete
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(1), volumeID, []uint64{1, 2, 3})
	deleteNeedles(t, httpClient, cluster.VolumeAdminURL(1), volumeID, []uint64{2})
	vacuum(t, clients[1], volumeID)
	uploadNeedles(t, httpClient, cluster.VolumeAdminURL(0), volumeID, []uint64{1, 2})

	_, err := volume_replica.SyncAndSelectBestReplica(syncDialOption, needle.VolumeId(volumeID), collection, locs, "", locs[1].Url, true, &bytes.Buffer{})
	require.Error(t, err, "needle 2 may be a delete as well as a missed write, so the other replica must not be dropped")
	require.Contains(t, err.Error(), "may have deleted before a vacuum")
	require.False(t, idxHasNeedle(t, filepath.Join(cluster.VolumeDiskDir(1, 0), fmt.Sprintf("%s_%d.idx", collection, volumeID)), 2), "a deleted needle must not come back")
}

func TestSyncAndSelectBestReplicaNeedsAReplicaOnTheNamedServer(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	const volumeID, collection = uint32(9640), "sync-into-absent"
	cluster, locs, _ := twoReplicas(t, volumeID, collection)
	uploadNeedles(t, framework.NewHTTPClient(), cluster.VolumeAdminURL(0), volumeID, []uint64{1})

	_, err := volume_replica.SyncAndSelectBestReplica(syncDialOption, needle.VolumeId(volumeID), collection, locs, "", closedAddress, true, &bytes.Buffer{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "has no replica on "+closedAddress)
}

// twoReplicas starts two volume servers that each hold an empty, unreplicated
// copy of volumeID, so a write to one server does not reach the other.
func twoReplicas(t *testing.T, volumeID uint32, collection string) (*framework.MultiVolumeCluster, []wdclient.Location, []volume_server_pb.VolumeServerClient) {
	t.Helper()
	return replicas(t, 2, volumeID, collection)
}

func replicas(t *testing.T, count int, volumeID uint32, collection string) (*framework.MultiVolumeCluster, []wdclient.Location, []volume_server_pb.VolumeServerClient) {
	t.Helper()
	cluster := framework.StartMultiVolumeCluster(t, matrix.P1(), count)
	var locs []wdclient.Location
	var clients []volume_server_pb.VolumeServerClient
	for i := 0; i < count; i++ {
		conn, client := framework.DialVolumeServer(t, cluster.VolumeGRPCAddress(i))
		t.Cleanup(func() { conn.Close() })
		framework.AllocateVolume(t, client, volumeID, collection)
		_, grpcPort, err := net.SplitHostPort(cluster.VolumeGRPCAddress(i))
		require.NoError(t, err)
		locs = append(locs, wdclient.Location{Url: cluster.VolumeAdminAddress(i) + "." + grpcPort})
		clients = append(clients, client)
	}
	return cluster, locs, clients
}

// closedAddress is an ip:httpPort.grpcPort address nothing listens on.
const closedAddress = "127.0.0.1:1.1"

func uploadNeedles(t *testing.T, client *http.Client, volumeURL string, volumeID uint32, ids []uint64) {
	t.Helper()
	for _, id := range ids {
		fid := framework.NewFileID(volumeID, id, 0x5c000000+uint32(id))
		resp := framework.UploadBytes(t, client, volumeURL, fid, []byte(fmt.Sprintf("payload-%d", id)))
		_ = framework.ReadAllAndClose(t, resp)
		require.Equal(t, http.StatusCreated, resp.StatusCode)
	}
}

func deleteNeedles(t *testing.T, client *http.Client, volumeURL string, volumeID uint32, ids []uint64) {
	t.Helper()
	for _, id := range ids {
		req, err := http.NewRequest(http.MethodDelete, volumeURL+"/"+framework.NewFileID(volumeID, id, 0x5c000000+uint32(id)), nil)
		require.NoError(t, err)
		resp := framework.DoRequest(t, client, req)
		_ = framework.ReadAllAndClose(t, resp)
		require.Equal(t, http.StatusAccepted, resp.StatusCode)
	}
}

// vacuum compacts the volume once, which also records the largest needle id
// the vacuum could have erased.
func vacuum(t *testing.T, client volume_server_pb.VolumeServerClient, volumeID uint32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stream, err := client.VacuumVolumeCompact(ctx, &volume_server_pb.VacuumVolumeCompactRequest{VolumeId: volumeID})
	require.NoError(t, err)
	for {
		if _, err = stream.Recv(); err == io.EOF {
			break
		}
		require.NoError(t, err)
	}
	_, err = client.VacuumVolumeCommit(ctx, &volume_server_pb.VacuumVolumeCommitRequest{VolumeId: volumeID})
	require.NoError(t, err)
	_, err = client.VacuumVolumeCleanup(ctx, &volume_server_pb.VacuumVolumeCleanupRequest{VolumeId: volumeID})
	require.NoError(t, err)
}

func idxHasNeedle(t *testing.T, idxPath string, id uint64) bool {
	t.Helper()
	f, err := os.Open(idxPath)
	require.NoError(t, err)
	defer f.Close()
	live := false
	err = idx.WalkIndexFile(f, 0, func(key types.NeedleId, offset types.Offset, size types.Size) error {
		if key == types.NeedleId(id) {
			live = !offset.IsZero() && !size.IsDeleted()
		}
		return nil
	})
	require.NoError(t, err)
	return live
}
