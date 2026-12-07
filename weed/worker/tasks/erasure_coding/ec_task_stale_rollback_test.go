package erasure_coding

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/test/volume_server/matrix"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/worker_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// A timed-out encode attempt keeps running after the admin cancels it, and a
// later job re-encodes the same volume with a newer generation. When the stale
// attempt then fails and rolls back, its teardown must not wipe the newer
// job's shards: the newer job may already have deleted the source volume, so
// those shards can be the only copy of the data.
func TestRollbackDistributeKeepsNewerGenerationShards(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	clusterHarness := framework.StartVolumeCluster(t, matrix.P1())
	conn, grpcClient := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress())
	defer conn.Close()

	const (
		volumeID   = uint32(94785)
		collection = "ec-stale-rollback"
	)

	framework.AllocateVolume(t, grpcClient, volumeID, collection)

	httpClient := framework.NewHTTPClient()
	fid := framework.NewFileID(volumeID, 9478500, 0x9478F00D)
	upResp := framework.UploadBytes(t, httpClient, clusterHarness.VolumeAdminURL(), fid,
		[]byte("payload-for-stale-rollback"))
	_ = framework.ReadAllAndClose(t, upResp)
	require.Equal(t, http.StatusCreated, upResp.StatusCode)

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	// The newer job's shards: generated now, so their generation is newer
	// than the stale attempt's, and mounted on the destination.
	_, err := grpcClient.VolumeEcShardsGenerate(ctx, &volume_server_pb.VolumeEcShardsGenerateRequest{
		VolumeId: volumeID, Collection: collection,
	})
	require.NoError(t, err)
	mounted := []uint32{0, 1, 2, 3}
	_, err = grpcClient.VolumeEcShardsMount(ctx, &volume_server_pb.VolumeEcShardsMountRequest{
		VolumeId: volumeID, Collection: collection,
		ShardIds: mounted,
	})
	require.NoError(t, err)
	before, err := grpcClient.VolumeEcShardsInfo(ctx, &volume_server_pb.VolumeEcShardsInfoRequest{VolumeId: volumeID})
	require.NoError(t, err)
	newerGen := before.GetEcShardConfig().GetEncodeTsNs()
	require.NotZero(t, newerGen)
	// The newer job marked the source readonly before encoding it.
	_, err = grpcClient.VolumeMarkReadonly(ctx, &volume_server_pb.VolumeMarkReadonlyRequest{VolumeId: volumeID})
	require.NoError(t, err)

	// The stale attempt, dispatched an hour earlier with an older generation.
	stale := NewErasureCodingTask(
		"stale-attempt",
		clusterHarness.VolumeServerAddress(),
		volumeID,
		collection,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	stale.encodeTsNs = newerGen - int64(time.Hour)
	stale.targets = []*worker_pb.TaskTarget{
		{Node: clusterHarness.VolumeServerAddress(), VolumeId: volumeID, ShardIds: []uint32{0}},
	}
	stale.readonlyReplicas = []pb.ServerAddress{pb.ServerAddress(clusterHarness.VolumeServerAddress())}

	stale.rollbackDistribute(ctx)

	after, err := grpcClient.VolumeEcShardsInfo(ctx, &volume_server_pb.VolumeEcShardsInfoRequest{VolumeId: volumeID})
	require.NoError(t, err, "a stale attempt's rollback must not tear down a newer generation's shards")
	require.Equal(t, newerGen, after.GetEcShardConfig().GetEncodeTsNs())
	require.Len(t, after.GetEcShardInfos(), len(mounted), "every newer-generation shard must stay mounted")

	// The source belongs to the newer encode now; the stale rollback must not
	// make it writable behind that encode's back.
	status, err := grpcClient.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: volumeID})
	require.NoError(t, err)
	require.True(t, status.GetIsReadOnly(), "a stale rollback must leave the newer encode's source readonly")
}

// The fenced rollback still removes the attempt's own shards: a rollback must
// tear down shards of its own generation (and of older ones) so a terminally
// failed encode leaves no orphans.
func TestRollbackDistributeClearsOwnGenerationShards(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	clusterHarness := framework.StartVolumeCluster(t, matrix.P1())
	conn, grpcClient := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress())
	defer conn.Close()

	const (
		volumeID   = uint32(94786)
		collection = "ec-own-rollback"
	)

	framework.AllocateVolume(t, grpcClient, volumeID, collection)

	httpClient := framework.NewHTTPClient()
	fid := framework.NewFileID(volumeID, 9478600, 0x9478CAFE)
	upResp := framework.UploadBytes(t, httpClient, clusterHarness.VolumeAdminURL(), fid,
		[]byte("payload-for-own-rollback"))
	_ = framework.ReadAllAndClose(t, upResp)
	require.Equal(t, http.StatusCreated, upResp.StatusCode)

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	_, err := grpcClient.VolumeEcShardsGenerate(ctx, &volume_server_pb.VolumeEcShardsGenerateRequest{
		VolumeId: volumeID, Collection: collection,
	})
	require.NoError(t, err)
	_, err = grpcClient.VolumeEcShardsMount(ctx, &volume_server_pb.VolumeEcShardsMountRequest{
		VolumeId: volumeID, Collection: collection,
		ShardIds: []uint32{0, 1, 2, 3},
	})
	require.NoError(t, err)
	info, err := grpcClient.VolumeEcShardsInfo(ctx, &volume_server_pb.VolumeEcShardsInfoRequest{VolumeId: volumeID})
	require.NoError(t, err)

	task := NewErasureCodingTask(
		"own-attempt",
		clusterHarness.VolumeServerAddress(),
		volumeID,
		collection,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	// These are the attempt's own shards: same generation.
	task.encodeTsNs = info.GetEcShardConfig().GetEncodeTsNs()
	task.targets = []*worker_pb.TaskTarget{
		{Node: clusterHarness.VolumeServerAddress(), VolumeId: volumeID, ShardIds: []uint32{0}},
	}
	task.readonlyReplicas = []pb.ServerAddress{pb.ServerAddress(clusterHarness.VolumeServerAddress())}
	_, err = grpcClient.VolumeMarkReadonly(ctx, &volume_server_pb.VolumeMarkReadonlyRequest{VolumeId: volumeID})
	require.NoError(t, err)

	task.rollbackDistribute(ctx)

	_, infoErr := grpcClient.VolumeEcShardsInfo(ctx, &volume_server_pb.VolumeEcShardsInfoRequest{VolumeId: volumeID})
	require.Error(t, infoErr, "rollback must tear down its own generation's shards")
	status, statusErr := grpcClient.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: volumeID})
	require.NoError(t, statusErr, "rollback must leave the source volume intact")
	// No shard is left anywhere, so the rollback restores the source.
	require.False(t, status.GetIsReadOnly(), "rollback must make the source writable once no EC shards remain")
}

// Shards of unknown generation (0) are kept by the fenced teardown, as they
// may be a newer encode's in-flight shards. They can also be this attempt's
// own, for example on a destination that restarted mid-transfer, before the
// .vif arrived, and mounted what it had received. While they are served, the source must stay readonly,
// or it would accept writes those shards do not have.
func TestRollbackDistributeLeavesSourceReadonlyBesideUnknownGenerationShards(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	// The Go volume server's on-disk layout is needed to corrupt the .vif.
	clusterHarness := framework.StartSingleVolumeCluster(t, matrix.P1())
	conn, grpcClient := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress())
	defer conn.Close()

	const (
		volumeID   = uint32(94788)
		collection = "ec-unknown-gen-rollback"
	)
	framework.AllocateVolume(t, grpcClient, volumeID, collection)

	httpClient := framework.NewHTTPClient()
	fid := framework.NewFileID(volumeID, 9478800, 0x9478BEEF)
	upResp := framework.UploadBytes(t, httpClient, clusterHarness.VolumeAdminURL(), fid,
		[]byte("payload-for-unknown-generation-rollback"))
	_ = framework.ReadAllAndClose(t, upResp)
	require.Equal(t, http.StatusCreated, upResp.StatusCode)

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	_, err := grpcClient.VolumeEcShardsGenerate(ctx, &volume_server_pb.VolumeEcShardsGenerateRequest{
		VolumeId: volumeID, Collection: collection,
	})
	require.NoError(t, err)
	// The .vif never arrived, as on a destination that restarted mid-transfer:
	// the shards mount with generation 0.
	vif := erasure_coding.EcShardFileName(collection, filepath.Join(clusterHarness.BaseDir(), "volume"), int(volumeID)) + ".vif"
	require.FileExists(t, vif)
	require.NoError(t, os.Remove(vif))
	mounted := []uint32{0, 1, 2, 3}
	_, err = grpcClient.VolumeEcShardsMount(ctx, &volume_server_pb.VolumeEcShardsMountRequest{
		VolumeId: volumeID, Collection: collection, ShardIds: mounted,
	})
	require.NoError(t, err)
	info, err := grpcClient.VolumeEcShardsInfo(ctx, &volume_server_pb.VolumeEcShardsInfoRequest{VolumeId: volumeID})
	require.NoError(t, err)
	require.Zero(t, info.GetEcShardConfig().GetEncodeTsNs(), "shards without a .vif mount with generation 0")
	_, err = grpcClient.VolumeMarkReadonly(ctx, &volume_server_pb.VolumeMarkReadonlyRequest{VolumeId: volumeID})
	require.NoError(t, err)

	task := NewErasureCodingTask(
		"unknown-gen-attempt",
		clusterHarness.VolumeServerAddress(),
		volumeID,
		collection,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	// The attempt stamped its generation, but these shards never learned it.
	task.encodeTsNs = time.Now().UnixNano()
	task.targets = []*worker_pb.TaskTarget{
		{Node: clusterHarness.VolumeServerAddress(), VolumeId: volumeID, ShardIds: []uint32{0}},
	}
	task.readonlyReplicas = []pb.ServerAddress{pb.ServerAddress(clusterHarness.VolumeServerAddress())}

	task.rollbackDistribute(ctx)

	after, err := grpcClient.VolumeEcShardsInfo(ctx, &volume_server_pb.VolumeEcShardsInfoRequest{VolumeId: volumeID})
	require.NoError(t, err, "the fenced teardown keeps shards of unknown generation")
	require.Len(t, after.GetEcShardInfos(), len(mounted))
	status, err := grpcClient.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: volumeID})
	require.NoError(t, err)
	require.True(t, status.GetIsReadOnly(), "the source must stay readonly while shards of unknown generation are served")
}

// Unmounted shards whose .vif never arrived survive the fenced teardown, and a
// restart would mount them. A live attempt's rollback must clear them before it
// makes the source writable again.
func TestRollbackDistributeClearsUnmountedShardsWithoutVif(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	clusterHarness := framework.StartSingleVolumeCluster(t, matrix.P1())
	conn, grpcClient := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress())
	defer conn.Close()

	const (
		volumeID   = uint32(94789)
		collection = "ec-unmounted-rollback"
	)
	framework.AllocateVolume(t, grpcClient, volumeID, collection)

	httpClient := framework.NewHTTPClient()
	fid := framework.NewFileID(volumeID, 9478900, 0x9478F00D)
	upResp := framework.UploadBytes(t, httpClient, clusterHarness.VolumeAdminURL(), fid,
		[]byte("payload-for-unmounted-rollback"))
	_ = framework.ReadAllAndClose(t, upResp)
	require.Equal(t, http.StatusCreated, upResp.StatusCode)

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	_, err := grpcClient.VolumeEcShardsGenerate(ctx, &volume_server_pb.VolumeEcShardsGenerateRequest{
		VolumeId: volumeID, Collection: collection,
	})
	require.NoError(t, err)
	base := erasure_coding.EcShardFileName(collection, filepath.Join(clusterHarness.BaseDir(), "volume"), int(volumeID))
	require.NoError(t, os.Remove(base+".vif"))
	require.FileExists(t, base+".ecx")
	_, err = grpcClient.VolumeMarkReadonly(ctx, &volume_server_pb.VolumeMarkReadonlyRequest{VolumeId: volumeID})
	require.NoError(t, err)

	task := NewErasureCodingTask(
		"unmounted-attempt",
		clusterHarness.VolumeServerAddress(),
		volumeID,
		collection,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	task.encodeTsNs = time.Now().UnixNano()
	task.targets = []*worker_pb.TaskTarget{
		{Node: clusterHarness.VolumeServerAddress(), VolumeId: volumeID, ShardIds: []uint32{0}},
	}
	task.readonlyReplicas = []pb.ServerAddress{pb.ServerAddress(clusterHarness.VolumeServerAddress())}

	task.rollbackDistribute(ctx)

	require.NoFileExists(t, base+".ecx", "a restart would mount the leftover shards")
	require.NoFileExists(t, base+".ec00")
	status, err := grpcClient.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: volumeID})
	require.NoError(t, err)
	require.False(t, status.GetIsReadOnly(), "no EC shards remain, so the rollback restores the source")
}

// A node whose shard inventory cannot be read does not count as holding no
// shards: the rollback must then leave the source readonly.
func TestRemainingEcShardHolderReportsUnreachableNode(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	require.NoError(t, l.Close())

	task := NewErasureCodingTask("unreachable", "", 94789, "c",
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	holder, err := task.remainingEcShardHolder(ctx, []string{fmt.Sprintf("127.0.0.1:%d.%d", port, port)})
	require.Error(t, err)
	require.Empty(t, holder)
}

// A cancelled attempt must not mark the source writable: the admin may already
// have dispatched a newer encode that marked it readonly and is copying it.
// A live attempt still restores it.
func TestRollbackReadonlyLeavesSourceReadonlyWhenCancelled(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	clusterHarness := framework.StartVolumeCluster(t, matrix.P1())
	conn, grpcClient := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress())
	defer conn.Close()

	const (
		volumeID   = uint32(94787)
		collection = "ec-cancelled-rollback"
	)
	framework.AllocateVolume(t, grpcClient, volumeID, collection)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	newTask := func() *ErasureCodingTask {
		task := NewErasureCodingTask(
			"readonly-rollback",
			clusterHarness.VolumeServerAddress(),
			volumeID,
			collection,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		task.readonlyReplicas = []pb.ServerAddress{pb.ServerAddress(clusterHarness.VolumeServerAddress())}
		return task
	}
	readonly := func() bool {
		status, err := grpcClient.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: volumeID})
		require.NoError(t, err)
		return status.GetIsReadOnly()
	}

	_, err := grpcClient.VolumeMarkReadonly(ctx, &volume_server_pb.VolumeMarkReadonlyRequest{VolumeId: volumeID})
	require.NoError(t, err)

	cancelledCtx, cancelAttempt := context.WithCancel(ctx)
	cancelAttempt()
	newTask().rollbackReadonly(cancelledCtx)
	require.True(t, readonly(), "a cancelled attempt must leave the source readonly")

	newTask().rollbackReadonly(ctx)
	require.False(t, readonly(), "a live attempt must restore the source to writable")
}
