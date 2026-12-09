package erasure_coding

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/test/volume_server/matrix"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/worker_pb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// A job that asks for 6+3 plans shard ids 0..8, but this path encodes 10+4 and
// distributes only the planned nine. The deletion gate has to judge that encode:
// gated on the requested 6/9 the nine look like a complete set, the source volume
// is deleted, and the volume is left holding 9 shards of a 10+4 encode that no
// rebuild can reconstruct from.
func TestEcEncodeRequestedRatioBelowEncodedKeepsSource(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	cluster := framework.StartMultiVolumeClusterWithDisks(t, matrix.P1(), 3, 2)
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())

	const (
		volumeID   = uint32(9600)
		collection = "ec-ratio"
	)
	conn, client := framework.DialVolumeServer(t, cluster.VolumeGRPCAddress(0))
	defer conn.Close()
	framework.AllocateVolume(t, client, volumeID, collection)

	httpClient := framework.NewHTTPClient()
	payloads := make(map[string][]byte, 8)
	for i := 0; i < 8; i++ {
		fid := framework.NewFileID(volumeID, uint64(960000+i), 0x9600CA00+uint32(i))
		payload := make([]byte, 4096)
		for j := range payload {
			payload[j] = byte(i + 1)
		}
		resp := framework.UploadBytes(t, httpClient, cluster.VolumeAdminURL(0), fid, payload)
		_ = framework.ReadAllAndClose(t, resp)
		require.Equal(t, http.StatusCreated, resp.StatusCode)
		payloads[fid] = payload
	}

	// What a 6+3 request plans: nine shard ids over the disks of three servers.
	targets := []*worker_pb.TaskTarget{
		{Node: serverAddress(cluster, 0), DiskId: 0, ShardIds: shardRange(0, 2)},
		{Node: serverAddress(cluster, 0), DiskId: 1, ShardIds: shardRange(2, 4)},
		{Node: serverAddress(cluster, 1), DiskId: 0, ShardIds: shardRange(4, 6)},
		{Node: serverAddress(cluster, 1), DiskId: 1, ShardIds: shardRange(6, 8)},
		{Node: serverAddress(cluster, 2), DiskId: 0, ShardIds: shardRange(8, 9)},
	}
	task := NewErasureCodingTask("ec-ratio", serverAddress(cluster, 0), volumeID, collection, dialOption)
	params := &worker_pb.TaskParams{
		VolumeId:   volumeID,
		Collection: collection,
		Sources:    []*worker_pb.TaskSource{{Node: serverAddress(cluster, 0), VolumeId: volumeID}},
		Targets:    targets,
		TaskParams: &worker_pb.TaskParams_ErasureCodingParams{
			ErasureCodingParams: &worker_pb.ErasureCodingTaskParams{
				DataShards:   6,
				ParityShards: 3,
				WorkingDir:   t.TempDir(),
			},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	err := task.Execute(ctx, params)
	if err == nil {
		// A build that hands the job's ratio to the encoder encodes 6+3, so the
		// nine planned shards are the whole set and deleting the source was right.
		// Read that ratio off the layout the holder serves, which the encoder
		// wrote into the .vif and the bitrot sidecar. The task's own recorded
		// counts are what a regression in the gate would rewrite, so they cannot
		// be the evidence for skipping the assertions below.
		info, infoErr := client.VolumeEcShardsInfo(ctx, &volume_server_pb.VolumeEcShardsInfoRequest{VolumeId: volumeID})
		require.NoError(t, infoErr)
		require.NotNil(t, info.EcShardConfig)
		require.Equal(t, uint32(6), info.EcShardConfig.DataShards,
			"the source was deleted, so the holders must serve the requested 6+3")
		require.Equal(t, uint32(3), info.EcShardConfig.ParityShards,
			"the source was deleted, so the holders must serve the requested 6+3")
		t.Skipf("this build encodes the requested 6+3, so the nine planned shards are the full set")
	}
	require.ErrorContains(t, err, "9/14 shards present, need 10",
		"the gate must judge the 10+4 encode, not the 6+3 request")

	for fid, want := range payloads {
		resp := framework.ReadBytes(t, httpClient, cluster.VolumeAdminURL(0), fid)
		body := framework.ReadAllAndClose(t, resp)
		require.Equal(t, http.StatusOK, resp.StatusCode, "source volume must survive the gate")
		require.Equal(t, want, body, "source volume must still serve the bytes it held")
	}
}
