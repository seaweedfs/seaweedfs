package erasure_coding

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/worker/types"
	"github.com/seaweedfs/seaweedfs/weed/worker/types/base"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// fakeEcShardHolder serves the shard set and the layout the deletion gate reads.
type fakeEcShardHolder struct {
	volume_server_pb.UnimplementedVolumeServerServer
	shardIds  []uint32
	blockSize int64
	encodeTs  int64
}

func (f *fakeEcShardHolder) VolumeEcShardsInfo(_ context.Context, req *volume_server_pb.VolumeEcShardsInfoRequest) (*volume_server_pb.VolumeEcShardsInfoResponse, error) {
	resp := &volume_server_pb.VolumeEcShardsInfoResponse{
		EcShardConfig: &volume_server_pb.EcShardConfig{
			DataShards:   erasure_coding.DataShardsCount,
			ParityShards: erasure_coding.ParityShardsCount,
			BlockSize:    f.blockSize,
			EncodeTsNs:   f.encodeTs,
		},
	}
	for _, id := range f.shardIds {
		resp.EcShardInfos = append(resp.EcShardInfos, &volume_server_pb.EcShardInfo{VolumeId: req.VolumeId, ShardId: id})
	}
	return resp, nil
}

// The gate has to judge the ratio the shards were encoded in. A job that asks
// for 6+3 is planned for shard ids 0..8 while this path encodes 10+4, so gating
// on the request calls those nine a complete set and deletes the source, leaving
// a shard set no rebuild can reconstruct from.
func TestDeleteGateJudgesEncodedRatio(t *testing.T) {
	const blockSize = int64(1024 * 1024)
	encodeTs := time.Now().UnixNano()
	encoded := [2]int{erasure_coding.DataShardsCount, erasure_coding.ParityShardsCount}

	for _, tc := range []struct {
		name      string
		requested [2]int32
		encoded   [2]int
		shardIds  []uint32
		wantErr   string
	}{
		{
			name:      "requested below encoded, only the planned shards distributed",
			requested: [2]int32{6, 3},
			encoded:   encoded,
			shardIds:  shardRange(0, 9),
			wantErr:   "9/14 shards present, need 10",
		},
		{
			name:      "requested below encoded, full encoded set distributed",
			requested: [2]int32{6, 3},
			encoded:   encoded,
			shardIds:  shardRange(0, 14),
		},
		{
			name:      "ratios agree, full set",
			requested: [2]int32{erasure_coding.DataShardsCount, erasure_coding.ParityShardsCount},
			encoded:   encoded,
			shardIds:  shardRange(0, 14),
		},
		{
			name:      "ratios agree, degraded but recoverable",
			requested: [2]int32{erasure_coding.DataShardsCount, erasure_coding.ParityShardsCount},
			encoded:   encoded,
			shardIds:  shardRange(0, 10),
		},
		{
			name:      "ratios agree, below the reconstruct threshold",
			requested: [2]int32{erasure_coding.DataShardsCount, erasure_coding.ParityShardsCount},
			encoded:   encoded,
			shardIds:  shardRange(0, 9),
			wantErr:   "9/14 shards present, need 10",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			holder := &fakeEcShardHolder{shardIds: tc.shardIds, blockSize: blockSize, encodeTs: encodeTs}
			lis, port := listenLoopback(t)
			grpcServer := grpc.NewServer()
			volume_server_pb.RegisterVolumeServerServer(grpcServer, holder)
			go grpcServer.Serve(lis)
			t.Cleanup(grpcServer.Stop)
			node := string(pb.NewServerAddressFromLocation(&master_pb.Location{
				Url: fmt.Sprintf("127.0.0.1:%d", port), GrpcPort: uint32(port),
			}))

			task := &ErasureCodingTask{
				BaseTask:            base.NewBaseTask("delete-gate", types.TaskTypeErasureCoding),
				volumeID:            9600,
				dataShards:          tc.requested[0],
				parityShards:        tc.requested[1],
				encodedDataShards:   tc.encoded[0],
				encodedParityShards: tc.encoded[1],
				encodedBlockSize:    blockSize,
				grpcDialOption:      grpc.WithTransportCredentials(insecure.NewCredentials()),
				shardAssignment:     map[string][]string{node: {"ec00"}},
			}

			err := task.verifyEcShardsBeforeDelete(context.Background())
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}
