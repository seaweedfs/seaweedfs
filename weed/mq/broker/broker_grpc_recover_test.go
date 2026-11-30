package broker

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBrokerRpcPanicBecomesError(t *testing.T) {
	_, err := recoverUnary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/test/Unary"},
		func(ctx context.Context, req any) (any, error) {
			var p *mq_pb.BrokerPartitionAssignment
			return p.LeaderBroker, nil
		})
	require.Error(t, err)
	assert.Equal(t, codes.Internal, status.Code(err))

	err = recoverStream(nil, nil, &grpc.StreamServerInfo{FullMethod: "/test/Stream"},
		func(srv any, stream grpc.ServerStream) error {
			panic("boom")
		})
	assert.Equal(t, codes.Internal, status.Code(err))
}
