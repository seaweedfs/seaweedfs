package weed_server

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A create or update without an entry gets an error, also on StreamMutateEntry,
// and the filer goes on. A panic in a gRPC handler would end the whole process.
func TestCreateAndUpdateNeedAnEntry(t *testing.T) {
	c := newTwoFilers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, pb.WithFilerClient(false, 0, c.addrA, c.dial, func(client filer_pb.SeaweedFilerClient) error {
		_, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: "/d"})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		_, err = client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: "/d"})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)

		stream, err := client.StreamMutateEntry(ctx)
		require.NoError(t, err)
		for i, req := range []*filer_pb.StreamMutateEntryRequest{
			{Request: &filer_pb.StreamMutateEntryRequest_CreateRequest{CreateRequest: &filer_pb.CreateEntryRequest{}}},
			{Request: &filer_pb.StreamMutateEntryRequest_UpdateRequest{UpdateRequest: &filer_pb.UpdateEntryRequest{}}},
			{Request: &filer_pb.StreamMutateEntryRequest_CreateRequest{CreateRequest: &filer_pb.CreateEntryRequest{
				Directory: "/", Entry: &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}}}},
		} {
			req.RequestId = uint64(i + 1)
			require.NoError(t, stream.Send(req))
			resp, err := stream.Recv()
			require.NoError(t, err)
			require.Equal(t, req.RequestId, resp.RequestId)
			require.True(t, resp.IsLast)
			if i < 2 {
				require.Contains(t, resp.Error, "an entry is required")
			} else {
				require.Empty(t, resp.Error)
			}
		}
		return stream.CloseSend()
	}))
	require.Contains(t, c.store.entries, "/f")
}
