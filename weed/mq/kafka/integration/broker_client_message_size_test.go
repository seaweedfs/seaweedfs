package integration

import (
	"context"
	"net"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc"
)

func TestBrokerClientFetchesMessageAboveGrpcDefault(t *testing.T) {
	const size = 6 << 20
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer(grpc.MaxSendMsgSize(pb.Max_Message_Size))
	mq_pb.RegisterSeaweedMessagingServer(server, &publishBroker{
		addr: listener.Addr().String(),
		fetch: func(*mq_pb.FetchMessageRequest) *mq_pb.FetchMessageResponse {
			return &mq_pb.FetchMessageResponse{HighWaterMark: 1, Messages: []*mq_pb.DataMessage{{Value: make([]byte, size)}}}
		},
	})
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	bc, err := NewBrokerClientWithFilerAccessor(newBrokerDirectory([]string{listener.Addr().String()}), nil)
	if err != nil {
		t.Fatalf("broker client: %v", err)
	}
	defer bc.Close()
	records, err := bc.FetchMessagesStateless(context.Background(), "events", 0, 0, 1, "group", "consumer")
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(records) != 1 || len(records[0].Value) != size {
		t.Fatalf("got %d records, want one of %d bytes", len(records), size)
	}
}
