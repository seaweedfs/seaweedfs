package integration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer_client"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// confFiler holds the topic.conf of topic kafka.events.
type confFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	content []byte
}

func (f *confFiler) LookupDirectoryEntry(_ context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if r.Directory != "/topics/kafka/events" || r.Name != filer.TopicConfFile {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{
		Name: r.Name, Content: f.content, Attributes: &filer_pb.FuseAttributes{Crtime: 7},
	}}, nil
}

func TestTopicInfoWithoutABroker(t *testing.T) {
	var conf bytes.Buffer
	if err := filer.ProtoToText(&conf, &mq_pb.ConfigureTopicResponse{
		BrokerPartitionAssignments: make4Assignments(),
	}); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, &confFiler{content: conf.Bytes()})
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	broker, stopBroker := startTopicBroker(t, 4)
	h := newDirectoryTestHandler(t, newBrokerDirectory([]string{broker}))
	waitForPartitions(t, h, 4)
	stopBroker()
	if info, ok := h.GetTopicInfo("events"); ok {
		t.Fatalf("got %+v without a broker or filer", info)
	}

	address := pb.ServerAddress(fmt.Sprintf("127.0.0.1:1.%d", listener.Addr().(*net.TCPAddr).Port))
	h.filerClientAccessor = filer_client.NewFilerClientAccessor([]pb.ServerAddress{address}, grpc.WithTransportCredentials(insecure.NewCredentials()))
	info, ok := h.GetTopicInfo("events")
	if !ok || info.Partitions != 4 || info.CreatedAt != 7e9 {
		t.Fatalf("got %+v, %v from the filer, want 4 partitions created at 7s", info, ok)
	}
	if info, ok := h.GetTopicInfo("missing"); ok {
		t.Fatalf("got %+v for a topic that does not exist", info)
	}
}

func make4Assignments() (assignments []*mq_pb.BrokerPartitionAssignment) {
	for i := 0; i < 4; i++ {
		assignments = append(assignments, &mq_pb.BrokerPartitionAssignment{LeaderBroker: "127.0.0.1:17777"})
	}
	return assignments
}

// The broker that looks partitions up can be gone while the client still has messages for them.
func TestPublishWithoutABrokerIsRetriable(t *testing.T) {
	broker, stopBroker := startTopicBroker(t, 4)
	h := newDirectoryTestHandler(t, newBrokerDirectory([]string{broker}))
	stopBroker()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := h.ProduceRecord(ctx, "events", 0, nil, []byte("v")); !errors.Is(err, ErrNotLeaderOrFollower) {
		t.Fatalf("produce: got %v, want ErrNotLeaderOrFollower", err)
	}
	if _, err := h.ProduceRecordValue(ctx, "events", 0, nil, []byte("v")); !errors.Is(err, ErrNotLeaderOrFollower) {
		t.Fatalf("produce record value: got %v, want ErrNotLeaderOrFollower", err)
	}
	// the topic can still be cached when the partition is looked up
	if _, err := h.brokerClient.PublishRecord(ctx, "events", 0, nil, []byte("v"), 1); !errors.Is(err, ErrNotLeaderOrFollower) {
		t.Fatalf("publish: got %v, want ErrNotLeaderOrFollower", err)
	}
}
