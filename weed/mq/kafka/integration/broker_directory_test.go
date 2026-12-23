package integration

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// topicBroker knows every topic with the given partition count.
type topicBroker struct {
	mq_pb.UnimplementedSeaweedMessagingServer
	partitions int32
}

func (b *topicBroker) TopicExists(context.Context, *mq_pb.TopicExistsRequest) (*mq_pb.TopicExistsResponse, error) {
	return &mq_pb.TopicExistsResponse{Exists: true}, nil
}

func (b *topicBroker) GetTopicConfiguration(context.Context, *mq_pb.GetTopicConfigurationRequest) (*mq_pb.GetTopicConfigurationResponse, error) {
	return &mq_pb.GetTopicConfigurationResponse{PartitionCount: b.partitions}, nil
}

func startTopicBroker(t *testing.T, partitions int32) (address string, stop func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer()
	mq_pb.RegisterSeaweedMessagingServer(server, &topicBroker{partitions: partitions})
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return listener.Addr().String(), server.Stop
}

func newDirectoryTestHandler(t *testing.T, brokers *brokerDirectory) *SeaweedMQHandler {
	t.Helper()
	client, err := NewBrokerClientWithFilerAccessor(brokers, nil)
	if err != nil {
		t.Fatalf("broker client: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	return &SeaweedMQHandler{brokerClient: client, brokers: brokers, topicExistsCache: make(map[string]*topicExistsCacheEntry)}
}

func waitForPartitions(t *testing.T, h *SeaweedMQHandler, want int32) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if info, ok := h.GetTopicInfo("events"); ok {
			if info.Partitions != want {
				t.Fatalf("got %d partitions, want %d", info.Partitions, want)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no broker answered")
}

func TestBrokerClientMovesToAnotherBroker(t *testing.T) {
	first, stopFirst := startTopicBroker(t, 4)
	second, _ := startTopicBroker(t, 4)
	h := newDirectoryTestHandler(t, newBrokerDirectory([]string{first, second}))
	waitForPartitions(t, h, 4)
	stopFirst()
	waitForPartitions(t, h, 4)
}

// A broker that joined after the gateway started takes over from the only one it knew.
func TestBrokerDirectoryFollowsJoiningBroker(t *testing.T) {
	first, stopFirst := startTopicBroker(t, 4)
	brokers := newBrokerDirectory([]string{first})
	h := newDirectoryTestHandler(t, brokers)
	waitForPartitions(t, h, 4)

	second, _ := startTopicBroker(t, 4)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go brokers.keepRefreshed(ctx, 10*time.Millisecond, func() ([]string, error) { return []string{second}, nil })
	stopFirst()
	waitForPartitions(t, h, 4)
	if got := h.GetBrokerAddresses(); len(got) != 1 || got[0] != second {
		t.Fatalf("got brokers %v, want %s", got, second)
	}
}

func TestBrokerDirectoryKeepsBrokersWhenNoneAreListed(t *testing.T) {
	brokers := newBrokerDirectory([]string{"a:1"})
	brokers.set(nil)
	if got := brokers.list(); len(got) != 1 {
		t.Fatalf("got brokers %v, want the known one", got)
	}
}

func TestNoBrokerGivesNoPartitionCountAndALostLeader(t *testing.T) {
	address, stop := startTopicBroker(t, 4)
	h := newDirectoryTestHandler(t, newBrokerDirectory([]string{address}))
	waitForPartitions(t, h, 4)
	stop()
	if info, ok := h.GetTopicInfo("events"); ok {
		t.Fatalf("got %d partitions from no broker", info.Partitions)
	}
	if _, err := h.GetStoredRecords(context.Background(), "events", 0, 0, 1); !errors.Is(err, ErrNotLeaderOrFollower) {
		t.Fatalf("got %v, want ErrNotLeaderOrFollower", err)
	}
}

// A topic whose brokers are gone is not an empty topic: its offsets are unknown.
func TestOffsetsAreUnknownWithoutABroker(t *testing.T) {
	address, stop := startTopicBroker(t, 1)
	stop()
	h := newDirectoryTestHandler(t, newBrokerDirectory([]string{address}))
	for name, lookup := range map[string]func(string, int32) (int64, error){"earliest": h.GetEarliestOffset, "latest": h.GetLatestOffset} {
		offset, err := lookup("events", 0)
		if err == nil {
			t.Errorf("%s: got offset %d and no error", name, offset)
		} else if code := status.Code(err); code != codes.Unavailable && code != codes.DeadlineExceeded {
			t.Errorf("%s: got %v with code %v, want the broker's unavailability", name, err, code)
		}
	}
}
