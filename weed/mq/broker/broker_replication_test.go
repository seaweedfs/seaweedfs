package broker

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func startFollower(t *testing.T, srv mq_pb.SeaweedMessagingServer) (string, *grpc.Server) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	mq_pb.RegisterSeaweedMessagingServer(server, srv)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return listener.Addr().String(), server
}

func startReplica(t *testing.T, follower string) *topic.Replicator {
	replica, err := topic.StartReplicator(follower, grpc.WithTransportCredentials(insecure.NewCredentials()), &mq_pb.PublishFollowMeRequest_InitMessage{
		Topic:     &schema_pb.Topic{Namespace: "test", Name: "t"},
		Partition: &schema_pb.Partition{RingSize: 2520, RangeStop: 2520, UnixTimeNs: 1},
		Epoch:     1,
		Leader:    "127.0.0.1:17777",
	})
	if err != nil {
		t.Fatal(err)
	}
	return replica
}

func TestReplicaAcksWhatTheFollowerHolds(t *testing.T) {
	follower, _ := startFollower(t, &MessageQueueBroker{})
	replica := startReplica(t, follower)

	for offset := int64(0); offset < 100; offset++ {
		if err := replica.Send(&filer_pb.LogEntry{TsNs: time.Now().UnixNano(), Key: []byte("k"), Offset: offset}); err != nil {
			t.Fatal(err)
		}
	}
	if err := replica.WaitAcked(99); err != nil {
		t.Fatal(err)
	}
	replica.Flushed(99)

	replica.Close()
	if err := replica.Err(); !errors.Is(err, topic.ErrReplicaClosed) {
		t.Fatalf("closed replica reports %v", err)
	}
}

func TestReplicaBreaksWhenTheFollowerGoes(t *testing.T) {
	follower, server := startFollower(t, &MessageQueueBroker{})
	replica := startReplica(t, follower)
	if err := replica.Send(&filer_pb.LogEntry{TsNs: time.Now().UnixNano(), Offset: 0}); err != nil {
		t.Fatal(err)
	}
	if err := replica.WaitAcked(0); err != nil {
		t.Fatal(err)
	}

	server.Stop()

	select {
	case <-replica.Broken():
	case <-time.After(10 * time.Second):
		t.Fatal("pair not broken after the follower stopped")
	}
	if err := replica.WaitAcked(1); err == nil {
		t.Fatal("an offset the follower never held was acked")
	}
}

// silentFollower takes the stream and never answers, as a hung broker would.
type silentFollower struct {
	mq_pb.UnimplementedSeaweedMessagingServer
}

func (silentFollower) PublishFollowMe(stream mq_pb.SeaweedMessaging_PublishFollowMeServer) error {
	for {
		if _, err := stream.Recv(); err != nil {
			return err
		}
	}
}

func TestReplicaBreaksWhenTheFollowerFallsSilent(t *testing.T) {
	follower, _ := startFollower(t, silentFollower{})
	replica := startReplica(t, follower)
	select {
	case <-replica.Broken():
	case <-time.After(15 * time.Second):
		t.Fatal("pair not broken after the follower fell silent")
	}
}
