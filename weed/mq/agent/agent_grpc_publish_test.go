package agent

import (
	"context"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/client/agent_client"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/schema"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_agent_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type gatedAckBroker struct {
	mq_pb.UnimplementedSeaweedMessagingServer
	addr        string
	closeMarker chan struct{}
	allowAck    chan struct{}
}

func (b *gatedAckBroker) ConfigureTopic(context.Context, *mq_pb.ConfigureTopicRequest) (*mq_pb.ConfigureTopicResponse, error) {
	return &mq_pb.ConfigureTopicResponse{}, nil
}

func (b *gatedAckBroker) LookupTopicBrokers(context.Context, *mq_pb.LookupTopicBrokersRequest) (*mq_pb.LookupTopicBrokersResponse, error) {
	return &mq_pb.LookupTopicBrokersResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{
		Partition:    &schema_pb.Partition{RangeStop: pub_balancer.MaxPartitionCount},
		LeaderBroker: b.addr,
	}}}, nil
}

func (b *gatedAckBroker) PublishMessage(stream mq_pb.SeaweedMessaging_PublishMessageServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&mq_pb.PublishMessageResponse{}); err != nil {
		return err
	}
	for {
		req, err := stream.Recv()
		if err != nil {
			return nil
		}
		data := req.GetData()
		if data.GetCtrl().GetIsClose() {
			close(b.closeMarker)
			select {
			case <-b.allowAck:
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
			// The marker acknowledges the entire stream, including the earlier record.
			if err := stream.Send(&mq_pb.PublishMessageResponse{AckTsNs: data.TsNs}); err != nil {
				return err
			}
		}
	}
}

func TestPublishStreamCloseWaitsForAcknowledgment(t *testing.T) {
	listen := func() net.Listener {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	brokerListener := listen()
	broker := &gatedAckBroker{addr: brokerListener.Addr().String(), closeMarker: make(chan struct{}), allowAck: make(chan struct{})}
	brokerServer := grpc.NewServer()
	mq_pb.RegisterSeaweedMessagingServer(brokerServer, broker)
	go brokerServer.Serve(brokerListener)
	t.Cleanup(brokerServer.Stop)

	agent := NewMessageQueueAgent(&MessageQueueAgentOptions{SeedBrokers: []pb.ServerAddress{pb.ServerAddress(broker.addr)}}, grpc.WithTransportCredentials(insecure.NewCredentials()))
	agentListener := listen()
	agentServer := grpc.NewServer()
	mq_agent_pb.RegisterSeaweedMessagingAgentServer(agentServer, agent)
	go agentServer.Serve(agentListener)
	t.Cleanup(agentServer.Stop)

	client, err := agent_client.NewPublishSession(agentListener.Addr().String(), &schema.Schema{Namespace: "test", Name: "events"}, 1, "test")
	if err != nil {
		t.Fatal(err)
	}
	agent.publishersLock.RLock()
	var id SessionId
	for id = range agent.publishers {
		break
	}
	agent.publishersLock.RUnlock()

	if err := client.PublishMessageRecord([]byte("key"), &schema_pb.RecordValue{}); err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() { closed <- client.CloseSession() }()
	select {
	case <-broker.closeMarker:
	case <-time.After(5 * time.Second):
		t.Fatal("closing the stream did not finish the publisher")
	}
	duplicate := make(chan *mq_agent_pb.ClosePublishSessionResponse, 1)
	go func() {
		resp, _ := agent.ClosePublishSession(t.Context(), &mq_agent_pb.ClosePublishSessionRequest{SessionId: int64(id)})
		duplicate <- resp
	}()
	waitForFinishers(t, 2)
	select {
	case <-closed:
		t.Fatal("stream close returned before acknowledgment")
	case <-duplicate:
		t.Fatal("duplicate close returned before acknowledgment")
	default:
	}
	close(broker.allowAck)
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stream close did not finish")
	}
	select {
	case resp := <-duplicate:
		if resp == nil || resp.Error != "" {
			t.Fatalf("duplicate close returned %v", resp)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("duplicate close did not finish")
	}
}

// waitForFinishers waits until n goroutines are flushing a publisher in finishPublisher.
func waitForFinishers(t *testing.T, n int) {
	t.Helper()
	buf := make([]byte, 1<<20)
	deadline := time.Now().Add(10 * time.Second)
	for {
		stacks := string(buf[:runtime.Stack(buf, true)])
		if strings.Count(stacks, "(*MessageQueueAgent).finishPublisher(") >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("fewer than %d goroutines reached finishPublisher", n)
		}
		time.Sleep(time.Millisecond)
	}
}
