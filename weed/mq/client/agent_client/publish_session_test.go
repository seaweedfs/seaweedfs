package agent_client

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/schema"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_agent_pb"
	"google.golang.org/grpc"
)

// stuckAgent never reads past the session id, like an agent blocked enqueueing to a full partition.
type stuckAgent struct {
	mq_agent_pb.UnimplementedSeaweedMessagingAgentServer
	cancelled chan struct{}
}

func (s *stuckAgent) StartPublishSession(context.Context, *mq_agent_pb.StartPublishSessionRequest) (*mq_agent_pb.StartPublishSessionResponse, error) {
	return &mq_agent_pb.StartPublishSessionResponse{SessionId: 1}, nil
}

func (s *stuckAgent) PublishRecord(stream mq_agent_pb.SeaweedMessagingAgent_PublishRecordServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	<-stream.Context().Done()
	close(s.cancelled)
	return stream.Context().Err()
}

func TestCloseSessionCancelsAStuckAgent(t *testing.T) {
	saved := closeTimeout
	closeTimeout = 200 * time.Millisecond
	defer func() { closeTimeout = saved }()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	agent := &stuckAgent{cancelled: make(chan struct{})}
	server := grpc.NewServer()
	mq_agent_pb.RegisterSeaweedMessagingAgentServer(server, agent)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	session, err := NewPublishSession(listener.Addr().String(), &schema.Schema{Namespace: "test", Name: "events"}, 1, "test")
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() { closed <- session.CloseSession() }()
	select {
	case err := <-closed:
		if err == nil || !strings.Contains(err.Error(), "did not finish") {
			t.Fatalf("close of a stuck agent returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("close waited on a stuck agent")
	}
	select {
	case <-agent.cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("the agent's stream was not cancelled")
	}
}
