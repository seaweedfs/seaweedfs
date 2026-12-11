package agent_client

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/schema"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_agent_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// The agent bounds its flush by a minute once it reads the close. It cannot read the
// close while it waits for room on a partition whose broker stopped acknowledging.
var closeTimeout = 2 * time.Minute

type PublishSession struct {
	closeOnce sync.Once
	closeErr  error
	conn      *grpc.ClientConn
	ctx       context.Context
	cancel    context.CancelCauseFunc
	stream    grpc.BidiStreamingClient[mq_agent_pb.PublishRecordRequest, mq_agent_pb.PublishRecordResponse]
}

func NewPublishSession(agentAddress string, topicSchema *schema.Schema, partitionCount int, publisherName string) (_ *PublishSession, err error) {

	// call local agent grpc server to create a new session
	clientConn, err := grpc.NewClient(agentAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("dial agent server %s: %v", agentAddress, err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer func() {
		if err != nil {
			cancel(nil)
			clientConn.Close()
		}
	}()
	agentClient := mq_agent_pb.NewSeaweedMessagingAgentClient(clientConn)

	resp, err := agentClient.StartPublishSession(context.Background(), &mq_agent_pb.StartPublishSessionRequest{
		Topic: &schema_pb.Topic{
			Namespace: topicSchema.Namespace,
			Name:      topicSchema.Name,
		},
		PartitionCount: int32(partitionCount),
		RecordType:     topicSchema.RecordType,
		PublisherName:  publisherName,
	})
	if err != nil {
		return nil, err
	}
	if resp.Error != "" {
		return nil, fmt.Errorf("start publish session: %v", resp.Error)
	}

	stream, err := agentClient.PublishRecord(ctx)
	if err != nil {
		return nil, fmt.Errorf("publish record: %w", err)
	}

	if err = stream.Send(&mq_agent_pb.PublishRecordRequest{
		SessionId: resp.SessionId,
	}); err != nil {
		return nil, fmt.Errorf("send session id: %w", err)
	}

	return &PublishSession{
		conn:   clientConn,
		ctx:    ctx,
		cancel: cancel,
		stream: stream,
	}, nil
}

func (a *PublishSession) CloseSession() error {
	a.closeOnce.Do(func() { a.closeErr = a.closeStream() })
	return a.closeErr
}

func (a *PublishSession) closeStream() error {
	defer a.conn.Close()
	defer a.cancel(nil)
	if err := a.stream.CloseSend(); err != nil {
		return fmt.Errorf("close send: %w", err)
	}
	// Cancelling the stream makes the agent stop accepting and flush what it holds.
	timer := time.AfterFunc(closeTimeout, func() {
		a.cancel(fmt.Errorf("agent did not finish within %v", closeTimeout))
	})
	defer timer.Stop()
	// The agent closes the receive side after flushing all accepted records.
	for {
		resp, err := a.stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			if cause := context.Cause(a.ctx); cause != nil {
				err = cause
			}
			return fmt.Errorf("finish publish: %w", err)
		}
		if resp.Error != "" {
			return fmt.Errorf("finish publish: %s", resp.Error)
		}
	}
}

func (a *PublishSession) PublishMessageRecord(key []byte, record *schema_pb.RecordValue) error {
	return a.stream.Send(&mq_agent_pb.PublishRecordRequest{
		Key:   key,
		Value: record,
	})
}
