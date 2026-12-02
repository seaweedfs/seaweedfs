package agent

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"

	"github.com/seaweedfs/seaweedfs/weed/mq/client/pub_client"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_agent_pb"
)

func (a *MessageQueueAgent) StartPublishSession(ctx context.Context, req *mq_agent_pb.StartPublishSessionRequest) (*mq_agent_pb.StartPublishSessionResponse, error) {
	sessionId := rand.Int64()

	topicPublisher, err := pub_client.NewTopicPublisher(context.Background(),
		&pub_client.PublisherConfiguration{
			Topic:          topic.NewTopic(req.Topic.Namespace, req.Topic.Name),
			PartitionCount: req.PartitionCount,
			Brokers:        a.brokersList(),
			PublisherName:  req.PublisherName,
			RecordType:     req.RecordType,
			GrpcDialOption: a.grpcDialOption,
		})
	if err != nil {
		return nil, err
	}

	a.publishersLock.Lock()
	a.publishers[SessionId(sessionId)] = &SessionEntry[*pub_client.TopicPublisher]{
		entry: topicPublisher,
	}
	a.publishersLock.Unlock()

	return &mq_agent_pb.StartPublishSessionResponse{
		SessionId: sessionId,
	}, nil
}

func (a *MessageQueueAgent) ClosePublishSession(ctx context.Context, req *mq_agent_pb.ClosePublishSessionRequest) (*mq_agent_pb.ClosePublishSessionResponse, error) {
	sessionID := SessionId(req.SessionId)
	a.publishersLock.RLock()
	entry := a.publishers[sessionID]
	a.publishersLock.RUnlock()
	if entry == nil {
		return &mq_agent_pb.ClosePublishSessionResponse{Error: fmt.Sprintf("publish session id %d not found", sessionID)}, nil
	}
	if err := a.finishPublisher(sessionID, entry); err != nil {
		return &mq_agent_pb.ClosePublishSessionResponse{Error: err.Error()}, nil
	}
	return &mq_agent_pb.ClosePublishSessionResponse{}, nil
}

// Concurrent closers of the same publisher wait on the same scheduler and observe
// the same acknowledgment count. Keep the session reachable during the flush.
func (a *MessageQueueAgent) finishPublisher(id SessionId, entry *SessionEntry[*pub_client.TopicPublisher]) error {
	err := entry.entry.FinishPublish()
	if err == nil {
		err = entry.entry.Shutdown()
	}
	a.publishersLock.Lock()
	if a.publishers[id] == entry {
		delete(a.publishers, id)
		if err != nil {
			slog.Warn("failed to finish publish", "error", err)
		}
	}
	a.publishersLock.Unlock()
	return err
}
