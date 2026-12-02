package agent

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/seaweedfs/seaweedfs/weed/pb/mq_agent_pb"
)

func (a *MessageQueueAgent) PublishRecord(stream mq_agent_pb.SeaweedMessagingAgent_PublishRecordServer) (streamErr error) {
	m, err := stream.Recv()
	if err != nil {
		return err
	}
	sessionId := SessionId(m.SessionId)
	a.publishersLock.RLock()
	publisherEntry, found := a.publishers[sessionId]
	a.publishersLock.RUnlock()
	if !found {
		return fmt.Errorf("publish session id %d not found", sessionId)
	}
	// A disconnected stream may already be blocked enqueueing to a full partition.
	stopOnDisconnect := context.AfterFunc(stream.Context(), func() { publisherEntry.entry.FinishPublish() })
	defer func() {
		stopOnDisconnect()
		streamErr = errors.Join(streamErr, a.finishPublisher(sessionId, publisherEntry))
	}()

	if m.Value != nil {
		if _, err := publisherEntry.entry.PublishRecord(m.Key, m.Value); err != nil {
			return err
		}
	}

	for {
		m, err = stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if m.Value == nil {
			continue
		}
		if _, err := publisherEntry.entry.PublishRecord(m.Key, m.Value); err != nil {
			return err
		}
	}
}
