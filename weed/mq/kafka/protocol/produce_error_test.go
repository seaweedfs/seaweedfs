package protocol

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/integration"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestProduceErrorCodeAsksClientToRetryOnLostLeader(t *testing.T) {
	lostLeader := fmt.Errorf("failed to publish to SeaweedMQ: %w",
		fmt.Errorf("%w: failed to receive ack: connection reset", integration.ErrNotLeaderOrFollower))
	if got := produceErrorCode(lostLeader); got != uint16(ErrorCodeNotLeaderOrFollower) {
		t.Fatalf("lost leader mapped to %d, want NOT_LEADER_OR_FOLLOWER", got)
	}
	if got := produceErrorCode(errors.New("failed to marshal record")); got != 0xFFFF {
		t.Fatalf("other errors mapped to %d, want UNKNOWN_SERVER_ERROR", got)
	}
}

func TestProduceWithoutABrokerAsksClientToRetry(t *testing.T) {
	const topic = "events"
	for _, tc := range []struct {
		name      string
		createErr error
		want      int16
	}{
		{"no broker", fmt.Errorf("configure topic with broker: %w", status.Error(codes.Unavailable, "connection refused")), ErrorCodeNotLeaderOrFollower},
		{"topic refused", errors.New("no schema"), ErrorCodeUnknownTopicOrPartition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &Handler{seaweedMQHandler: &unavailableMQHandler{createErr: tc.createErr}}
			request := binary.BigEndian.AppendUint16(nil, 0xFFFF) // transactional_id
			request = binary.BigEndian.AppendUint16(request, 0xFFFF)
			request = binary.BigEndian.AppendUint32(request, 1000)
			request = binary.BigEndian.AppendUint32(request, 1)
			request = binary.BigEndian.AppendUint16(request, uint16(len(topic)))
			request = append(request, topic...)
			request = binary.BigEndian.AppendUint32(request, 1)
			request = binary.BigEndian.AppendUint32(request, 0) // partition
			request = binary.BigEndian.AppendUint32(request, 0) // no records
			response, err := h.handleProduceV2Plus(context.Background(), 1, 7, request)
			if err != nil {
				t.Fatal(err)
			}
			errorAt := bytes.Index(response, []byte(topic)) + len(topic) + 8 // partition count and id
			if got := int16(binary.BigEndian.Uint16(response[errorAt:])); got != tc.want {
				t.Fatalf("got error %d, want %d", got, tc.want)
			}
		})
	}
}
