package protocol

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/integration"
	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/schema"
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

// storingHandler keeps the last record produced.
type storingHandler struct {
	FastMockHandler
	key, value []byte
}

func (h *storingHandler) ProduceRecord(_ context.Context, _ string, _ int32, key, value []byte) (int64, error) {
	h.key, h.value = key, value
	return 0, nil
}

// Java's LongSerializer writes longs below 2^32 with a leading 0x00 and four zero bytes, which
// with schema management on looks like a frame of schema 0. There is none, so the bytes are kept.
func TestProduceKeepsLongSerializerKeysAndValues(t *testing.T) {
	registry := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(registry.Close)
	manager, err := schema.NewManager(schema.ManagerConfig{RegistryURL: registry.URL})
	if err != nil {
		t.Fatal(err)
	}
	stored := &storingHandler{}
	h := &Handler{seaweedMQHandler: stored, schemaManager: manager, useSchema: true}

	key := binary.BigEndian.AppendUint64(nil, 42)
	value := binary.BigEndian.AppendUint64(nil, 7)
	if _, err := h.produceSchemaBasedRecord(context.Background(), "events", 0, key, value); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored.key, key) || !bytes.Equal(stored.value, value) {
		t.Fatalf("stored %x=%x, want %x=%x", stored.key, stored.value, key, value)
	}
}
