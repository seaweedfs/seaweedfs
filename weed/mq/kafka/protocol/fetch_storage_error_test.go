package protocol

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/integration"
)

// storageErrorMQHandler holds records below its high water mark that the broker cannot read.
type storageErrorMQHandler struct {
	FastMockHandler
	mu    sync.Mutex
	asked []int64
	// answers reads after the first, as a fallback read that fails another way
	laterErr error
}

func (h *storageErrorMQHandler) GetLatestOffset(topic string, partition int32) (int64, error) {
	return 43, nil
}

func (h *storageErrorMQHandler) GetStoredRecords(ctx context.Context, topic string, partition int32, fromOffset int64, maxRecords int) ([]integration.SMQRecord, error) {
	h.mu.Lock()
	h.asked = append(h.asked, fromOffset)
	later := len(h.asked) > 1
	h.mu.Unlock()
	if later && h.laterErr != nil {
		return nil, h.laterErr
	}
	return nil, fmt.Errorf("failed to fetch records: %w: disk read failed", integration.ErrKafkaStorageError)
}

func TestFetchReportsBrokerStorageError(t *testing.T) {
	t.Run("every read", func(t *testing.T) { checkFetchReportsStorageError(t, nil) })
	t.Run("fallback fails another way", func(t *testing.T) {
		checkFetchReportsStorageError(t, fmt.Errorf("connection reset"))
	})
}

func checkFetchReportsStorageError(t *testing.T, laterErr error) {
	mq := &storageErrorMQHandler{FastMockHandler: FastMockHandler{topics: []string{"events"}}, laterErr: laterErr}
	h := &Handler{seaweedMQHandler: mq}
	connCtx := &ConnectionContext{ConnectionID: "test"}
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), connContextKey, connCtx))
	defer cancel()

	// Fetch v4: replica, max wait, min bytes, max bytes, isolation, one topic with partition 0 at offset 10
	req := binary.BigEndian.AppendUint32(nil, 0xFFFFFFFF)
	req = binary.BigEndian.AppendUint32(req, 500)
	req = binary.BigEndian.AppendUint32(req, 1)
	req = binary.BigEndian.AppendUint32(req, 1<<20)
	req = append(req, 0)
	req = binary.BigEndian.AppendUint32(req, 1)
	req = binary.BigEndian.AppendUint16(req, uint16(len("events")))
	req = append(req, "events"...)
	req = binary.BigEndian.AppendUint32(req, 1)
	req = binary.BigEndian.AppendUint32(req, 0)
	req = binary.BigEndian.AppendUint64(req, 10)
	req = binary.BigEndian.AppendUint32(req, 1<<20)

	resp, err := h.handleFetch(ctx, 1, 4, req)
	if err != nil {
		t.Fatal(err)
	}
	// throttle, topic count, topic name, partition count, partition id
	pos := 4 + 4 + 2 + len("events") + 4 + 4
	if len(resp) < pos+2 {
		t.Fatalf("short fetch response: %d bytes", len(resp))
	}
	if code := int16(binary.BigEndian.Uint16(resp[pos:])); code != ErrorCodeKafkaStorageError {
		t.Errorf("partition error code %d, want KAFKA_STORAGE_ERROR %d", code, ErrorCodeKafkaStorageError)
	}

	mq.mu.Lock()
	defer mq.mu.Unlock()
	if len(mq.asked) == 0 {
		t.Fatal("fetch never reached the broker")
	}
	for _, offset := range mq.asked {
		if offset != 10 {
			t.Errorf("read at %d after a storage error at 10", offset)
		}
	}
}
