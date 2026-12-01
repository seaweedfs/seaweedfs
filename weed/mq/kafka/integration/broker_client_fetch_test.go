package integration

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/protobuf/proto"
)

// Records keep the offsets the broker read them at: a hole stays a hole, an entry the log
// could not place is dropped, and a broker that sends no offsets is numbered from the start.
func TestFetchMessagesStatelessUsesBrokerOffsets(t *testing.T) {
	at := func(offset int64) *mq_pb.DataMessage {
		return &mq_pb.DataMessage{Value: []byte{byte(offset)}, Offset: proto.Int64(offset)}
	}
	unnumbered := func(value byte) *mq_pb.DataMessage { return &mq_pb.DataMessage{Value: []byte{value}} }
	for _, tc := range []struct {
		name     string
		messages []*mq_pb.DataMessage
		want     []int64
	}{
		{"hole", []*mq_pb.DataMessage{at(10), at(11), at(13)}, []int64{10, 11, 13}},
		{"unknown offset", []*mq_pb.DataMessage{at(10), at(-1), at(11)}, []int64{10, 11}},
		{"older broker", []*mq_pb.DataMessage{unnumbered(10), unnumbered(11), unnumbered(12)}, []int64{10, 11, 12}},
	} {
		broker := startPublishBroker(t, &publishBroker{fetch: func(req *mq_pb.FetchMessageRequest) *mq_pb.FetchMessageResponse {
			return &mq_pb.FetchMessageResponse{Messages: tc.messages, HighWaterMark: 14, NextOffset: 14}
		}})
		bc := newPublishTestClient(t, broker.addr)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		records, err := bc.FetchMessagesStateless(ctx, "events", 0, 10, 10, "g", "c")
		cancel()
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		var got []int64
		for _, r := range records {
			if int64(r.Value[0]) != r.Offset {
				t.Errorf("%s: record %d returned at offset %d", tc.name, r.Value[0], r.Offset)
			}
			got = append(got, r.Offset)
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: offsets %v, want %v", tc.name, got, tc.want)
		}
	}
}

// A broker read error is retried at the same offset, never answered with records from another offset.
func TestFetchMessagesStatelessReadErrorKeepsOffset(t *testing.T) {
	for _, code := range []int32{2, 56} {
		var mu sync.Mutex
		var asked []int64
		broker := startPublishBroker(t, &publishBroker{fetch: func(req *mq_pb.FetchMessageRequest) *mq_pb.FetchMessageResponse {
			mu.Lock()
			asked = append(asked, req.StartOffset)
			mu.Unlock()
			if req.StartOffset < 42 {
				return &mq_pb.FetchMessageResponse{Error: "disk read failed", ErrorCode: code, HighWaterMark: 43, LogStartOffset: 42, NextOffset: 42}
			}
			return &mq_pb.FetchMessageResponse{Messages: []*mq_pb.DataMessage{{Value: []byte("v")}}, HighWaterMark: 43, LogStartOffset: 42, NextOffset: 43}
		}})
		bc := newPublishTestClient(t, broker.addr)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		records, err := bc.FetchMessagesStateless(ctx, "events", 0, 10, 10, "g", "c")
		cancel()
		if err == nil {
			t.Errorf("code %d: fetch at 10 returned %d records from a failed read", code, len(records))
		} else if !strings.Contains(err.Error(), "disk read failed") {
			t.Errorf("code %d: error %v does not carry the broker's read failure", code, err)
		}
		if code == 56 && !errors.Is(err, ErrKafkaStorageError) {
			t.Errorf("code %d: error %v is not a storage error", code, err)
		}
		mu.Lock()
		if len(asked) != 1 || asked[0] != 10 {
			t.Errorf("code %d: broker was asked for %v, want one fetch at 10", code, asked)
		}
		mu.Unlock()
	}
}

// The fetch path tells a broker storage error apart from an empty fetch.
func TestGetStoredRecordsKeepsBrokerStorageError(t *testing.T) {
	broker := startPublishBroker(t, &publishBroker{fetch: func(req *mq_pb.FetchMessageRequest) *mq_pb.FetchMessageResponse {
		return &mq_pb.FetchMessageResponse{Error: "disk read failed", ErrorCode: 56, HighWaterMark: 43, NextOffset: req.StartOffset}
	}})
	h := &SeaweedMQHandler{
		brokerClient:     newPublishTestClient(t, broker.addr),
		topicExistsCache: map[string]*topicExistsCacheEntry{"events": {exists: true, expiresAt: time.Now().Add(time.Hour)}},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := h.GetStoredRecords(ctx, "events", 0, 10, 10); !errors.Is(err, ErrKafkaStorageError) {
		t.Errorf("got %v, want a storage error", err)
	}
}

// A fetch below retention reaches the fetch path as out of range, and the
// earliest offset a reset lands on is the retained start.
func TestFetchBelowRetentionIsOutOfRange(t *testing.T) {
	var mu sync.Mutex
	var asked []int64
	broker := startPublishBroker(t, &publishBroker{earliest: 30, fetch: func(req *mq_pb.FetchMessageRequest) *mq_pb.FetchMessageResponse {
		mu.Lock()
		asked = append(asked, req.StartOffset)
		mu.Unlock()
		return &mq_pb.FetchMessageResponse{Error: "offset 10 is before the log start offset 30", ErrorCode: 104, HighWaterMark: 43, LogStartOffset: 30, NextOffset: req.StartOffset}
	}})
	h := &SeaweedMQHandler{
		brokerClient:     newPublishTestClient(t, broker.addr),
		topicExistsCache: map[string]*topicExistsCacheEntry{"events": {exists: true, expiresAt: time.Now().Add(time.Hour)}},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := h.GetStoredRecords(ctx, "events", 0, 10, 10)
	if !errors.Is(err, ErrOffsetOutOfRange) || errors.Is(err, ErrKafkaStorageError) {
		t.Errorf("got %v, want out of range", err)
	}
	mu.Lock()
	if len(asked) != 1 || asked[0] != 10 {
		t.Errorf("broker was asked for %v, want one fetch at 10", asked)
	}
	mu.Unlock()

	if earliest, err := h.GetEarliestOffset("events", 0); err != nil || earliest != 30 {
		t.Errorf("earliest offset %d, %v; want the retained start 30", earliest, err)
	}
}
