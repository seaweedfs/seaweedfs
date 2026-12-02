package broker

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// A failed disk read must leave the client at the offset it asked for.
func TestFetchMessageReadErrorKeepsRequestedOffset(t *testing.T) {
	b := newUnelectedBroker()
	b.localTopicManager = topic.NewLocalTopicManager()
	tp := topic.NewTopic("test", "t")
	partition := topic.Partition{RingSize: 2520, RangeStart: 0, RangeStop: 2520, UnixTimeNs: time.Now().UnixNano()}
	b.topicCache = map[string]*topicCacheEntry{tp.String(): {conf: assigning(partition), expiresAt: time.Now().Add(time.Hour)}}

	failingDiskRead := func(log_buffer.MessagePosition, int64, log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
		return log_buffer.MessagePosition{}, false, errors.New("volume unreachable")
	}
	lp := topic.NewLocalPartition(partition, 3600, nil, failingDiskRead)
	defer lp.Shutdown()
	// offsets 0..41 are on disk, the buffer continues at 42
	if err := lp.LogBuffer.InitializeOffsetFromExistingData(func() (int64, error) { return 41, nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := lp.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
		t.Fatal(err)
	}
	b.localTopicManager.AddLocalPartition(tp, lp)

	resp, err := b.FetchMessage(context.Background(), &mq_pb.FetchMessageRequest{
		Topic:       &schema_pb.Topic{Namespace: tp.Namespace, Name: tp.Name},
		Partition:   &schema_pb.Partition{RingSize: partition.RingSize, RangeStart: partition.RangeStart, RangeStop: partition.RangeStop, UnixTimeNs: partition.UnixTimeNs},
		StartOffset: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Error == "" || resp.ErrorCode != BrokerErrorStorageError {
		t.Errorf("error %q code %d, want a storage error", resp.Error, resp.ErrorCode)
	}
	if resp.NextOffset != 10 {
		t.Errorf("next offset %d after a failed read at 10", resp.NextOffset)
	}
	if len(resp.Messages) != 0 {
		t.Errorf("got %d messages from a failed read", len(resp.Messages))
	}
}

// A fetch for a partition this broker cannot load must not point the client at offset 0.
func TestFetchMessageMissingPartitionKeepsRequestedOffset(t *testing.T) {
	b := newUnelectedBroker()
	b.localTopicManager = topic.NewLocalTopicManager()
	tp := topic.NewTopic("test", "t")
	b.topicCache = map[string]*topicCacheEntry{tp.String(): {expiresAt: time.Now().Add(time.Hour)}}

	resp, err := b.FetchMessage(context.Background(), &mq_pb.FetchMessageRequest{
		Topic:       &schema_pb.Topic{Namespace: tp.Namespace, Name: tp.Name},
		Partition:   &schema_pb.Partition{RingSize: 2520, RangeStart: 0, RangeStop: 2520},
		StartOffset: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Error == "" {
		t.Fatal("fetch from a missing topic succeeded")
	}
	if resp.NextOffset != 10 {
		t.Errorf("next offset %d after a failed fetch at 10", resp.NextOffset)
	}
}

// A fetch below the earliest retained offset is out of range, not a storage
// error to retry, and the range info reports where the retained log starts.
func TestFetchBelowRetentionIsOutOfRange(t *testing.T) {
	b := newUnelectedBroker()
	b.localTopicManager = topic.NewLocalTopicManager()
	tp := topic.NewTopic("test", "t")
	partition := topic.Partition{RingSize: 2520, RangeStart: 0, RangeStop: 2520, UnixTimeNs: time.Now().UnixNano()}
	b.topicCache = map[string]*topicCacheEntry{tp.String(): {conf: assigning(partition), expiresAt: time.Now().Add(time.Hour)}}

	lp := topic.NewLocalPartition(partition, 3600, nil, nil)
	defer lp.Shutdown()
	if err := lp.LogBuffer.InitializeOffsetFromExistingData(func() (int64, error) { return 41, nil }); err != nil {
		t.Fatal(err)
	}
	// a purge left offsets 30..41 on disk
	lp.LogBuffer.SetLogStartOffset(30)
	b.localTopicManager.AddLocalPartition(tp, lp)
	pbTopic := &schema_pb.Topic{Namespace: tp.Namespace, Name: tp.Name}
	pbPartition := &schema_pb.Partition{RingSize: partition.RingSize, RangeStart: partition.RangeStart, RangeStop: partition.RangeStop, UnixTimeNs: partition.UnixTimeNs}

	resp, err := b.FetchMessage(context.Background(), &mq_pb.FetchMessageRequest{Topic: pbTopic, Partition: pbPartition, StartOffset: 10})
	if err != nil {
		t.Fatal(err)
	}
	if resp.ErrorCode != BrokerErrorOffsetOutOfRange || resp.LogStartOffset != 30 || resp.NextOffset != 10 || len(resp.Messages) != 0 {
		t.Errorf("fetch at 10: code %d (%q), log start %d, next %d, %d messages; want out of range, log start 30, next 10",
			resp.ErrorCode, resp.Error, resp.LogStartOffset, resp.NextOffset, len(resp.Messages))
	}

	info, err := b.GetPartitionRangeInfo(context.Background(), &mq_pb.GetPartitionRangeInfoRequest{Topic: pbTopic, Partition: pbPartition})
	if err != nil {
		t.Fatal(err)
	}
	if info.Error != "" || info.OffsetRange.GetEarliestOffset() != 30 || info.OffsetRange.GetHighWaterMark() != 42 {
		t.Errorf("range info %v, want earliest 30, high water mark 42", info)
	}
}

// Fetched messages carry their log offsets, so a hole in the stored range is not renumbered away.
func TestFetchMessageCarriesLogOffsets(t *testing.T) {
	b := newUnelectedBroker()
	b.localTopicManager = topic.NewLocalTopicManager()
	tp := topic.NewTopic("test", "t")
	partition := topic.Partition{RingSize: 2520, RangeStart: 0, RangeStop: 2520, UnixTimeNs: time.Now().UnixNano()}
	b.topicCache = map[string]*topicCacheEntry{tp.String(): {conf: assigning(partition), expiresAt: time.Now().Add(time.Hour)}}

	diskRead := func(startPosition log_buffer.MessagePosition, _ int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
		for _, offset := range []int64{10, 11, 13} {
			if _, err := eachLogEntryFn(&filer_pb.LogEntry{Offset: offset, TsNs: offset, Key: []byte("k"), Data: []byte{byte(offset)}}); err != nil {
				return startPosition, false, err
			}
		}
		return startPosition, true, nil
	}
	lp := topic.NewLocalPartition(partition, 3600, nil, diskRead)
	defer lp.Shutdown()
	if err := lp.LogBuffer.InitializeOffsetFromExistingData(func() (int64, error) { return 13, nil }); err != nil {
		t.Fatal(err)
	}
	b.localTopicManager.AddLocalPartition(tp, lp)

	resp, err := b.FetchMessage(context.Background(), &mq_pb.FetchMessageRequest{
		Topic:       &schema_pb.Topic{Namespace: tp.Namespace, Name: tp.Name},
		Partition:   &schema_pb.Partition{RingSize: partition.RingSize, RangeStart: partition.RangeStart, RangeStop: partition.RangeStop, UnixTimeNs: partition.UnixTimeNs},
		StartOffset: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Error != "" {
		t.Fatalf("fetch at 10: %s", resp.Error)
	}
	var got []int64
	for _, m := range resp.Messages {
		if m.Offset == nil {
			t.Fatalf("message %v has no offset", m.Value)
		}
		if int64(m.Value[0]) != *m.Offset {
			t.Errorf("message %d reported at offset %d", m.Value[0], *m.Offset)
		}
		got = append(got, *m.Offset)
	}
	if !slices.Equal(got, []int64{10, 11, 13}) || resp.NextOffset != 14 {
		t.Errorf("offsets %v next %d, want [10 11 13] next 14", got, resp.NextOffset)
	}
}

// assigning is a topic.conf assigning partition, which a fetch naming its
// generation requires of a loaded partition.
func assigning(partition topic.Partition) *mq_pb.ConfigureTopicResponse {
	return &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: partition.ToPbPartition()}}}
}
