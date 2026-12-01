package broker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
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
	b.topicCache = map[string]*topicCacheEntry{tp.String(): {conf: &mq_pb.ConfigureTopicResponse{}, expiresAt: time.Now().Add(time.Hour)}}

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
