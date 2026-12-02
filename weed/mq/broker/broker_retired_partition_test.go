package broker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer_client"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
)

// generation splits the ring into count ranges created at unixTimeNs.
func generation(count int32, unixTimeNs int64) (partitions []topic.Partition) {
	width := pub_balancer.MaxPartitionCount / count
	for i := int32(0); i < count; i++ {
		stop := (i + 1) * width
		if i == count-1 {
			stop = pub_balancer.MaxPartitionCount
		}
		partitions = append(partitions, topic.Partition{RingSize: pub_balancer.MaxPartitionCount, RangeStart: i * width, RangeStop: stop, UnixTimeNs: unixTimeNs})
	}
	return partitions
}

func assignments(partitions []topic.Partition, leader string) (out []*mq_pb.BrokerPartitionAssignment) {
	for _, p := range partitions {
		out = append(out, &mq_pb.BrokerPartitionAssignment{Partition: p.ToPbPartition(), LeaderBroker: leader, Epoch: 1})
	}
	return out
}

// otherBroker is a second broker on first's filer, holding no partitions.
func otherBroker(first *MessageQueueBroker, conf *mq_pb.ConfigureTopicResponse) *MessageQueueBroker {
	b := &MessageQueueBroker{
		option:            &MessageQueueBrokerOption{Ip: "127.0.0.1", Port: 17778},
		grpcDialOption:    first.grpcDialOption,
		currentFiler:      first.currentFiler,
		flushCtx:          first.flushCtx,
		localTopicManager: topic.NewLocalTopicManager(),
		topicCache:        map[string]*topicCacheEntry{fenceTestTopic.String(): {conf: conf, expiresAt: time.Now().Add(time.Hour)}},
	}
	b.fca = &filer_client.FilerClientAccessor{
		GetGrpcDialOption: b.GetGrpcDialOption,
		GetFilers:         func() []pb.ServerAddress { return []pb.ServerAddress{b.GetFiler()} },
	}
	return b
}

// repartitioned publishes to four ranges, then drains them as a repartition to
// two does, and returns a broker that never held the four, the new generation's.
func repartitioned(t *testing.T, records int) (*fencingFiler, *MessageQueueBroker, []topic.Partition) {
	t.Helper()
	f, first := newFencingFiler(t)
	f.keepUploads = true
	first.localTopicManager = topic.NewLocalTopicManager()
	old := generation(4, time.Second.Nanoseconds())
	ctx := context.Background()
	if _, err := first.AssignTopicPartitions(ctx, &mq_pb.AssignTopicPartitionsRequest{
		Topic: fenceTestTopic.ToPbTopic(), BrokerPartitionAssignments: assignments(old, ""),
	}); err != nil {
		t.Fatal(err)
	}
	for i, p := range old {
		local := first.localTopicManager.GetLocalPartition(fenceTestTopic, p)
		for j := 0; j < records; j++ {
			key := fmt.Sprintf("k%d", j%3)
			if _, err := local.PublishWithOffset(&mq_pb.DataMessage{Key: []byte(key), Value: []byte(fmt.Sprintf("p%d-%d", i, j)), TsNs: time.Now().UnixNano()}); err != nil {
				t.Fatal(err)
			}
		}
	}
	// the records are still in memory when the repartition drains the ranges
	if _, err := first.AssignTopicPartitions(ctx, &mq_pb.AssignTopicPartitionsRequest{
		Topic: fenceTestTopic.ToPbTopic(), BrokerPartitionAssignments: assignments(old, ""), IsDraining: true,
	}); err != nil {
		t.Fatal(err)
	}
	conf := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: assignments(generation(2, 2*time.Second.Nanoseconds()), "127.0.0.1:17777")}
	return f, otherBroker(first, conf), old
}

func fetch(t *testing.T, b *MessageQueueBroker, p topic.Partition, from int64) *mq_pb.FetchMessageResponse {
	t.Helper()
	resp, err := b.FetchMessage(context.Background(), &mq_pb.FetchMessageRequest{
		Topic: fenceTestTopic.ToPbTopic(), Partition: p.ToPbPartition(), StartOffset: from, MaxMessages: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestRepartitionedRangesAreReadFromTheirFilesByAnyBroker(t *testing.T) {
	_, reader, old := repartitioned(t, 7)
	for i, p := range old {
		resp := fetch(t, reader, p, 0)
		if resp.Error != "" || resp.HighWaterMark != 7 || resp.NextOffset != 7 || len(resp.Messages) != 7 {
			t.Fatalf("range %v: %q, high-water mark %d, next %d, %d messages; want all 7", p, resp.Error, resp.HighWaterMark, resp.NextOffset, len(resp.Messages))
		}
		for j, m := range resp.Messages {
			if string(m.Value) != fmt.Sprintf("p%d-%d", i, j) || m.GetOffset() != int64(j) {
				t.Fatalf("range %v message %d: %s at offset %d", p, j, m.Value, m.GetOffset())
			}
		}
		if rest := fetch(t, reader, p, 7); rest.Error != "" || len(rest.Messages) != 0 || !rest.EndOfPartition || rest.HighWaterMark != 7 {
			t.Fatalf("range %v past its end: %+v", p, rest)
		}
		if mid := fetch(t, reader, p, 5); len(mid.Messages) != 2 || mid.Messages[0].GetOffset() != 5 {
			t.Fatalf("range %v from 5: %d messages", p, len(mid.Messages))
		}
	}
}

// A range the topic no longer assigns whose fence is not sealed may still take
// writes, so it is not served.
func TestUnsealedUnassignedRangeIsRefused(t *testing.T) {
	f, reader, old := repartitioned(t, 3)
	path := topic.PartitionFencePath(fenceTestTopic, old[0])
	f.put(path, fenceAt("127.0.0.1:17777", "1", time.Now().Unix(), false))
	resp := fetch(t, reader, old[0], 0)
	if resp.ErrorCode != 1 || len(resp.Messages) != 0 {
		t.Fatalf("unsealed range served: code %d %q, %d messages", resp.ErrorCode, resp.Error, len(resp.Messages))
	}
	if resp := fetch(t, reader, old[1], 0); resp.Error != "" || len(resp.Messages) != 3 {
		t.Fatalf("sealed range: %q, %d messages", resp.Error, len(resp.Messages))
	}
}

func TestLookupListsTheRetiredRangesHoldingData(t *testing.T) {
	f, reader, old := repartitioned(t, 4)
	lock := cluster.NewLockClient(reader.grpcDialOption, reader.currentFiler).NewBlockingLongLivedLock(pub_balancer.LockBrokerBalancer, string(reader.option.BrokerAddress()), time.Hour)
	if lock == nil {
		t.Fatal("balancer lock not granted")
	}
	t.Cleanup(func() { lock.Stop() })
	reader.lockAsBalancer.Store(lock)
	// an unsealed range may still take writes, so it is not offered
	f.put(topic.PartitionFencePath(fenceTestTopic, old[3]), fenceAt("127.0.0.1:17777", "1", time.Now().Unix(), false))

	lookup := func(includeRetired bool) *mq_pb.LookupTopicBrokersResponse {
		t.Helper()
		resp, err := reader.LookupTopicBrokers(context.Background(), &mq_pb.LookupTopicBrokersRequest{Topic: fenceTestTopic.ToPbTopic(), IncludeRetired: includeRetired})
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	if resp := lookup(false); len(resp.RetiredPartitions) != 0 || len(resp.BrokerPartitionAssignments) != 2 {
		t.Fatalf("plain lookup: %d assignments, %d retired", len(resp.BrokerPartitionAssignments), len(resp.RetiredPartitions))
	}
	resp := lookup(true)
	if len(resp.BrokerPartitionAssignments) != 2 || len(resp.RetiredPartitions) != 3 {
		t.Fatalf("%d assignments, %d retired; want 2 and the 3 sealed old ranges", len(resp.BrokerPartitionAssignments), len(resp.RetiredPartitions))
	}
	for i, retired := range resp.RetiredPartitions {
		p := topic.FromPbPartition(retired.Partition)
		if !sameGeneration(fenceTestTopic, p, old[i]) || retired.LogStartOffset != 0 || retired.HighWaterMark != 4 {
			t.Fatalf("retired %d: %v log start %d high-water mark %d, want %v 0..4", i, p, retired.LogStartOffset, retired.HighWaterMark, old[i])
		}
		// what the listing names, a fetch serves
		if got := fetch(t, reader, p, 0); got.Error != "" || len(got.Messages) != 4 {
			t.Fatalf("retired %v: %q, %d messages", p, got.Error, len(got.Messages))
		}
	}
}
