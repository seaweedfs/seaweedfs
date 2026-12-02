package broker

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
)

func drain(t *testing.T, b *MessageQueueBroker) {
	t.Helper()
	if _, err := b.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
		Topic:                      fenceTestTopic.ToPbTopic(),
		BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: fenceTestPartition.ToPbPartition(), Epoch: 1}},
		IsDraining:                 true,
	}); err != nil {
		t.Fatal(err)
	}
}

// A drained partition's last window is stored and its fence sealed before the
// drain answers, so the repartition that drained it moves on from a range that
// can take nothing more.
func TestDrainFlushesAndSealsThePartition(t *testing.T) {
	f, b := newFencingFiler(t)
	old, _ := newFencedPartition(t, b)
	if _, err := old.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
		t.Fatal(err)
	}
	drain(t, b)

	txns := withoutRenewals(f.transactions())
	if len(txns) != 3 || !strings.HasPrefix(txns[1].Mutations[0].Entry.Name, "20") || !fenceSealed(txns[2].Mutations[0].Entry) {
		t.Fatalf("%d transactions, want the fence, the last window, then the seal", len(txns))
	}
	if !fenceSealed(f.entry(topic.PartitionFencePath(fenceTestTopic, fenceTestPartition))) {
		t.Fatal("the drained partition's fence is not sealed")
	}

	// a publisher still holding the old assignment cannot load the range again
	conf := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{
		{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: "127.0.0.1:17777", Epoch: 1},
	}}
	if p, _, err := b.doGetOrGenLocalPartition(fenceTestTopic, fenceTestPartition, conf); err == nil {
		p.LogBuffer.ShutdownLogBuffer()
		t.Fatal("reloaded a sealed range")
	}
}

// A drained partition its leader does not have loaded still gets its fence sealed.
func TestDrainSealsAnUnloadedPartition(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	f.put(topic.PartitionFencePath(fenceTestTopic, fenceTestPartition), fenceAt("127.0.0.1:17777", "1", time.Now().Add(-time.Hour).Unix(), false))
	drain(t, b)
	if !fenceSealed(f.entry(topic.PartitionFencePath(fenceTestTopic, fenceTestPartition))) {
		t.Fatal("the drained partition's fence is not sealed")
	}
}
