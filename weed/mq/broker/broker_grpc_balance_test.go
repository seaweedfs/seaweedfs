package broker

import (
	"context"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer_client"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// newPeer is another broker on b's filer, serving gRPC at its own address.
func newPeer(t *testing.T, b *MessageQueueBroker) *MessageQueueBroker {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	flushCtx, flushCancel := context.WithCancel(context.Background())
	t.Cleanup(flushCancel)
	p := &MessageQueueBroker{
		option:            &MessageQueueBrokerOption{Ip: "127.0.0.1", Port: listener.Addr().(*net.TCPAddr).Port},
		grpcDialOption:    grpc.WithTransportCredentials(insecure.NewCredentials()),
		currentFiler:      b.currentFiler,
		flushCtx:          flushCtx,
		localTopicManager: topic.NewLocalTopicManager(),
	}
	p.fca = &filer_client.FilerClientAccessor{
		GetGrpcDialOption: p.GetGrpcDialOption,
		GetFilers:         func() []pb.ServerAddress { return []pb.ServerAddress{p.GetFiler()} },
	}
	server := grpc.NewServer()
	mq_pb.RegisterSeaweedMessagingServer(server, p)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	t.Cleanup(p.localTopicManager.Shutdown)
	return p
}

// mq.balance moves a partition through topic.conf: the target leads it at the
// next epoch, the source's unflushed messages land under its own fence first,
// and the target then holds the fence.
func TestBalanceMovesAPartitionThroughTopicConf(t *testing.T) {
	f, b := newBalancer(t)
	source, target := newPeer(t, b), newPeer(t, b)
	src, tgt := string(source.option.BrokerAddress()), string(target.option.BrokerAddress())
	b.PubBalancer.Brokers.Set(src, pub_balancer.NewBrokerStats())
	b.PubBalancer.Brokers.Set(tgt, pub_balancer.NewBrokerStats())

	halves := []topic.Partition{
		{RingSize: 2520, RangeStop: 1260, UnixTimeNs: 1},
		{RingSize: 2520, RangeStart: 1260, RangeStop: 2520, UnixTimeNs: 1},
	}
	conf := &mq_pb.ConfigureTopicResponse{}
	stats := &mq_pb.BrokerStats{Stats: map[string]*mq_pb.TopicPartitionStats{}}
	for _, p := range halves {
		assignment := &mq_pb.BrokerPartitionAssignment{Partition: p.ToPbPartition(), LeaderBroker: src, Epoch: 1}
		conf.BrokerPartitionAssignments = append(conf.BrokerPartitionAssignments, assignment)
		if _, err := source.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
			Topic: fenceTestTopic.ToPbTopic(), BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{assignment},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := source.localTopicManager.GetLocalPartition(fenceTestTopic, p).PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
			t.Fatal(err)
		}
		stats.Stats[p.String()] = &mq_pb.TopicPartitionStats{Topic: fenceTestTopic.ToPbTopic(), Partition: p.ToPbPartition()}
	}
	f.put(topicConfPath, topicConfEntry(conf))
	sourceStats, _ := b.PubBalancer.Brokers.Get(src)
	sourceStats.UpdateStats(stats)

	if _, err := b.BalanceTopics(context.Background(), &mq_pb.BalanceTopicsRequest{}); err != nil {
		t.Fatal(err)
	}

	var moved *mq_pb.BrokerPartitionAssignment
	for _, assignment := range f.topicConf(t).BrokerPartitionAssignments {
		if assignment.LeaderBroker == tgt {
			moved = assignment
		} else if assignment.LeaderBroker != src || assignment.Epoch != 1 {
			t.Errorf("unmoved partition stored as %s at epoch %d", assignment.LeaderBroker, assignment.Epoch)
		}
	}
	if moved == nil || moved.Epoch != 2 {
		t.Fatalf("topic.conf move %v, want one partition led by %s at epoch 2", moved, tgt)
	}
	p := topic.FromPbPartition(moved.Partition)
	if source.localTopicManager.GetLocalPartition(fenceTestTopic, p) != nil {
		t.Error("the source still serves the moved partition")
	}
	if lp := target.localTopicManager.GetLocalPartition(fenceTestTopic, p); lp == nil || lp.Fence.Epoch != 2 {
		t.Fatalf("target holds %v, want the partition at epoch 2", lp)
	}
	fencePath := topic.PartitionFencePath(fenceTestTopic, p)
	if fence := f.entry(fencePath); string(fence.Extended[mq.ExtendedAttrFenceWriter]) != tgt || string(fence.Extended[mq.ExtendedAttrFenceEpoch]) != "2" {
		t.Fatalf("fence %v, want the target's at epoch 2", fence.Extended)
	}

	txns := f.transactions()
	flushed := slices.IndexFunc(txns, func(txn *filer_pb.ObjectTransactionRequest) bool {
		return txn.Mutations[0].Directory == topic.PartitionDir(fenceTestTopic, p) && strings.HasPrefix(txn.Mutations[0].Entry.Name, "20")
	})
	taken := slices.IndexFunc(txns, func(txn *filer_pb.ObjectTransactionRequest) bool {
		return txn.ConditionKey == fencePath && string(txn.Mutations[0].Entry.Extended[mq.ExtendedAttrFenceWriter]) == tgt
	})
	if flushed < 0 || taken < flushed {
		t.Fatalf("source flush at transaction %d, target fence at %d: the source's message must land first", flushed, taken)
	}
}
