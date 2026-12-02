package broker

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
)

// A broker leading a range under a generation it has not loaded, still holding
// an older one, answers a query for the new generation with an error instead of
// redirecting the query to itself.
func TestUnflushedQueryForAGenerationNotLoadedHereEnds(t *testing.T) {
	f, seed := newFencingFiler(t)
	b, address := startBroker(t, seed.currentFiler, nil)
	electBalancer(t, b)
	ctx := context.Background()
	loaded, assigned := generation(1, time.Second.Nanoseconds()), generation(1, 3*time.Second.Nanoseconds())
	if _, err := b.AssignTopicPartitions(ctx, &mq_pb.AssignTopicPartitionsRequest{
		Topic: fenceTestTopic.ToPbTopic(), BrokerPartitionAssignments: assignments(loaded, ""),
	}); err != nil {
		t.Fatal(err)
	}
	conf := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: assignments(assigned, address)}
	f.put(topicConfPath, topicConfEntry(conf))
	b.topicCacheMu.Lock()
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: conf, expiresAt: time.Now().Add(time.Hour)}
	b.topicCacheMu.Unlock()

	queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := pb.WithBrokerGrpcClient(true, address, b.grpcDialOption, func(client mq_pb.SeaweedMessagingClient) error {
		stream, err := client.GetUnflushedMessages(queryCtx, &mq_pb.GetUnflushedMessagesRequest{Topic: fenceTestTopic.ToPbTopic(), Partition: assigned[0].ToPbPartition()})
		if err != nil {
			return err
		}
		resp, err := stream.Recv()
		if err != nil {
			return err
		}
		if !resp.EndOfStream || !strings.Contains(resp.Error, "not loaded") {
			t.Errorf("answered %+v, want an error ending the stream", resp)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("query for the generation not loaded here: %v", err)
	}
}
