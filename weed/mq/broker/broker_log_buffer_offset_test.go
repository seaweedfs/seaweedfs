package broker

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
)

// A loaded partition's buffer assigns offsets, so it is the high water mark.
func TestPartitionOffsetInfoFromLoadedBuffer(t *testing.T) {
	b := newUnelectedBroker()
	b.localTopicManager = topic.NewLocalTopicManager()
	tp := topic.NewTopic("test", "t")
	partition := topic.Partition{RingSize: 2520, RangeStart: 0, RangeStop: 2520, UnixTimeNs: time.Now().UnixNano()}
	lp := topic.NewLocalPartition(partition, 3600, nil, nil)
	defer lp.Shutdown()
	b.localTopicManager.AddLocalPartition(tp, lp)
	for i := 0; i < 3; i++ {
		if _, err := lp.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
			t.Fatal(err)
		}
	}

	info, err := b.GetPartitionOffsetInfoInternal(tp, partition)
	if err != nil {
		t.Fatal(err)
	}
	if info.HighWaterMark != 3 || info.LatestOffset != 2 || info.RecordCount != 3 {
		t.Fatalf("info = %+v, want hwm 3, latest 2, count 3", info)
	}
}
