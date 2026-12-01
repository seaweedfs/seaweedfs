package broker

import (
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// A loaded partition starts its log at the earliest offset still stored, so a
// read below it is out of range rather than answered from a later file.
func TestLoadedPartitionStartsAtTheEarliestStoredOffset(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLogFile(start, 100, 199, start)
	f.putLogFile(start.Add(time.Minute), 200, 299, start.Add(time.Minute))

	lp, err := b.newLeaderPartition(fenceTestTopic, fenceTestPartition, &mq_pb.BrokerPartitionAssignment{Partition: fenceTestPartition.ToPbPartition(), Epoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer lp.LogBuffer.ShutdownLogBuffer()
	b.localTopicManager.AddLocalPartition(fenceTestTopic, lp)

	info, err := b.GetPartitionOffsetInfoInternal(fenceTestTopic, fenceTestPartition)
	if err != nil {
		t.Fatal(err)
	}
	if info.EarliestOffset != 100 || info.HighWaterMark != 300 || info.RecordCount != 200 {
		t.Fatalf("info = %+v, want earliest 100, hwm 300, count 200", info)
	}
	if _, _, _, _, err := lp.LogBuffer.ReadMessagesAtOffset(50, 10, 1<<20); !errors.Is(err, log_buffer.ErrOffsetOutOfRange) {
		t.Fatalf("read below the earliest stored offset: %v", err)
	}
}

// A leader whose clock is behind the stored messages stamps new ones after them, so
// a timestamp resume from the last stored message still reads what it publishes. An
// older file recording no message times is bounded by when it was written.
func TestLoadedPartitionStampsAfterTheNewestStoredMessage(t *testing.T) {
	for _, recordsTimes := range []bool{true, false} {
		f, b := newFencingFiler(t)
		// the flush on shutdown notifies the partition through the topic manager
		b.localTopicManager = topic.NewLocalTopicManager()
		stored := time.Now().Add(time.Hour)
		name := f.putLogFile(stored.Truncate(time.Second), 0, 9, stored)
		if recordsTimes {
			entry := f.entry(topic.PartitionDir(fenceTestTopic, fenceTestPartition) + "/" + name)
			f.mu.Lock()
			entry.Extended[mq.ExtendedAttrTimestampMin] = binary.BigEndian.AppendUint64(nil, uint64(stored.Truncate(time.Second).UnixNano()))
			entry.Extended[mq.ExtendedAttrTimestampMax] = binary.BigEndian.AppendUint64(nil, uint64(stored.UnixNano()))
			f.mu.Unlock()
		}

		lp, err := b.newLeaderPartition(fenceTestTopic, fenceTestPartition, &mq_pb.BrokerPartitionAssignment{Partition: fenceTestPartition.ToPbPartition(), Epoch: 1})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := lp.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("new"), TsNs: time.Now().UnixNano()}); err != nil {
			t.Fatal(err)
		}

		var got []string
		if _, _, err := lp.LogBuffer.LoopProcessLogData("test", log_buffer.NewMessagePosition(stored.UnixNano(), -2), 0, func() bool { return false }, func(logEntry *filer_pb.LogEntry) (bool, error) {
			got = append(got, string(logEntry.Data))
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		lp.Shutdown()
		if len(got) != 1 || got[0] != "new" {
			t.Errorf("file records message times %v: resumed after the stored messages, read %q, want the new message", recordsTimes, got)
		}
	}
}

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

// A subscriber or fetch naming a stale generation of an assigned range loads
// the assigned generation and continues its stored offsets.
func TestStaleGenerationRequestLoadsTheAssignedPartition(t *testing.T) {
	tp := topic.NewTopic("test", "t")
	assigned := topic.Partition{RingSize: 2520, RangeStart: 0, RangeStop: 2520, UnixTimeNs: time.Now().UnixNano()}
	f, b := newFencingFiler(t)
	offsetMax := make([]byte, 8)
	binary.BigEndian.PutUint64(offsetMax, 41)
	f.entries[topic.PartitionDir(tp, assigned)+"/segment"] = &filer_pb.Entry{Name: "segment", Extended: map[string][]byte{mq.ExtendedAttrOffsetMax: offsetMax}}
	b.localTopicManager = topic.NewLocalTopicManager()
	conf := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{
		LeaderBroker: string(b.option.BrokerAddress()),
		Partition:    &schema_pb.Partition{RingSize: assigned.RingSize, RangeStart: assigned.RangeStart, RangeStop: assigned.RangeStop, UnixTimeNs: assigned.UnixTimeNs},
	}}}

	stale := assigned
	stale.UnixTimeNs = 0
	lp, generated, err := b.doGetOrGenLocalPartition(tp, stale, conf)
	if err != nil || !generated {
		t.Fatalf("generated=%v err=%v", generated, err)
	}
	defer lp.Shutdown()
	if lp.Partition.UnixTimeNs != assigned.UnixTimeNs {
		t.Errorf("loaded generation %d, assigned %d", lp.Partition.UnixTimeNs, assigned.UnixTimeNs)
	}
	if next := lp.LogBuffer.GetOffset(); next != 42 {
		t.Errorf("next offset %d, want 42 after the stored offsets", next)
	}
}
