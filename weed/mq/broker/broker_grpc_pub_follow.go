package broker

import (
	"context"
	"encoding/binary"
	"fmt"
	"sort"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
)

// PublishFollowMe holds a leader's entries that are not stored yet, acking each,
// until the leader closes the stream after storing everything.
func (b *MessageQueueBroker) PublishFollowMe(stream mq_pb.SeaweedMessaging_PublishFollowMeServer) error {
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	init := req.GetInit()
	if init == nil {
		return fmt.Errorf("missing init message")
	}
	t, p := topic.FromPbTopic(init.Topic), topic.FromPbPartition(init.Partition)

	var held []*filer_pb.LogEntry
	acked := int64(-1)
	for {
		req, err := stream.Recv()
		if err != nil {
			// the leader went without closing the stream, so it may not have stored these
			glog.Warningf("follow stream of %v %v from %s at epoch %d broke with %d unstored entries: %v", t, p, init.Leader, init.Epoch, len(held), err)
			b.takeOverPartition(t, p, init, held)
			return nil
		}
		switch m := req.Message.(type) {
		case *mq_pb.PublishFollowMeRequest_Entry:
			held = append(held, m.Entry)
			acked = m.Entry.Offset
		case *mq_pb.PublishFollowMeRequest_Heartbeat:
		case *mq_pb.PublishFollowMeRequest_Flush:
			held = dropStored(held, m.Flush.Offset)
			continue
		case *mq_pb.PublishFollowMeRequest_Close:
			return nil
		default:
			continue
		}
		if err := stream.Send(&mq_pb.PublishFollowMeResponse{AckOffset: acked}); err != nil {
			glog.Warningf("follow stream of %v %v from %s at epoch %d failed to ack with %d unstored entries: %v", t, p, init.Leader, init.Epoch, len(held), err)
			b.takeOverPartition(t, p, init, held)
			return nil
		}
	}
}

// dropStored keeps the entries above offset; held is in offset order.
func dropStored(held []*filer_pb.LogEntry, offset int64) []*filer_pb.LogEntry {
	i := sort.Search(len(held), func(i int) bool { return held[i].Offset > offset })
	return append([]*filer_pb.LogEntry(nil), held[i:]...)
}

// takeOverPartition moves the fence from a lost leader to this follower, stores the
// entries the leader had not, and ends the generation. Every acked entry is here,
// since the leader acks only what this follower holds.
func (b *MessageQueueBroker) takeOverPartition(t topic.Topic, p topic.Partition, init *mq_pb.PublishFollowMeRequest_InitMessage, held []*filer_pb.LogEntry) {
	ctx := context.Background()
	if b.ctx != nil {
		ctx = b.ctx
	}
	// these entries may be the only copy left, so a filer error is retried until the fence moves on
	var fence *topic.PartitionFence
	if err := retryLogWrite(ctx, topic.PartitionFencePath(t, p), func() (err error) {
		fence, err = b.takeOverPartitionFence(ctx, t, p, init.Epoch, init.Leader)
		return err
	}); err != nil {
		glog.V(0).Infof("not taking over %v %v epoch %d: %v", t, p, init.Epoch, err)
		return
	}
	stopRenewing := b.keepFenceRenewed(fence)
	defer stopRenewing()
	// with the fence moved, nothing else adds to what is stored
	var stored mq.OffsetRange
	if err := retryLogWrite(ctx, topic.PartitionDir(t, p), func() (err error) {
		stored, err = b.getOffsetRangeFromChunkMetadata(ctx, t, p)
		return err
	}); err != nil {
		glog.Errorf("take over %v %v epoch %d: %v", t, p, init.Epoch, err)
		return
	}
	fence.NoteLogFileTime(stored.NewestLogFileTime())
	_, highWaterMark := stored.Bounds()
	held = dropStored(held, highWaterMark-1)
	if len(held) > 0 {
		var data []byte
		minTsNs, maxTsNs := held[0].TsNs, held[0].TsNs
		for _, entry := range held {
			encoded, err := entry.MarshalVT()
			if err != nil {
				glog.Errorf("take over %v %v epoch %d: %v", t, p, init.Epoch, err)
				return
			}
			data = binary.BigEndian.AppendUint32(data, uint32(len(encoded)))
			data = append(data, encoded...)
			minTsNs, maxTsNs = min(minTsNs, entry.TsNs), max(maxTsNs, entry.TsNs)
		}
		first, last := held[0], held[len(held)-1]
		startTime, stopTime := time.Unix(0, minTsNs).UTC(), time.Unix(0, maxTsNs).UTC()
		targetFile := topic.PartitionDir(t, p) + "/" + topic.LogFileName(fence.LogFileTime(startTime), first.Offset)
		if err := b.writeLogFile(ctx, fence, targetFile, startTime, stopTime, data, first.Offset, last.Offset); err != nil {
			glog.Errorf("take over %v %v epoch %d: store offsets %d-%d: %v", t, p, init.Epoch, first.Offset, last.Offset, err)
			return
		}
	}
	glog.V(0).Infof("took over %v %v epoch %d from %s, stored %d entries", t, p, init.Epoch, init.Leader, len(held))
	stopRenewing()
	b.sealAndReportGeneration(ctx, t, p, fence, init.Epoch)
}
