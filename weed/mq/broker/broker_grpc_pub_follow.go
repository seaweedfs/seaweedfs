package broker

import (
	"fmt"
	"sort"

	"github.com/seaweedfs/seaweedfs/weed/glog"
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
			glog.V(0).Infof("follow stream of %v %v from %s at epoch %d ended with %d unstored entries: %v", t, p, init.Leader, init.Epoch, len(held), err)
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
			return err
		}
	}
}

// dropStored keeps the entries above offset; held is in offset order.
func dropStored(held []*filer_pb.LogEntry, offset int64) []*filer_pb.LogEntry {
	i := sort.Search(len(held), func(i int) bool { return held[i].Offset > offset })
	return append([]*filer_pb.LogEntry(nil), held[i:]...)
}
