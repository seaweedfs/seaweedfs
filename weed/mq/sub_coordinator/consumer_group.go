package sub_coordinator

import (
	"context"
	"fmt"
	"time"

	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/seaweedfs/seaweedfs/weed/filer_client"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

type ConsumerGroup struct {
	topic topic.Topic
	// map a consumer group instance id to a consumer group instance
	ConsumerGroupInstances cmap.ConcurrentMap[string, *ConsumerGroupInstance]
	Market                 *Market
	reBalanceTimer         *time.Timer
	filerClientAccessor    *filer_client.FilerClientAccessor
	stopCh                 chan struct{}
}

func NewConsumerGroup(t *schema_pb.Topic, reblanceSeconds int32, filerClientAccessor *filer_client.FilerClientAccessor) *ConsumerGroup {
	cg := &ConsumerGroup{
		topic:                  topic.FromPbTopic(t),
		ConsumerGroupInstances: cmap.New[*ConsumerGroupInstance](),
		filerClientAccessor:    filerClientAccessor,
		stopCh:                 make(chan struct{}),
	}
	if conf, err := cg.filerClientAccessor.ReadTopicConfFromFiler(context.Background(), cg.topic); err == nil {
		var partitions []topic.Partition
		for _, assignment := range conf.BrokerPartitionAssignments {
			partitions = append(partitions, topic.FromPbPartition(assignment.Partition))
		}
		cg.Market = NewMarket(partitions, time.Duration(reblanceSeconds)*time.Second)
	} else {
		glog.V(0).Infof("fail to read topic conf from filer: %v", err)
		return nil
	}

	go cg.deliverAdjustments()

	return cg
}

// deliverAdjustments sends the adjustments of the market to their consumers until
// the group is shut down.
func (cg *ConsumerGroup) deliverAdjustments() {
	for {
		select {
		case adjustment, ok := <-cg.Market.AdjustmentChan:
			if !ok {
				return
			}
			select {
			case <-adjustment.instance.left:
				glog.V(0).Infof("consumer group instance %s has left", adjustment.consumer)
				continue
			default:
			}
			if adjustment.isAssign {
				if conf, err := cg.filerClientAccessor.ReadTopicConfFromFiler(context.Background(), cg.topic); err == nil {
					for _, assignment := range conf.BrokerPartitionAssignments {
						if adjustment.partition.Equals(topic.FromPbPartition(assignment.Partition)) {
							cg.deliver(adjustment, &mq_pb.SubscriberToSubCoordinatorResponse{
								Message: &mq_pb.SubscriberToSubCoordinatorResponse_Assignment_{
									Assignment: &mq_pb.SubscriberToSubCoordinatorResponse_Assignment{
										PartitionAssignment: &mq_pb.BrokerPartitionAssignment{
											Partition:      adjustment.partition.ToPbPartition(),
											LeaderBroker:   assignment.LeaderBroker,
											FollowerBroker: assignment.FollowerBroker,
										},
									},
								},
							})
							break
						}
					}
				}
			} else {
				cg.deliver(adjustment, &mq_pb.SubscriberToSubCoordinatorResponse{
					Message: &mq_pb.SubscriberToSubCoordinatorResponse_UnAssignment_{
						UnAssignment: &mq_pb.SubscriberToSubCoordinatorResponse_UnAssignment{
							Partition: adjustment.partition.ToPbPartition(),
						},
					},
				})
			}
		case <-cg.stopCh:
			return
		}
	}
}

// deliver sends the response to the join of the consumer that the adjustment was
// made for. Nobody reads the responses of a consumer that has left, so it does not
// wait for that one: the others of the group would get nothing any more.
func (cg *ConsumerGroup) deliver(adjustment *Adjustment, response *mq_pb.SubscriberToSubCoordinatorResponse) {
	select {
	case adjustment.instance.ResponseChan <- response:
		glog.V(0).Infof("send %v to %s", response, adjustment.consumer)
	case <-adjustment.instance.left:
		glog.V(0).Infof("consumer group instance %s has left", adjustment.consumer)
	case <-cg.stopCh:
	}
}

func (cg *ConsumerGroup) AckAssignment(cgi *ConsumerGroupInstance, assignment *mq_pb.SubscriberToSubCoordinatorRequest_AckAssignmentMessage) {
	fmt.Printf("ack assignment %v\n", assignment)
	cg.Market.ConfirmAdjustment(&Adjustment{
		consumer:  cgi.InstanceId,
		partition: topic.FromPbPartition(assignment.Partition),
		isAssign:  true,
		instance:  cgi,
	})
}
func (cg *ConsumerGroup) AckUnAssignment(cgi *ConsumerGroupInstance, assignment *mq_pb.SubscriberToSubCoordinatorRequest_AckUnAssignmentMessage) {
	fmt.Printf("ack unassignment %v\n", assignment)
	cg.Market.ConfirmAdjustment(&Adjustment{
		consumer:  cgi.InstanceId,
		partition: topic.FromPbPartition(assignment.Partition),
		isAssign:  false,
		instance:  cgi,
	})
}

func (cg *ConsumerGroup) OnPartitionListChange(assignments []*mq_pb.BrokerPartitionAssignment) {
}

func (cg *ConsumerGroup) Shutdown() {
	close(cg.stopCh)
	cg.Market.ShutdownMarket()
}
