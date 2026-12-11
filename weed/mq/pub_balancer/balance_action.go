package pub_balancer

import (
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
)

// MovePartition makes target the partition's leader at the next epoch, which
// fences the old leader off. A follower moving up to lead swaps places with it.
func MovePartition(assignment *mq_pb.BrokerPartitionAssignment, target string) {
	follower := assignment.FollowerBroker
	if follower != "" && pb.ServerAddress(follower).Equals(pb.ServerAddress(target)) {
		follower = assignment.LeaderBroker
	}
	assignment.LeaderBroker, assignment.FollowerBroker = target, follower
	assignment.Epoch++
}
