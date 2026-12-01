package pub_balancer

import (
	"cmp"
	"math/rand/v2"
	"slices"
	"time"

	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

// findActiveBroker looks up a broker in activeBrokers, tolerating address
// encoding differences (plain host:port vs host:port.grpcPort) by falling
// back to an Equals-based scan when the direct key lookup misses.
func findActiveBroker(activeBrokers cmap.ConcurrentMap[string, *BrokerStats], addr string) (string, bool) {
	if addr == "" {
		return "", false
	}
	if _, found := activeBrokers.Get(addr); found {
		return addr, true
	}
	target := pb.ServerAddress(addr)
	for item := range activeBrokers.IterBuffered() {
		if pb.ServerAddress(item.Key).Equals(target) {
			return item.Key, true
		}
	}
	return "", false
}

func AllocateTopicPartitions(brokers cmap.ConcurrentMap[string, *BrokerStats], partitionCount int32) (assignments []*mq_pb.BrokerPartitionAssignment) {
	// divide the ring into partitions
	now := time.Now().UnixNano()
	rangeSize := MaxPartitionCount / partitionCount
	for i := int32(0); i < partitionCount; i++ {
		assignment := &mq_pb.BrokerPartitionAssignment{
			Partition: &schema_pb.Partition{
				RingSize:   MaxPartitionCount,
				RangeStart: int32(i * rangeSize),
				RangeStop:  int32((i + 1) * rangeSize),
				UnixTimeNs: now,
			},
		}
		if i == partitionCount-1 {
			assignment.Partition.RangeStop = MaxPartitionCount
		}
		assignments = append(assignments, assignment)
	}

	EnsureAssignmentsToActiveBrokers(brokers, 1, assignments)

	glog.V(0).Infof("allocate topic partitions %d: %v", len(assignments), assignments)
	return
}

// randomly pick n brokers, which may contain duplicates
// TODO pick brokers based on the broker stats
func pickBrokers(brokers cmap.ConcurrentMap[string, *BrokerStats], count int32) []string {
	candidates := make([]string, 0, brokers.Count())
	for brokerStatsItem := range brokers.IterBuffered() {
		candidates = append(candidates, brokerStatsItem.Key)
	}
	pickedBrokers := make([]string, 0, count)
	for i := int32(0); i < count; i++ {
		p := rand.IntN(len(candidates))
		pickedBrokers = append(pickedBrokers, candidates[p])
	}
	return pickedBrokers
}

// pickBrokersExcluded reservoir-samples up to count brokers other than the excluded ones.
func pickBrokersExcluded(brokers []string, count int, excludedLeadBroker string, excludedBroker string) []string {
	isExcluded := func(broker string) bool {
		for _, excluded := range []string{excludedLeadBroker, excludedBroker} {
			if excluded != "" && pb.ServerAddress(broker).Equals(pb.ServerAddress(excluded)) {
				return true
			}
		}
		return false
	}
	pickedBrokers := make([]string, 0, count)
	seen := 0
	for _, broker := range brokers {
		if isExcluded(broker) {
			continue
		}
		seen++
		if len(pickedBrokers) < count {
			pickedBrokers = append(pickedBrokers, broker)
		} else if j := rand.IntN(seen); j < count {
			pickedBrokers[j] = broker
		}
	}

	// shuffle the picked brokers
	rand.Shuffle(len(pickedBrokers), func(i, j int) {
		pickedBrokers[i], pickedBrokers[j] = pickedBrokers[j], pickedBrokers[i]
	})

	return pickedBrokers
}

// EnsureAssignmentsToActiveBrokers moves leaders and followers off inactive brokers and
// gives a leader-only partition a follower once another broker is live. A leader moves
// only when a live replacement exists, and a follower is never its own leader. Every
// change of the pair, including the first, bumps the assignment's epoch.
func EnsureAssignmentsToActiveBrokers(activeBrokers cmap.ConcurrentMap[string, *BrokerStats], followerCount int, assignments []*mq_pb.BrokerPartitionAssignment) (hasChanges bool) {
	glog.V(4).Infof("EnsureAssignmentsToActiveBrokers: activeBrokers: %v, followerCount: %d, assignments: %v", activeBrokers.Count(), followerCount, assignments)

	candidates := make([]string, 0, activeBrokers.Count())
	for brokerStatsItem := range activeBrokers.IterBuffered() {
		candidates = append(candidates, brokerStatsItem.Key)
	}

	for _, assignment := range assignments {
		leader, leaderActive := findActiveBroker(activeBrokers, assignment.LeaderBroker)
		follower, followerActive := findActiveBroker(activeBrokers, assignment.FollowerBroker)
		if !leaderActive {
			picked := pickBrokersExcluded(candidates, 1, "", follower)
			if len(picked) == 0 {
				picked = pickBrokersExcluded(candidates, 1, "", "")
			}
			if len(picked) > 0 {
				leader, leaderActive = picked[0], true
			} else {
				leader = assignment.LeaderBroker
			}
		}
		if followerActive && leaderActive && pb.ServerAddress(follower).Equals(pb.ServerAddress(leader)) {
			followerActive = false
		}
		if !followerActive {
			follower = ""
			if picked := pickBrokersExcluded(candidates, 1, leader, ""); len(picked) > 0 {
				follower = picked[0]
			}
		}
		if leader != assignment.LeaderBroker || follower != assignment.FollowerBroker {
			// a leader replicates only to the follower it took the fence with, so a new pair is a new generation
			if leader != "" && (!sameBroker(leader, assignment.LeaderBroker) || !sameBroker(follower, assignment.FollowerBroker)) {
				assignment.Epoch++
			}
			assignment.LeaderBroker, assignment.FollowerBroker = leader, follower
			hasChanges = true
		}
	}

	glog.V(4).Infof("EnsureAssignmentsToActiveBrokers: activeBrokers: %v, followerCount: %d, assignments: %v hasChanges: %v", activeBrokers.Count(), followerCount, assignments, hasChanges)
	return
}

func sameBroker(a, b string) bool {
	return a == b || (a != "" && b != "" && pb.ServerAddress(a).Equals(pb.ServerAddress(b)))
}

// ReassignPartition gives a partition whose pair broke a new pair and the next epoch,
// preferring brokers outside the old pair, which may hold the broken half.
func ReassignPartition(activeBrokers cmap.ConcurrentMap[string, *BrokerStats], assignment *mq_pb.BrokerPartitionAssignment) {
	candidates := make([]string, 0, activeBrokers.Count())
	for brokerStatsItem := range activeBrokers.IterBuffered() {
		candidates = append(candidates, brokerStatsItem.Key)
	}
	pick := func(excluded ...string) string {
		var pool []string
		for _, c := range candidates {
			if !slices.ContainsFunc(excluded, func(e string) bool { return e != "" && pb.ServerAddress(c).Equals(pb.ServerAddress(e)) }) {
				pool = append(pool, c)
			}
		}
		if picked := pickBrokersExcluded(pool, 1, "", ""); len(picked) > 0 {
			return picked[0]
		}
		return ""
	}
	oldLeader, oldFollower := assignment.LeaderBroker, assignment.FollowerBroker
	leader := cmp.Or(pick(oldLeader, oldFollower), pick(oldLeader), pick(), oldLeader)
	follower := cmp.Or(pick(leader, oldLeader, oldFollower), pick(leader, oldLeader), pick(leader))
	assignment.LeaderBroker, assignment.FollowerBroker = leader, follower
	assignment.Epoch++
}
