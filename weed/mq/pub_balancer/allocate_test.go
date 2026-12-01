package pub_balancer

import (
	"fmt"
	"testing"

	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/stretchr/testify/assert"
)

func Test_allocateOneBroker(t *testing.T) {
	brokers := cmap.New[*BrokerStats]()
	brokers.SetIfAbsent("localhost:17777", &BrokerStats{
		TopicPartitionCount: 0,
		CpuUsagePercent:     0,
	})

	tests := []struct {
		name            string
		args            args
		wantAssignments []*mq_pb.BrokerPartitionAssignment
	}{
		{
			name: "test only one broker",
			args: args{
				brokers:        brokers,
				partitionCount: 1,
			},
			wantAssignments: []*mq_pb.BrokerPartitionAssignment{
				{
					LeaderBroker: "localhost:17777",
					Partition: &schema_pb.Partition{
						RingSize:   MaxPartitionCount,
						RangeStart: 0,
						RangeStop:  MaxPartitionCount,
					},
				},
			},
		},
	}
	testThem(t, tests)
}

type args struct {
	brokers        cmap.ConcurrentMap[string, *BrokerStats]
	partitionCount int32
}

func testThem(t *testing.T, tests []struct {
	name            string
	args            args
	wantAssignments []*mq_pb.BrokerPartitionAssignment
}) {
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotAssignments := AllocateTopicPartitions(tt.args.brokers, tt.args.partitionCount)
			assert.Equal(t, len(tt.wantAssignments), len(gotAssignments))
			for i, gotAssignment := range gotAssignments {
				assert.Equal(t, tt.wantAssignments[i].LeaderBroker, gotAssignment.LeaderBroker)
				assert.Equal(t, tt.wantAssignments[i].Partition.RangeStart, gotAssignment.Partition.RangeStart)
				assert.Equal(t, tt.wantAssignments[i].Partition.RangeStop, gotAssignment.Partition.RangeStop)
				assert.Equal(t, tt.wantAssignments[i].Partition.RingSize, gotAssignment.Partition.RingSize)
			}
		})
	}
}

func TestEnsureAssignmentsToActiveBrokersX(t *testing.T) {
	type args struct {
		activeBrokers cmap.ConcurrentMap[string, *BrokerStats]
		followerCount int
		assignments   []*mq_pb.BrokerPartitionAssignment
	}
	activeBrokers := cmap.New[*BrokerStats]()
	activeBrokers.SetIfAbsent("localhost:1", &BrokerStats{})
	activeBrokers.SetIfAbsent("localhost:2", &BrokerStats{})
	activeBrokers.SetIfAbsent("localhost:3", &BrokerStats{})
	activeBrokers.SetIfAbsent("localhost:4", &BrokerStats{})
	activeBrokers.SetIfAbsent("localhost:5", &BrokerStats{})
	activeBrokers.SetIfAbsent("localhost:6", &BrokerStats{})
	lowActiveBrokers := cmap.New[*BrokerStats]()
	lowActiveBrokers.SetIfAbsent("localhost:1", &BrokerStats{})
	lowActiveBrokers.SetIfAbsent("localhost:2", &BrokerStats{})
	singleActiveBroker := cmap.New[*BrokerStats]()
	singleActiveBroker.SetIfAbsent("localhost:1", &BrokerStats{})
	tests := []struct {
		name       string
		args       args
		hasChanges bool
	}{
		{
			name: "test empty leader",
			args: args{
				activeBrokers: activeBrokers,
				followerCount: 1,
				assignments: []*mq_pb.BrokerPartitionAssignment{
					{
						LeaderBroker:   "",
						Partition:      &schema_pb.Partition{},
						FollowerBroker: "localhost:2",
					},
				},
			},
			hasChanges: true,
		},
		{
			name: "test empty follower",
			args: args{
				activeBrokers: activeBrokers,
				followerCount: 1,
				assignments: []*mq_pb.BrokerPartitionAssignment{
					{
						LeaderBroker:   "localhost:1",
						Partition:      &schema_pb.Partition{},
						FollowerBroker: "",
					},
				},
			},
			hasChanges: true,
		},
		{
			name: "test dead follower",
			args: args{
				activeBrokers: activeBrokers,
				followerCount: 1,
				assignments: []*mq_pb.BrokerPartitionAssignment{
					{
						LeaderBroker:   "localhost:1",
						Partition:      &schema_pb.Partition{},
						FollowerBroker: "localhost:200",
					},
				},
			},
			hasChanges: true,
		},
		{
			name: "test dead leader and follower",
			args: args{
				activeBrokers: activeBrokers,
				followerCount: 1,
				assignments: []*mq_pb.BrokerPartitionAssignment{
					{
						LeaderBroker:   "localhost:100",
						Partition:      &schema_pb.Partition{},
						FollowerBroker: "localhost:200",
					},
				},
			},
			hasChanges: true,
		},
		{
			name: "test low active brokers",
			args: args{
				activeBrokers: lowActiveBrokers,
				followerCount: 3,
				assignments: []*mq_pb.BrokerPartitionAssignment{
					{
						LeaderBroker:   "localhost:1",
						Partition:      &schema_pb.Partition{},
						FollowerBroker: "localhost:2",
					},
				},
			},
			hasChanges: false,
		},
		{
			name: "test low active brokers with one follower",
			args: args{
				activeBrokers: lowActiveBrokers,
				followerCount: 1,
				assignments: []*mq_pb.BrokerPartitionAssignment{
					{
						LeaderBroker: "localhost:1",
						Partition:    &schema_pb.Partition{},
					},
				},
			},
			hasChanges: true,
		},
		{
			name: "test single active broker",
			args: args{
				activeBrokers: singleActiveBroker,
				followerCount: 3,
				assignments: []*mq_pb.BrokerPartitionAssignment{
					{
						LeaderBroker:   "localhost:1",
						Partition:      &schema_pb.Partition{},
						FollowerBroker: "localhost:2",
					},
				},
			},
			hasChanges: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fmt.Printf("%v before %v\n", tt.name, tt.args.assignments)
			hasChanges := EnsureAssignmentsToActiveBrokers(tt.args.activeBrokers, tt.args.followerCount, tt.args.assignments)
			assert.Equalf(t, tt.hasChanges, hasChanges, "EnsureAssignmentsToActiveBrokers(%v, %v, %v)", tt.args.activeBrokers, tt.args.followerCount, tt.args.assignments)
			fmt.Printf("%v after %v\n", tt.name, tt.args.assignments)
		})
	}
}

func brokerSet(addresses ...string) cmap.ConcurrentMap[string, *BrokerStats] {
	brokers := cmap.New[*BrokerStats]()
	for _, address := range addresses {
		brokers.Set(address, &BrokerStats{})
	}
	return brokers
}

func TestEnsureAssignmentsNeverFollowsItself(t *testing.T) {
	brokers := brokerSet("localhost:1")
	assignments := AllocateTopicPartitions(brokers, 1)
	for i := 0; i < 10; i++ {
		EnsureAssignmentsToActiveBrokers(brokers, 1, assignments)
	}
	assert.Equal(t, "localhost:1", assignments[0].LeaderBroker)
	assert.Equal(t, "", assignments[0].FollowerBroker)

	brokers = brokerSet("localhost:1", "localhost:2")
	selfFollowing := &mq_pb.BrokerPartitionAssignment{LeaderBroker: "localhost:1", FollowerBroker: "localhost:1"}
	assert.True(t, EnsureAssignmentsToActiveBrokers(brokers, 1, []*mq_pb.BrokerPartitionAssignment{selfFollowing}))
	assert.Equal(t, "localhost:1", selfFollowing.LeaderBroker)
	assert.Equal(t, "localhost:2", selfFollowing.FollowerBroker)
}

func TestEnsureAssignmentsKeepsLeaderWithoutReplacement(t *testing.T) {
	assignment := &mq_pb.BrokerPartitionAssignment{LeaderBroker: "localhost:1", FollowerBroker: "localhost:2"}
	EnsureAssignmentsToActiveBrokers(brokerSet(), 1, []*mq_pb.BrokerPartitionAssignment{assignment})
	assert.Equal(t, "localhost:1", assignment.LeaderBroker)
}

func TestEnsureAssignmentsPromotesTheOnlyLiveFollower(t *testing.T) {
	assignment := &mq_pb.BrokerPartitionAssignment{LeaderBroker: "localhost:1", FollowerBroker: "localhost:2"}
	assert.True(t, EnsureAssignmentsToActiveBrokers(brokerSet("localhost:2"), 1, []*mq_pb.BrokerPartitionAssignment{assignment}))
	assert.Equal(t, "localhost:2", assignment.LeaderBroker)
	assert.Equal(t, "", assignment.FollowerBroker)
}

func TestEnsureAssignmentsLeavesLiveAssignmentsAlone(t *testing.T) {
	assignment := &mq_pb.BrokerPartitionAssignment{LeaderBroker: "localhost:1", FollowerBroker: "localhost:2"}
	assert.False(t, EnsureAssignmentsToActiveBrokers(brokerSet("localhost:1", "localhost:2", "localhost:3"), 1, []*mq_pb.BrokerPartitionAssignment{assignment}))
}

func TestAllocatedAssignmentsStartAtEpochOne(t *testing.T) {
	for _, assignment := range AllocateTopicPartitions(brokerSet("localhost:1", "localhost:2"), 4) {
		assert.Equal(t, int64(1), assignment.Epoch)
	}
	for _, assignment := range AllocateTopicPartitions(brokerSet(), 2) {
		assert.Equal(t, "", assignment.LeaderBroker)
		assert.Equal(t, int64(0), assignment.Epoch)
	}
}

func TestEnsureAssignmentsBumpsEpochWithThePair(t *testing.T) {
	assignment := &mq_pb.BrokerPartitionAssignment{LeaderBroker: "localhost:1", FollowerBroker: "localhost:9", Epoch: 3}
	assert.True(t, EnsureAssignmentsToActiveBrokers(brokerSet("localhost:1", "localhost:2"), 1, []*mq_pb.BrokerPartitionAssignment{assignment}))
	assert.Equal(t, "localhost:2", assignment.FollowerBroker)
	assert.Equal(t, int64(4), assignment.Epoch, "a follower change starts a new generation")

	assert.True(t, EnsureAssignmentsToActiveBrokers(brokerSet("localhost:2"), 1, []*mq_pb.BrokerPartitionAssignment{assignment}))
	assert.Equal(t, "localhost:2", assignment.LeaderBroker)
	assert.Equal(t, int64(5), assignment.Epoch)

	sameBroker := &mq_pb.BrokerPartitionAssignment{LeaderBroker: "localhost:1", FollowerBroker: "localhost:2", Epoch: 2}
	EnsureAssignmentsToActiveBrokers(brokerSet("localhost:1.18001", "localhost:2.18002"), 1, []*mq_pb.BrokerPartitionAssignment{sameBroker})
	assert.Equal(t, int64(2), sameBroker.Epoch, "re-spelling the same pair's addresses keeps the epoch")

	unassigned := &mq_pb.BrokerPartitionAssignment{}
	EnsureAssignmentsToActiveBrokers(brokerSet(), 1, []*mq_pb.BrokerPartitionAssignment{unassigned})
	assert.Equal(t, int64(0), unassigned.Epoch)
	assert.True(t, EnsureAssignmentsToActiveBrokers(brokerSet("localhost:1"), 1, []*mq_pb.BrokerPartitionAssignment{unassigned}))
	assert.Equal(t, int64(1), unassigned.Epoch)
}

// A partition placed while its leader was the only broker gains a follower, as a
// new generation, once another broker is live, and is left alone after that.
func TestLeaderOnlyPartitionGainsAFollower(t *testing.T) {
	assignment := &mq_pb.BrokerPartitionAssignment{LeaderBroker: "localhost:1", Epoch: 1}
	assert.False(t, EnsureAssignmentsToActiveBrokers(brokerSet("localhost:1"), 1, []*mq_pb.BrokerPartitionAssignment{assignment}))
	assert.Equal(t, int64(1), assignment.Epoch)

	brokers := brokerSet("localhost:1", "localhost:2")
	assert.True(t, EnsureAssignmentsToActiveBrokers(brokers, 1, []*mq_pb.BrokerPartitionAssignment{assignment}))
	assert.Equal(t, "localhost:1", assignment.LeaderBroker)
	assert.Equal(t, "localhost:2", assignment.FollowerBroker)
	assert.Equal(t, int64(2), assignment.Epoch)

	assert.False(t, EnsureAssignmentsToActiveBrokers(brokers, 1, []*mq_pb.BrokerPartitionAssignment{assignment}))
	assert.Equal(t, int64(2), assignment.Epoch)
}

func TestReassignPartitionPrefersBrokersOutsideTheOldPair(t *testing.T) {
	assignment := &mq_pb.BrokerPartitionAssignment{LeaderBroker: "localhost:1", FollowerBroker: "localhost:2", Epoch: 4}
	ReassignPartition(brokerSet("localhost:1", "localhost:2", "localhost:3", "localhost:4"), assignment)
	assert.Equal(t, int64(5), assignment.Epoch)
	assert.NotContains(t, []string{"localhost:1", "localhost:2"}, assignment.LeaderBroker)
	assert.NotContains(t, []string{"localhost:1", "localhost:2", assignment.LeaderBroker}, assignment.FollowerBroker)

	// with only the survivor and one more broker, the pair is rebuilt from them
	assignment = &mq_pb.BrokerPartitionAssignment{LeaderBroker: "localhost:1", FollowerBroker: "localhost:2", Epoch: 4}
	ReassignPartition(brokerSet("localhost:2", "localhost:3"), assignment)
	assert.Equal(t, "localhost:3", assignment.LeaderBroker)
	assert.Equal(t, "localhost:2", assignment.FollowerBroker)
	assert.Equal(t, int64(5), assignment.Epoch)

	// a lone survivor leads without a follower
	assignment = &mq_pb.BrokerPartitionAssignment{LeaderBroker: "localhost:1", FollowerBroker: "localhost:2", Epoch: 4}
	ReassignPartition(brokerSet("localhost:2"), assignment)
	assert.Equal(t, "localhost:2", assignment.LeaderBroker)
	assert.Equal(t, "", assignment.FollowerBroker)
}
