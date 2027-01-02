package shell

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/stretchr/testify/assert"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/wdclient/exclusive_locks"
)

type testMoveCase struct {
	name           string
	replication    string
	replicas       []*VolumeReplica
	sourceLocation location
	targetLocation location
	expected       bool
}

func TestIsGoodMove(t *testing.T) {

	var tests = []testMoveCase{

		{
			name:        "test 100 move to wrong data centers",
			replication: "100",
			replicas: []*VolumeReplica{
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
				},
				{
					location: &location{"dc2", "r2", &master_pb.DataNodeInfo{Id: "dn2"}},
				},
			},
			sourceLocation: location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
			targetLocation: location{"dc2", "r3", &master_pb.DataNodeInfo{Id: "dn3"}},
			expected:       false,
		},

		{
			name:        "test 100 move to spread into proper data centers",
			replication: "100",
			replicas: []*VolumeReplica{
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
				},
				{
					location: &location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn2"}},
				},
			},
			sourceLocation: location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn2"}},
			targetLocation: location{"dc2", "r2", &master_pb.DataNodeInfo{Id: "dn3"}},
			expected:       true,
		},

		{
			name:        "test move to the same node",
			replication: "001",
			replicas: []*VolumeReplica{
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
				},
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn2"}},
				},
			},
			sourceLocation: location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn2"}},
			targetLocation: location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn2"}},
			expected:       false,
		},

		{
			name:        "test move to the same rack, but existing node",
			replication: "001",
			replicas: []*VolumeReplica{
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
				},
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn2"}},
				},
			},
			sourceLocation: location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn2"}},
			targetLocation: location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
			expected:       false,
		},

		{
			name:        "test move to the same rack, a new node",
			replication: "001",
			replicas: []*VolumeReplica{
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
				},
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn2"}},
				},
			},
			sourceLocation: location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn2"}},
			targetLocation: location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn3"}},
			expected:       true,
		},

		{
			name:        "test 010 move all to the same rack",
			replication: "010",
			replicas: []*VolumeReplica{
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
				},
				{
					location: &location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn2"}},
				},
			},
			sourceLocation: location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn2"}},
			targetLocation: location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn3"}},
			expected:       false,
		},

		{
			name:        "test 010 move to spread racks",
			replication: "010",
			replicas: []*VolumeReplica{
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
				},
				{
					location: &location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn2"}},
				},
			},
			sourceLocation: location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn2"}},
			targetLocation: location{"dc1", "r3", &master_pb.DataNodeInfo{Id: "dn3"}},
			expected:       true,
		},

		{
			name:        "test 010 move to spread racks",
			replication: "010",
			replicas: []*VolumeReplica{
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
				},
				{
					location: &location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn2"}},
				},
			},
			sourceLocation: location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn2"}},
			targetLocation: location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn3"}},
			expected:       true,
		},

		{
			name:        "test 011 switch which rack has more replicas",
			replication: "011",
			replicas: []*VolumeReplica{
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
				},
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn2"}},
				},
				{
					location: &location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn3"}},
				},
			},
			sourceLocation: location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
			targetLocation: location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn4"}},
			expected:       true,
		},

		{
			name:        "test 011 move the lonely replica to another racks",
			replication: "011",
			replicas: []*VolumeReplica{
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
				},
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn2"}},
				},
				{
					location: &location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn3"}},
				},
			},
			sourceLocation: location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn3"}},
			targetLocation: location{"dc1", "r3", &master_pb.DataNodeInfo{Id: "dn4"}},
			expected:       true,
		},

		{
			name:        "test 011 move to wrong racks",
			replication: "011",
			replicas: []*VolumeReplica{
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
				},
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn2"}},
				},
				{
					location: &location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn3"}},
				},
			},
			sourceLocation: location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
			targetLocation: location{"dc1", "r3", &master_pb.DataNodeInfo{Id: "dn4"}},
			expected:       false,
		},

		{
			name:        "test 011 move all to the same rack",
			replication: "011",
			replicas: []*VolumeReplica{
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn1"}},
				},
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn2"}},
				},
				{
					location: &location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn3"}},
				},
			},
			sourceLocation: location{"dc1", "r2", &master_pb.DataNodeInfo{Id: "dn3"}},
			targetLocation: location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "dn4"}},
			expected:       false,
		},

		{
			// rep 001 allows two copies in one rack; replica-placement alone would
			// permit this, but the target shares a host with another replica, so the
			// machine anti-affinity must reject it.
			name:        "test 001 reject move onto a machine already holding a replica",
			replication: "001",
			replicas: []*VolumeReplica{
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "10.0.0.1:8080"}},
				},
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "10.0.0.2:8080"}},
				},
			},
			sourceLocation: location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "10.0.0.2:8080"}},
			targetLocation: location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "10.0.0.1:8081"}},
			expected:       false,
		},

		{
			name:        "test 001 allow move onto a different machine in the rack",
			replication: "001",
			replicas: []*VolumeReplica{
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "10.0.0.1:8080"}},
				},
				{
					location: &location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "10.0.0.2:8080"}},
				},
			},
			sourceLocation: location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "10.0.0.2:8080"}},
			targetLocation: location{"dc1", "r1", &master_pb.DataNodeInfo{Id: "10.0.0.3:8080"}},
			expected:       true,
		},
	}

	for _, tt := range tests {
		replicaPlacement, _ := super_block.NewReplicaPlacementFromString(tt.replication)
		println("replication:", tt.replication, "expected", tt.expected, "name:", tt.name)
		sourceNode := &Node{
			info: tt.sourceLocation.dataNode,
			dc:   tt.sourceLocation.dc,
			rack: tt.sourceLocation.rack,
		}
		targetNode := &Node{
			info: tt.targetLocation.dataNode,
			dc:   tt.targetLocation.dc,
			rack: tt.targetLocation.rack,
		}
		if isGoodMove(replicaPlacement, tt.replicas, sourceNode, targetNode) != tt.expected {
			t.Errorf("%s: expect %v move from %v to %s, replication:%v",
				tt.name, tt.expected, tt.sourceLocation, tt.targetLocation, tt.replication)
		}
	}

}

func TestBalance(t *testing.T) {
	topologyInfo := parseOutput(topoData)
	volumeServers := collectVolumeServersByDcRackNode(topologyInfo, "", "", "")
	volumeReplicas, _ := collectVolumeReplicaLocations(topologyInfo)
	diskTypes := collectVolumeDiskTypes(topologyInfo)
	c := &commandVolumeBalance{}
	if err := c.balanceVolumeServers(diskTypes, volumeReplicas, volumeServers, nil, "ALL_COLLECTIONS"); err != nil {
		t.Errorf("balance: %v", err)
	}

}

func TestBalanceParallel(t *testing.T) {
	const mb = 1024 * 1024
	volumeSizeLimitMb := uint64(100)

	volumes := make([]*master_pb.VolumeInformationMessage, 0, 8)
	for id := uint32(1); id <= 8; id++ {
		volumes = append(volumes, &master_pb.VolumeInformationMessage{Id: id, Size: 95 * mb})
	}
	fullNode := &Node{
		info: &master_pb.DataNodeInfo{
			Id: "full",
			DiskInfos: map[string]*master_pb.DiskInfo{
				"": {MaxVolumeCount: 10, VolumeCount: int64(len(volumes)), VolumeInfos: volumes},
			},
		},
		dc: "dc1", rack: "rack1",
	}
	emptyNode := &Node{
		info: &master_pb.DataNodeInfo{
			Id: "empty",
			DiskInfos: map[string]*master_pb.DiskInfo{
				"": {MaxVolumeCount: 10},
			},
		},
		dc: "dc1", rack: "rack1",
	}

	c := &commandVolumeBalance{
		volumeSizeLimitMb:  volumeSizeLimitMb,
		maxParallelization: 3,
	}
	runBalance(t, c, []*Node{fullNode, emptyNode})

	if c.movedCount == 0 {
		t.Fatal("expected parallel balance to move at least one volume")
	}
	if diff := len(fullNode.info.DiskInfos[""].VolumeInfos) - len(emptyNode.info.DiskInfos[""].VolumeInfos); diff > 1 || diff < -1 {
		t.Fatalf("expected balanced distribution, got full=%d empty=%d", len(fullNode.info.DiskInfos[""].VolumeInfos), len(emptyNode.info.DiskInfos[""].VolumeInfos))
	}

	seen := make(map[uint32]int)
	for _, node := range []*Node{fullNode, emptyNode} {
		for _, volume := range node.info.DiskInfos[""].VolumeInfos {
			seen[volume.Id]++
		}
	}
	for id, count := range seen {
		if count != 1 {
			t.Fatalf("volume %d appears %d times after parallel balance", id, count)
		}
	}
}

func TestBalanceSkipsRemoteStorageVolumes(t *testing.T) {
	const mb = 1024 * 1024

	for _, maxParallelization := range []int{0, 2} {
		t.Run(fmt.Sprintf("maxParallelization=%d", maxParallelization), func(t *testing.T) {
			volumes := make([]*master_pb.VolumeInformationMessage, 0, 8)
			for id := uint32(1); id <= 8; id++ {
				volume := &master_pb.VolumeInformationMessage{Id: id, Size: 95 * mb}
				if id <= 4 {
					// Make remote volumes sort before ordinary volumes. Without the
					// planner filter, this is the volume that would abort balancing.
					volume.Size = mb
					volume.RemoteStorageName = "remote"
				}
				volumes = append(volumes, volume)
			}
			fullNode := &Node{
				info: &master_pb.DataNodeInfo{
					Id: "full",
					DiskInfos: map[string]*master_pb.DiskInfo{
						"": {MaxVolumeCount: 10, VolumeCount: int64(len(volumes)), VolumeInfos: volumes},
					},
				},
				dc: "dc1", rack: "rack1",
			}
			emptyNode := &Node{
				info: &master_pb.DataNodeInfo{
					Id: "empty",
					DiskInfos: map[string]*master_pb.DiskInfo{
						"": {MaxVolumeCount: 10},
					},
				},
				dc: "dc1", rack: "rack1",
			}
			volumeReplicas := make(map[uint32][]*VolumeReplica, len(volumes))
			for _, volume := range volumes {
				loc := newLocation("dc1", "rack1", fullNode.info)
				volumeReplicas[volume.Id] = []*VolumeReplica{{location: &loc, info: volume}}
			}
			for _, node := range []*Node{fullNode, emptyNode} {
				node.selectVolumes(func(*master_pb.VolumeInformationMessage) bool { return true })
			}

			c := &commandVolumeBalance{
				volumeSizeLimitMb:  100,
				maxParallelization: maxParallelization,
			}
			if err := c.balanceSelectedVolume(types.HardDriveType, volumeReplicas, []*Node{fullNode, emptyNode}); err != nil {
				t.Fatalf("balanceSelectedVolume: %v", err)
			}
			if c.movedCount == 0 {
				t.Fatal("expected ordinary volumes to be moved")
			}
			remoteOnSource := 0
			for _, volume := range fullNode.info.DiskInfos[""].VolumeInfos {
				if volume.RemoteStorageName != "" {
					remoteOnSource++
				}
			}
			if remoteOnSource != 4 {
				t.Fatalf("expected all remote volumes to remain on source, got %d", remoteOnSource)
			}
			if got := len(emptyNode.info.DiskInfos[""].VolumeInfos); got == 0 {
				t.Fatal("expected target to receive ordinary volumes")
			}
			for _, volume := range emptyNode.info.DiskInfos[""].VolumeInfos {
				if volume.RemoteStorageName != "" {
					t.Fatalf("remote volume %d must remain on source", volume.Id)
				}
			}
		})
	}
}

func TestVolumeBalanceMoveOptions(t *testing.T) {
	options := volumeBalanceMoveOptions(&master_pb.VolumeInformationMessage{DiskType: "ssd"}, 1234)
	assert.Equal(t, int64(1234), options.IoBytePerSecond)
}

// Regression test: a freshly added empty volume server must end up sharing the
// data roughly evenly, not having every volume drained onto it. Before the fix,
// adjustAfterMove never updated the per-disk VolumeInfos that the density-based
// capacity function reads, so the planner saw a stale topology and moved every
// volume from the full node onto the empty one.
func TestBalanceDoesNotDrainOntoOneNode(t *testing.T) {
	const mb = 1024 * 1024
	volumeSizeLimitMb := uint64(100)

	makeNode := func(id string, volumes []*master_pb.VolumeInformationMessage) *Node {
		return &Node{
			info: &master_pb.DataNodeInfo{
				Id: id,
				DiskInfos: map[string]*master_pb.DiskInfo{
					"": {
						MaxVolumeCount: 10,
						VolumeCount:    int64(len(volumes)),
						VolumeInfos:    volumes,
					},
				},
			},
			dc:   "dc1",
			rack: "rack1",
		}
	}

	var fullVolumes []*master_pb.VolumeInformationMessage
	for id := uint32(1); id <= 6; id++ {
		fullVolumes = append(fullVolumes, &master_pb.VolumeInformationMessage{Id: id, Size: 95 * mb})
	}
	fullNode := makeNode("full", fullVolumes)
	emptyNode := makeNode("empty", nil)
	nodes := []*Node{fullNode, emptyNode}

	volumeReplicas := map[uint32][]*VolumeReplica{}
	for _, v := range fullVolumes {
		loc := newLocation("dc1", "rack1", fullNode.info)
		volumeReplicas[v.Id] = []*VolumeReplica{{location: &loc, info: v}}
	}

	for _, n := range nodes {
		n.selectVolumes(func(v *master_pb.VolumeInformationMessage) bool { return true })
	}

	c := &commandVolumeBalance{volumeSizeLimitMb: volumeSizeLimitMb}
	if err := c.balanceSelectedVolume(types.HardDriveType, volumeReplicas, nodes); err != nil {
		t.Fatalf("balanceSelectedVolume: %v", err)
	}

	fullCount := len(fullNode.info.DiskInfos[""].VolumeInfos)
	emptyCount := len(emptyNode.info.DiskInfos[""].VolumeInfos)
	if fullCount == 0 || emptyCount == 0 {
		t.Fatalf("expected volumes spread across both nodes, got full=%d empty=%d", fullCount, emptyCount)
	}
	if diff := fullCount - emptyCount; diff > 1 || diff < -1 {
		t.Fatalf("expected balanced distribution within one volume, got full=%d empty=%d", fullCount, emptyCount)
	}
}

// byteFullNode physically holds twice the data of mediumNode but its
// MaxVolumeCount was configured too high for its disk, so the default slot-density
// metric ranks it as the emptiest server and drains mediumNode onto it (verified
// by the default-mode sub-assertion below). With -byDiskUsage the ranking is by
// actual data held, so the fuller server becomes the move source and the two end
// up evenly distributed by data.
func TestBalanceByDiskUsage(t *testing.T) {
	const mb = 1024 * 1024
	volumeSizeLimitMb := uint64(100)

	makeNode := func(id string, maxVolumeCount int64, volumes []*master_pb.VolumeInformationMessage) *Node {
		return &Node{
			info: &master_pb.DataNodeInfo{
				Id: id,
				DiskInfos: map[string]*master_pb.DiskInfo{
					"": {
						MaxVolumeCount: maxVolumeCount,
						VolumeCount:    int64(len(volumes)),
						VolumeInfos:    volumes,
					},
				},
			},
			dc:   "dc1",
			rack: "rack1",
		}
	}

	mkVolumes := func(start, n uint32) []*master_pb.VolumeInformationMessage {
		var vs []*master_pb.VolumeInformationMessage
		for id := start; id < start+n; id++ {
			vs = append(vs, &master_pb.VolumeInformationMessage{Id: id, Size: 95 * mb})
		}
		return vs
	}

	dataBytes := func(n *Node) uint64 {
		var sum uint64
		for _, v := range n.info.DiskInfos[""].VolumeInfos {
			sum += v.Size
		}
		return sum
	}
	volumeCount := func(n *Node) int { return len(n.info.DiskInfos[""].VolumeInfos) }

	setup := func() (*Node, *Node, []*Node, map[uint32][]*VolumeReplica) {
		byteFullNode := makeNode("byte-full", 1000, mkVolumes(1, 20))
		mediumNode := makeNode("half-full", 30, mkVolumes(101, 10))
		nodes := []*Node{byteFullNode, mediumNode}
		volumeReplicas := map[uint32][]*VolumeReplica{}
		for _, n := range nodes {
			for _, v := range n.info.DiskInfos[""].VolumeInfos {
				loc := newLocation("dc1", "rack1", n.info)
				volumeReplicas[v.Id] = []*VolumeReplica{{location: &loc, info: v}}
			}
			n.selectVolumes(func(v *master_pb.VolumeInformationMessage) bool { return true })
		}
		return byteFullNode, mediumNode, nodes, volumeReplicas
	}

	// Default mode: the over-configured MaxVolumeCount makes the fuller server the
	// target, so it gains even more data. This is the reported pathology.
	byteFullNode, _, nodes, volumeReplicas := setup()
	before := dataBytes(byteFullNode)
	c := &commandVolumeBalance{volumeSizeLimitMb: volumeSizeLimitMb}
	if err := c.balanceSelectedVolume(types.HardDriveType, volumeReplicas, nodes); err != nil {
		t.Fatalf("default balanceSelectedVolume: %v", err)
	}
	if dataBytes(byteFullNode) <= before {
		t.Fatalf("expected default mode to pile onto the fuller server (the bug), but it did not: %d MB -> %d MB", before/mb, dataBytes(byteFullNode)/mb)
	}

	// -byDiskUsage: the fuller server is recognized as full, so it sheds data and
	// the two servers converge to an even data distribution.
	byteFullNode, mediumNode, nodes, volumeReplicas := setup()
	before = dataBytes(byteFullNode)
	c = &commandVolumeBalance{volumeSizeLimitMb: volumeSizeLimitMb, byDiskUsage: true}
	if err := c.balanceSelectedVolume(types.HardDriveType, volumeReplicas, nodes); err != nil {
		t.Fatalf("byDiskUsage balanceSelectedVolume: %v", err)
	}
	if got := dataBytes(byteFullNode); got >= before {
		t.Fatalf("-byDiskUsage should drain the fuller server, but it did not shrink: %d MB -> %d MB", before/mb, got/mb)
	}
	if diff := volumeCount(byteFullNode) - volumeCount(mediumNode); diff > 1 || diff < -1 {
		t.Fatalf("-byDiskUsage should even out the data, got byte-full=%d half-full=%d volumes",
			volumeCount(byteFullNode), volumeCount(mediumNode))
	}
}

// When volume servers report physical disk bytes, -byDiskUsage should use the
// filesystem fullness as the source ranking. This covers the production-shaped
// case where a 99%-used disk does not have the largest sum of regular
// VolumeInfos, so ranking by volume bytes alone drains the wrong server.
func TestBalanceByDiskUsageUsesPhysicalDiskUsageWhenReported(t *testing.T) {
	const gb = 1024 * 1024 * 1024
	volumeSizeLimitMb := uint64(1024)

	physicalFull := makeByteNode("physical-full", 2000, 1000*gb, 10*gb, mkByteVolumes(1, 5, 1000)) // 99% used
	dataHeavy := makeByteNode("data-heavy", 2000, 1000*gb, 530*gb, mkByteVolumes(101, 20, 1000))   // 47% used, more volume bytes
	target := makeByteNode("target", 2000, 1000*gb, 900*gb, mkByteVolumes(201, 1, 1000))           // 10% used
	beforePhysicalFull := volCount(physicalFull)
	beforeDataHeavy := volCount(dataHeavy)
	beforeTarget := volCount(target)

	c := &commandVolumeBalance{
		volumeSizeLimitMb:         volumeSizeLimitMb,
		byDiskUsage:               true,
		diskUsageHighWaterPercent: 90,
	}
	runBalance(t, c, []*Node{physicalFull, dataHeavy, target})

	if got := volCount(physicalFull); got >= beforePhysicalFull {
		t.Fatalf("-byDiskUsage should drain the physically fullest server, got %d volumes (was %d)", got, beforePhysicalFull)
	}
	if got := volCount(dataHeavy); got != beforeDataHeavy {
		t.Fatalf("-byDiskUsage should not drain the lower physical-usage data-heavy server first, got %d volumes (was %d)", got, beforeDataHeavy)
	}
	if got := volCount(target); got <= beforeTarget {
		t.Fatalf("expected the low-usage target to receive volumes, got %d volumes (was %d)", got, beforeTarget)
	}
}

// A fleet where only some servers report physical disk bytes must not mix the
// percent scale with the volume-bytes scale: a non-reporting server's ratio is
// whole volume-equivalents while reporting servers stay below 1.0, so the
// balancer would drain a nearly empty old-build server onto physically fuller
// ones. With mixed reporting, ranking falls back to data size for everyone.
func TestBalanceByDiskUsageMixedReportingFallsBackToDataSize(t *testing.T) {
	const gb = 1024 * 1024 * 1024

	oldEmpty := makeByteNode("old-empty", 2000, 0, 0, mkByteVolumes(1, 2, 1000)) // no disk bytes reported
	newFull := makeByteNode("new-full", 2000, 1000*gb, 500*gb, mkByteVolumes(101, 20, 1000))
	newTarget := makeByteNode("new-target", 2000, 1000*gb, 990*gb, mkByteVolumes(201, 1, 1000))
	beforeOldEmpty := volCount(oldEmpty)
	beforeNewFull := volCount(newFull)

	c := &commandVolumeBalance{
		volumeSizeLimitMb:         1024,
		byDiskUsage:               true,
		diskUsageHighWaterPercent: 90,
	}
	runBalance(t, c, []*Node{oldEmpty, newFull, newTarget})

	if got := volCount(oldEmpty); got < beforeOldEmpty {
		t.Fatalf("the nearly empty non-reporting server should not be drained, got %d volumes (was %d)", got, beforeOldEmpty)
	}
	if got := volCount(newFull); got >= beforeNewFull {
		t.Fatalf("the data-heavy server should drain under the fallback ranking, got %d volumes (was %d)", got, beforeNewFull)
	}
}

// slotNode is a 1000 GB disk with 10 GB volumes, so each volume is one percent
// of it, used percent used. Without free it has no free volume slot.
func slotNode(id string, firstVolumeId uint32, used uint32, free bool) *Node {
	const gb = 1024 * 1024 * 1024
	maxVolumeCount := int64(used)
	if free {
		maxVolumeCount = 100
	}
	return makeByteNode(id, maxVolumeCount, 1000*gb, uint64(100-used)*10*gb, mkByteVolumes(firstVolumeId, used, 10*1024))
}

func diskUsedPercent(n *Node) uint64 {
	disk := n.info.DiskInfos[""]
	return (disk.DiskTotalBytes - disk.DiskFreeBytes) * 100 / disk.DiskTotalBytes
}

// -byDiskUsage never moves a volume onto a server without a free volume slot.
// When such a server is emptier than the rest, its capacity must not pull the
// ideal ratio down: here it held the ideal at 57%, below the 60%-used target,
// so the 90%-used server was never drained.
func TestBalanceByDiskUsageLeavesOutEmptierServersWithoutFreeSlots(t *testing.T) {
	slotless := slotNode("slotless", 1, 20, false)
	full := slotNode("full", 101, 90, true)
	target := slotNode("target", 201, 60, true)

	c := &commandVolumeBalance{volumeSizeLimitMb: 10 * 1024, byDiskUsage: true, diskUsageHighWaterPercent: 90}
	runBalance(t, c, []*Node{slotless, full, target})

	if got := volCount(slotless); got != 20 {
		t.Fatalf("server without free slots holds %d volumes, want its 20 untouched", got)
	}
	if got, want := diskUsedPercent(full), uint64(75); got != want {
		t.Errorf("full server at %d%% used, want it drained to the %d%% the servers with free slots share", got, want)
	}
	if got, want := diskUsedPercent(target), uint64(75); got != want {
		t.Errorf("target at %d%% used, want %d%%", got, want)
	}
}

// Leaving a server out raises the ideal, which can put another server without
// free slots below it: the 65%-used one is above the first ideal (62.5%) but
// below the next (80%), which the 80%-used target cannot go under.
func TestBalanceByDiskUsageLeavesOutServersBelowTheRaisedIdeal(t *testing.T) {
	emptier := slotNode("slotless-10", 1, 10, false)
	nearer := slotNode("slotless-65", 101, 65, false)
	full := slotNode("full", 201, 95, true)
	target := slotNode("target", 301, 80, true)

	c := &commandVolumeBalance{volumeSizeLimitMb: 10 * 1024, byDiskUsage: true, diskUsageHighWaterPercent: 90}
	runBalance(t, c, []*Node{emptier, nearer, full, target})

	if volCount(emptier) != 10 || volCount(nearer) != 65 {
		t.Fatalf("servers without free slots hold %d and %d volumes, want 10 and 65", volCount(emptier), volCount(nearer))
	}
	if got := diskUsedPercent(full); got >= 95 {
		t.Errorf("full server still at %d%% used, want it drained toward the 87.5%% the others share", got)
	}
	if got := diskUsedPercent(target); got <= 80 || got >= 90 {
		t.Errorf("target at %d%% used, want it filled above 80%% and kept under the 90%% gate", got)
	}
}

// A server without free slots whose usage is under one volume is left out by
// its raw ratio, zero, not by the floor DensityRatio gives an empty server:
// here that floor (0.5 of a one-volume disk) kept the ideal at 39.8%, under the
// 39%-used target's next ratio.
func TestBalanceByDiskUsageLeavesOutAServerWithoutFreeSlotsUsingUnderOneVolume(t *testing.T) {
	const gb = 1024 * 1024 * 1024
	tiny := makeByteNode("tiny-slotless", 1, 10*gb, 9*gb, mkByteVolumes(1, 1, 1024))
	full := slotNode("full", 101, 41, true)
	target := slotNode("target", 201, 39, true)

	c := &commandVolumeBalance{volumeSizeLimitMb: 10 * 1024, byDiskUsage: true, diskUsageHighWaterPercent: 90}
	runBalance(t, c, []*Node{tiny, full, target})

	if got := volCount(tiny); got != 1 {
		t.Fatalf("server without free slots holds %d volumes, want its 1 untouched", got)
	}
	if got := diskUsedPercent(full); got != 40 {
		t.Errorf("full server at %d%% used, want one volume moved to reach the 40%% ideal", got)
	}
	if got := diskUsedPercent(target); got != 40 {
		t.Errorf("target at %d%% used, want 40%%", got)
	}
}

// A server without free slots that is fuller than the rest still counts in the
// ideal and is drained, as a source.
func TestBalanceByDiskUsageDrainsAFullServerWithoutFreeSlots(t *testing.T) {
	full := slotNode("slotless-full", 1, 95, false)
	target := slotNode("target", 101, 50, true)

	c := &commandVolumeBalance{volumeSizeLimitMb: 10 * 1024, byDiskUsage: true, diskUsageHighWaterPercent: 90}
	runBalance(t, c, []*Node{full, target})

	if got := diskUsedPercent(full); got > 73 {
		t.Errorf("full server without free slots at %d%% used, want it drained to the 72.5%% ideal", got)
	}
	if got := diskUsedPercent(target); got < 72 {
		t.Errorf("target at %d%% used, want it filled to the 72.5%% ideal", got)
	}
}

// A server in maintenance mode takes no volume, and its empty slots do not hold
// the other servers below an even split.
func TestBalanceMovesNothingToAServerInMaintenance(t *testing.T) {
	maintenance := makeByteNode("maintenance", 10, 0, 0, nil)
	maintenance.info.Maintenance = true
	full := makeByteNode("full", 10, 0, 0, mkByteVolumes(1, 9, 95))
	partial := makeByteNode("partial", 10, 0, 0, mkByteVolumes(101, 1, 95))

	runBalance(t, &commandVolumeBalance{volumeSizeLimitMb: 100}, []*Node{maintenance, full, partial})

	got := []int{volCount(maintenance), volCount(full), volCount(partial)}
	assert.Equal(t, []int{0, 5, 5}, got, "volumes on maintenance, full, partial")
}

// makeByteNode builds a single-disk Node carrying physical disk bytes, for the
// disk-fullness gate tests.
func makeByteNode(id string, maxVolumeCount int64, totalBytes, freeBytes uint64, volumes []*master_pb.VolumeInformationMessage) *Node {
	return &Node{
		info: &master_pb.DataNodeInfo{
			Id: id,
			DiskInfos: map[string]*master_pb.DiskInfo{
				"": {
					MaxVolumeCount: maxVolumeCount,
					VolumeCount:    int64(len(volumes)),
					VolumeInfos:    volumes,
					DiskTotalBytes: totalBytes,
					DiskFreeBytes:  freeBytes,
				},
			},
		},
		dc:   "dc1",
		rack: "rack1",
	}
}

func mkByteVolumes(start, n uint32, sizeMb uint64) []*master_pb.VolumeInformationMessage {
	const mb = 1024 * 1024
	var vs []*master_pb.VolumeInformationMessage
	for id := start; id < start+n; id++ {
		vs = append(vs, &master_pb.VolumeInformationMessage{Id: id, Size: sizeMb * mb})
	}
	return vs
}

func runBalance(t *testing.T, c *commandVolumeBalance, nodes []*Node) {
	t.Helper()
	if err := balanceNodes(c, nodes); err != nil {
		t.Fatalf("balanceSelectedVolume: %v", err)
	}
}

func balanceNodes(c *commandVolumeBalance, nodes []*Node) error {
	volumeReplicas := map[uint32][]*VolumeReplica{}
	for _, n := range nodes {
		for _, v := range n.info.DiskInfos[""].VolumeInfos {
			loc := newLocation("dc1", "rack1", n.info)
			volumeReplicas[v.Id] = []*VolumeReplica{{location: &loc, info: v}}
		}
		n.selectVolumes(func(v *master_pb.VolumeInformationMessage) bool { return true })
	}
	return c.balanceSelectedVolume(types.HardDriveType, volumeReplicas, nodes)
}

func volCount(n *Node) int { return len(n.info.DiskInfos[""].VolumeInfos) }

// balanceTestVolumeServer answers the RPCs of a volume move for the volumes it
// has. Copying to it gives it the volume.
type balanceTestVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	copyFailure string

	mu      sync.Mutex
	volumes map[uint32]bool
}

func (s *balanceTestVolumeServer) find(volumeId uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.volumes[volumeId] {
		return fmt.Errorf("not found volume id %d", volumeId)
	}
	return nil
}

func (s *balanceTestVolumeServer) set(volumeId uint32, exists bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.volumes[volumeId] = exists
}

func (s *balanceTestVolumeServer) VolumeStatus(_ context.Context, req *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	return &volume_server_pb.VolumeStatusResponse{}, s.find(req.VolumeId)
}

func (s *balanceTestVolumeServer) VolumeMarkReadonly(_ context.Context, req *volume_server_pb.VolumeMarkReadonlyRequest) (*volume_server_pb.VolumeMarkReadonlyResponse, error) {
	return &volume_server_pb.VolumeMarkReadonlyResponse{}, s.find(req.VolumeId)
}

func (s *balanceTestVolumeServer) VolumeMarkWritable(_ context.Context, req *volume_server_pb.VolumeMarkWritableRequest) (*volume_server_pb.VolumeMarkWritableResponse, error) {
	return &volume_server_pb.VolumeMarkWritableResponse{}, s.find(req.VolumeId)
}

func (s *balanceTestVolumeServer) ReadVolumeFileStatus(_ context.Context, req *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	return &volume_server_pb.ReadVolumeFileStatusResponse{VolumeId: req.VolumeId}, s.find(req.VolumeId)
}

func (s *balanceTestVolumeServer) VolumeCopy(req *volume_server_pb.VolumeCopyRequest, stream volume_server_pb.VolumeServer_VolumeCopyServer) error {
	if s.copyFailure != "" {
		return fmt.Errorf("%s", s.copyFailure)
	}
	s.set(req.VolumeId, true)
	return stream.Send(&volume_server_pb.VolumeCopyResponse{LastAppendAtNs: 1})
}

func (s *balanceTestVolumeServer) VolumeTailReceiver(_ context.Context, req *volume_server_pb.VolumeTailReceiverRequest) (*volume_server_pb.VolumeTailReceiverResponse, error) {
	return &volume_server_pb.VolumeTailReceiverResponse{}, s.find(req.VolumeId)
}

func (s *balanceTestVolumeServer) VolumeDelete(_ context.Context, req *volume_server_pb.VolumeDeleteRequest) (*volume_server_pb.VolumeDeleteResponse, error) {
	err := s.find(req.VolumeId)
	s.set(req.VolumeId, false)
	return &volume_server_pb.VolumeDeleteResponse{}, err
}

// balanceTestNodes starts a server with the volumes 1 to 8 in the topology, of
// which it has lost some, and an empty one. A balance picks the largest of them
// first, which is the one with the lowest id.
func balanceTestNodes(t *testing.T, lost ...uint32) (source, target *balanceTestVolumeServer, nodes []*Node) {
	source = &balanceTestVolumeServer{volumes: map[uint32]bool{}}
	target = &balanceTestVolumeServer{volumes: map[uint32]bool{}}
	volumes := mkByteVolumes(1, 8, 100)
	for _, v := range volumes {
		v.Size -= uint64(v.Id) * 1024 * 1024
		source.volumes[v.Id] = true
	}
	for _, id := range lost {
		source.volumes[id] = false
	}
	for i, server := range []*balanceTestVolumeServer{source, target} {
		node := makeByteNode("", 10, 0, 0, nil)
		started := startConfigureReplicationTestVolumeServer(t, server)
		node.info.Id, node.info.GrpcPort = started.Id, started.GrpcPort
		if i == 0 {
			node.info.DiskInfos[""].VolumeInfos = volumes
			node.info.DiskInfos[""].VolumeCount = int64(len(volumes))
		}
		nodes = append(nodes, node)
	}
	return source, target, nodes
}

func balanceTestCommand(volumesPerExec, maxParallelization int) *commandVolumeBalance {
	commandEnv, _ := configureReplicationTestEnv()
	commandEnv.noLock = true
	return &commandVolumeBalance{
		commandEnv:         commandEnv,
		applyBalancing:     true,
		volumeSizeLimitMb:  100,
		volumesPerExec:     volumesPerExec,
		maxParallelization: maxParallelization,
	}
}

// The shell has one object per command, which runs again and again.
func TestBalanceForgetsVolumeByOfTheRunBefore(t *testing.T) {
	commandEnv, _ := configureReplicationTestEnv()
	commandEnv.locker = exclusive_locks.NewExclusiveLocker(nil, "shell")
	c := &commandVolumeBalance{}
	for _, tc := range []struct {
		args []string
		full bool
	}{{[]string{"-volumeBy=ACTIVE"}, false}, {nil, true}} {
		// not locked, so it stops before it asks the master
		if err := c.Do(tc.args, commandEnv, io.Discard); err == nil {
			t.Fatal("balanced without the lock")
		}
		if got := selectVolumesByActive(100*1024*1024, c.volumeByActive, 100); got != tc.full {
			t.Errorf("volume.balance %v: full volumes selected %t, want %t", tc.args, got, tc.full)
		}
	}
}

// A balance runs for long, and collections are deleted while it does. The
// volumes gone since the topology was read must not keep the others in place.
func TestBalanceSkipsVolumesDeletedMeanwhile(t *testing.T) {
	for _, maxParallelization := range []int{1, 4} {
		t.Run(fmt.Sprintf("maxParallelization=%d", maxParallelization), func(t *testing.T) {
			// With half of its volumes gone the source is at the ideal ratio of
			// the topology as it was read, though it has all of the others.
			source, target, nodes := balanceTestNodes(t, 1, 2, 3, 4)
			c := balanceTestCommand(0, maxParallelization)
			if err := balanceNodes(c, nodes); err != nil {
				t.Fatalf("a deleted volume stopped the balance: %v", err)
			}

			moved := 0
			for id := uint32(1); id <= 8; id++ {
				onSource, onTarget := source.find(id) == nil, target.find(id) == nil
				if id <= 4 && (onSource || onTarget) {
					t.Errorf("volume %d exists again", id)
				}
				if id > 4 && onSource == onTarget {
					t.Errorf("volume %d: on source %v, on target %v, want it on one", id, onSource, onTarget)
				}
				if onTarget {
					moved++
				}
			}
			if moved != 2 {
				t.Errorf("moved %d of the 4 volumes left, want 2", moved)
			}
			if c.movedCount != moved {
				t.Errorf("counted %d moves, want %d", c.movedCount, moved)
			}
			// The deleted ones count as data of neither server.
			for i, want := range []int{4 - moved, moved} {
				disk := nodes[i].info.DiskInfos[""]
				if len(disk.VolumeInfos) != want || disk.VolumeCount != int64(want) {
					t.Errorf("server %d: %d volumes and a count of %d in the plan, want %d", i, len(disk.VolumeInfos), disk.VolumeCount, want)
				}
			}
		})
	}
}

func TestBalanceDoesNotCountDeletedVolumesAsMoves(t *testing.T) {
	_, target, nodes := balanceTestNodes(t, 1, 2)
	c := balanceTestCommand(2, 1)
	if err := balanceNodes(c, nodes); err != nil {
		t.Fatalf("balanceSelectedVolume: %v", err)
	}
	moved := 0
	for id := uint32(1); id <= 8; id++ {
		if target.find(id) == nil {
			moved++
		}
	}
	if moved != 2 {
		t.Errorf("moved %d volumes with volumesPerExec=2", moved)
	}
}

func TestBalanceStopsAtAnotherFailure(t *testing.T) {
	_, target, nodes := balanceTestNodes(t)
	target.copyFailure = "disk error"
	err := balanceNodes(balanceTestCommand(0, 1), nodes)
	if err == nil || !strings.Contains(err.Error(), "disk error") {
		t.Fatalf("expected the copy failure, got: %v", err)
	}
	if got := volCount(nodes[0]); got != 8 {
		t.Errorf("%d volumes left in the plan of the source, want all 8", got)
	}
}

// Issue #10160 root-cause guard: a server whose physical disk is near full must
// not be chosen as a move target, even when an over-configured maxVolumeCount
// makes the slot-density metric rank it as the emptiest node. The gate is on by
// default, disables at 0, and falls back to slot-only behavior when the server
// does not report disk bytes.
func TestBalanceSkipsPhysicallyFullTarget(t *testing.T) {
	const gb = 1024 * 1024 * 1024
	volumeSizeLimitMb := uint64(1024) // 1 GiB volumes

	// source: tight slot budget, so it ranks as the move source.
	// fullDisk: huge maxVolumeCount (mis-set) but disk is physically 96% full.
	build := func(fullDiskTotal, fullDiskFree uint64) (*Node, *Node) {
		source := makeByteNode("source", 10, 1000*gb, 200*gb, mkByteVolumes(1, 8, 1000))
		fullDisk := makeByteNode("disk-full", 1000, fullDiskTotal, fullDiskFree, mkByteVolumes(101, 1, 1000))
		return source, fullDisk
	}

	// Gate on (default 90%): the 96%-full server is never a target -> no move.
	source, fullDisk := build(1000*gb, 40*gb)
	c := &commandVolumeBalance{volumeSizeLimitMb: volumeSizeLimitMb, diskUsageHighWaterPercent: 90}
	runBalance(t, c, []*Node{source, fullDisk})
	if got := volCount(fullDisk); got != 1 {
		t.Fatalf("gate on: expected no move onto 96%%-full server, got %d volumes (was 1)", got)
	}

	// Gate off (0): the old behavior piles onto the byte-full server.
	source, fullDisk = build(1000*gb, 40*gb)
	c = &commandVolumeBalance{volumeSizeLimitMb: volumeSizeLimitMb, diskUsageHighWaterPercent: 0}
	runBalance(t, c, []*Node{source, fullDisk})
	if got := volCount(fullDisk); got <= 1 {
		t.Fatalf("gate off: expected moves onto the byte-full server (the bug), got %d volumes", got)
	}

	// Fallback: server reports no disk bytes (DiskTotalBytes==0) -> not gated.
	source, fullDisk = build(0, 0)
	c = &commandVolumeBalance{volumeSizeLimitMb: volumeSizeLimitMb, diskUsageHighWaterPercent: 90}
	runBalance(t, c, []*Node{source, fullDisk})
	if got := volCount(fullDisk); got <= 1 {
		t.Fatalf("fallback: expected slot-only behavior to move onto the server, got %d volumes", got)
	}
}

// With the gate on, balancing steers moves to a physically empty disk and away
// from a physically full one when both look equally empty by slot density.
func TestBalanceGateSteersToEmptierDisk(t *testing.T) {
	const gb = 1024 * 1024 * 1024
	volumeSizeLimitMb := uint64(1024)

	source := makeByteNode("source", 10, 1000*gb, 300*gb, mkByteVolumes(1, 8, 1000))
	fullDisk := makeByteNode("disk-full", 1000, 1000*gb, 40*gb, mkByteVolumes(101, 1, 1000))    // 96% used -> gated
	emptyDisk := makeByteNode("disk-empty", 1000, 1000*gb, 900*gb, mkByteVolumes(201, 1, 1000)) // 10% used -> ok

	c := &commandVolumeBalance{volumeSizeLimitMb: volumeSizeLimitMb, diskUsageHighWaterPercent: 90}
	runBalance(t, c, []*Node{source, fullDisk, emptyDisk})

	if got := volCount(fullDisk); got != 1 {
		t.Fatalf("expected no move onto the physically full disk, got %d volumes (was 1)", got)
	}
	if got := volCount(emptyDisk); got <= 1 {
		t.Fatalf("expected moves onto the physically empty disk, got %d volumes", got)
	}
}

// volumesPerExec caps the number of moves performed in a single execution.
func TestBalanceVolumesPerExec(t *testing.T) {
	const mb = 1024 * 1024
	volumeSizeLimitMb := uint64(100)

	makeNode := func(id string, volumes []*master_pb.VolumeInformationMessage) *Node {
		return &Node{
			info: &master_pb.DataNodeInfo{
				Id: id,
				DiskInfos: map[string]*master_pb.DiskInfo{
					"": {
						MaxVolumeCount: 10,
						VolumeCount:    int64(len(volumes)),
						VolumeInfos:    volumes,
					},
				},
			},
			dc:   "dc1",
			rack: "rack1",
		}
	}

	var fullVolumes []*master_pb.VolumeInformationMessage
	for id := uint32(1); id <= 6; id++ {
		fullVolumes = append(fullVolumes, &master_pb.VolumeInformationMessage{Id: id, Size: 95 * mb})
	}
	fullNode := makeNode("full", fullVolumes)
	emptyNode := makeNode("empty", nil)
	nodes := []*Node{fullNode, emptyNode}

	volumeReplicas := map[uint32][]*VolumeReplica{}
	for _, v := range fullVolumes {
		loc := newLocation("dc1", "rack1", fullNode.info)
		volumeReplicas[v.Id] = []*VolumeReplica{{location: &loc, info: v}}
	}

	for _, n := range nodes {
		n.selectVolumes(func(v *master_pb.VolumeInformationMessage) bool { return true })
	}

	c := &commandVolumeBalance{volumeSizeLimitMb: volumeSizeLimitMb, volumesPerExec: 1}
	if err := c.balanceSelectedVolume(types.HardDriveType, volumeReplicas, nodes); err != nil {
		t.Fatalf("balanceSelectedVolume: %v", err)
	}

	if c.movedCount != 1 {
		t.Fatalf("expected exactly 1 move with volumesPerExec=1, got %d", c.movedCount)
	}
	if got := len(emptyNode.info.DiskInfos[""].VolumeInfos); got != 1 {
		t.Fatalf("expected empty node to receive exactly 1 volume, got %d", got)
	}
}

func TestVolumeSelection(t *testing.T) {
	topologyInfo := parseOutput(topoData)

	vids, err := collectVolumeIdsForTierChange(topologyInfo, 1000, types.ToDiskType(types.HddType), "", "", 20.0, 0)
	if err != nil {
		t.Errorf("collectVolumeIdsForTierChange: %v", err)
	}
	assert.Equal(t, 378, len(vids))

}

func TestDeleteEmptySelection(t *testing.T) {
	topologyInfo := parseOutput(topoData)

	eachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		for _, diskInfo := range dn.DiskInfos {
			for _, v := range diskInfo.VolumeInfos {
				if v.Size <= super_block.SuperBlockSize && v.ModifiedAtSecond > 0 {
					fmt.Printf("empty volume %d from %s\n", v.Id, dn.Id)
				}
			}
		}
	})

}

func TestSplitCSVSet(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want map[string]bool
	}{
		{"empty input is empty set (no filter)", "", map[string]bool{}},
		{"whitespace only is empty set (no filter)", "   ", map[string]bool{}},
		{"commas only is empty set (no filter)", ",,,", map[string]bool{}},
		{"whitespace and commas only is empty set (no filter)", " , , ", map[string]bool{}},
		{"single", "rack1", map[string]bool{"rack1": true}},
		{"multi", "rack1,rack2", map[string]bool{"rack1": true, "rack2": true}},
		{"trims whitespace", " rack1 , rack2 ", map[string]bool{"rack1": true, "rack2": true}},
		{"skips empty items", "rack1,,rack2,", map[string]bool{"rack1": true, "rack2": true}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, splitCSVSet(tc.in))
		})
	}
}

// Regression test for the rack/node filter that previously used
// strings.Contains, which falsely matched any id that was a substring of the
// user-supplied flag value (e.g. -racks=rack10 also matched rack1).
func TestCollectVolumeServersByDcRackNode_RackFilter(t *testing.T) {
	topo := &master_pb.TopologyInfo{
		DataCenterInfos: []*master_pb.DataCenterInfo{{
			Id: "dc1",
			RackInfos: []*master_pb.RackInfo{
				{Id: "rack1", DataNodeInfos: []*master_pb.DataNodeInfo{{Id: "n1"}}},
				{Id: "rack10", DataNodeInfos: []*master_pb.DataNodeInfo{{Id: "n10"}}},
				{Id: "rack2", DataNodeInfos: []*master_pb.DataNodeInfo{{Id: "n2"}}},
			},
		}},
	}

	got := collectVolumeServersByDcRackNode(topo, "", "rack10", "")
	if assert.Len(t, got, 1, "-racks=rack10 should not match rack1") {
		assert.Equal(t, "rack10", got[0].rack)
	}

	got = collectVolumeServersByDcRackNode(topo, "", "rack1,rack2", "")
	racks := map[string]bool{}
	for _, n := range got {
		racks[n.rack] = true
	}
	assert.Equal(t, map[string]bool{"rack1": true, "rack2": true}, racks,
		"-racks=rack1,rack2 should match exactly those two, not rack10")
}

// Regression test for the -nodes filter, mirroring the rack-filter case.
// Uses bare ids (no :port suffix) so that "node1" is a true substring of
// "node10": under the old strings.Contains implementation,
// -nodes=node10 wrongly included node1 as well.
func TestCollectVolumeServersByDcRackNode_NodeFilter(t *testing.T) {
	topo := &master_pb.TopologyInfo{
		DataCenterInfos: []*master_pb.DataCenterInfo{{
			Id: "dc1",
			RackInfos: []*master_pb.RackInfo{{
				Id: "rack1",
				DataNodeInfos: []*master_pb.DataNodeInfo{
					{Id: "node1"},
					{Id: "node10"},
					{Id: "node2"},
				},
			}},
		}},
	}

	got := collectVolumeServersByDcRackNode(topo, "", "", "node10")
	if assert.Len(t, got, 1, "-nodes=node10 should not match node1") {
		assert.Equal(t, "node10", got[0].info.Id)
	}

	got = collectVolumeServersByDcRackNode(topo, "", "", "node1,node2")
	nodes := map[string]bool{}
	for _, n := range got {
		nodes[n.info.Id] = true
	}
	assert.Equal(t, map[string]bool{"node1": true, "node2": true}, nodes,
		"-nodes=node1,node2 should match exactly those two, not node10")
}
