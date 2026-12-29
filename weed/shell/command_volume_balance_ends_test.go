package shell

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Volumes just under the size limit count as fewer whole volumes once they are
// spread out, so there is always a server one more volume would fill.
func TestBalanceEndsWithVolumesJustUnderTheSizeLimit(t *testing.T) {
	nodes := []*Node{
		makeByteNode("a", 20, 0, 0, mkByteVolumes(1, 8, 15)),
		makeByteNode("b", 20, 0, 0, nil),
		makeByteNode("c", 20, 0, 0, nil),
	}
	c := &commandVolumeBalance{volumeSizeLimitMb: 16, volumesPerExec: 100}

	runBalance(t, c, nodes)

	require.Less(t, c.movedCount, 100, "moves")
	assert.ElementsMatch(t, []int{3, 3, 2}, []int{volCount(nodes[0]), volCount(nodes[1]), volCount(nodes[2])})
}

// The fullest server can have only a move that would not even things out while
// another has one that does.
func TestBalanceMovesFromTheNextServerWhenTheFullestCannot(t *testing.T) {
	nodes := []*Node{
		makeByteNode("a", 2, 0, 0, mkByteVolumes(1, 1, 100)),
		makeByteNode("b", 20, 0, 0, mkByteVolumes(100, 16, 50)),
		makeByteNode("c", 20, 0, 0, mkByteVolumes(200, 12, 50)),
	}
	c := &commandVolumeBalance{volumeSizeLimitMb: 100, volumesPerExec: 100}

	runBalance(t, c, nodes)

	assert.Equal(t, []int{1, 14, 14}, []int{volCount(nodes[0]), volCount(nodes[1]), volCount(nodes[2])})
}

// Small volumes hardly even out two servers, but each of them takes a move and a
// volume slot of the target.
func TestBalanceMovesTheVolumesThatEvenOutMost(t *testing.T) {
	small, large := mkByteVolumes(1, 40, 1), mkByteVolumes(101, 6, 90)
	nodes := []*Node{
		makeByteNode("full", 60, 0, 0, append(small, large...)),
		makeByteNode("empty", 60, 0, 0, nil),
	}
	c := &commandVolumeBalance{volumeSizeLimitMb: 100}

	runBalance(t, c, nodes)

	assert.Equal(t, 3, c.movedCount, "moves")
	for _, v := range nodes[1].info.DiskInfos[""].VolumeInfos {
		assert.Greater(t, v.Id, uint32(100), "a small volume was moved")
	}
}

// The only volume that can move is as large as the difference between the two
// servers, so moving it gains nothing, and neither does moving it back.
func TestBalanceDoesNotSwapTwoServers(t *testing.T) {
	remote := func(id uint32) *master_pb.VolumeInformationMessage {
		v := mkByteVolumes(id, 1, 97)[0]
		v.RemoteStorageName = "s3" // stays where it is
		return v
	}
	nodes := []*Node{
		makeByteNode("a", 60, 0, 0, append(mkByteVolumes(1, 1, 103), remote(2))),
		makeByteNode("b", 60, 0, 0, []*master_pb.VolumeInformationMessage{remote(3)}),
	}
	c := &commandVolumeBalance{volumeSizeLimitMb: 100, volumesPerExec: 10}

	runBalance(t, c, nodes)

	assert.Zero(t, c.movedCount, "moves")
}

// Every run on random clusters ends, and none returns to a layout it has left.
func TestBalanceNeverReturnsToAnEarlierLayout(t *testing.T) {
	for seed := int64(0); seed < 500; seed++ {
		r := rand.New(rand.NewSource(seed))
		nodes, volumeReplicas := randomBalanceCluster(r)
		c := &commandVolumeBalance{volumeSizeLimitMb: 100, byDiskUsage: r.Intn(4) == 0}
		nodesWithCapacity, capacityFunc, loadFunc, idealVolumeRatio, volumeSizeLimitMb, _ := c.planBalance(types.HardDriveType, nodes)
		seen := map[string]bool{balanceLayout(nodes): true}
		for len(c.reserveBalanceMoves(1, types.HardDriveType, volumeReplicas, nodesWithCapacity, capacityFunc, loadFunc, idealVolumeRatio, volumeSizeLimitMb, nil)) > 0 {
			layout := balanceLayout(nodes)
			require.False(t, seen[layout], "seed %d: back at a layout it has left", seed)
			seen[layout] = true
			require.Less(t, c.movedCount, 200, "seed %d: moves", seed)
		}
	}
}

// randomBalanceCluster is 2, 3 or 5 servers on two racks, of equal or differing
// sizes, holding volumes just under, just over or anywhere below the limit of
// 100 MB, some of them replicated.
func randomBalanceCluster(r *rand.Rand) ([]*Node, map[uint32][]*VolumeReplica) {
	const mb = 1024 * 1024
	servers := []int{2, 3, 5}[r.Intn(3)]
	equal := r.Intn(2) == 0
	var nodes []*Node
	for i := 0; i < servers; i++ {
		slots := int64(40)
		if !equal {
			slots = []int64{8, 20, 60}[r.Intn(3)]
		}
		total := uint64(slots) * 100 * mb
		node := makeByteNode(fmt.Sprintf("n%d", i), slots, total, total, nil)
		node.rack = fmt.Sprintf("r%d", i%2)
		nodes = append(nodes, node)
	}

	replication := []string{"000", "000", "001", "010"}[r.Intn(4)]
	rp, _ := super_block.NewReplicaPlacementFromString(replication)
	sizes := r.Intn(3)
	volumeReplicas := map[uint32][]*VolumeReplica{}
	for id := uint32(1); id <= uint32(1+r.Intn(30)); id++ {
		var size uint64
		switch sizes {
		case 0:
			size = 93*mb + uint64(r.Int63n(6*mb))
		case 1:
			size = 100*mb + uint64(r.Int63n(3*mb))
		default:
			size = 8 + uint64(r.Int63n(105*mb))
		}
		order := r.Perm(servers)
		if r.Intn(2) == 0 {
			slices.Sort(order) // crowd the first servers
		}
		var holders []*Node
		for _, i := range order {
			node := nodes[i]
			disk := node.info.DiskInfos[""]
			if disk.VolumeCount >= disk.MaxVolumeCount || len(holders) == rp.GetCopyCount() {
				continue
			}
			if len(holders) > 0 && (node.rack == holders[0].rack) != (replication == "001") {
				continue
			}
			holders = append(holders, node)
		}
		if len(holders) < rp.GetCopyCount() {
			continue
		}
		for _, node := range holders {
			disk := node.info.DiskInfos[""]
			v := &master_pb.VolumeInformationMessage{Id: id, Size: size, ReplicaPlacement: uint32(rp.Byte())}
			disk.VolumeInfos = append(disk.VolumeInfos, v)
			disk.VolumeCount++
			disk.DiskFreeBytes -= min(size, disk.DiskFreeBytes)
			loc := newLocation("dc1", node.rack, node.info)
			volumeReplicas[id] = append(volumeReplicas[id], &VolumeReplica{location: &loc, info: v})
		}
	}
	for _, node := range nodes {
		node.selectVolumes(func(*master_pb.VolumeInformationMessage) bool { return true })
	}
	return nodes, volumeReplicas
}

func balanceLayout(nodes []*Node) string {
	var layout []string
	for _, node := range nodes {
		var ids []uint32
		for _, v := range node.info.DiskInfos[""].VolumeInfos {
			ids = append(ids, v.Id)
		}
		slices.Sort(ids)
		layout = append(layout, fmt.Sprint(node.info.Id, ids))
	}
	return strings.Join(layout, " ")
}
