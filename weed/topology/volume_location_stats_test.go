package topology

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// statsVolume is a heartbeat message for a copy of volume 1.
func statsVolume(size, deletedBytes, fileCount, deleteCount uint64) *master_pb.VolumeInformationMessage {
	return &master_pb.VolumeInformationMessage{
		Id: 1, Size: size, DeletedByteCount: deletedBytes, FileCount: fileCount, DeleteCount: deleteCount,
		ReplicaPlacement: 1, Version: uint32(needle.GetCurrentVersion()),
	}
}

// statsNode registers a node at ip holding v, or no volume when v is nil.
func statsNode(topo *Topology, ip string, v *master_pb.VolumeInformationMessage) *DataNode {
	rack := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1")
	dn := rack.GetOrCreateDataNode(ip, 34534, 0, ip, "", map[string]uint32{"": 25})
	if v != nil {
		topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{v}, dn)
	}
	return dn
}

func TestVolumeLocationListStatsFreshLocations(t *testing.T) {
	const (
		threshold = int64(1000)
		settled   = threshold - 1
		fresh     = threshold // registered at the threshold is not before it
	)
	type location struct {
		lastSeen int64
		volume   *master_pb.VolumeInformationMessage
	}
	for _, tc := range []struct {
		name          string
		locations     []location
		wantSize      uint64
		wantFileCount int
	}{
		{
			name:          "only location is fresh",
			locations:     []location{{fresh, statsVolume(1000, 100, 10, 1)}},
			wantSize:      900,
			wantFileCount: 9,
		},
		{
			name: "all locations fresh, first one that has the volume",
			locations: []location{
				{fresh, nil},
				{fresh, statsVolume(1000, 100, 10, 1)},
				{fresh, statsVolume(2000, 0, 20, 0)},
			},
			wantSize:      900,
			wantFileCount: 9,
		},
		{
			name: "settled location listed first",
			locations: []location{
				{settled, statsVolume(1000, 100, 10, 1)},
				{fresh, statsVolume(2000, 0, 20, 0)},
			},
			wantSize:      900,
			wantFileCount: 9,
		},
		{
			name: "settled location listed last",
			locations: []location{
				{fresh, statsVolume(2000, 0, 20, 0)},
				{settled, statsVolume(1000, 100, 10, 1)},
			},
			wantSize:      900,
			wantFileCount: 9,
		},
		{
			name: "settled location that clamps to zero still wins",
			locations: []location{
				{fresh, statsVolume(2000, 0, 20, 0)},
				{settled, statsVolume(1000, 4000, 10, 40)},
			},
		},
		{
			name: "settled location without the volume is passed over",
			locations: []location{
				{settled, nil},
				{fresh, statsVolume(1000, 100, 10, 1)},
			},
			wantSize:      900,
			wantFileCount: 9,
		},
		{
			name:          "fresh location clamps size",
			locations:     []location{{fresh, statsVolume(1000, 4000, 10, 4)}},
			wantFileCount: 6,
		},
		{
			name:      "fresh location clamps file count",
			locations: []location{{fresh, statsVolume(1000, 400, 10, 40)}},
			wantSize:  600,
		},
		{
			name:      "no location has the volume",
			locations: []location{{settled, nil}, {fresh, nil}},
		},
		{
			name: "no locations",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
			list := NewVolumeLocationList()
			for i, loc := range tc.locations {
				dn := statsNode(topo, "127.0.0."+string(rune('1'+i)), loc.volume)
				dn.LastSeen = loc.lastSeen
				list.Set(dn)
			}

			size, fileCount := list.Stats(needle.VolumeId(1), threshold)
			if size != tc.wantSize || fileCount != tc.wantFileCount {
				t.Errorf("Stats = %d, %d; want %d, %d", size, fileCount, tc.wantSize, tc.wantFileCount)
			}
		})
	}
}

// Nodes that have all just registered, as after a leader change, still report
// what their volumes hold.
func TestCollectionVolumeStatsCountsFreshNodes(t *testing.T) {
	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dn1 := statsNode(topo, "127.0.0.1", statsVolume(1000, 100, 10, 1))
	dn2 := statsNode(topo, "127.0.0.2", statsVolume(2000, 0, 20, 0))

	rp, err := super_block.NewReplicaPlacementFromString("001")
	if err != nil {
		t.Fatalf("replica placement: %v", err)
	}
	vl := topo.FindVolumeLayout("", rp, needle.EMPTY_TTL, types.HardDriveType)
	if vl == nil {
		t.Fatal("no layout for the registered volume")
	}

	layoutStats := vl.Stats()
	// dn1 is the first location; both copies count against the space
	assert(t, "fresh layout used size", int(layoutStats.UsedSize), 2*900)
	assert(t, "fresh layout logical used size", int(layoutStats.LogicalUsedSize), 900)
	assert(t, "fresh layout file count", int(layoutStats.FileCount), 9)

	stats := topo.CollectionVolumeStats("")
	assert(t, "fresh collection used size", int(stats.UsedSize), 2*900)
	assert(t, "fresh collection logical used size", int(stats.LogicalUsedSize), 900)
	assert(t, "fresh collection file count", int(stats.FileCount), 9)

	// once a location has been registered for over a minute it is the one read
	dn2.LastSeen = time.Now().Unix() - 61
	stats = topo.CollectionVolumeStats("")
	assert(t, "settled collection used size", int(stats.UsedSize), 2*2000)
	assert(t, "settled collection logical used size", int(stats.LogicalUsedSize), 2000)
	assert(t, "settled collection file count", int(stats.FileCount), 20)

	// and with both settled the first location is read again
	dn1.LastSeen = dn2.LastSeen
	stats = topo.CollectionVolumeStats("")
	assert(t, "all settled logical used size", int(stats.LogicalUsedSize), 900)
	assert(t, "all settled file count", int(stats.FileCount), 9)
}
