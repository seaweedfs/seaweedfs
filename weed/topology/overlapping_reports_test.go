package topology

import (
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/stretchr/testify/require"
)

// A reconnected server's old stream can still be applying a report while the
// new one applies its own. Whichever ends up last, a volume or shard the node
// no longer holds must not stay in the lookup.
func TestOverlappingReportsLeaveNoStaleLocations(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	dn := topo.GetOrCreateDataCenter("dc").GetOrCreateRack("rack").
		GetOrCreateDataNode("10.0.0.1", 8080, 0, "", "", map[string]uint32{"": 10})
	defer topo.duplicateFlagChecks.Wait()

	volumes := []*master_pb.VolumeInformationMessage{{Id: 7, Version: 3}}
	shards := []*master_pb.VolumeEcShardInformationMessage{{Id: 8, EcIndexBits: 1}}
	for round := 0; round < 2000; round++ {
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(4)
		go func() { defer wg.Done(); <-start; topo.SyncDataNodeRegistration(volumes, dn) }()
		go func() { defer wg.Done(); <-start; topo.SyncDataNodeRegistration(nil, dn) }()
		go func() { defer wg.Done(); <-start; topo.SyncDataNodeEcShards(shards, dn) }()
		go func() { defer wg.Done(); <-start; topo.SyncDataNodeEcShards(nil, dn) }()
		close(start)
		wg.Wait()

		topo.SyncDataNodeRegistration(nil, dn)
		topo.SyncDataNodeEcShards(nil, dn)
		require.Empty(t, topo.Lookup("", 7), "round %d: volume", round)
		require.True(t, dn.HasConsistentVolumeIndex(), "round %d: volume index", round)
		if locations, found := topo.LookupEcShards(8); found {
			require.False(t, locations.hasShards(), "round %d: ec shards", round)
		}
	}
}
