package erasure_coding

import (
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/admin/topology"
	"github.com/seaweedfs/seaweedfs/weed/ec"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/stretchr/testify/require"
)

type ecShardSet struct {
	bits       uint32
	encodeTsNs int64
}

func ecBits(shardIds ...int) uint32 {
	var b uint32
	for _, id := range shardIds {
		b |= uint32(1) << uint(id)
	}
	return b
}

// buildEcTopology builds an ActiveTopology where each shard set lives on its own
// node, so countExistingEcShardsForVolume can be exercised across encode
// generations spread over different disks.
func buildEcTopology(t *testing.T, vid uint32, collection string, sets []ecShardSet) *topology.ActiveTopology {
	t.Helper()
	at := topology.NewActiveTopology(10)
	nodes := make([]*master_pb.DataNodeInfo, 0, len(sets))
	for i, set := range sets {
		nodes = append(nodes, &master_pb.DataNodeInfo{
			Id: fmt.Sprintf("10.0.0.%d:8080", i+1),
			DiskInfos: map[string]*master_pb.DiskInfo{
				"hdd": {
					DiskId:         0,
					MaxVolumeCount: 100,
					EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{
						{Id: vid, Collection: collection, EcIndexBits: set.bits, EncodeTsNs: set.encodeTsNs},
					},
				},
			},
		})
	}
	topologyInfo := &master_pb.TopologyInfo{
		DataCenterInfos: []*master_pb.DataCenterInfo{{
			Id:        "dc1",
			RackInfos: []*master_pb.RackInfo{{Id: "rack1", DataNodeInfos: nodes}},
		}},
	}
	require.NoError(t, at.UpdateTopology(topologyInfo))
	return at
}

// Two interrupted encode runs whose shard sets overlap in count must NOT be
// unioned into a false-complete set. countExistingEcShardsForVolume returns the
// largest single generation's shard count, not the cross-run union.
func TestCountExistingEcShards_DoesNotUnionAcrossGenerations(t *testing.T) {
	const vid = uint32(42)

	// run A holds shards 0-6 (7 shards, encode_ts 1); run B holds shards 7-13
	// (7 shards, encode_ts 2). The union would be all 14; the per-generation max
	// is 7, so the orphan-source delete trigger (>= 14) must not fire.
	at := buildEcTopology(t, vid, "", []ecShardSet{
		{bits: ecBits(0, 1, 2, 3, 4, 5, 6), encodeTsNs: 1},
		{bits: ecBits(7, 8, 9, 10, 11, 12, 13), encodeTsNs: 2},
	})
	require.Equal(t, 7, countExistingEcShardsForVolume(at, vid, ""))
}

// A single complete generation still counts as complete, so genuine stuck-source
// cleanup keeps working.
func TestCountExistingEcShards_SingleCompleteGeneration(t *testing.T) {
	const vid = uint32(43)
	at := buildEcTopology(t, vid, "", []ecShardSet{
		{bits: ecBits(0, 1, 2, 3, 4, 5, 6), encodeTsNs: 5},
		{bits: ecBits(7, 8, 9, 10, 11, 12, 13), encodeTsNs: 5},
	})
	require.Equal(t, 14, countExistingEcShardsForVolume(at, vid, ""))
}

// Shards from pre-upgrade servers report encode_ts_ns==0; a complete 0-generation
// set is still recognized as complete (its own bucket).
func TestCountExistingEcShards_PreUpgradeZeroGeneration(t *testing.T) {
	const vid = uint32(44)
	at := buildEcTopology(t, vid, "", []ecShardSet{
		{bits: ecBits(0, 1, 2, 3, 4, 5, 6), encodeTsNs: 0},
		{bits: ecBits(7, 8, 9, 10, 11, 12, 13), encodeTsNs: 0},
	})
	require.Equal(t, 14, countExistingEcShardsForVolume(at, vid, ""))
}

// The .ecx used to vet a source replica must come from a holder of the
// generation that is counted as the EC volume, never from a stale run, and no
// holder is named when two generations tie.
func TestLargestEcGenerationHolders(t *testing.T) {
	const vid = uint32(45)
	at := buildEcTopology(t, vid, "", []ecShardSet{
		{bits: ecBits(0, 1, 2), encodeTsNs: 1},
		{bits: ecBits(0, 1, 2, 3, 4, 5, 6), encodeTsNs: 2},
		{bits: ecBits(7, 8, 9, 10, 11, 12, 13), encodeTsNs: 2},
	})
	require.Equal(t, []pb.ServerAddress{"10.0.0.2:8080", "10.0.0.3:8080"}, ec.LargestEcGenerationHolders(at.GetTopologyInfo(), vid, ""))

	tied := buildEcTopology(t, vid, "", []ecShardSet{
		{bits: ecBits(0, 1, 2), encodeTsNs: 1},
		{bits: ecBits(3, 4, 5), encodeTsNs: 2},
	})
	require.Nil(t, ec.LargestEcGenerationHolders(tied.GetTopologyInfo(), vid, ""))
	require.Nil(t, ec.LargestEcGenerationHolders(nil, vid, ""))
}

// One walk counts each requested volume as CountExistingEcShardsForVolume does,
// keeping generations and collections apart and skipping unrequested volumes.
func TestCountExistingEcShardsForVolumes(t *testing.T) {
	shards := func(vid uint32, collection string, bits uint32, encodeTsNs int64) *master_pb.VolumeEcShardInformationMessage {
		return &master_pb.VolumeEcShardInformationMessage{Id: vid, Collection: collection, EcIndexBits: bits, EncodeTsNs: encodeTsNs}
	}
	node := func(id string, infos ...*master_pb.VolumeEcShardInformationMessage) *master_pb.DataNodeInfo {
		return &master_pb.DataNodeInfo{Id: id, DiskInfos: map[string]*master_pb.DiskInfo{"hdd": {EcShardInfos: infos}}}
	}
	topologyInfo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc1",
		RackInfos: []*master_pb.RackInfo{{Id: "rack1", DataNodeInfos: []*master_pb.DataNodeInfo{
			node("10.0.0.1:8080", shards(1, "", ecBits(0, 1, 2, 3, 4, 5, 6), 7), shards(2, "", ecBits(0, 1, 2), 1)),
			node("10.0.0.2:8080", shards(1, "", ecBits(7, 8, 9, 10, 11, 12, 13), 7), shards(2, "", ecBits(3, 4), 2), shards(2, "other", ecBits(5, 6, 7, 8), 1)),
			node("10.0.0.3:8080", shards(3, "", ecBits(0, 1), 1)),
		}}},
	}}}
	counts := ec.CountExistingEcShardsForVolumes(topologyInfo, map[ec.EcVolumeKey]struct{}{
		{VolumeId: 1}: {},
		{VolumeId: 2}: {},
		{VolumeId: 4}: {},
	})
	require.Equal(t, map[ec.EcVolumeKey]int{{VolumeId: 1}: 14, {VolumeId: 2}: 3}, counts)
	require.Equal(t, 14, ec.CountExistingEcShardsForVolume(topologyInfo, 1, ""))
	require.Equal(t, 4, ec.CountExistingEcShardsForVolume(topologyInfo, 2, "other"))
}
