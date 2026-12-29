package ec_balance

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/admin/topology"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/worker_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding/ecbalancer"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	storagetypes "github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/topology/balancer"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
	"github.com/seaweedfs/seaweedfs/weed/worker/tasks/base"
	"github.com/seaweedfs/seaweedfs/weed/worker/types"
)

// Detection builds an EC balance topology snapshot from the cluster's active
// topology, runs the shared ecbalancer planner, and converts the planned moves
// into worker task proposals. The balancing policy lives in
// weed/storage/erasure_coding/ecbalancer, shared with the shell ec.balance
// command so the two cannot drift.
func Detection(
	ctx context.Context,
	metrics []*types.VolumeHealthMetrics,
	clusterInfo *types.ClusterInfo,
	config base.TaskConfig,
	maxResults int,
) ([]*types.TaskDetectionResult, bool, error) {
	if !config.IsEnabled() {
		return nil, false, nil
	}

	ecConfig := config.(*Config)
	if maxResults < 0 {
		maxResults = 0
	}

	if clusterInfo == nil || clusterInfo.ActiveTopology == nil {
		return nil, false, fmt.Errorf("active topology not available for EC balance detection")
	}
	topoInfo := clusterInfo.ActiveTopology.GetTopologyInfo()
	if topoInfo == nil {
		return nil, false, fmt.Errorf("topology info not available")
	}

	allowedCollections, err := wildcard.CompileCollectionMatcher(ecConfig.CollectionFilter)
	if err != nil {
		return nil, false, err
	}

	replicaPlacement := resolveReplicaPlacement(ecConfig, clusterInfo)

	// Each disk type is balanced on its own, so a shard stays on the type it is
	// on.
	var perType [][]ecbalancer.Move
	moveDiskType := make(map[ecbalancer.Move]string)
	globalCap := globalMaxMovesPerRack(ecConfig, maxResults)
	globalMoves := make(map[string]int) // rack -> global moves of the run
	for _, diskType := range diskTypesToBalance(topoInfo, ecConfig.DiskType) {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
		}

		typeConfig := *ecConfig
		typeConfig.DiskType = diskType
		topo, nodeCount, volumeRatio := buildBalancerTopology(topoInfo, &typeConfig, allowedCollections)
		if nodeCount < ecConfig.MinServerCount {
			glog.V(1).Infof("EC balance: only %d %s servers, need at least %d", nodeCount, diskType, ecConfig.MinServerCount)
			continue
		}

		typeMoves := ecbalancer.Plan(topo, ecbalancer.Options{
			// "hdd" -> "" (HardDriveType), matching the topology's disk keys.
			DiskType:           storagetypes.ToDiskType(diskType).String(),
			ImbalanceThreshold: ecConfig.ImbalanceThreshold,
			ReplicaPlacement:   replicaPlacement,
			Ratio: func(collection string) (int, int) {
				return resolveECRatio(clusterInfo, collection)
			},
			// Prefer each volume's own heartbeat-reported ratio over the collection
			// default so a mixed-ratio collection is spread per volume; 0 defers to
			// resolveECRatio (and is the always-0 OSS case).
			VolumeRatio: volumeRatio,
			// Move incrementally across detection cycles rather than draining a rack
			// in one batch; the scheduler re-evaluates each cycle.
			GlobalMaxMovesPerRack: globalCap,
			// Balance heterogeneous-capacity racks by fractional fullness.
			GlobalUtilizationBased: true,
			RackTotalCapRaised: func(collection string, vid uint32, rackCap, evenCap int) {
				glog.Warningf("EC volume %d (collection %q): rack-total-cap raised to %d shards per rack, above the even %d: the racks lack room for an even spread", vid, collection, rackCap, evenCap)
			},
		})
		var kept []ecbalancer.Move
		for _, m := range typeMoves {
			// The cap holds for the run, not for each disk type. A global move
			// stays in its rack and ends the plan, so a rack's surplus can wait
			// for the next run.
			if m.Phase == "global" {
				if globalMoves[m.SourceRack] >= globalCap {
					continue
				}
				globalMoves[m.SourceRack]++
			}
			moveDiskType[m] = diskType
			kept = append(kept, m)
		}
		// The global phase is capped per rack while the per-volume phases are not,
		// so order it ahead of the within-rack moves: otherwise a long within-rack
		// backlog pushes every global move past the detection cap, and a server that
		// holds far more shards than its peers never drains.
		if len(kept) > 0 {
			sortMovesByPhase(kept)
			perType = append(perType, kept)
		}
	}
	// The disk types take turns, so the backlog of one does not fill a capped run.
	var moves []ecbalancer.Move
	for i := 0; len(perType) > 0; i++ {
		remaining := perType[:0]
		for _, typeMoves := range perType {
			moves = append(moves, typeMoves[i])
			if i+1 < len(typeMoves) {
				remaining = append(remaining, typeMoves)
			}
		}
		perType = remaining
	}
	if len(moves) == 0 {
		return nil, false, nil
	}

	hasMore := false
	if maxResults > 0 && len(moves) > maxResults {
		moves = moves[:maxResults]
		hasMore = true
	}

	// The task dials these, and a node id is not an address when the volume
	// server runs with -id.
	addresses := make(map[string]string)
	for nodeID, node := range clusterInfo.ActiveTopology.GetAllNodes() {
		addresses[nodeID] = string(pb.NewServerAddressFromDataNode(node))
	}

	now := time.Now()
	results := make([]*types.TaskDetectionResult, 0, len(moves))
	for i, m := range moves {
		m.KeepNode = addresses[m.KeepNode]
		taskID := fmt.Sprintf("ec_balance_%d_%d_%d_%d", m.VolumeID, m.ShardID, now.UnixNano(), i)
		results = append(results, &types.TaskDetectionResult{
			TaskID:     taskID,
			TaskType:   types.TaskTypeECBalance,
			VolumeID:   m.VolumeID,
			Server:     m.SourceNode,
			Collection: m.Collection,
			Priority:   movePhasePriority(m.Phase),
			Reason: fmt.Sprintf("EC shard %d.%d %s: %s → %s",
				m.VolumeID, m.ShardID, m.Phase, m.SourceNode, m.TargetNode),
			ScheduleAt: now,
			TypedParams: &worker_pb.TaskParams{
				TaskId:     taskID,
				VolumeId:   m.VolumeID,
				Collection: m.Collection,
				Sources: []*worker_pb.TaskSource{{
					Node:     addresses[m.SourceNode],
					DiskId:   m.SourceDisk,
					Rack:     m.SourceRack,
					ShardIds: []uint32{uint32(m.ShardID)},
				}},
				Targets: []*worker_pb.TaskTarget{{
					Node:     addresses[m.TargetNode],
					DiskId:   m.TargetDisk,
					Rack:     m.TargetRack,
					ShardIds: []uint32{uint32(m.ShardID)},
				}},
				TaskParams: &worker_pb.TaskParams_EcBalanceParams{
					EcBalanceParams: &worker_pb.EcBalanceTaskParams{
						DiskType:        moveDiskType[m],
						DedupKeepNode:   m.KeepNode,
						TimeoutSeconds:  600,
						IoBytePerSecond: ecConfig.IoBytePerSecond,
					},
				},
			},
		})
	}

	glog.V(1).Infof("EC balance detection: %d moves proposed", len(results))
	return results, hasMore, nil
}

// diskTypesToBalance is the configured disk type, or else every disk type that
// holds EC shards.
func diskTypesToBalance(topoInfo *master_pb.TopologyInfo, configured string) []string {
	if configured != "" {
		return []string{storagetypes.ToDiskType(configured).ReadableString()}
	}
	found := make(map[string]bool)
	for _, dc := range topoInfo.GetDataCenterInfos() {
		for _, rack := range dc.GetRackInfos() {
			for _, dn := range rack.GetDataNodeInfos() {
				for diskType, diskInfo := range dn.GetDiskInfos() {
					if len(diskInfo.GetEcShardInfos()) > 0 {
						found[storagetypes.ToDiskType(diskType).ReadableString()] = true
					}
				}
			}
		}
	}
	return slices.Sorted(maps.Keys(found))
}

// buildBalancerTopology builds an ecbalancer.Topology from the master topology,
// applying the data-center, disk-type, and collection filters. Rack keys are
// dc:rack composites to avoid cross-DC name collisions. Per-disk free capacity
// is split evenly from the node total because the wire collapses same-type disks.
// Returns the topology, the number of eligible nodes (for MinServerCount), and a
// per-volume ratio lookup built from each shard's heartbeat (0,0 when unreported,
// e.g. always in OSS) which Plan prefers over the collection ratio for mixed-ratio
// clusters.
func buildBalancerTopology(topoInfo *master_pb.TopologyInfo, config *Config, allowedCollections *wildcard.CollectionMatcher) (*ecbalancer.Topology, int, func(collection string, vid uint32) (int, int)) {
	topo := ecbalancer.NewTopology()

	type volRatioKey struct {
		collection string
		vid        uint32
	}
	volRatios := make(map[volRatioKey][2]int)
	emptyIndex := emptyIndexEcVolumes(topoInfo)
	plainVolumes := plainReplicaVolumes(topoInfo)
	splitVolumes := multiDiskTypeEcVolumes(topoInfo)

	// Normalize the disk-type filter: "hdd" (and the default "") map to the
	// HardDriveType, which the topology reports under the empty-string key. Keep a
	// separate "filter requested" flag so a configured "hdd" still filters to HDD
	// disks instead of being mistaken for "all disk types".
	filterByDiskType := config.DiskType != ""
	wantDiskType := storagetypes.ToDiskType(config.DiskType).String()

	nodeCount := 0
	for _, dc := range topoInfo.DataCenterInfos {
		if config.DataCenterFilter != "" {
			matchers := wildcard.CompileWildcardMatchers(config.DataCenterFilter)
			if !wildcard.MatchesAnyWildcard(matchers, dc.Id) {
				continue
			}
		}

		for _, rack := range dc.RackInfos {
			rackKey := dc.Id + ":" + rack.Id

			for _, dn := range rack.DataNodeInfos {
				freeSlots := 0
				freeByType := make(map[string]int)    // disk type -> free EC slots
				diskTypeOf := make(map[uint32]string) // physical disk_id -> disk type
				diskShardCount := make(map[uint32]int)
				fullDiskTypes := make(map[string]bool) // physically near-full, ineligible as a target
				hasMatchingDisk := false

				for diskType, diskInfo := range dn.DiskInfos {
					if filterByDiskType && diskType != wantDiskType {
						continue
					}
					if topology.IsPhantomDiskTypeEntry(dn, diskType) {
						continue
					}
					hasMatchingDisk = true

					// Don't place EC shards on a physically near-full disk, even if slot
					// math says it has room (an over-set maxVolumeCount hides real
					// fullness). Statfs free bytes already include EC shard files.
					if balancer.DiskTooFullAfter(diskInfo.DiskTotalBytes, diskInfo.DiskFreeBytes, 0, balancer.DefaultMaxDiskUsagePercent) {
						fullDiskTypes[diskType] = true
					}

					fs := int(diskInfo.MaxVolumeCount-diskInfo.VolumeCount)*erasure_coding.DataShardsCount - countEcShards(diskInfo.EcShardInfos)
					if fs > 0 && !fullDiskTypes[diskType] {
						freeSlots += fs
						freeByType[diskType] += fs
					}
					// Discover physical disks from regular volumes too, so an
					// EC-empty disk is still a candidate destination.
					for _, vi := range diskInfo.VolumeInfos {
						if _, ok := diskTypeOf[vi.DiskId]; !ok {
							diskTypeOf[vi.DiskId] = diskType
						}
					}
					for _, eci := range diskInfo.EcShardInfos {
						if _, ok := diskTypeOf[eci.DiskId]; !ok {
							diskTypeOf[eci.DiskId] = diskType
						}
						// Disk occupancy counts ALL volumes' shards (capacity model),
						// independent of the collection filter below.
						diskShardCount[eci.DiskId] += erasure_coding.GetShardCount(eci)
					}
				}

				if !hasMatchingDisk {
					continue
				}

				node := topo.AddNode(dn.Id, dc.Id, rackKey, freeSlots)
				if dn.GetMaintenance() {
					node.SetNoReceive()
				}
				// Group servers sharing a host so a volume's shards spread across
				// machines, not just nodes (servers on one host are one fault domain).
				node.SetHost(pb.NewServerAddressFromDataNode(dn).ToHost())

				// Spread each disk type's free slots over that type's non-full
				// disks, so a physically full disk type doesn't dilute the share
				// the usable disks advertise (its own disks get 0 below) and other
				// types don't inflate it. Ceil division keeps the remainder on the
				// first disks instead of dropping it.
				nonFullByType := make(map[string]int)
				for _, dt := range diskTypeOf {
					if !fullDiskTypes[dt] {
						nonFullByType[dt]++
					}
				}
				var diskIDs []uint32
				for diskID := range diskTypeOf {
					diskIDs = append(diskIDs, diskID)
				}
				slices.Sort(diskIDs)
				remainingByType := make(map[string]int, len(freeByType))
				for dt, free := range freeByType {
					remainingByType[dt] = free
				}
				for _, diskID := range diskIDs {
					diskType := diskTypeOf[diskID]
					diskFree := 0
					if count := nonFullByType[diskType]; !fullDiskTypes[diskType] && count > 0 {
						diskFree = (remainingByType[diskType] + count - 1) / count
						remainingByType[diskType] -= diskFree
						nonFullByType[diskType]--
					}
					node.AddDisk(diskID, diskType, diskFree, diskShardCount[diskID])
				}

				// Add shards only for volumes whose collection passes the filter;
				// those are the volumes the planner will balance.
				for diskType, diskInfo := range dn.DiskInfos {
					if filterByDiskType && diskType != wantDiskType {
						continue
					}
					for _, eci := range diskInfo.EcShardInfos {
						if !allowedCollections.Matches(eci.Collection) {
							continue
						}
						if emptyIndex[ecVolumeKey{eci.Collection, eci.Id}] {
							continue
						}
						node.AddShards(eci.Id, eci.Collection, eci.DiskId, erasure_coding.ShardBits(eci.EcIndexBits))
						node.SetEncodeTs(eci.Id, eci.Collection, eci.DiskId, eci.EncodeTsNs)
						if k := (ecVolumeKey{eci.Collection, eci.Id}); plainVolumes[k] || splitVolumes[k] {
							node.Freeze(eci.Id, eci.Collection)
						}
						if d, p := ecbalancer.VolumeShardRatio(eci); d > 0 || p > 0 {
							volRatios[volRatioKey{eci.Collection, eci.Id}] = [2]int{d, p}
						}
					}
				}

				nodeCount++
			}
		}
	}

	volumeRatio := func(collection string, vid uint32) (int, int) {
		r := volRatios[volRatioKey{collection, vid}]
		return r[0], r[1]
	}
	return topo, nodeCount, volumeRatio
}

// ecVolumeKey names an EC volume: ids repeat across collections.
type ecVolumeKey struct {
	collection string
	vid        uint32
}

// emptyIndexEcVolumes are the EC volumes no holder reports a needle for, i.e.
// every .ecx is empty. A shard copy refuses a 0-byte .ecx, so a move of one
// can only fail, every detection cycle; there is no data in it to balance.
// Their shards still count toward disk occupancy.
func emptyIndexEcVolumes(topoInfo *master_pb.TopologyInfo) map[ecVolumeKey]bool {
	empty := make(map[ecVolumeKey]bool)
	for _, dc := range topoInfo.GetDataCenterInfos() {
		for _, rack := range dc.GetRackInfos() {
			for _, dn := range rack.GetDataNodeInfos() {
				for _, diskInfo := range dn.GetDiskInfos() {
					for _, eci := range diskInfo.GetEcShardInfos() {
						k := ecVolumeKey{eci.Collection, eci.Id}
						if isEmpty, seen := empty[k]; !seen || isEmpty {
							empty[k] = eci.FileCount == 0
						}
					}
				}
			}
		}
	}
	for k, isEmpty := range empty {
		if !isEmpty {
			delete(empty, k)
		}
	}
	return empty
}

// plainReplicaVolumes are the volumes with a plain replica registered. An EC
// volume among them belongs to an encode that has not finished, or to one whose
// source cleanup is pending, and the encoder owns its shards until the plain
// replicas are gone.
func plainReplicaVolumes(topoInfo *master_pb.TopologyInfo) map[ecVolumeKey]bool {
	plain := make(map[ecVolumeKey]bool)
	for _, dc := range topoInfo.GetDataCenterInfos() {
		for _, rack := range dc.GetRackInfos() {
			for _, dn := range rack.GetDataNodeInfos() {
				for _, diskInfo := range dn.GetDiskInfos() {
					for _, vi := range diskInfo.GetVolumeInfos() {
						plain[ecVolumeKey{vi.Collection, vi.Id}] = true
					}
				}
			}
		}
	}
	return plain
}

// multiDiskTypeEcVolumes are the EC volumes with shards on more than one disk
// type. A plan for one type does not see the copies on another, and a shard
// delete removes every copy on a server, so these volumes are left as they are.
func multiDiskTypeEcVolumes(topoInfo *master_pb.TopologyInfo) map[ecVolumeKey]bool {
	seenOn := make(map[ecVolumeKey]storagetypes.DiskType)
	multi := make(map[ecVolumeKey]bool)
	for _, dc := range topoInfo.GetDataCenterInfos() {
		for _, rack := range dc.GetRackInfos() {
			for _, dn := range rack.GetDataNodeInfos() {
				for name, diskInfo := range dn.GetDiskInfos() {
					diskType := storagetypes.ToDiskType(name)
					for _, eci := range diskInfo.GetEcShardInfos() {
						k := ecVolumeKey{eci.Collection, eci.Id}
						if other, ok := seenOn[k]; ok && other != diskType {
							multi[k] = true
						}
						seenOn[k] = diskType
					}
				}
			}
		}
	}
	return multi
}

// resolveECRatio returns the (dataShards, parityShards) for a collection from the
// admin EC config snapshot when present, else the local default. This keeps the
// enterprise-only custom-ratio plumbing out of the shared planner.
func resolveECRatio(_ *types.ClusterInfo, _ string) (int, int) {
	// Custom EC ratios are an enterprise feature; OSS uses the standard scheme.
	return normalizeECShardCounts(0, 0)
}

// resolveReplicaPlacement picks the EC shard replica placement constraint: an
// explicit config value wins; otherwise it falls back to the master's default
// replication (matching the shell ec.balance default). A missing, invalid, or
// zero-replication value yields nil, meaning even spread / no constraint.
func resolveReplicaPlacement(ecConfig *Config, clusterInfo *types.ClusterInfo) *super_block.ReplicaPlacement {
	clusterDefault := ""
	if clusterInfo != nil {
		clusterDefault = clusterInfo.DefaultReplicaPlacement
	}
	return super_block.ResolveReplicaPlacement(ecConfig.ReplicaPlacement, clusterDefault)
}

func normalizeECShardCounts(dataShards, parityShards int) (int, int) {
	if dataShards <= 0 {
		dataShards = erasure_coding.DataShardsCount
	}
	if parityShards <= 0 {
		parityShards = erasure_coding.ParityShardsCount
	}
	return dataShards, parityShards
}

func countEcShards(ecShardInfos []*master_pb.VolumeEcShardInformationMessage) int {
	count := 0
	for _, eci := range ecShardInfos {
		count += erasure_coding.GetShardCount(eci)
	}
	return count
}

// sortMovesByPhase orders a plan for truncation, keeping the planner's order
// within a phase: dedup and cross-rack first, then the capped global phase,
// then within-rack. A volume's moves keep their plan order: a global move can
// take a shard that an earlier within-rack move placed, and the scheduler runs
// only a volume's first move per cycle.
func sortMovesByPhase(moves []ecbalancer.Move) {
	type volumeKey struct {
		collection string
		vid        uint32
	}
	volumeOrder := make(map[volumeKey]int)
	order := make([]int, len(moves))
	for i, m := range moves {
		vk := volumeKey{m.Collection, m.VolumeID}
		volumeOrder[vk] = max(volumeOrder[vk], movePhaseOrder(m.Phase))
		order[i] = volumeOrder[vk]
	}
	idx := make([]int, len(moves))
	for i := range idx {
		idx[i] = i
	}
	slices.SortStableFunc(idx, func(a, b int) int { return order[a] - order[b] })
	sorted := make([]ecbalancer.Move, len(moves))
	for i, j := range idx {
		sorted[i] = moves[j]
	}
	copy(moves, sorted)
}

func movePhaseOrder(phase string) int {
	switch phase {
	case "dedup":
		return 0
	case "cross_rack":
		return 1
	case "global":
		return 2
	default:
		return 3
	}
}

// globalMaxMovesPerRack is the configured per-rack cap on global moves, or the default
// when unset (0 would otherwise mean unlimited to the planner). It never exceeds
// maxResults: the detection keeps at most that many moves, and each planned global move
// costs a scan of the source node's volumes, so a larger cap only adds planning time.
func globalMaxMovesPerRack(c *Config, maxResults int) int {
	moves := c.GlobalMaxMovesPerRack
	if moves <= 0 {
		moves = DefaultGlobalMaxMovesPerRack
	}
	if maxResults > 0 {
		moves = min(moves, maxResults)
	}
	return moves
}

func movePhasePriority(phase string) types.TaskPriority {
	switch phase {
	case "dedup":
		return types.TaskPriorityHigh
	case "cross_rack":
		return types.TaskPriorityMedium
	default:
		return types.TaskPriorityLow
	}
}
