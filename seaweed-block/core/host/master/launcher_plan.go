package master

import (
	"net"
	"strconv"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// LifecycleWorkloadPlanTickResult summarizes the launcher planning seam. Plans
// are workload intents only; they do not mint authority.
type LifecycleWorkloadPlanTickResult struct {
	PlannedVolumes          int
	MaterializedPlacements  int
	Plans                   []lifecycle.BlockVolumeWorkloadPlan
	SkippedMissingVolume    int
	SkippedMissingInventory int
	Unplanned               map[string]error                    // why a volume of SkippedMissingInventory has no plan
	Held                    []lifecycle.BlockVolumeWorkloadPlan // the ones of them whose Deployments and ports are known
}

// RunLifecycleWorkloadPlanTick converts desired lifecycle state into
// blockvolume workload plans. If a plan assigns concrete replica IDs for
// blank-pool slots, it writes those identities back as existing-replica
// placement intent so the launched blockvolume daemons can later verify via
// heartbeat.
func (h *Host) RunLifecycleWorkloadPlanTick(cfg lifecycle.WorkloadPlanConfig) (LifecycleWorkloadPlanTickResult, error) {
	stores := h.Lifecycle()
	if stores == nil {
		return LifecycleWorkloadPlanTickResult{}, nil
	}
	volumes := h.readyVolumeRecords(stores.Volumes.ListVolumes())
	volumeByID := make(map[string]lifecycle.VolumeRecord, len(volumes))
	for _, volume := range volumes {
		volumeByID[volume.Spec.VolumeID] = volume
	}
	nodes := stores.Nodes.ListNodes()
	type pendingPlan struct {
		placement   lifecycle.PlacementIntent
		plan        *lifecycle.BlockVolumeWorkloadPlan
		materialize bool
	}
	result := LifecycleWorkloadPlanTickResult{Unplanned: make(map[string]error)}
	var pending []pendingPlan
	var plans, held []*lifecycle.BlockVolumeWorkloadPlan
	for _, placement := range stores.Placements.ListPlacements() {
		volume, ok := volumeByID[placement.VolumeID]
		if !ok || stores.Deletions.Reserved(placement.VolumeID) {
			result.SkippedMissingVolume++
			continue
		}
		plan, err := lifecycle.PlanBlockVolumeWorkloads(volume, placement, nodes, cfg)
		if err != nil {
			result.SkippedMissingInventory++
			result.Unplanned[placement.VolumeID] = err
			// Its Deployments stay and listen where they did: it takes part in
			// the assignment, so that no other volume gets its ports.
			servers, known := withGoneServers(nodes, placement)
			if plan, err := lifecycle.PlanBlockVolumeWorkloads(volume, placement, servers, cfg); err == nil {
				plans = append(plans, &plan)
				if known {
					held = append(held, &plan)
				}
			}
			continue
		}
		plans = append(plans, &plan)
		pending = append(pending, pendingPlan{
			placement:   placement,
			plan:        &plan,
			materialize: placementHasBlankPool(placement),
		})
		result.PlannedVolumes++
	}
	newWorkloadPortAllocator().assignAll(plans)
	for _, plan := range held {
		result.Held = append(result.Held, *plan)
	}
	for _, item := range pending {
		result.Plans = append(result.Plans, *item.plan)
		if item.materialize {
			materialized, err := lifecycle.MaterializePlacementFromWorkloadPlan(item.placement, *item.plan)
			if err != nil {
				return result, err
			}
			if _, err := stores.Placements.ApplyPlan(placementPlanFromIntent(materialized)); err != nil {
				return result, err
			}
			result.MaterializedPlacements++
		}
	}
	return result, nil
}

// withGoneServers adds the servers of the placement that left the inventory. The
// pods use the network of their node, so one with the address of a server that is
// left was on the same node. One without such a server gets a node of its own, as
// its id can be the name of another server's node. known is false if the placement
// does not say which ports the volume has on one of them.
func withGoneServers(nodes []lifecycle.NodeRegistration, placement lifecycle.PlacementIntent) (all []lifecycle.NodeRegistration, known bool) {
	registered := make(map[string]bool)
	byHost := make(map[string]lifecycle.NodeRegistration)
	for _, node := range nodes {
		registered[node.ServerID] = true
		for _, addr := range []string{node.Addr, node.CtrlAddr, node.DataAddr} {
			if host, _, err := net.SplitHostPort(addr); err == nil && host != "" {
				byHost[host] = node
			}
		}
	}
	all, known = append(all, nodes...), true
	for _, slot := range placement.Slots {
		if registered[slot.ServerID] {
			continue
		}
		known = known && slot.DataAddr != "" && slot.CtrlAddr != "" && slot.ISCSIListenPort != 0 && slot.NVMeListenPort != 0
		gone := lifecycle.NodeRegistration{Labels: map[string]string{lifecycle.KubernetesNodeNameLabel: "gone:" + slot.ServerID}}
		for _, addr := range []string{slot.CtrlAddr, slot.DataAddr} {
			if host, _, err := net.SplitHostPort(addr); err == nil {
				if node, ok := byHost[host]; ok {
					gone = node
				}
			}
		}
		if gone.Labels[lifecycle.KubernetesNodeNameLabel] == "" {
			gone.Labels = map[string]string{lifecycle.KubernetesNodeNameLabel: gone.ServerID}
		}
		gone.ServerID = slot.ServerID
		all = append(all, gone)
	}
	return all, known
}

type workloadPortAllocator struct {
	nextOrdinalByNode map[string]int
	baseByNode        map[string]nodePortBase
	usedISCSIByNode   map[string]map[int]bool
	usedNVMeByNode    map[string]map[int]bool
	usedDataByNode    map[string]map[string]bool
	usedCtrlByNode    map[string]map[string]bool
}

type nodePortBase struct {
	iscsi int
	nvme  int
	data  string
	ctrl  string
}

func newWorkloadPortAllocator() *workloadPortAllocator {
	return &workloadPortAllocator{
		nextOrdinalByNode: make(map[string]int),
		baseByNode:        make(map[string]nodePortBase),
		usedISCSIByNode:   make(map[string]map[int]bool),
		usedNVMeByNode:    make(map[string]map[int]bool),
		usedDataByNode:    make(map[string]map[string]bool),
		usedCtrlByNode:    make(map[string]map[string]bool),
	}
}

func (a *workloadPortAllocator) assign(plan *lifecycle.BlockVolumeWorkloadPlan) {
	a.assignAll([]*lifecycle.BlockVolumeWorkloadPlan{plan})
}

func (a *workloadPortAllocator) assignAll(plans []*lifecycle.BlockVolumeWorkloadPlan) {
	if a == nil {
		return
	}
	for _, plan := range plans {
		if plan == nil {
			continue
		}
		for i := range plan.Replicas {
			replica := &plan.Replicas[i]
			key := workloadNodeKey(*replica)
			a.ensureNode(key)
			if _, ok := a.baseByNode[key]; !ok {
				a.baseByNode[key] = nodePortBase{
					iscsi: replica.ISCSIListenPort - i,
					nvme:  replica.NVMeListenPort - i,
					data:  addPortOffset(replica.DataAddr, -i*2),
					ctrl:  addPortOffset(replica.CtrlAddr, -i*2),
				}
			}
			if replica.PortAssignmentPinned {
				a.markUsed(key, *replica)
			}
		}
	}
	for _, plan := range plans {
		if plan == nil {
			continue
		}
		for i := range plan.Replicas {
			replica := &plan.Replicas[i]
			if replica.PortAssignmentPinned {
				continue
			}
			key := workloadNodeKey(*replica)
			a.ensureNode(key)
			base, ok := a.baseByNode[key]
			if !ok {
				base = nodePortBase{
					iscsi: replica.ISCSIListenPort - i,
					nvme:  replica.NVMeListenPort - i,
					data:  addPortOffset(replica.DataAddr, -i*2),
					ctrl:  addPortOffset(replica.CtrlAddr, -i*2),
				}
				a.baseByNode[key] = base
			}
			ordinal := a.nextFreeOrdinal(key, base)
			a.nextOrdinalByNode[key] = ordinal + 1
			replica.ISCSIListenPort = base.iscsi + ordinal
			replica.NVMeListenPort = base.nvme + ordinal
			replica.DataAddr = addPortOffset(base.data, ordinal*2)
			replica.CtrlAddr = addPortOffset(base.ctrl, ordinal*2)
			a.markUsed(key, *replica)
		}
	}
}

func workloadNodeKey(replica lifecycle.BlockVolumeReplicaWorkload) string {
	if replica.KubernetesNodeName != "" {
		return replica.KubernetesNodeName
	}
	return replica.ServerID
}

func (a *workloadPortAllocator) ensureNode(key string) {
	if a.usedISCSIByNode[key] == nil {
		a.usedISCSIByNode[key] = make(map[int]bool)
		a.usedNVMeByNode[key] = make(map[int]bool)
		a.usedDataByNode[key] = make(map[string]bool)
		a.usedCtrlByNode[key] = make(map[string]bool)
	}
}

func (a *workloadPortAllocator) markUsed(key string, replica lifecycle.BlockVolumeReplicaWorkload) {
	a.ensureNode(key)
	if replica.ISCSIListenPort != 0 {
		a.usedISCSIByNode[key][replica.ISCSIListenPort] = true
	}
	if replica.NVMeListenPort != 0 {
		a.usedNVMeByNode[key][replica.NVMeListenPort] = true
	}
	if replica.DataAddr != "" {
		a.usedDataByNode[key][replica.DataAddr] = true
	}
	if replica.CtrlAddr != "" {
		a.usedCtrlByNode[key][replica.CtrlAddr] = true
	}
}

func (a *workloadPortAllocator) nextFreeOrdinal(key string, base nodePortBase) int {
	for ordinal := a.nextOrdinalByNode[key]; ; ordinal++ {
		data := addPortOffset(base.data, ordinal*2)
		ctrl := addPortOffset(base.ctrl, ordinal*2)
		if a.usedISCSIByNode[key][base.iscsi+ordinal] ||
			a.usedNVMeByNode[key][base.nvme+ordinal] ||
			a.usedDataByNode[key][data] ||
			a.usedCtrlByNode[key][ctrl] {
			continue
		}
		return ordinal
	}
}

func addPortOffset(addr string, offset int) string {
	if addr == "" || offset == 0 {
		return addr
	}
	host, portText, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		return addr
	}
	return net.JoinHostPort(host, strconv.Itoa(port+offset))
}

func placementHasBlankPool(intent lifecycle.PlacementIntent) bool {
	for _, slot := range intent.Slots {
		if slot.Source == lifecycle.PlacementSourceBlankPool {
			return true
		}
	}
	return false
}

func placementPlanFromIntent(intent lifecycle.PlacementIntent) lifecycle.PlacementPlan {
	plan := lifecycle.PlacementPlan{
		VolumeID:   intent.VolumeID,
		DesiredRF:  intent.DesiredRF,
		Candidates: make([]lifecycle.PlacementCandidate, 0, len(intent.Slots)),
	}
	for _, slot := range intent.Slots {
		plan.Candidates = append(plan.Candidates, lifecycle.PlacementCandidate{
			VolumeID:        intent.VolumeID,
			ServerID:        slot.ServerID,
			PoolID:          slot.PoolID,
			ReplicaID:       slot.ReplicaID,
			Source:          slot.Source,
			DataAddr:        slot.DataAddr,
			CtrlAddr:        slot.CtrlAddr,
			ISCSIListenPort: slot.ISCSIListenPort,
			NVMeListenPort:  slot.NVMeListenPort,
		})
	}
	return plan
}
