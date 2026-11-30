package topology

import (
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

// Degraded volume growth keeps writes available when the topology no longer
// has enough data centers, racks or data nodes for a replica placement, for
// example while one of three data centers is down with placement 200.
//
// Volumes grown this way keep the requested placement in their super block,
// so the usual repair (volume.fix.replication) restores the missing copies
// once the topology recovers. They are writable with fewer copies only while
// the master flags them as degraded. The flag lives in memory: it is cleared
// as soon as the topology can hold the full placement again, and it is lost
// on a master restart; in both cases the volumes become ordinary
// under-replicated, read-only volumes until they are repaired.

// SetDegradedGrowthMinCopies enables degraded volume growth when n > 0: a
// placement that the topology cannot hold is relaxed, but never below n
// copies.
func (t *Topology) SetDegradedGrowthMinCopies(n int) {
	if n < 0 {
		n = 0
	}
	t.degradedGrowthMinCopies = n
}

// degradedPlacements lists the placements to try, in order, when rp cannot
// be satisfied: other data centers are dropped first, then other racks, then
// other servers on the same rack, never going below minCopies copies.
func degradedPlacements(rp *super_block.ReplicaPlacement, minCopies int) (ret []*super_block.ReplicaPlacement) {
	dc, rack, node := rp.DiffDataCenterCount, rp.DiffRackCount, rp.SameRackCount
	for {
		switch {
		case dc > 0:
			dc--
		case rack > 0:
			rack--
		case node > 0:
			node--
		default:
			return
		}
		if dc+rack+node+1 < minCopies {
			return
		}
		ret = append(ret, &super_block.ReplicaPlacement{DiffDataCenterCount: dc, DiffRackCount: rack, SameRackCount: node})
	}
}

// topologyCanHold reports whether the topology has enough data centers,
// racks and data nodes for rp, regardless of free space. Degraded growth only
// applies when it cannot: a placement that fails for lack of free slots must
// keep failing rather than silently lose copies.
func topologyCanHold(topo *Topology, rp *super_block.ReplicaPlacement) bool {
	dataCenters, hasMain := 0, false
	for _, dc := range topo.Children() {
		racks, hasMainRack := 0, false
		for _, rack := range dc.Children() {
			nodes := len(rack.Children())
			if nodes == 0 {
				continue
			}
			racks++
			if nodes >= rp.SameRackCount+1 {
				hasMainRack = true
			}
		}
		if racks == 0 {
			continue
		}
		dataCenters++
		if hasMainRack && racks >= rp.DiffRackCount+1 {
			hasMain = true
		}
	}
	return hasMain && dataCenters >= rp.DiffDataCenterCount+1
}

// findDegradedSlots looks for servers for one volume under a relaxed
// placement, when degraded growth is enabled and the topology cannot hold
// the requested one.
func (vg *VolumeGrowth) findDegradedSlots(topo *Topology, option *VolumeGrowOption) (servers []*DataNode, reservation *VolumeGrowReservation, placement *super_block.ReplicaPlacement, ok bool) {
	minCopies := topo.degradedGrowthMinCopies
	if minCopies <= 0 || topologyCanHold(topo, option.ReplicaPlacement) {
		return nil, nil, nil, false
	}
	for _, rp := range degradedPlacements(option.ReplicaPlacement, minCopies) {
		relaxed := *option
		relaxed.ReplicaPlacement = rp
		relaxed.refused = nil
		if s, r, err := vg.findEmptySlotsForOneVolume(topo, &relaxed, true); err == nil {
			return s, r, rp, true
		}
	}
	return nil, nil, nil, false
}

// markDegraded lets vid stay writable with at least minCopies copies.
func (vl *VolumeLayout) markDegraded(vid needle.VolumeId, minCopies int) {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()
	vl.degradedVolumes[vid] = minCopies
}

func (vl *VolumeLayout) unmarkDegraded(vid needle.VolumeId) {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()
	delete(vl.degradedVolumes, vid)
}

// degradedWritable reports whether vid is a degraded volume that still has
// its minimum number of copies. Callers hold accessLock.
func (vl *VolumeLayout) degradedWritable(vid needle.VolumeId) bool {
	minCopies, ok := vl.degradedVolumes[vid]
	if !ok {
		return false
	}
	location, found := vl.vid2location[vid]
	return found && location.Length() >= minCopies
}

func (vl *VolumeLayout) degradedMinCopies(vid needle.VolumeId) int {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	return vl.degradedVolumes[vid]
}

// DegradedMinCopies returns how many writable copies a degraded volume needs
// to accept writes, or 0 when vid is not degraded. Volume servers use it to
// replicate a write to fewer copies than the volume's placement asks for.
func (t *Topology) DegradedMinCopies(collection string, vid needle.VolumeId) int {
	if t.degradedGrowthMinCopies <= 0 {
		return 0
	}
	inCollection := func(c *Collection) int {
		for _, vl := range c.GetAllVolumeLayouts() {
			if n := vl.degradedMinCopies(vid); n > 0 {
				return n
			}
		}
		return 0
	}
	if collection != "" {
		if c, ok := t.collectionMap.Find(collection); ok {
			return inCollection(c.(*Collection))
		}
		return 0
	}
	for _, c := range t.collectionMap.Items() {
		if n := inCollection(c.(*Collection)); n > 0 {
			return n
		}
	}
	return 0
}

func (vl *VolumeLayout) hasDegradedVolumes() bool {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	return len(vl.degradedVolumes) > 0
}

// releaseDegradedVolumes clears the degraded flags, so the volumes that still
// miss copies leave the writable list until they are repaired.
func (vl *VolumeLayout) releaseDegradedVolumes() int {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()
	released := 0
	for vid := range vl.degradedVolumes {
		delete(vl.degradedVolumes, vid)
		if _, found := vl.vid2location[vid]; found {
			vl.ensureCorrectWritables(vid)
		}
		released++
	}
	return released
}

// ReleaseDegradedVolumes clears the degraded flags of every layout whose
// placement the topology can hold again.
func (t *Topology) ReleaseDegradedVolumes() {
	for _, c := range t.collectionMap.Items() {
		for _, vl := range c.(*Collection).GetAllVolumeLayouts() {
			if !vl.hasDegradedVolumes() || !topologyCanHold(t, vl.rp) {
				continue
			}
			if n := vl.releaseDegradedVolumes(); n > 0 {
				glog.V(0).Infof("topology can hold replication %s again: %d degraded volumes are read-only until repaired", vl.rp, n)
			}
		}
	}
}
