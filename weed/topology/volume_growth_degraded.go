package topology

import (
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

// Degraded volume growth keeps writes available when the topology no longer
// has enough data centers, racks or data nodes for a replica placement, for
// example while one of three data centers is down with placement 200. A
// volume is never grown with fewer than degradedGrowthMinCopies copies.
//
// Volumes grown this way keep the requested placement in their super block,
// so the usual repair (volume.fix.replication) restores the missing copies
// once the topology recovers. They are writable with fewer copies only while
// the master flags them as degraded. The flag lives in memory: it is cleared
// as soon as the topology can hold the full placement again, and it is lost
// on a master restart; in both cases the volumes become ordinary
// under-replicated, read-only volumes until they are repaired.
const degradedGrowthMinCopies = 2

// degradedPlacements lists the placements to try when rp cannot be
// satisfied: every placement with fewer copies, no more data centers than rp
// and at least minCopies copies, the remaining copies spread over racks or
// servers instead. They keep as many copies as possible, then as many other
// data centers, then as many other racks.
func degradedPlacements(rp *super_block.ReplicaPlacement, minCopies int) (ret []*super_block.ReplicaPlacement) {
	copies := rp.GetCopyCount()
	for total := copies - 1; total >= max(minCopies, 1); total-- {
		for dc := min(rp.DiffDataCenterCount, total-1); dc >= 0; dc-- {
			for rack := min(total-1-dc, 9); rack >= 0; rack-- {
				node := total - 1 - dc - rack
				if node > 9 {
					continue
				}
				ret = append(ret, &super_block.ReplicaPlacement{DiffDataCenterCount: dc, DiffRackCount: rack, SameRackCount: node})
			}
		}
	}
	return
}

// topologyCanHold reports whether the topology has enough data centers,
// racks and data nodes for rp, regardless of free space. Data nodes in
// maintenance mode receive no volumes and do not count. Degraded growth only
// applies when the topology cannot hold a placement: a placement that fails
// for lack of free slots must keep failing rather than silently lose copies.
func topologyCanHold(topo *Topology, rp *super_block.ReplicaPlacement) bool {
	dataCenters, hasMain := 0, false
	for _, dc := range topo.Children() {
		racks, hasMainRack := 0, false
		for _, rack := range dc.Children() {
			nodes := 0
			for _, n := range rack.Children() {
				if dn, ok := n.(*DataNode); ok && dn.InMaintenanceMode() {
					continue
				}
				nodes++
			}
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
// placement, when the topology cannot hold the requested one. Servers that
// refused an allocation are only tried again when no other server fits, as in
// findAndGrow.
func (vg *VolumeGrowth) findDegradedSlots(topo *Topology, option *VolumeGrowOption) (servers []*DataNode, reservation *VolumeGrowReservation, placement *super_block.ReplicaPlacement, ok bool) {
	search := func(refused map[*DataNode]bool) bool {
		return topo.tryDegraded(option, func(relaxed *VolumeGrowOption) bool {
			relaxed.refused = refused
			s, r, err := vg.findEmptySlotsForOneVolume(topo, relaxed, true)
			if err != nil {
				return false
			}
			servers, reservation, placement = s, r, relaxed.ReplicaPlacement
			return true
		})
	}
	ok = search(option.refused) || len(option.refused) > 0 && search(nil)
	return
}

// CanGrowDegraded reports whether findDegradedSlots may find a place, going by
// free slots alone.
func (t *Topology) CanGrowDegraded(option *VolumeGrowOption) bool {
	return t.tryDegraded(option, func(relaxed *VolumeGrowOption) bool { return t.GrowthBlocker(relaxed) == nil })
}

// tryDegraded calls place with option under relaxed placements the topology can
// hold, most copies first, until one finds a place, if the topology cannot hold
// the requested placement. Once one of them fails to find slots (no free space,
// or not in the requested location), it still tries the others with as many
// copies, but never fewer: a lack of space must not drop copies.
func (t *Topology) tryDegraded(option *VolumeGrowOption, place func(relaxed *VolumeGrowOption) bool) bool {
	if topologyCanHold(t, option.ReplicaPlacement) {
		return false
	}
	failedAt := 0
	for _, rp := range degradedPlacements(option.ReplicaPlacement, degradedGrowthMinCopies) {
		if failedAt > 0 && rp.GetCopyCount() < failedAt {
			break
		}
		if !topologyCanHold(t, rp) {
			continue
		}
		relaxed := *option
		relaxed.ReplicaPlacement = rp
		if place(&relaxed) {
			return true
		}
		failedAt = rp.GetCopyCount()
	}
	return false
}

// markDegraded lets vid be writable on exactly the servers it is grown on.
func (vl *VolumeLayout) markDegraded(vid needle.VolumeId, servers []*DataNode) {
	nodes := make([]NodeId, 0, len(servers))
	for _, dn := range servers {
		nodes = append(nodes, dn.Id())
	}
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()
	vl.degradedVolumes[vid] = nodes
}

func (vl *VolumeLayout) unmarkDegraded(vid needle.VolumeId) {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()
	delete(vl.degradedVolumes, vid)
}

// degradedWritable reports whether vid is a degraded volume registered on
// exactly the servers it was grown on. A degraded volume missing one of them
// turns read-only like any other volume, so a copy that comes back has missed
// no write; a replacement copy does not stand in for a missing one; and the
// volume is not writable before all of its copies are registered. The mark
// is dropped once the volume has no location left, so a degraded volume
// whose copies all disconnected stays read-only until it is repaired.
// Callers hold accessLock.
func (vl *VolumeLayout) degradedWritable(vid needle.VolumeId) bool {
	nodes, ok := vl.degradedVolumes[vid]
	if !ok {
		return false
	}
	location, found := vl.vid2location[vid]
	if !found || location.Length() != len(nodes) {
		return false
	}
	for _, dn := range location.list {
		if !slices.Contains(nodes, dn.Id()) {
			return false
		}
	}
	return true
}

// degradedCopies returns the copies a degraded volume writes to, only while
// it is in that exact state on the servers at urls.
func (vl *VolumeLayout) degradedCopies(vid needle.VolumeId, urls []string) int {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	if !vl.degradedWritable(vid) || len(urls) != len(vl.degradedVolumes[vid]) {
		return 0
	}
	for _, dn := range vl.vid2location[vid].list {
		if !slices.Contains(urls, dn.Url()) {
			return 0
		}
	}
	return len(urls)
}

// DegradedMinCopies returns how many writable copies a degraded volume needs
// to accept writes (the copies it was grown with), or 0 when vid is not
// degraded or urls are not exactly the servers it was grown on. Volume
// servers use it to replicate a write to fewer copies than the volume's
// placement asks for, to the locations it is returned with.
func (t *Topology) DegradedMinCopies(collection string, vid needle.VolumeId, urls []string) int {
	if !t.degradedGrown.Load() {
		return 0
	}
	inCollection := func(c *Collection) int {
		for _, vl := range c.GetAllVolumeLayouts() {
			if n := vl.degradedCopies(vid, urls); n > 0 {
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
