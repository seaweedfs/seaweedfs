package topology

import (
	"math/rand/v2"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

func (t *Topology) StartRefreshWritableVolumes(grpcDialOption grpc.DialOption, garbageThreshold float64, concurrentVacuumLimitPerVolumeServer int, concurrentVacuumLimitPerRack int, growThreshold float64, preallocate int64, vacuumInterval time.Duration, deleteEmptyAfter time.Duration) {
	if vacuumInterval <= 0 {
		vacuumInterval = 14 * time.Minute
	}
	go func() {
		for {
			if t.IsLeader() {
				freshThreshHold := time.Now().Unix() - 3*t.pulse //3 times of sleep interval
				t.CollectDeadNodeAndFullVolumes(freshThreshHold, t.volumeSizeLimit, growThreshold)
				t.DecayQuietVolumeSizes()
				t.ReleaseDegradedVolumes()
				t.retryPendingQuarantineReleases()
			}
			time.Sleep(time.Duration(float32(t.pulse*1e3)*(1+rand.Float32())) * time.Millisecond)
		}
	}()
	go func(garbageThreshold float64) {
		for {
			if t.IsLeader() {
				// Safety net: if vacuum was disabled by the plugin monitor but the
				// admin server is no longer connected, automatically re-enable.
				// This handles the case where the admin server crashes without
				// cleanup. Does NOT override an operator's intentional disable.
				if t.IsVacuumDisabledByPlugin() && t.adminServerConnectedFunc != nil && !t.adminServerConnectedFunc() {
					glog.V(0).Infof("Admin server disconnected while vacuum was disabled by plugin, clearing plugin disable")
					t.EnableVacuumByPlugin()
				}
				if !t.IsVacuumDisabled() {
					t.Vacuum(grpcDialOption, garbageThreshold, concurrentVacuumLimitPerVolumeServer, concurrentVacuumLimitPerRack, 0, "", preallocate, true, deleteEmptyAfter)
				}
			} else {
				stats.MasterReplicaPlacementMismatch.Reset()
			}
			time.Sleep(vacuumInterval + time.Duration(120*rand.Float32())*time.Second)
		}
	}(garbageThreshold)
	go func() {
		for {
			select {
			case fv := <-t.chanFullVolumes:
				t.SetVolumeCapacityFull(fv)
			case cv := <-t.chanCrowdedVolumes:
				t.SetVolumeCrowded(cv)
			}
		}
	}()
}
func (t *Topology) SetVolumeCapacityFull(volumeInfo storage.VolumeInfo) bool {
	diskType := types.ToDiskType(volumeInfo.DiskType)
	vl := t.GetVolumeLayout(volumeInfo.Collection, volumeInfo.ReplicaPlacement, volumeInfo.Ttl, diskType)
	if !vl.SetVolumeCapacityFull(volumeInfo.Id) {
		return false
	}

	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()

	vidLocations, found := vl.vid2location[volumeInfo.Id]
	if !found {
		return false
	}

	for _, dn := range vidLocations.list {
		if !volumeInfo.ReadOnly {

			disk := dn.getOrCreateDiskWithLock(volumeInfo.DiskType)
			disk.UpAdjustDiskUsageDelta(types.ToDiskType(volumeInfo.DiskType), &DiskUsageCounts{
				activeVolumeCount: -1,
			})

		}
	}
	return true
}

func (t *Topology) SetVolumeCrowded(volumeInfo storage.VolumeInfo) {
	diskType := types.ToDiskType(volumeInfo.DiskType)
	vl := t.GetVolumeLayout(volumeInfo.Collection, volumeInfo.ReplicaPlacement, volumeInfo.Ttl, diskType)
	vl.SetVolumeCrowded(volumeInfo.Id)
}

// SetDataNodeMaintenanceMode records the maintenance flag a volume server
// reported and returns whether it changed. On a change every volume the node
// holds is re-evaluated: while the flag is on, a volume with a replica there
// leaves the writable list, so no writes are assigned to it and the server can
// be drained; once the flag is off the volumes are writable again. Reads are
// untouched, and volume growth skips the node through AvailableSpaceFor.
func (t *Topology) SetDataNodeMaintenanceMode(dn *DataNode, on bool) (changed bool) {
	if !dn.SetMaintenanceMode(on) {
		return false
	}
	glog.V(0).Infof("volume server %s maintenance mode: %v", dn.Id(), on)
	for _, v := range dn.GetVolumes() {
		diskType := types.ToDiskType(v.DiskType)
		vl := t.GetVolumeLayout(v.Collection, v.ReplicaPlacement, v.Ttl, diskType)
		vl.EnsureCorrectWritables(&v)
	}
	return true
}

// SetStalledDisks records which disks of a volume server are stalled, after the
// volumes of the same heartbeat. Those on them are assigned only while no other
// is left, and clients drop the file ids they have in stock for a volume that is
// newly on one.
func (t *Topology) SetStalledDisks(dn *DataNode, disks []*master_pb.DiskTag) {
	if len(disks) == 0 {
		// Not a full report, but it can say where new volumes are.
		stalled := dn.stalledDisks.Load()
		if stalled == nil {
			return
		}
		disks = stalled.disks
	}
	ids := make(map[uint32]bool)
	for _, disk := range disks {
		if disk.GetWriteStalled() {
			ids[disk.GetDiskId()] = true
		}
	}
	if len(ids) == 0 {
		if dn.stalledDisks.Swap(nil) != nil {
			glog.V(0).Infof("volume server %s has no stalled disk any more", dn.Id())
		}
		return
	}
	stalled := &stalledDisks{disks: disks, volumes: make(map[needle.VolumeId]bool), slots: make(map[types.DiskType]int64), otherSlots: make(map[types.DiskType]int64)}
	var volumes []storage.VolumeInfo
	for _, c := range dn.Children() {
		disk := c.(*Disk)
		diskType := types.ToDiskType(string(disk.Id()))
		var unknown int64
		volumes, unknown, stalled.slots[diskType] = disk.appendReportedVolumes(volumes)
		stalled.otherSlots[diskType] = -unknown // which may have taken any slot
	}
	used, shards := make(map[uint32]int64), make(map[uint32]int64)
	for _, v := range volumes {
		if !v.IsRemote() {
			used[v.DiskId]++
		}
		if ids[v.DiskId] {
			stalled.volumes[v.Id] = true
		}
	}
	for _, s := range dn.GetEcShards() {
		shards[s.DiskId] += int64(s.ShardsInfo.Count())
	}
	for _, disk := range disks {
		if id := disk.GetDiskId(); !ids[id] {
			free := disk.GetMaxVolumeCount() - used[id] - erasure_coding.VolumeSlots(shards[id])
			stalled.otherSlots[types.ToDiskType(disk.GetType())] += max(0, free)
		}
	}
	before := dn.stalledDisks.Swap(stalled)
	for _, v := range volumes {
		if stalled.volumes[v.Id] && (before == nil || !before.volumes[v.Id]) {
			glog.V(0).Infof("volume server %s: disk %d is stalled, volume %d is assigned only while no other is left", dn.Id(), v.DiskId, v.Id)
			t.GetVolumeLayout(v.Collection, v.ReplicaPlacement, v.Ttl, types.ToDiskType(v.DiskType)).noteStalled(v.Id)
		}
	}
}

func (t *Topology) UnRegisterDataNode(dn *DataNode) {
	// Before its volumes go, so the warm-up can end neither on another
	// server's report while they are being removed nor on a report through
	// this node from a quick reconnect, whose volumes they take along.
	t.retireFromWarmup(dn)
	t.lastServerLeft.Store(time.Now().UnixNano())
	dn.IsTerminating = true
	volumes := dn.GetVolumes()
	for _, v := range volumes {
		glog.V(0).Infoln("Removing Volume", v.Id, "from the dead volume server", dn.Id())
		diskType := types.ToDiskType(v.DiskType)
		vl := t.GetVolumeLayout(v.Collection, v.ReplicaPlacement, v.Ttl, diskType)
		vl.SetVolumeUnavailable(dn, v.Id)
	}

	// unregister ec shards when volume server disconnected. The node's own
	// records clear first so the still-held check cannot skip the drop, and
	// each unregister gets a copy — DeleteEcShard drains the shared
	// ShardsInfo. The shards may come back with the node, so regular copies
	// of their ids stay quarantined.
	for _, s := range dn.GetEcShards() {
		held := *s
		held.ShardsInfo = s.ShardsInfo.Copy()
		dn.DeleteEcShard(s)
		t.unregisterEcShards(&held, dn, false)
	}

	negativeUsages := dn.GetDiskUsages().negative()
	for dt, du := range negativeUsages.usages {
		dn.UpAdjustDiskUsageDelta(dt, du)
	}
	dn.DeltaUpdateVolumes([]storage.VolumeInfo{}, dn.GetVolumes())
	t.unregisterDataNodeAddress(dn.ServerAddress(), dn)
	if dn.Parent() != nil {
		dn.Parent().UnlinkChildNode(dn.Id())
	}

	// This node may have been the conflicting copy pinning a quarantine. The
	// release calls other volume servers, and the caller holds up every
	// registration until this returns.
	t.duplicateFlagChecks.Add(1)
	go func() {
		defer t.duplicateFlagChecks.Done()
		for _, v := range volumes {
			t.releaseResolvedQuarantine(v.Id)
		}
	}()
}
