package topology

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type DataNode struct {
	NodeImpl
	Ip            string
	Port          int
	GrpcPort      int
	PublicUrl     string
	LastSeen      int64        // unix time in seconds
	Counter       atomic.Int32 // active heartbeat streams sharing this node
	IsTerminating bool
	// ReportLock is held from applying a report until the clients are told, so
	// that another stream of the node cannot get in between.
	ReportLock sync.Mutex
	// retiredFromWarmup is set, under Topology.warmupLock, as the node is
	// unregistered: nothing reported through it counts for a warm-up from
	// then on, since its volumes leave the topology.
	retiredFromWarmup bool

	// maintenanceMode mirrors the volume server's own flag, reported over the
	// heartbeat. A server in maintenance is being drained: the master places
	// no new volumes on it and assigns no writes to the volumes it holds. Read
	// on the assign and volume-growth paths without the node lock.
	maintenanceMode atomic.Bool
	// lookupDigest covers the volumes reachable through this node in the volume
	// layouts, for comparison against what its disks actually hold.
	lookupDigest atomic.Uint64
	// lastHeartbeatNs is when the master last processed a heartbeat from the
	// node, unlike LastSeen which only moves when the node registers.
	lastHeartbeatNs atomic.Int64
	// duplicateVolumeIds records that the node last reported one volume id more
	// than once, which the master cannot represent.
	duplicateVolumeIds atomic.Bool
	// diskMetas holds each physical disk's tags, type, and capacity from the
	// heartbeat DiskTags, including disks with no volumes or EC shards.
	diskMetas map[uint32]diskMeta
	// stalledDisks is nil while the server finishes its writes to every disk.
	// Read on the assign path without the node lock.
	stalledDisks atomic.Pointer[stalledDisks]
}

// stalledDisks are the disks of a server on which a write has been running for
// several seconds, as its heartbeat tells.
type stalledDisks struct {
	// disks are all disks of the server as last reported
	disks []*master_pb.DiskTag
	// volumes are those the server reported on such a disk
	volumes map[needle.VolumeId]bool
	// slots are the free volume slots of the server at that time, by disk type,
	// and otherSlots those on its other disks
	slots, otherSlots map[types.DiskType]int64
}

type diskMeta struct {
	tags           []string
	diskType       types.DiskType
	maxVolumeCount int64
	totalBytes     uint64
	freeBytes      uint64
}

func NewDataNode(id string) *DataNode {
	dn := &DataNode{}
	dn.id = NodeId(id)
	dn.nodeType = "DataNode"
	dn.diskUsages = newDiskUsages()
	dn.children = make(map[NodeId]Node)
	dn.capacityReservations = newCapacityReservations()
	dn.NodeImpl.value = dn
	return dn
}

func (dn *DataNode) String() string {
	dn.RLock()
	defer dn.RUnlock()
	return fmt.Sprintf("Node:%s, Ip:%s, Port:%d, PublicUrl:%s", dn.NodeImpl.String(), dn.Ip, dn.Port, dn.PublicUrl)
}

// InMaintenanceMode reports whether the volume server asked to be left alone
// for writes; see Topology.SetDataNodeMaintenanceMode for what that changes.
func (dn *DataNode) InMaintenanceMode() bool {
	return dn.maintenanceMode.Load()
}

// SetMaintenanceMode records the flag and reports whether it changed. Prefer
// Topology.SetDataNodeMaintenanceMode, which also updates the writable lists.
func (dn *DataNode) SetMaintenanceMode(on bool) (changed bool) {
	return dn.maintenanceMode.Swap(on) != on
}

func (dn *DataNode) AddOrUpdateVolume(v storage.VolumeInfo) (isNew, isChangedRO, tierTransition bool) {
	dn.Lock()
	defer dn.Unlock()
	return dn.doAddOrUpdateVolume(v)
}

// SetVolumeReadOnly records the read-only flag a volume server reported for
// one of its volumes, ahead of the heartbeat that will repeat it.
func (dn *DataNode) SetVolumeReadOnly(vid needle.VolumeId, readOnly bool) {
	dn.Lock()
	defer dn.Unlock()
	for _, c := range dn.children {
		if c.(*Disk).SetVolumeReadOnly(vid, readOnly) {
			return
		}
	}
}

func (dn *DataNode) getOrCreateDisk(diskType string) *Disk {
	c, found := dn.children[NodeId(diskType)]
	if !found {
		c = NewDisk(diskType)
		dn.doLinkChildNode(c)
	}
	disk := c.(*Disk)
	return disk
}

// getOrCreateDiskWithLock is getOrCreateDisk for callers that do not hold
// dn.Lock: linking a new disk writes dn.children, which readers range under
// dn.RLock.
func (dn *DataNode) getOrCreateDiskWithLock(diskType string) *Disk {
	dn.Lock()
	defer dn.Unlock()
	return dn.getOrCreateDisk(diskType)
}

func (dn *DataNode) doAddOrUpdateVolume(v storage.VolumeInfo) (isNew, isChanged, tierTransition bool) {
	disk := dn.getOrCreateDisk(v.DiskType)
	return disk.AddOrUpdateVolume(v)
}

// AddProvisionalVolume records a volume the master registered on its own,
// ahead of any server report naming it. See Disk.AddProvisionalVolume.
func (dn *DataNode) AddProvisionalVolume(v storage.VolumeInfo) (isNew, isChanged, tierTransition bool) {
	dn.Lock()
	defer dn.Unlock()
	disk := dn.getOrCreateDisk(v.DiskType)
	return disk.AddProvisionalVolume(v)
}

// UpdateVolumes detects new/deleted/changed volumes on a volume server
// used in master to notify master clients of these changes.
//
// changedVolumes covers every replica the disk already held whose
// classification the new report altered in a way clients must learn about:
// the ReadOnly flag flipped, or IsRemote() flipped on tier transition. The
// latter is what lets the wdclient refresh DataInRemote after the digest
// mismatch recovery path resends a full Volumes list -- that path is the
// only way a re-tiered replica reaches the master without a separate
// ChangedVolumes heartbeat.
func (dn *DataNode) UpdateVolumes(actualVolumes []storage.VolumeInfo) (newVolumes, deletedVolumes, changedVolumes []storage.VolumeInfo) {

	reported := newReportedVolumes(len(actualVolumes))
	for _, v := range actualVolumes {
		reported.add(v.Id, v.DiskType)
	}

	// A volume id mounted on two disks of one server -- a stale twin re-attached
	// after a disk repair -- is reported twice, but the master keys volumes by
	// id alone and keeps only the last copy. Its digest can then never equal the
	// server's however often the list is resent, so record it and let the
	// heartbeat fall back to the full list for this node.
	dn.duplicateVolumeIds.Store(reported.duplicated)

	dn.Lock()
	defer dn.Unlock()

	keptCount := 0
	for _, c := range dn.children {
		disk := c.(*Disk)
		for _, v := range disk.RemoveVolumesNotIn(reported) {
			glog.V(0).Infoln("Deleting volume id:", v.Id)
			deletedVolumes = append(deletedVolumes, v)

			deltaDiskUsage := &DiskUsageCounts{}
			deltaDiskUsage.volumeCount = -1
			if v.IsRemote() {
				deltaDiskUsage.remoteVolumeCount = -1
			}
			if !v.ReadOnly {
				deltaDiskUsage.activeVolumeCount = -1
			}
			disk.UpAdjustDiskUsageDelta(types.ToDiskType(v.DiskType), deltaDiskUsage)
		}
		keptCount += disk.VolumeCount()
	}
	// Everything still on the node is also in this heartbeat, so the remainder
	// is what the node is about to gain. A steady-state heartbeat gains nothing
	// and must not allocate here; a reconnecting server gains all of them.
	if addedCount := reported.count() - keptCount; addedCount > 0 {
		newVolumes = make([]storage.VolumeInfo, 0, addedCount)
	}
	for _, v := range actualVolumes {
		isNew, isChanged, tierTransition := dn.doAddOrUpdateVolume(v)
		if isNew {
			newVolumes = append(newVolumes, v)
		}
		if isChanged || tierTransition {
			changedVolumes = append(changedVolumes, v)
		}
	}
	return
}

func (dn *DataNode) DeltaUpdateVolumes(newVolumes, deletedVolumes []storage.VolumeInfo) {
	dn.Lock()
	defer dn.Unlock()

	for _, v := range deletedVolumes {
		disk := dn.getOrCreateDisk(v.DiskType)

		// Undo what was counted for the stored record: the delete report does
		// not carry the read-only state the master has since learned.
		held, err := disk.GetVolumesById(v.Id)
		if err != nil {
			continue
		}
		disk.DeleteVolumeById(v.Id)

		deltaDiskUsage := &DiskUsageCounts{}
		deltaDiskUsage.volumeCount = -1
		if held.IsRemote() {
			deltaDiskUsage.remoteVolumeCount = -1
		}
		if !held.ReadOnly {
			deltaDiskUsage.activeVolumeCount = -1
		}
		disk.UpAdjustDiskUsageDelta(types.ToDiskType(v.DiskType), deltaDiskUsage)
	}
	for _, v := range newVolumes {
		dn.doAddOrUpdateVolume(v)
	}
	return
}

// AdjustMaxVolumeCounts records the volume slots a volume server reports per
// disk type. Disks that fail, or are low on space and empty, have 0. A type that
// is not reported keeps its count: heartbeats that carry only changes have none.
func (dn *DataNode) AdjustMaxVolumeCounts(maxVolumeCounts map[string]uint32) {
	for diskType, maxVolumeCount := range maxVolumeCounts {
		dt := types.ToDiskType(diskType)
		currentDiskUsage := dn.diskUsages.getOrCreateDisk(dt)
		currentDiskUsageMaxVolumeCount := atomic.LoadInt64(&currentDiskUsage.maxVolumeCount)
		if currentDiskUsageMaxVolumeCount == int64(maxVolumeCount) {
			continue
		}
		disk := dn.getOrCreateDiskWithLock(dt.String())
		disk.UpAdjustDiskUsageDelta(dt, &DiskUsageCounts{
			maxVolumeCount: int64(maxVolumeCount) - currentDiskUsageMaxVolumeCount,
		})
	}
}

// AdjustDiskUsageBytes records the physical filesystem capacity a volume server
// reports per disk type, applied as a delta so it flows through the same
// aggregation as the volume counts. Mirrors AdjustMaxVolumeCounts.
func (dn *DataNode) AdjustDiskUsageBytes(diskTotalBytes, diskFreeBytes map[string]uint64) {
	for diskType, totalBytes := range diskTotalBytes {
		// A 0 here is "not reported": let it flow through so a later heartbeat
		// that drops physical-capacity reporting (e.g. statfs starts failing)
		// clears the stale bytes and the gate falls back to slot-only instead of
		// trusting outdated capacity.
		dt := types.ToDiskType(diskType)
		currentDiskUsage := dn.diskUsages.getOrCreateDisk(dt)
		currentTotal := atomic.LoadInt64(&currentDiskUsage.diskTotalBytes)
		currentFree := atomic.LoadInt64(&currentDiskUsage.diskFreeBytes)
		newTotal := int64(totalBytes)
		newFree := int64(diskFreeBytes[diskType])
		if currentTotal == newTotal && currentFree == newFree {
			continue
		}
		disk := dn.getOrCreateDiskWithLock(dt.String())
		disk.UpAdjustDiskUsageDelta(dt, &DiskUsageCounts{
			diskTotalBytes: newTotal - currentTotal,
			diskFreeBytes:  newFree - currentFree,
		})
	}
}

// AppendVolumeIds appends the ids of this node's volumes to all, and repeats
// the remote-tier ones on remote, without copying the volume records to read
// them.
func (dn *DataNode) AppendVolumeIds(all, remote, readOnly, readOnlyCanDelete []uint32) ([]uint32, []uint32, []uint32, []uint32) {
	dn.RLock()
	defer dn.RUnlock()
	for _, c := range dn.children {
		all, remote, readOnly, readOnlyCanDelete = c.(*Disk).AppendVolumeIds(all, remote, readOnly, readOnlyCanDelete)
	}
	return all, remote, readOnly, readOnlyCanDelete
}

func (dn *DataNode) GetVolumes() (ret []storage.VolumeInfo) {
	dn.RLock()
	defer dn.RUnlock()
	total := 0
	for _, c := range dn.children {
		total += c.(*Disk).VolumeCount()
	}
	ret = make([]storage.VolumeInfo, 0, total)
	for _, c := range dn.children {
		ret = c.(*Disk).AppendVolumes(ret)
	}
	return ret
}

// HasDuplicateVolumeIds reports whether the node's last full report named one
// volume id more than once. While it does, the node's digest is not meaningful.
func (dn *DataNode) HasDuplicateVolumeIds() bool {
	return dn.duplicateVolumeIds.Load()
}

// VolumeDigest summarises every volume the master believes this node holds. A
// volume server that reports a different digest has drifted from the master and
// needs to resend its volume list.
func (dn *DataNode) VolumeDigest() uint64 {
	dn.RLock()
	defer dn.RUnlock()
	var digest uint64
	for _, c := range dn.children {
		digest ^= c.(*Disk).VolumeDigest()
	}
	return digest
}

func (dn *DataNode) GetVolumesById(id needle.VolumeId) (vInfo storage.VolumeInfo, err error) {
	dn.RLock()
	defer dn.RUnlock()
	found := false
	for _, c := range dn.children {
		disk := c.(*Disk)
		vInfo, err = disk.GetVolumesById(id)
		if err == nil {
			found = true
			break
		}
	}
	if found {
		return vInfo, nil
	} else {
		return storage.VolumeInfo{}, fmt.Errorf("volumeInfo not found")
	}
}

func (dn *DataNode) GetDataCenter() *DataCenter {
	rack := dn.Parent()
	if rack == nil {
		return nil
	}
	dcNode := rack.Parent()
	if dcNode == nil {
		return nil
	}
	dcValue := dcNode.GetValue()
	return dcValue.(*DataCenter)
}

func (dn *DataNode) GetDataCenterId() string {
	if dc := dn.GetDataCenter(); dc != nil {
		return string(dc.Id())
	}
	return ""
}

func (dn *DataNode) GetRack() *Rack {
	rack := dn.Parent()
	if rack == nil {
		return nil
	}
	return rack.GetValue().(*Rack)
}

func (dn *DataNode) GetRackId() string {
	if rack := dn.GetRack(); rack != nil {
		return string(rack.Id())
	}
	return ""
}

func (dn *DataNode) matchesLocation(option *VolumeGrowOption) bool {
	if dn.Parent() == nil {
		return false
	}
	if option.DataCenter != "" && dn.GetDataCenterId() != option.DataCenter {
		return false
	}
	if option.Rack != "" && dn.GetRackId() != option.Rack {
		return false
	}
	if option.DataNode != "" && dn.Id() != NodeId(option.DataNode) {
		return false
	}
	return true
}

func (dn *DataNode) GetTopology() *Topology {
	p := dn.Parent()
	for p != nil && p.Parent() != nil {
		p = p.Parent()
	}
	t, _ := p.(*Topology)
	return t
}

func (dn *DataNode) MatchLocation(ip string, port int) bool {
	return dn.Ip == ip && dn.Port == port
}

func (dn *DataNode) Url() string {
	return util.JoinHostPort(dn.Ip, dn.Port)
}

func (dn *DataNode) ServerAddress() pb.ServerAddress {
	return pb.NewServerAddress(dn.Ip, dn.Port, dn.GrpcPort)
}

// ToVolumeLocation starts a volume location message for dn, reading its
// address under the rack lock a re-registering server changes it under.
func (dn *DataNode) ToVolumeLocation() *master_pb.VolumeLocation {
	if rack, ok := dn.Parent().(*NodeImpl); ok {
		rack.RLock()
		defer rack.RUnlock()
	}
	return &master_pb.VolumeLocation{
		Url:        dn.Url(),
		PublicUrl:  dn.PublicUrl,
		DataCenter: dn.GetDataCenterId(),
		GrpcPort:   uint32(dn.GrpcPort),
	}
}

type DataNodeInfo struct {
	Url       string `json:"Url"`
	PublicUrl string `json:"PublicUrl"`
	Volumes   int64  `json:"Volumes"`
	EcShards  int64  `json:"EcShards"`
	Max       int64  `json:"Max"`
	VolumeIds string `json:"VolumeIds"`
}

func (dn *DataNode) ToInfo() (info DataNodeInfo) {
	info.Url = dn.Url()
	info.PublicUrl = dn.PublicUrl

	// aggregated volume info
	var volumeCount, ecShardCount, maxVolumeCount int64
	var volumeIds string
	dn.diskUsages.RLock()
	for _, diskUsage := range dn.diskUsages.usages {
		usage := diskUsage.snapshot()
		volumeCount += usage.volumeCount
		ecShardCount += usage.ecShardCount
		maxVolumeCount += usage.maxVolumeCount
	}
	dn.diskUsages.RUnlock()

	for _, disk := range dn.Children() {
		d := disk.(*Disk)
		volumeIds += " " + d.GetVolumeIds()
	}

	info.Volumes = volumeCount
	info.EcShards = ecShardCount
	info.Max = maxVolumeCount
	info.VolumeIds = volumeIds

	return
}

func (dn *DataNode) SetLastHeartbeat(t time.Time) {
	dn.lastHeartbeatNs.Store(t.UnixNano())
}

func (dn *DataNode) LastHeartbeat() time.Time {
	ns := dn.lastHeartbeatNs.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

func (dn *DataNode) ToDataNodeInfo(filter VolumeFilter) *master_pb.DataNodeInfo {
	m := &master_pb.DataNodeInfo{
		Id: string(dn.Id()),
		// Start from disk usage counters so empty disks are still represented
		// even when there are no volumes/EC shards on this data node yet.
		DiskInfos: dn.diskUsages.ToDiskInfo(),
		GrpcPort:  uint32(dn.GrpcPort),
		Address:   dn.Url(), // ip:port for connecting to the volume server
	}
	m.LastHeartbeatNs = dn.lastHeartbeatNs.Load()
	m.Maintenance = dn.InMaintenanceMode()
	if m.DiskInfos == nil {
		m.DiskInfos = make(map[string]*master_pb.DiskInfo)
	}
	for diskType, diskInfo := range m.DiskInfos {
		if diskInfo == nil {
			m.DiskInfos[diskType] = &master_pb.DiskInfo{Type: diskType}
			continue
		}
		diskInfo.Type = diskType
	}

	reported := make(map[string]bool)
	for _, c := range dn.Children() {
		disk := c.(*Disk)
		reported[string(disk.Id())] = true
		m.DiskInfos[string(disk.Id())] = disk.ToDiskInfo(filter)
	}
	// A zeroed usage counter with no disk child was only ever created by a
	// capacity query, not by anything the server reported: drop it so the
	// node does not advertise a disk type it does not have.
	for diskType := range m.DiskInfos {
		if !reported[diskType] {
			if u := dn.diskUsages.getDisk(types.ToDiskType(diskType)); u != nil && u.snapshot() == (DiskUsageCounts{}) {
				delete(m.DiskInfos, diskType)
			}
		}
	}

	dn.RLock()
	metas := make(map[uint32]diskMeta, len(dn.diskMetas))
	for diskID, meta := range dn.diskMetas {
		metas[diskID] = meta
	}
	dn.RUnlock()
	for _, diskInfo := range m.DiskInfos {
		if diskInfo == nil {
			continue
		}
		if meta, found := metas[diskInfo.DiskId]; found {
			diskInfo.Tags = append([]string(nil), meta.tags...)
		}
		// Max per physical disk of this type, empty and unavailable (max 0) ones
		// included. Emit only when some disk reports capacity, so an older server
		// sending all zeros leaves the map nil and falls back.
		diskType := types.ToDiskType(diskInfo.Type)
		maxByDisk := make(map[uint32]int64)
		totalBytesByDisk := make(map[uint32]uint64)
		freeBytesByDisk := make(map[uint32]uint64)
		anyCapacity := false
		for diskID, meta := range metas {
			if meta.diskType != diskType {
				continue
			}
			if meta.maxVolumeCount > 0 {
				anyCapacity = true
			}
			maxByDisk[diskID] = meta.maxVolumeCount
			if meta.totalBytes > 0 {
				totalBytesByDisk[diskID] = meta.totalBytes
				freeBytesByDisk[diskID] = meta.freeBytes
			}
		}
		if anyCapacity {
			diskInfo.MaxVolumeCountByDisk = maxByDisk
		}
		if len(totalBytesByDisk) > 0 {
			diskInfo.DiskTotalBytesByDisk = totalBytesByDisk
			diskInfo.DiskFreeBytesByDisk = freeBytesByDisk
		}
	}
	return m
}

func (dn *DataNode) UpdateDiskTags(tags []*master_pb.DiskTag) {
	if len(tags) == 0 {
		return
	}
	// DiskTags is the full list on each full heartbeat; rebuild fresh to drop
	// removed disks.
	metas := make(map[uint32]diskMeta, len(tags))
	for _, tagInfo := range tags {
		if tagInfo == nil {
			continue
		}
		metas[tagInfo.DiskId] = diskMeta{
			tags:           append([]string(nil), tagInfo.Tags...),
			diskType:       types.ToDiskType(tagInfo.Type),
			maxVolumeCount: tagInfo.MaxVolumeCount,
			totalBytes:     tagInfo.TotalBytes,
			freeBytes:      tagInfo.FreeBytes,
		}
	}
	dn.Lock()
	dn.diskMetas = metas
	dn.Unlock()
}

// onStalledDisk reports whether the node's copy of vid is on a stalled disk.
func (dn *DataNode) onStalledDisk(vid needle.VolumeId) bool {
	stalled := dn.stalledDisks.Load()
	return stalled != nil && stalled.volumes[vid]
}

// slotsOffStalledDisks lowers free, the volume slots left on the node for
// diskType, to those left on disks that are not stalled. The server puts a new
// volume on one of these first, so a slot taken since its report was there.
func (dn *DataNode) slotsOffStalledDisks(diskType types.DiskType, free int64) int64 {
	if stalled := dn.stalledDisks.Load(); stalled != nil {
		taken := max(0, stalled.slots[diskType]-free)
		return min(free, stalled.otherSlots[diskType]-taken)
	}
	return free
}
