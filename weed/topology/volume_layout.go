package topology

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"

	"github.com/seaweedfs/seaweedfs/weed/storage/types"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

type copyState int

const (
	noCopies copyState = 0 + iota
	insufficientCopies
	enoughCopies
)

type volumeState string

const (
	readOnlyState     volumeState = "ReadOnly"
	oversizedState                = "Oversized"
	crowdedState                  = "Crowded"
	NoWritableVolumes             = "No writable volumes"
)

// volumeSizeTracking holds per-volume size accounting for weighted assignment.
type volumeSizeTracking struct {
	effectiveSize   uint64    // reported + pending assigned bytes
	reportedSize    uint64    // last heartbeat-reported size (dedup replicas)
	compactRevision uint32    // detect compaction to reset instead of decay
	lastUpdateTime  time.Time // dedup replicas within the same heartbeat cycle
	fullSince       time.Time // non-zero while the volume is marked full (RecordAssign or capacity heartbeat)
}

// capacityRecoveryDelay is the minimum time a volume must stay out of the
// writable list after being removed for capacity before it can
// be considered for re-addition by heartbeat-driven decay. Combined with
// the effectiveSize hysteresis band, this avoids bouncing the volume in
// and out of writable within a single burst of assigns.
const capacityRecoveryDelay = 30 * time.Second

// oversizedVerdictTTL bounds how long a remembered oversized verdict holds
// after the replica that earned it is gone. Long enough to outlive ordinary
// re-registration churn, short enough that a permanently lost replica cannot
// pin its volume out of the writable list forever.
const oversizedVerdictTTL = 24 * time.Hour

// mapping from volume to its locations, inverted from server to volume
type VolumeLayout struct {
	// owner is the collection that made the layout.
	owner         *Collection
	growRequest   atomic.Bool
	assigned      atomic.Bool // since the last periodic growth scan
	lastGrowCount atomic.Uint32
	rp            *super_block.ReplicaPlacement
	ttl           *needle.TTL
	diskType      types.DiskType
	vid2location  map[needle.VolumeId]*VolumeLocationList
	writables     []needle.VolumeId // transient array of writable volume id
	// writableMembers mirrors writables for membership tests, which run for
	// every volume on every heartbeat through ensureCorrectWritables.
	writableMembers map[needle.VolumeId]struct{}
	crowded         map[needle.VolumeId]struct{}
	// oversizedVolumes remembers, per replica, when a report last measured
	// the volume over the size limit. The per-replica marks in the location
	// list die with the list when its last location leaves, and a replica
	// re-registering from a size-less report would make the volume look
	// writable again until the next full heartbeat re-measures it. A
	// replica's entry leaves only when that replica reports under the
	// limit, or when the verdict ages out — a replica gone that long either
	// lost the volume or returns to a master that re-measures it on the
	// next heartbeat.
	oversizedVolumes map[needle.VolumeId]map[NodeId]time.Time
	vacuumedVolumes  map[needle.VolumeId]time.Time
	deletingVolumes  map[needle.VolumeId]struct{}
	volumeSizeLimit  uint64
	replicationAsMin bool
	// degradedVolumes holds the volumes grown with fewer copies than rp
	// asks for, with the servers they were grown on.
	degradedVolumes map[needle.VolumeId][]NodeId
	// maxWritableVolumes caps how many writables PickForWrite spreads over;
	// 0 means every writable volume is a candidate.
	maxWritableVolumes int
	accessLock         sync.RWMutex
	sizeTracking       map[needle.VolumeId]*volumeSizeTracking
	// dropped: the layout went away with its collection; late registrations must re-resolve.
	dropped         bool
	writableChanges *writableChanges
	// growthChecks holds when a write that crowded each location last looked
	// at whether growth can run there, since a volume last became writable.
	growthChecks    map[growthLocation]growthCheck
	growthCheckLock sync.Mutex
}

type growthLocation struct{ dataCenter, rack, dataNode string }

// growthCheck is the last look at a location. One that had a volume left is
// looked at again after wait, any other after the interval of usedUpBy.
type growthCheck struct {
	at   time.Time
	wait time.Duration
}

type VolumeLayoutStats struct {
	TotalSize uint64
	UsedSize  uint64
	// LogicalUsedSize counts one copy of the data: a single replica of a
	// regular volume, the data shards of an EC volume.
	LogicalUsedSize uint64
	FileCount       uint64
	// VolumeCount counts regular volumes, each once however many copies.
	VolumeCount uint64
}

func NewVolumeLayout(rp *super_block.ReplicaPlacement, ttl *needle.TTL, diskType types.DiskType, volumeSizeLimit uint64, replicationAsMin bool) *VolumeLayout {
	return &VolumeLayout{
		rp:               rp,
		ttl:              ttl,
		diskType:         diskType,
		vid2location:     make(map[needle.VolumeId]*VolumeLocationList),
		writables:        *new([]needle.VolumeId),
		writableMembers:  make(map[needle.VolumeId]struct{}),
		crowded:          make(map[needle.VolumeId]struct{}),
		oversizedVolumes: make(map[needle.VolumeId]map[NodeId]time.Time),
		vacuumedVolumes:  make(map[needle.VolumeId]time.Time),
		deletingVolumes:  make(map[needle.VolumeId]struct{}),
		volumeSizeLimit:  volumeSizeLimit,
		replicationAsMin: replicationAsMin,
		degradedVolumes:  make(map[needle.VolumeId][]NodeId),
		sizeTracking:     make(map[needle.VolumeId]*volumeSizeTracking),
	}
}

func (vl *VolumeLayout) String() string {
	return fmt.Sprintf("rp:%v, ttl:%v, writables:%v, volumeSizeLimit:%v", vl.rp, vl.ttl, vl.writables, vl.volumeSizeLimit)
}

// getOrCreateLocationList returns the vid's location list, creating an empty one
// if the index has none. Callers hold accessLock.
func (vl *VolumeLayout) getOrCreateLocationList(vid needle.VolumeId) *VolumeLocationList {
	location, ok := vl.vid2location[vid]
	if !ok {
		location = NewVolumeLocationList()
		vl.vid2location[vid] = location
	}
	return location
}

// initSizeTracking seeds a vid's size tracking from a reported size if it has
// none yet. Callers hold accessLock.
func (vl *VolumeLayout) initSizeTracking(vid needle.VolumeId, size uint64, compactRevision uint32) {
	if _, exists := vl.sizeTracking[vid]; !exists {
		vl.sizeTracking[vid] = &volumeSizeTracking{
			effectiveSize:   size,
			reportedSize:    size,
			compactRevision: compactRevision,
		}
	}
}

// RegisterVolume records a volume location. It refuses a layout dropped with
// its collection — the caller must re-resolve, or the bits it sets would leak.
// Each replica's read-only flag is rebuilt from what its node last reported;
// isQuarantined folds the master's force-read-only marks into that rebuild,
// since reported flags deliberately exclude them. nil restores reported state
// verbatim.
func (vl *VolumeLayout) RegisterVolume(v *storage.VolumeInfo, dn *DataNode, isQuarantined func(*DataNode) bool) bool {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()

	if vl.dropped {
		return false
	}

	location := vl.getOrCreateLocationList(v.Id)
	moveLookupOwnership(v.Id, location.Set(dn), dn)
	if !v.ReadOnly {
		vl.initSizeTracking(v.Id, v.Size, v.CompactRevision)
	}
	if isQuarantined != nil && isQuarantined(dn) {
		location.SetReadOnly(dn, true)
		vl.removeFromWritable(v.Id)
	}
	// glog.V(4).Infof("volume %d added to %s len %d copy %d", v.Id, dn.Id(), vl.vid2location[v.Id].Length(), v.ReplicaPlacement.GetCopyCount())
	for _, n := range location.list {
		marked := isQuarantined != nil && isQuarantined(n)
		vInfo, err := n.GetVolumesById(v.Id)
		if err == nil && !vInfo.ReadOnly && !marked {
			location.SetReadOnly(n, false)
			continue
		}
		glog.V(1).Infof("vid %d removed from writable", v.Id)
		vl.removeFromWritable(v.Id)
		location.SetReadOnly(n, marked || (err == nil && vInfo.ReadOnly))
		return true
	}
	return true
}

func (vl *VolumeLayout) rememberOversizedVolume(v *storage.VolumeInfo, dn *DataNode) {
	oversized := vl.isOversized(v)
	if oversized {
		replicas, ok := vl.oversizedVolumes[v.Id]
		if !ok {
			replicas = make(map[NodeId]time.Time)
			vl.oversizedVolumes[v.Id] = replicas
		}
		replicas[dn.Id()] = time.Now()
	} else if replicas, ok := vl.oversizedVolumes[v.Id]; ok {
		delete(replicas, dn.Id())
		if len(replicas) == 0 {
			delete(vl.oversizedVolumes, v.Id)
		}
	}
	if location, ok := vl.vid2location[v.Id]; ok {
		location.SetOversized(dn, oversized)
	}
}

// isMarkedOversized reports whether vid is known oversized: a remembered
// report from some replica says so, or a location in the live list is
// marked. A verdict past oversizedVerdictTTL forgives a replica that never
// came back, but still counts while its replica sits in the live list: a
// remount announces the volume without a size, so expiring then would
// re-admit an oversized volume until the next size-bearing heartbeat.
func (vl *VolumeLayout) isMarkedOversized(vid needle.VolumeId) bool {
	if replicas, ok := vl.oversizedVolumes[vid]; ok {
		now := time.Now()
		location := vl.vid2location[vid]
		marked := false
		for nodeId, markedAt := range replicas {
			present := false
			if location != nil {
				for _, dnl := range location.list {
					if dnl.Id() == nodeId {
						present = true
						break
					}
				}
			}
			if now.Sub(markedAt) < oversizedVerdictTTL || present {
				marked = true
				continue
			}
			delete(replicas, nodeId)
		}
		if len(replicas) == 0 {
			delete(vl.oversizedVolumes, vid)
		}
		if marked {
			return true
		}
	}
	return vl.vid2location[vid].AnyOversized()
}

// UpdateOversizedState refreshes the per-replica oversized mark from the size
// reported by this heartbeat, and is the only writer of that mark and of this
// replica's remembered verdict. The delta heartbeat path (ApplyVolumeChanges)
// and the full heartbeat path (SyncDataNodeRegistration) both call it, or a
// volume that grew past the limit would keep looking writable to
// ensureCorrectWritables and bounce between writable and unwritable on every
// assign.
//
// Registration marks only through the size its report happens to carry: the
// incremental path registers from a short heartbeat message that holds none,
// and judging the volume by that absence would clear the mark on every
// arrival announcement and hand an oversized volume back to the writable
// list — the remembered verdict is what those size-less arrivals check
// against.
func (vl *VolumeLayout) UpdateOversizedState(v *storage.VolumeInfo, dn *DataNode) {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()
	vl.rememberOversizedVolume(v, dn)
}

// UpdateVolumeSize is called on every heartbeat for every reported volume.
// It decays the pending size estimate toward the reported size and updates
// crowded state. Replicated volumes report from multiple DataNodes; decay
// runs only once per new reported size to avoid double-halving.
// If the compact revision changed, the size drop is from compaction (not
// pending writes), so we reset effectiveSize to the reported size instead of
// decaying.
//
// Returns recoveredToWritable = true when decay brought a volume that was
// previously eagerly removed by RecordAssign back under the writable
// threshold and this call re-added it to the writable list. The caller
// should mirror the activeVolumeCount bookkeeping.
//
// fromHeartbeat marks a volume server's report. The periodic decay stands in
// for the report a quiet volume never sends, so it passes no size of its own —
// it reads the record under this lock, and never advances lastUpdateTime, or
// it would swallow the next real report and strand the master on a stale size
// no one will send again. Both callers give way to a report already handled
// for this cycle.
func (vl *VolumeLayout) UpdateVolumeSize(vid needle.VolumeId, reportedSize uint64, compactRevision uint32, fromHeartbeat bool) (recoveredToWritable bool) {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()

	// Tracking exists to place writes, and nothing is written to a volume any
	// replica reports read-only. Most volumes in a tiered cluster are read-only,
	// so an entry each is the layout's largest cost. Asked of the volume rather
	// than of the replica reporting, so which replica arrives first cannot
	// decide the answer. A volume held out of the writable list for capacity is
	// still all-writable and keeps its entry, which is what enforces the
	// recovery delay.
	if !vl.isAllWritable(vid) {
		delete(vl.sizeTracking, vid)
		vl.removeFromCrowded(vid)
		return false
	}

	now := time.Now()
	st := vl.sizeTracking[vid]
	if st == nil {
		if !fromHeartbeat {
			return false // the entry went while the decay was picking its work
		}
		st = &volumeSizeTracking{
			effectiveSize:   reportedSize,
			reportedSize:    reportedSize,
			compactRevision: compactRevision,
			lastUpdateTime:  now,
		}
		vl.sizeTracking[vid] = st
	} else if now.Sub(st.lastUpdateTime) < 2*time.Second {
		// Something already decayed this volume for this cycle: another replica
		// of the same report, or for the decay a heartbeat that arrived after
		// the pass chose the volume. Halving twice would forget pending bytes
		// the volume has not written yet.
		return false
	} else {
		if fromHeartbeat {
			st.lastUpdateTime = now
			st.reportedSize = reportedSize
		} else {
			// Take the record as it stands under this lock, not as the decay
			// pass saw it: a heartbeat may have landed since, and replaying
			// the older size would roll its report back.
			reportedSize, compactRevision = st.reportedSize, st.compactRevision
		}
		if compactRevision != st.compactRevision {
			// Compaction happened — size drop is real, not pending. Reset.
			st.compactRevision = compactRevision
			st.effectiveSize = reportedSize
		} else if st.effectiveSize > reportedSize {
			st.effectiveSize = reportedSize + (st.effectiveSize-reportedSize)/2
		} else {
			st.effectiveSize = reportedSize
		}
	}

	crowdedThreshold := uint64(float64(vl.volumeSizeLimit) * VolumeGrowStrategy.Threshold)
	if st.effectiveSize > crowdedThreshold {
		vl.setVolumeCrowded(vid)
		return false
	}
	vl.removeFromCrowded(vid)

	// Recovery path: if we eagerly removed this volume from writables in
	// RecordAssign, decay may now have brought effectiveSize back under
	// the crowded threshold. Re-add it — but only after the recovery
	// delay has elapsed, so a steady stream of assigns near the limit
	// does not bounce the volume in and out of writables.
	if st.fullSince.IsZero() {
		return false
	}
	if now.Sub(st.fullSince) < capacityRecoveryDelay {
		return false
	}
	if reportedSize >= vl.volumeSizeLimit {
		return false // actual on-disk size still over limit; stay out
	}
	if vl.isMarkedOversized(vid) {
		return false
	}
	if !vl.enoughCopies(vid) || !vl.isAllWritable(vid) {
		return false
	}
	if !vl.setVolumeWritable(vid) {
		return false // already writable (shouldn't happen, but be safe)
	}
	st.fullSince = time.Time{}
	glog.V(0).Infof("Volume %d recovered to writable (effective=%d, reported=%d, limit=%d).",
		vid, st.effectiveSize, reportedSize, vl.volumeSizeLimit)
	return true
}

// DecayQuietVolumeSizes re-runs the size decay for volumes whose heartbeat
// reports have gone quiet. Only a volume whose content changed is reported,
// and a volume held out of the writable list takes no writes, so without this
// an inflated estimate is never decayed and the volume never returns.
//
// A volume the disk really did fill is skipped: UpdateVolumeSize refuses to
// recover one whose reported size is at the limit, so walking it every pulse
// only takes the write lock away from the heartbeats. Nothing is lost by
// waiting — shrinking it means compaction, which changes content and is
// therefore reported.
func (vl *VolumeLayout) DecayQuietVolumeSizes(quietCutoff time.Duration) {
	for _, vid := range vl.quietDecayCandidates(quietCutoff) {
		if vl.UpdateVolumeSize(vid, 0, 0, false) {
			vl.AdjustActiveVolumeCountAfterRecovery(vid)
		}
	}
}

// quietDecayCandidates names the volumes the decay has something to do for.
// Skipping the rest is what keeps the pass off the write lock: the work is
// what costs, not the outcome, since replaying a size that cannot move leaves
// the record exactly as it found it.
func (vl *VolumeLayout) quietDecayCandidates(quietCutoff time.Duration) (quiets []needle.VolumeId) {
	now := time.Now()
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	for vid, st := range vl.sizeTracking {
		if now.Sub(st.lastUpdateTime) < quietCutoff {
			continue
		}
		if st.effectiveSize > st.reportedSize || (!st.fullSince.IsZero() && st.reportedSize < vl.volumeSizeLimit) {
			quiets = append(quiets, vid)
		}
	}
	return quiets
}

func (vl *VolumeLayout) UnRegisterVolume(v *storage.VolumeInfo, dn *DataNode) {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()

	// remove from vid2location map
	location, ok := vl.vid2location[v.Id]
	if !ok {
		return
	}

	if removed := location.Remove(dn); removed != nil {
		moveLookupOwnership(v.Id, removed, nil)

		vl.ensureCorrectWritables(v.Id)

		if location.Length() == 0 {
			delete(vl.vid2location, v.Id)
			delete(vl.sizeTracking, v.Id)
			delete(vl.degradedVolumes, v.Id)
			vl.removeFromCrowded(v.Id)
		}

	}
}

func (vl *VolumeLayout) EnsureCorrectWritables(v *storage.VolumeInfo) {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()

	vl.ensureCorrectWritables(v.Id)
}

func (vl *VolumeLayout) ensureCorrectWritables(vid needle.VolumeId) {
	isEnoughCopies := vl.enoughCopies(vid)
	isAllWritable := vl.isAllWritable(vid)
	isOversizedVolume := vl.isMarkedOversized(vid)
	if isEnoughCopies && isAllWritable && !isOversizedVolume {
		// A volume removed for capacity (fullSince set) must go through the
		// heartbeat recovery path in UpdateVolumeSize, which enforces
		// capacityRecoveryDelay. Re-adding it here would bypass the cooldown
		// and let a just-compacted volume flip back to writable immediately.
		if st := vl.sizeTracking[vid]; st != nil && !st.fullSince.IsZero() &&
			time.Since(st.fullSince) < capacityRecoveryDelay {
			return
		}
		// A volume already at the limit must not be restored here: the next
		// assign's RecordAssign would remove it again. Crowded is the wrong
		// test for that -- it starts at 90%, and a crowded volume that lost a
		// replica would never be writable again once the replica returned,
		// since nothing writes to it and its size can no longer fall.
		if st := vl.sizeTracking[vid]; st != nil && st.effectiveSize >= vl.volumeSizeLimit {
			return
		}
		vl.setVolumeWritable(vid)
		return
	}
	// removeFromWritable reports the transition itself, and only when there is
	// one. Explain it only then: every heartbeat re-runs this for every volume,
	// so a volume that is simply staying read-only must not log.
	if !vl.removeFromWritable(vid) {
		return
	}
	if !isEnoughCopies {
		glog.V(0).Infof("volume %d does not have enough copies", vid)
	}
	if !isAllWritable {
		glog.V(0).Infof("volume %d is not fully writable", vid)
	}
	if isOversizedVolume {
		glog.V(0).Infof("volume %d is oversized", vid)
	}
}

// isAllWritable reports whether every replica of vid can take writes. A write
// lands on one replica and is forwarded to the rest, so one read-only replica,
// or one on a server in maintenance mode, holds the whole volume out.
func (vl *VolumeLayout) isAllWritable(vid needle.VolumeId) bool {
	if location, ok := vl.vid2location[vid]; ok {
		if location.AnyReadOnly() {
			return false
		}
		for _, dn := range location.list {
			if dn.InMaintenanceMode() {
				return false
			}
			if v, getError := dn.GetVolumesById(vid); getError == nil {
				if v.ReadOnly {
					return false
				}
			}
		}
	} else {
		return false
	}

	return true
}

func (vl *VolumeLayout) isOversized(v *storage.VolumeInfo) bool {
	return uint64(v.Size) >= vl.volumeSizeLimit
}

// RecordAssign adds the estimated byte size to the volume's tracked effective
// size and updates the volume's writable state:
//
//   - at the crowded threshold (e.g. 90%): marks crowded to trigger growth.
//   - at the hard limit (100%): removes the volume from the writable list
//     immediately so new assigns stop landing on it. reachedCapacity tells
//     that this call was what removed the volume, so the caller can mirror
//     the disk-usage accounting done by Topology.SetVolumeCapacityFull.
//
// Removing eagerly here avoids waiting for the heartbeat-driven
// CollectDeadNodeAndFullVolumes cycle (5–15s detection latency) during
// which a fast writer could push the volume far past the configured limit.
//
// Assigns that arrive together can all pick a volume before the first of them
// is recorded. One that finds the volume filled up by the others is not
// recorded, and has to pick again.
func (vl *VolumeLayout) RecordAssign(vid needle.VolumeId, pendingDelta int64) (recorded, reachedCapacity bool) {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()

	st := vl.sizeTracking[vid]
	if st == nil {
		return true, false
	}
	if _, writable := vl.writableMembers[vid]; !writable && st.effectiveSize >= vl.volumeSizeLimit {
		return false, false
	}
	if pendingDelta > 0 {
		// A larger estimate fills the volume as well, and takes longer to decay.
		st.effectiveSize += min(uint64(pendingDelta), vl.volumeSizeLimit)
	}
	if st.effectiveSize >= vl.volumeSizeLimit {
		if vl.removeFromWritable(vid) {
			st.fullSince = time.Now()
			glog.V(0).Infof("Volume %d reaches full capacity (effective=%d, limit=%d).",
				vid, st.effectiveSize, vl.volumeSizeLimit)
			return true, true
		}
		return true, false
	}
	if float64(st.effectiveSize) > float64(vl.volumeSizeLimit)*VolumeGrowStrategy.Threshold {
		vl.setVolumeCrowded(vid)
	}
	return true, false
}

// AdjustActiveVolumeCountForFull decrements the active volume count on each
// data node holding this volume. Mirrors the accounting done in
// Topology.SetVolumeCapacityFull for the heartbeat-driven path. Call only
// after RecordAssign reports reachedCapacity for the same vid.
func (vl *VolumeLayout) AdjustActiveVolumeCountForFull(vid needle.VolumeId) {
	vl.adjustActiveVolumeCount(vid, -1)
}

// AdjustActiveVolumeCountAfterRecovery increments the active volume count on
// each data node holding this volume. Mirrors
// AdjustActiveVolumeCountForFull for the recovery path. Call only after
// UpdateVolumeSize returns true for the same vid.
func (vl *VolumeLayout) AdjustActiveVolumeCountAfterRecovery(vid needle.VolumeId) {
	vl.adjustActiveVolumeCount(vid, +1)
}

func (vl *VolumeLayout) adjustActiveVolumeCount(vid needle.VolumeId, delta int64) {
	// Copy the node list under the VolumeLayout lock, then release it before
	// calling UpAdjustDiskUsageDelta. UpAdjustDiskUsageDelta walks up the
	// topology tree taking per-level locks (e.g., DiskUsages.Lock on each
	// node). Keeping vl.accessLock held across that tree walk is an
	// unnecessary lock-ordering hazard — other call paths that hold a
	// topology-level lock and then need vl.accessLock would deadlock.
	vl.accessLock.RLock()
	vidLocations, found := vl.vid2location[vid]
	if !found {
		vl.accessLock.RUnlock()
		return
	}
	nodes := make([]*DataNode, len(vidLocations.list))
	copy(nodes, vidLocations.list)
	vl.accessLock.RUnlock()

	diskTypeStr := string(vl.diskType)
	for _, dn := range nodes {
		disk := dn.getOrCreateDiskWithLock(diskTypeStr)
		disk.UpAdjustDiskUsageDelta(vl.diskType, &DiskUsageCounts{
			activeVolumeCount: delta,
		})
	}
}

const maxDrainWait = 30 * time.Second
const pendingSizeThreshold uint64 = 2 * 1024 * 1024 // 2 MB

// drainQuietPeriod is two volume server pulses: a write shows up in the
// reported size within one, so pending bytes left after two without growth
// belong to file ids nobody is writing, such as a batch a filer dropped.
const drainQuietPeriod = 10 * time.Second

// GetPendingSize returns the estimated in-flight bytes for a volume:
// the gap between the effective tracked size and the last heartbeat-reported size.
func (vl *VolumeLayout) GetPendingSize(vid needle.VolumeId) uint64 {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	if st := vl.sizeTracking[vid]; st != nil && st.effectiveSize > st.reportedSize {
		return st.effectiveSize - st.reportedSize
	}
	return 0
}

// waitForPendingDrain polls until pending bytes for the volume decay below
// the threshold, its reported size holds still for quietPeriod, the timeout
// expires, or the context is cancelled. Since the volume is already removed
// from the writable list, no new assigns accumulate — pending only decreases
// via heartbeat decay.
func (vl *VolumeLayout) waitForPendingDrain(ctx context.Context, vid needle.VolumeId, quietPeriod time.Duration) {
	quietSince := time.Now()
	deadline := quietSince.Add(maxDrainWait)
	lastReported := vl.getReportedSize(vid)
	for time.Now().Before(deadline) {
		pending := vl.GetPendingSize(vid)
		if pending <= pendingSizeThreshold {
			return
		}
		if reported := vl.getReportedSize(vid); reported != lastReported {
			lastReported, quietSince = reported, time.Now()
		} else if time.Since(quietSince) >= quietPeriod {
			glog.V(1).Infof("volume %d: no writes for %v, ignoring %d pending bytes", vid, quietPeriod, pending)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(1 * time.Second):
		}
	}
	glog.Warningf("volume %d: %d pending bytes remain after drain timeout", vid, vl.GetPendingSize(vid))
}

func (vl *VolumeLayout) getReportedSize(vid needle.VolumeId) uint64 {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	if st := vl.sizeTracking[vid]; st != nil {
		return st.reportedSize
	}
	return 0
}

// DrainAndRemoveFromWritable removes the volume from the writable list
// immediately, then waits for pending assigned bytes to decay.
// Used by vacuum before compaction.
func (vl *VolumeLayout) DrainAndRemoveFromWritable(vid needle.VolumeId) {
	vl.accessLock.Lock()
	vl.removeFromWritable(vid)
	vl.accessLock.Unlock()
	vl.waitForPendingDrain(context.Background(), vid, drainQuietPeriod)
}

// MarkDeleting pins a volume out of the writable list for the duration of a
// sweep delete. DrainAndRemoveFromWritable alone is not enough here: unlike a
// compaction the volume disappears, so a heartbeat landing mid-delete must not
// re-add it and let a write reach a replica whose siblings are already gone.
// For the same reason a quiet volume still gets the whole wait.
func (vl *VolumeLayout) MarkDeleting(vid needle.VolumeId) {
	vl.accessLock.Lock()
	vl.deletingVolumes[vid] = struct{}{}
	vl.removeFromWritable(vid)
	vl.accessLock.Unlock()
	vl.waitForPendingDrain(context.Background(), vid, maxDrainWait)
}

func (vl *VolumeLayout) IsMarkedDeleting(vid needle.VolumeId) bool {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	_, ok := vl.deletingVolumes[vid]
	return ok
}

func (vl *VolumeLayout) UnmarkDeleting(vid needle.VolumeId) {
	vl.accessLock.Lock()
	delete(vl.deletingVolumes, vid)
	// Re-run the standard writable gate so a surviving volume regains
	// assignment immediately; digest heartbeats only re-report changed
	// volumes, so waiting on them could strand it unwritable indefinitely.
	if !vl.isMarkedOversized(vid) && vl.enoughCopies(vid) && vl.isAllWritable(vid) {
		vl.setVolumeWritable(vid)
	}
	vl.accessLock.Unlock()
}

func (vl *VolumeLayout) isEmpty() bool {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()

	return len(vl.vid2location) == 0
}

// dropIfEmpty closes an empty layout to registrations, and reports whether this
// call did.
func (vl *VolumeLayout) dropIfEmpty() bool {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()

	if vl.dropped || len(vl.vid2location) > 0 {
		return false
	}
	vl.dropped = true
	return true
}

func (vl *VolumeLayout) isDropped() bool {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	return vl.dropped
}

func (vl *VolumeLayout) ListVids() (vids []needle.VolumeId) {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	for vid := range vl.vid2location {
		vids = append(vids, vid)
	}
	return
}

func (vl *VolumeLayout) Lookup(vid needle.VolumeId) []*DataNode {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()

	if location := vl.vid2location[vid]; location != nil {
		return append([]*DataNode(nil), location.list...)
	}
	return nil
}

// HasDataNode reports whether the layout already lists dn as a location for vid.
// Used to detect a volume that is present on a data node but missing from the
// lookup index, so it can be re-registered.
func (vl *VolumeLayout) HasDataNode(vid needle.VolumeId, dn *DataNode) bool {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()

	location, ok := vl.vid2location[vid]
	if !ok {
		return false
	}
	for _, n := range location.list {
		if n.Ip == dn.Ip && n.Port == dn.Port {
			return true
		}
	}
	return false
}

func (vl *VolumeLayout) ListVolumeServers() (nodes []*DataNode) {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()

	for _, location := range vl.vid2location {
		nodes = append(nodes, location.list...)
	}
	return
}

func (vl *VolumeLayout) PickForWrite(count uint64, option *VolumeGrowOption) (vid needle.VolumeId, counter uint64, locationList *VolumeLocationList, shouldGrow bool, err error) {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()

	lenWriters := len(vl.writables)
	if lenWriters <= 0 {
		return 0, 0, nil, true, fmt.Errorf("%s", NoWritableVolumes)
	}
	if option.DataCenter == "" && option.Rack == "" && option.DataNode == "" {
		writables := vl.writables
		if vl.maxWritableVolumes > 0 && len(writables) > vl.maxWritableVolumes {
			writables = vl.fullestWritable(writables)
		}
		vid, locationList = vl.pickWeightedByRemaining(writables)
		if locationList == nil || len(locationList.list) == 0 {
			return 0, 0, nil, false, fmt.Errorf("Strangely vid %s is on no machine!", vid.String())
		}
		vid, count, locationList = vl.avoidStalledDisk(vid, count, option)
		return vid, count, locationList.Copy(), false, nil
	}

	if vl.maxWritableVolumes > 0 {
		// The cap must hold inside the requested location, so collect every
		// matching writable before narrowing to the fullest.
		var matches []needle.VolumeId
		for _, writableVolumeId := range vl.writables {
			volumeLocationList := vl.vid2location[writableVolumeId]
			for _, dn := range volumeLocationList.list {
				if dn.matchesLocation(option) {
					matches = append(matches, writableVolumeId)
					break
				}
			}
		}
		if len(matches) == 0 {
			return vid, count, locationList, true, fmt.Errorf("%s in DataCenter:%v Rack:%v DataNode:%v", NoWritableVolumes, option.DataCenter, option.Rack, option.DataNode)
		}
		if len(matches) > vl.maxWritableVolumes {
			matches = vl.fullestWritable(matches)
		}
		vid, _ = vl.weightedPick(matches)
		vid, count, locationList = vl.avoidStalledDisk(vid, count, option)
		return vid, count, locationList.Copy(), false, nil
	}

	// Scan from a random offset to collect up to pickSampleSize matching
	// candidates, avoiding a full scan + allocation in the common case.
	var sample [pickSampleSize]needle.VolumeId
	found := 0
	start := rand.IntN(lenWriters)
	for i := 0; i < lenWriters && found < pickSampleSize; i++ {
		writableVolumeId := vl.writables[(start+i)%lenWriters]
		volumeLocationList := vl.vid2location[writableVolumeId]
		for _, dn := range volumeLocationList.list {
			if !dn.matchesLocation(option) {
				continue
			}
			sample[found] = writableVolumeId
			found++
			break
		}
	}
	if found == 0 {
		return vid, count, locationList, true, fmt.Errorf("%s in DataCenter:%v Rack:%v DataNode:%v", NoWritableVolumes, option.DataCenter, option.Rack, option.DataNode)
	}
	vid, _ = vl.weightedPick(sample[:found])
	vid, count, locationList = vl.avoidStalledDisk(vid, count, option)
	return vid, count, locationList.Copy(), false, nil
}

// avoidStalledDisk returns the volume picked for count writes, or another one if
// a copy of it is on a stalled disk. If no other is left it is still used, but
// for one write only, so that clients keep no stock of file ids on it.
func (vl *VolumeLayout) avoidStalledDisk(picked needle.VolumeId, count uint64, option *VolumeGrowOption) (needle.VolumeId, uint64, *VolumeLocationList) {
	if !vl.onStalledDisk(picked) {
		return picked, count, vl.vid2location[picked]
	}
	var others []needle.VolumeId
	start := rand.IntN(len(vl.writables))
	for i := range vl.writables {
		vid := vl.writables[(start+i)%len(vl.writables)]
		if vl.onStalledDisk(vid) || !slices.ContainsFunc(vl.vid2location[vid].list, func(dn *DataNode) bool { return dn.matchesLocation(option) }) {
			continue
		}
		others = append(others, vid)
		if vl.maxWritableVolumes <= 0 && len(others) == pickSampleSize {
			break // only the fullest ones need all of them
		}
	}
	if len(others) == 0 {
		return picked, 1, vl.vid2location[picked]
	}
	if vl.maxWritableVolumes > 0 && len(others) > vl.maxWritableVolumes {
		others = vl.fullestWritable(others)
	}
	vid, locationList := vl.pickWeightedByRemaining(others)
	return vid, count, locationList
}

// onStalledDisk reports whether a copy of vid is on a stalled disk. Callers hold
// accessLock.
func (vl *VolumeLayout) onStalledDisk(vid needle.VolumeId) bool {
	locations := vl.vid2location[vid]
	return locations != nil && slices.ContainsFunc(locations.list, func(dn *DataNode) bool { return dn.onStalledDisk(vid) })
}

// pickSampleSize is how many random candidates to sample before doing a
// weighted pick. Keeps cost O(1) regardless of total writable volume count
// while still biasing toward emptier volumes.
const pickSampleSize = 3

// pickWeightedByRemaining randomly samples a few candidates from the list,
// then does a weighted pick among them by remaining capacity.
// Sampled candidates may repeat when len(candidates) is small relative to
// pickSampleSize; this is harmless — a repeated volume just gets proportionally
// more weight, which is a negligible statistical effect.
func (vl *VolumeLayout) pickWeightedByRemaining(candidates []needle.VolumeId) (needle.VolumeId, *VolumeLocationList) {
	n := len(candidates)
	if n <= pickSampleSize {
		return vl.weightedPick(candidates)
	}

	var sample [pickSampleSize]needle.VolumeId
	for i := range sample {
		sample[i] = candidates[rand.IntN(n)]
	}
	return vl.weightedPick(sample[:])
}

// fullestWritable narrows candidates to the maxWritableVolumes fullest ones,
// so assignments concentrate on the fullest writable volume instead of
// spreading across many disks at once. The cap is expected to be small, so the
// top-n are kept by insertion instead of sorting the whole candidate list.
func (vl *VolumeLayout) fullestWritable(candidates []needle.VolumeId) []needle.VolumeId {
	n := vl.maxWritableVolumes
	top := make([]needle.VolumeId, 0, n)
	remaining := make([]uint64, 0, n)
	for _, vid := range candidates {
		r := vl.remainingSize(vid)
		i := len(top)
		for i > 0 && (remaining[i-1] > r || (remaining[i-1] == r && top[i-1] > vid)) {
			i--
		}
		if i == n {
			continue
		}
		top = append(top, 0)
		remaining = append(remaining, 0)
		copy(top[i+1:], top[i:])
		copy(remaining[i+1:], remaining[i:])
		top[i], remaining[i] = vid, r
		if len(top) > n {
			top, remaining = top[:n], remaining[:n]
		}
	}
	return top
}

func (vl *VolumeLayout) weightedPick(candidates []needle.VolumeId) (needle.VolumeId, *VolumeLocationList) {
	if len(candidates) == 1 {
		vid := candidates[0]
		return vid, vl.vid2location[vid]
	}

	// first pass: sum weights
	var totalRemaining uint64
	for _, vid := range candidates {
		totalRemaining += vl.remainingSize(vid)
	}

	// second pass: weighted random pick
	pick := rand.Uint64N(totalRemaining)
	var cumulative uint64
	for _, vid := range candidates {
		cumulative += vl.remainingSize(vid)
		if pick < cumulative {
			return vid, vl.vid2location[vid]
		}
	}

	vid := candidates[0]
	return vid, vl.vid2location[vid]
}

func (vl *VolumeLayout) remainingSize(vid needle.VolumeId) uint64 {
	var size uint64
	if st := vl.sizeTracking[vid]; st != nil {
		size = st.effectiveSize
	}
	if size < vl.volumeSizeLimit {
		if r := vl.volumeSizeLimit - size; r > 1 {
			return r
		}
	}
	return 1
}

func (vl *VolumeLayout) HasGrowRequest() bool {
	return vl.growRequest.Load()
}

// AddGrowRequestIfAbsent atomically claims the pending-growth flag. It returns
// true for the one caller that transitions it from unset to set (the growth
// initiator); concurrent callers get false and are followers of that growth.
func (vl *VolumeLayout) AddGrowRequestIfAbsent() bool {
	return vl.growRequest.CompareAndSwap(false, true)
}
func (vl *VolumeLayout) DoneGrowRequest() {
	vl.growRequest.Store(false)
}

// SetLastGrowCount records an assign on this layout and the writableVolumeCount
// the client asked for, 0 when it named none.
func (vl *VolumeLayout) SetLastGrowCount(count uint32) {
	if vl.lastGrowCount.Load() != count && count != 0 {
		vl.lastGrowCount.Store(count)
	}
	// Last, so that a scan that takes the mark reads this count.
	if !vl.assigned.Load() {
		vl.assigned.Store(true)
	}
}

func (vl *VolumeLayout) GetLastGrowCount() uint32 {
	return vl.lastGrowCount.Load()
}

// TakeAssigned reports whether a client has assigned from this layout since the
// last call.
func (vl *VolumeLayout) TakeAssigned() bool {
	return vl.assigned.Swap(false)
}

func (vl *VolumeLayout) ShouldGrowVolumes() bool {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	return !slices.ContainsFunc(vl.writables, func(vid needle.VolumeId) bool {
		_, crowded := vl.crowded[vid]
		return !crowded && !vl.onStalledDisk(vid)
	})
}

const (
	// roomLeftCheckInterval is how long after a look that found a volume left
	// the location is looked at again.
	roomLeftCheckInterval = 100 * time.Millisecond
	// roomLeftCheckShare puts that off in a layout so large that a look takes
	// long: looks take one part in this many of the time at most.
	roomLeftCheckShare = 50
)

// usedUpBy reports whether a write just placed on vid left the option's
// location with no writable volume that is not crowded. One on a stalled disk
// counts as crowded. Writes keep landing on crowded volumes while growth is
// refused or nobody claims it, so a location found used up is looked at again
// only an interval later, or once a volume has become writable. One with a
// volume left is looked at sooner: volumes fill side by side, so the last of
// them can be crowded, and all of them full, well within the interval.
func (vl *VolumeLayout) usedUpBy(vid needle.VolumeId, option *VolumeGrowOption, interval time.Duration) bool {
	vl.accessLock.RLock()
	_, crowded := vl.crowded[vid]
	_, writable := vl.writableMembers[vid]
	stalled := vl.onStalledDisk(vid)
	vl.accessLock.RUnlock()
	if writable && !crowded && !stalled {
		return false
	}
	location := growthLocation{option.DataCenter, option.Rack, option.DataNode}
	now := time.Now()
	vl.growthCheckLock.Lock()
	last := vl.growthChecks[location]
	if last.wait > 0 {
		interval = min(interval, last.wait)
	}
	if now.Sub(last.at) < interval {
		vl.growthCheckLock.Unlock()
		return false
	}
	if vl.growthChecks == nil {
		vl.growthChecks = make(map[growthLocation]growthCheck)
	}
	// Without a wait, so that nobody else looks before this look is done.
	vl.growthChecks[location] = growthCheck{at: now}
	vl.growthCheckLock.Unlock()
	var usedUp bool
	if option.DataCenter != "" || option.Rack != "" || option.DataNode != "" {
		usedUp = vl.ShouldGrowVolumesWithinLocation(option)
	} else {
		usedUp = vl.ShouldGrowVolumes()
	}
	if !usedUp {
		wait := max(roomLeftCheckInterval, roomLeftCheckShare*time.Since(now))
		vl.growthCheckLock.Lock()
		// Gone if a volume became writable meanwhile: the next write looks.
		if vl.growthChecks[location] == (growthCheck{at: now}) {
			vl.growthChecks[location] = growthCheck{at: now, wait: wait}
		}
		vl.growthCheckLock.Unlock()
	}
	return usedUp
}

// WritableAvgFill returns the average fill ratio of the writable volumes and
// how many there are. The fill of a single volume is its tracked effective
// size over the layout's volume size limit; volumes without a size-tracking
// entry yet (freshly created, no heartbeat size report so far) count as
// empty. A non-empty location filter in option narrows the measure to
// writables serving that target, so a targeted grow is not blocked or
// triggered by fill elsewhere in the layout.
func (vl *VolumeLayout) WritableAvgFill(option *VolumeGrowOption) (avgFill float64, writableCount int) {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()

	var total uint64
	for _, vid := range vl.writables {
		if option != nil && (option.DataCenter != "" || option.Rack != "" || option.DataNode != "") {
			matched := false
			if loc := vl.vid2location[vid]; loc != nil {
				for _, dn := range loc.list {
					if dn.matchesLocation(option) {
						matched = true
						break
					}
				}
			}
			if !matched {
				continue
			}
		}
		writableCount++
		if st := vl.sizeTracking[vid]; st != nil {
			total += st.effectiveSize
		}
	}
	if writableCount == 0 || vl.volumeSizeLimit == 0 {
		return 0, writableCount
	}
	avgFill = float64(total) / (float64(writableCount) * float64(vl.volumeSizeLimit))
	return avgFill, writableCount
}

func (vl *VolumeLayout) ShouldGrowVolumesByDcAndRack(writables *[]needle.VolumeId, dcId NodeId, rackId NodeId) bool {
	// When replication spans multiple racks (DiffRackCount > 0), a writable
	// volume's replicas only cover some racks in a DC. It is wrong to
	// require every rack to host a replica — that would create volumes
	// endlessly in any DC with more racks than the copy count.
	// Instead, check at the DC level: if the DC already has a non-crowded
	// writable volume, no growth is needed for uncovered racks.
	checkDcOnly := vl.rp.DiffRackCount > 0
	for _, v := range *writables {
		for _, dn := range vl.Lookup(v) {
			if dn.GetDataCenterId() != string(dcId) {
				continue
			}
			if !checkDcOnly && dn.GetRackId() != string(rackId) {
				continue
			}
			if _, err := dn.GetVolumesById(v); err == nil {
				vl.accessLock.RLock()
				var size uint64
				if st := vl.sizeTracking[v]; st != nil {
					size = st.effectiveSize
				}
				stalled := vl.onStalledDisk(v)
				vl.accessLock.RUnlock()
				if float64(size) <= float64(vl.volumeSizeLimit)*VolumeGrowStrategy.Threshold && !stalled {
					return false
				}
			}
		}
	}
	return true
}

// ShouldGrowVolumesWithinLocation reports whether the location the option
// names still lacks a writable it can use: true when every writable volume
// holding a replica inside the option's DataCenter/Rack/DataNode is crowded,
// or none exists at all. The layout-wide ShouldGrowVolumes answers the same
// question cluster-wide, so a targeted grow judged by it would be discarded
// whenever another location's writables are healthy — leaving the requesting
// location without a volume no matter how often the assign retries.
func (vl *VolumeLayout) ShouldGrowVolumesWithinLocation(option *VolumeGrowOption) bool {
	writables := vl.CloneWritableVolumes()
	for _, v := range writables {
		for _, dn := range vl.Lookup(v) {
			if !dn.matchesLocation(option) {
				continue
			}
			if _, err := dn.GetVolumesById(v); err == nil {
				vl.accessLock.RLock()
				var size uint64
				if st := vl.sizeTracking[v]; st != nil {
					size = st.effectiveSize
				}
				stalled := vl.onStalledDisk(v)
				vl.accessLock.RUnlock()
				if float64(size) <= float64(vl.volumeSizeLimit)*VolumeGrowStrategy.Threshold && !stalled {
					return false
				}
			}
		}
	}
	return true
}

// listVolumeDataCenters returns the data centers hosting at least one volume
// of this layout, stopping once limit distinct DCs are seen (0 = no limit).
// The walk holds accessLock and a layout can span millions of volumes, so
// callers pass the smallest limit that answers their question and only a
// layout truly confined to fewer DCs pays for a full walk.
func (vl *VolumeLayout) listVolumeDataCenters(limit int) map[NodeId]struct{} {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	dataCenters := make(map[NodeId]struct{})
	for _, location := range vl.vid2location {
		for _, dn := range location.list {
			if dcId := dn.GetDataCenterId(); dcId != "" {
				dataCenters[NodeId(dcId)] = struct{}{}
				if limit > 0 && len(dataCenters) >= limit {
					return dataCenters
				}
			}
		}
	}
	return dataCenters
}

// RackGrowPlan is one volume grow action produced by the periodic rack-aware
// growth scan. An empty Rack means the grow is DC-wide.
type RackGrowPlan struct {
	DataCenter          string
	Rack                string
	WritableVolumeCount uint32
}

// PlanRackAwareGrowth returns the grow actions needed so every data center
// this layout lives in keeps a non-crowded writable volume. stepCount is the
// default per-event increment.
//
// For rack-spanning replication (DiffRackCount > 0) a single logical volume
// already covers the racks the placement requires, so ShouldGrowVolumesByDcAndRack
// returns the same result for every rack in a DC. Planning one grow per rack
// would create racks×count too many volumes; plan one DC-wide grow instead.
// The default increment is capped at the configured copy_N so lowering
// master.volume_growth.copy_N reduces periodic growth.
func (vl *VolumeLayout) PlanRackAwareGrowth(dcs map[NodeId][]NodeId, lastGrowCount, stepCount uint32) (plans []RackGrowPlan) {
	writables := vl.CloneWritableVolumes()
	if c := VolumeGrowthCountForCopies(vl.rp.GetCopyCount()); c < stepCount {
		stepCount = c
	}
	growOncePerDc := vl.rp.DiffRackCount > 0
	// Only maintain data centers already hosting this layout's volumes: a
	// collection pinned to one DC (fs.configure -dataCenter) must not sprout
	// volumes in every other DC, and a DC that does need this layout gets its
	// volumes from the DC-constrained assign that first asks for them.
	hostingDCs := vl.listVolumeDataCenters(len(dcs))
	// Spread lastGrowCount evenly across all grow targets. Summing every rack
	// up front keeps the divisor global, so DCs with different rack counts do
	// not each over-grow from a per-DC divisor.
	var rackPairs, dcCount uint32
	for dcId, racks := range dcs {
		if _, hosting := hostingDCs[dcId]; !hosting {
			continue
		}
		dcCount++
		rackPairs += uint32(len(racks))
	}
	for dcId, racks := range dcs {
		if _, hosting := hostingDCs[dcId]; !hosting {
			continue
		}
		if growOncePerDc {
			if !vl.ShouldGrowVolumesByDcAndRack(&writables, dcId, "") {
				continue
			}
			count := stepCount
			if lastGrowCount > 0 {
				count = ceilDiv(lastGrowCount, dcCount)
			}
			plans = append(plans, RackGrowPlan{DataCenter: string(dcId), WritableVolumeCount: count})
			continue
		}
		for _, rackId := range racks {
			if !vl.ShouldGrowVolumesByDcAndRack(&writables, dcId, rackId) {
				continue
			}
			count := stepCount
			if lastGrowCount > 0 {
				count = ceilDiv(lastGrowCount, rackPairs)
			}
			plans = append(plans, RackGrowPlan{DataCenter: string(dcId), Rack: string(rackId), WritableVolumeCount: count})
		}
	}
	return plans
}

func ceilDiv(a, b uint32) uint32 {
	if b == 0 {
		return 0
	}
	return (a + b - 1) / b
}

func (vl *VolumeLayout) GetWritableVolumeCount() (active, crowded int) {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	// The crowded map retains volumes that later became unwritable (full,
	// read-only), so their state survives transient writability flips. Count
	// only the writable ones: growth decisions compare crowded against
	// writables, and a raw len(vl.crowded) can exceed len(vl.writables)
	// permanently, demanding growth forever.
	for _, vid := range vl.writables {
		if _, ok := vl.crowded[vid]; ok {
			crowded++
		}
	}
	return len(vl.writables), crowded
}

func (vl *VolumeLayout) CloneWritableVolumes() (writables []needle.VolumeId) {
	vl.accessLock.RLock()
	writables = make([]needle.VolumeId, len(vl.writables))
	copy(writables, vl.writables)
	vl.accessLock.RUnlock()
	return writables
}

// CountUnderReplicatedVolumes returns the number of volumes in this layout
// that do not have enough replicas according to their replica placement
// configuration. Safe for concurrent access (RLock).
func (vl *VolumeLayout) CountUnderReplicatedVolumes() int {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	count := 0
	for vid := range vl.vid2location {
		if !vl.enoughCopies(vid) {
			count++
		}
	}
	return count
}

// CountVolumesMissingCopies returns how many volumes are out of the writable
// list only because a server holding one of their copies is gone: the copies
// still registered take writes and the volume has room, so it is writable
// again as soon as the missing copy registers, where EnsureCorrectWritables
// applies the same tests. No volume growth is needed for that, only the
// server's heartbeat, e.g. after a restart.
//
// A location in option narrows the count to the volumes with a registered
// copy inside it, as PickForWrite matches them. Where the missing copy was is
// not remembered, so a volume whose only copy in that location is the missing
// one is not counted, and neither is a volume with no copy left: its entry
// goes with its last location.
func (vl *VolumeLayout) CountVolumesMissingCopies(option *VolumeGrowOption) (count int) {
	located := option != nil && (option.DataCenter != "" || option.Rack != "" || option.DataNode != "")

	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()

	for vid, location := range vl.vid2location {
		if !vl.missesOnlyCopies(vid, location) {
			continue
		}
		if located {
			matched := false
			for _, dn := range location.list {
				if dn.matchesLocation(option) {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		count++
	}
	return count
}

// missesOnlyCopies reports whether vid lacks a copy and nothing else keeps it
// out of the writable list. The cheap tests come first: on a full cluster
// every volume has its copies and is turned away by the first one. It only
// reads, so the read lock is enough: a remembered oversized verdict counts
// without the expiry isMarkedOversized applies, which only errs towards not
// counting a volume. Callers hold accessLock.
func (vl *VolumeLayout) missesOnlyCopies(vid needle.VolumeId, location *VolumeLocationList) bool {
	if location.Length() >= vl.rp.GetCopyCount() || vl.degradedWritable(vid) {
		return false
	}
	if _, deleting := vl.deletingVolumes[vid]; deleting {
		return false
	}
	// Full, or just removed for capacity: ensureCorrectWritables leaves both
	// out when the copy is back.
	if st := vl.sizeTracking[vid]; st != nil && (st.effectiveSize >= vl.volumeSizeLimit ||
		(!st.fullSince.IsZero() && time.Since(st.fullSince) < capacityRecoveryDelay)) {
		return false
	}
	if len(vl.oversizedVolumes[vid]) > 0 || location.AnyOversized() {
		return false
	}
	return vl.isAllWritable(vid)
}

type WritableDisk struct {
	DataCenter string
	Rack       string
	Node       string
	DiskId     uint32
}

// WritableVolumesPerDisk counts, per disk, the replicas of this layout's
// writable volumes, and how many of those are crowded.
func (vl *VolumeLayout) WritableVolumesPerDisk() (writable, crowded map[WritableDisk]int) {
	type replicas struct {
		vid     needle.VolumeId
		nodes   []*DataNode
		crowded bool
	}
	vl.accessLock.RLock()
	snapshot := make([]replicas, 0, len(vl.writables))
	for _, vid := range vl.writables {
		if locations, ok := vl.vid2location[vid]; ok {
			_, isCrowded := vl.crowded[vid]
			snapshot = append(snapshot, replicas{vid, append([]*DataNode(nil), locations.list...), isCrowded})
		}
	}
	vl.accessLock.RUnlock()

	writable, crowded = make(map[WritableDisk]int), make(map[WritableDisk]int)
	for _, r := range snapshot {
		for _, dn := range r.nodes {
			v, err := dn.GetVolumesById(r.vid)
			if err != nil {
				continue
			}
			disk := WritableDisk{DataCenter: dn.GetDataCenterId(), Node: string(dn.Id()), DiskId: v.DiskId}
			if rack := dn.Parent(); rack != nil {
				disk.Rack = string(rack.Id())
			}
			writable[disk]++
			if r.crowded {
				crowded[disk]++
			}
		}
	}
	return writable, crowded
}

func (vl *VolumeLayout) removeFromWritable(vid needle.VolumeId) bool {
	if _, ok := vl.writableMembers[vid]; !ok {
		return false
	}
	for k, id := range vl.writables {
		if id == vid {
			glog.V(0).Infoln("Volume", vid, "becomes unwritable")
			vl.writables = append(vl.writables[0:k], vl.writables[k+1:]...)
			delete(vl.writableMembers, vid)
			vl.noteWritable(vid, false)
			return true
		}
	}
	return false
}
func (vl *VolumeLayout) setVolumeWritable(vid needle.VolumeId) bool {
	if _, ok := vl.deletingVolumes[vid]; ok {
		return false
	}
	// Every admission to the writable list funnels here, including callers
	// that do not consult the oversized marks themselves (quarantine
	// release, mark-writable, vacuum commit). Holding the gate here keeps a
	// known-oversized volume out until a report measures it under the limit.
	if vl.isMarkedOversized(vid) {
		return false
	}
	if _, ok := vl.writableMembers[vid]; ok {
		return false
	}
	glog.V(1).Infoln("Volume", vid, "becomes writable")
	vl.noteWritable(vid, true)
	vl.writables = append(vl.writables, vid)
	vl.writableMembers[vid] = struct{}{}
	// What a look found before does not hold any more.
	vl.growthCheckLock.Lock()
	clear(vl.growthChecks)
	vl.growthCheckLock.Unlock()
	return true
}

// SetVolumeReadOnly and SetVolumeWritable apply what dn itself said about its
// replica of vid. That is recorded on the node first, so isAllWritable judges
// the volume by it now rather than by the heartbeat that has yet to repeat it.
func (vl *VolumeLayout) SetVolumeReadOnly(dn *DataNode, vid needle.VolumeId) bool {
	dn.SetVolumeReadOnly(vid, true)
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()

	if location, ok := vl.vid2location[vid]; ok {
		location.SetReadOnly(dn, true)
		return vl.removeFromWritable(vid)
	}
	return true
}

func (vl *VolumeLayout) SetVolumeWritable(dn *DataNode, vid needle.VolumeId) bool {
	dn.SetVolumeReadOnly(vid, false)
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()

	if location, ok := vl.vid2location[vid]; ok {
		location.SetReadOnly(dn, false)
	}

	if vl.enoughCopies(vid) && vl.isAllWritable(vid) {
		return vl.setVolumeWritable(vid)
	}
	return false
}

// SetVolumeQuarantined marks dn's replica read-only at the layout level only.
// The node's stored report is left untouched so the volume digest still tracks
// what the server reports and quarantined copies do not force endless full
// heartbeats.
func (vl *VolumeLayout) SetVolumeQuarantined(dn *DataNode, vid needle.VolumeId) {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()
	if location, ok := vl.vid2location[vid]; ok {
		location.SetReadOnly(dn, true)
	}
	vl.removeFromWritable(vid)
}

// SetReplicaReadOnlyFlag records what dn's latest heartbeat said about its
// replica of vid, and nothing more: the writable list is left to
// EnsureCorrectWritables and its capacity guards. Until now the flag only moved
// on registration and volume.mark, so a replica that went read-only, or came
// back, while the server ran kept its stale flag until the next restart. The
// vacuum sweep reads this flag when it decides whether to skip a volume.
func (vl *VolumeLayout) SetReplicaReadOnlyFlag(dn *DataNode, vid needle.VolumeId, readOnly bool) {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()

	if location, ok := vl.vid2location[vid]; ok {
		location.SetReadOnly(dn, readOnly)
	}
}

func (vl *VolumeLayout) SetVolumeUnavailable(dn *DataNode, vid needle.VolumeId) bool {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()

	if location, ok := vl.vid2location[vid]; ok {
		if removed := location.Remove(dn); removed != nil {
			moveLookupOwnership(vid, removed, nil)
			wasWritable := false
			if location.Length() < vl.rp.GetCopyCount() && !vl.degradedWritable(vid) {
				glog.V(0).Infoln("Volume", vid, "has", location.Length(), "replica, less than required", vl.rp.GetCopyCount())
				wasWritable = vl.removeFromWritable(vid)
			}
			if location.Length() == 0 {
				// Drop the now-empty entry. Otherwise Lookup returns a non-nil
				// empty location list, which surfaces as "volume id not found"
				// even though the volume still appears in volume.list/admin UI.
				// Mirrors UnRegisterVolume.
				delete(vl.vid2location, vid)
				delete(vl.sizeTracking, vid)
				delete(vl.degradedVolumes, vid)
				vl.removeFromCrowded(vid)
			}
			return wasWritable
		}
	}
	return false
}
func (vl *VolumeLayout) SetVolumeAvailable(dn *DataNode, vid needle.VolumeId, size uint64, isReadOnly, isFullCapacity, quarantined bool) (becameWritable bool) {
	restoreActiveVolumeCount := false
	vl.accessLock.Lock()
	defer func() {
		vl.accessLock.Unlock()
		if restoreActiveVolumeCount {
			vl.adjustActiveVolumeCount(vid, +1)
		}
	}()

	vInfo, err := dn.GetVolumesById(vid)
	if err != nil {
		return false
	}
	if vl.dropped {
		return false
	}

	// A disconnect during a long vacuum can drop the entry while the volume is
	// still on the node; re-create it instead of dereferencing a nil location,
	// so the commit also repairs the split.
	location := vl.getOrCreateLocationList(vid)
	moveLookupOwnership(vid, location.Set(dn), dn)

	// The caller just asked the node whether the volume fits; record that
	// fresh measurement on this replica's mark and remembered verdict rather
	// than trusting the cached report, which predates the compaction.
	vInfo.Size = size
	vl.rememberOversizedVolume(&vInfo, dn)

	if quarantined {
		location.SetReadOnly(dn, true)
		return false
	}
	if vInfo.ReadOnly || isReadOnly || isFullCapacity {
		return false
	}
	vl.initSizeTracking(vid, size, vInfo.CompactRevision)

	if vl.enoughCopies(vid) && vl.isAllWritable(vid) {
		becameWritable = vl.setVolumeWritable(vid)
		if becameWritable {
			if st := vl.sizeTracking[vid]; st != nil && !st.fullSince.IsZero() {
				// fullSince marks a prior capacity-full removal that already
				// decremented activeVolumeCount. Re-adding must pair it once.
				st.fullSince = time.Time{}
				restoreActiveVolumeCount = true
			}
		}
	}
	return becameWritable
}

func (vl *VolumeLayout) enoughCopies(vid needle.VolumeId) bool {
	locations := vl.vid2location[vid].Length()
	desired := vl.rp.GetCopyCount()
	return locations == desired || (vl.replicationAsMin && locations > desired) || vl.degradedWritable(vid)
}

func (vl *VolumeLayout) SetVolumeCapacityFull(vid needle.VolumeId) bool {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()

	wasWritable := vl.removeFromWritable(vid)
	if wasWritable {
		// Stamp fullSince so UpdateVolumeSize's recovery branch can re-add the
		// volume once it shrinks; RecordAssign does this for the write path.
		// Only on actual removal, to stay paired with the activeVolumeCount
		// decrement the caller does for the same bool.
		if st := vl.sizeTracking[vid]; st != nil && st.fullSince.IsZero() {
			st.fullSince = time.Now()
		}
		glog.V(0).Infof("Volume %d reaches full capacity.", vid)
	}
	return wasWritable
}

func (vl *VolumeLayout) removeFromCrowded(vid needle.VolumeId) {
	if _, ok := vl.crowded[vid]; ok {
		glog.V(0).Infoln("Volume", vid, "becomes uncrowded")
		delete(vl.crowded, vid)
	}
}

func (vl *VolumeLayout) setVolumeCrowded(vid needle.VolumeId) {
	if _, ok := vl.crowded[vid]; !ok {
		vl.crowded[vid] = struct{}{}
		glog.V(0).Infoln("Volume", vid, "becomes crowded")
	}
}

func (vl *VolumeLayout) SetVolumeCrowded(vid needle.VolumeId) {
	// setVolumeCrowded mutates the crowded map, and GetWritableVolumeCount
	// reads it under RLock on the Assign hot path. Two concurrent RLock
	// holders with one writing the map triggers a fatal
	// "concurrent map read and map write". Take the write lock: this path
	// is a low-frequency single consumer driven by the crowded-volume
	// event loop, and every other mutation of crowded already holds Lock().
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()

	vl.setVolumeCrowded(vid)
}

type VolumeLayoutInfo struct {
	Replication string            `json:"replication"`
	TTL         string            `json:"ttl"`
	Writables   []needle.VolumeId `json:"writables"`
	Collection  string            `json:"collection"`
	DiskType    string            `json:"diskType"`
}

func (vl *VolumeLayout) ToInfo() (info VolumeLayoutInfo) {
	info.Replication = vl.rp.String()
	info.TTL = vl.ttl.String()
	// Unlike CloneWritableVolumes, preserve nil for the status JSON.
	vl.accessLock.RLock()
	info.Writables = slices.Clone(vl.writables)
	vl.accessLock.RUnlock()
	info.DiskType = vl.diskType.ReadableString()
	//m["locations"] = vl.vid2location
	return
}

func (vlc *VolumeLayoutCollection) ToVolumeGrowRequest() *master_pb.VolumeGrowRequest {
	vgr := &master_pb.VolumeGrowRequest{
		Collection:  vlc.Collection,
		Replication: vlc.VolumeLayout.rp.String(),
		Ttl:         vlc.VolumeLayout.ttl.String(),
		DiskType:    vlc.VolumeLayout.diskType.String(),
	}
	// A layout living in exactly one data center is either pinned there or on
	// a single-DC cluster; either way unconstrained growth has no business
	// placing its volumes elsewhere. Cross-DC replication can never
	// legitimately live in one DC — there a single hosting DC means an
	// outage, not a pin.
	if vlc.VolumeLayout.rp.DiffDataCenterCount > 0 {
		return vgr
	}
	if dcs := vlc.VolumeLayout.listVolumeDataCenters(2); len(dcs) == 1 {
		for dc := range dcs {
			vgr.DataCenter = string(dc)
		}
	}
	return vgr
}

func (vl *VolumeLayout) Stats() *VolumeLayoutStats {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()

	ret := &VolumeLayoutStats{VolumeCount: uint64(len(vl.vid2location))}

	freshThreshold := time.Now().Unix() - 60

	for vid, vll := range vl.vid2location {
		size, fileCount := vll.Stats(vid, freshThreshold)
		ret.FileCount += uint64(fileCount)
		ret.UsedSize += size * uint64(vll.Length())
		ret.LogicalUsedSize += size
		if vll.AnyReadOnly() {
			ret.TotalSize += size * uint64(vll.Length())
		} else {
			ret.TotalSize += vl.volumeSizeLimit * uint64(vll.Length())
		}
	}

	return ret
}
