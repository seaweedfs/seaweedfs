package topology

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"

	"github.com/seaweedfs/seaweedfs/weed/pb"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_replica"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
)

// vacuumPhaseTimeout bounds one synchronous vacuum RPC, scaled with the
// volume size limit, so a stalled volume server cannot hold the vacuum
// guard forever.
var vacuumPhaseTimeout = time.Minute

func (t *Topology) vacuumRPCTimeout() time.Duration {
	return vacuumPhaseTimeout * time.Duration(t.volumeSizeLimit/1024/1024/1000+1)
}

func (t *Topology) batchVacuumVolumeCheck(grpcDialOption grpc.DialOption, vid needle.VolumeId,
	locationlist *VolumeLocationList, garbageThreshold float64, skipReadOnly bool) (*VolumeLocationList, bool) {
	ch := make(chan int, locationlist.Length())
	errCount := int32(0)
	ctx, cancel := context.WithTimeout(context.Background(), t.vacuumRPCTimeout())
	defer cancel()
	for index, dn := range locationlist.list {
		go func(index int, dn *DataNode, url pb.ServerAddress, vid needle.VolumeId) {
			// A replica tiered to remote storage cannot be compacted in place,
			// whatever its garbage ratio; volume.tier.compact reclaims it.
			if v, lookErr := dn.GetVolumesById(vid); lookErr == nil && v.IsRemote() {
				glog.V(1).Infof("skip vacuuming volume %d on %s: tiered to %s", vid, url, v.RemoteStorageName)
				ch <- -1
				return
			}
			err := operation.WithVolumeServerClient(false, url, grpcDialOption, func(volumeServerClient volume_server_pb.VolumeServerClient) error {
				resp, err := volumeServerClient.VacuumVolumeCheck(ctx, &volume_server_pb.VacuumVolumeCheckRequest{
					VolumeId: uint32(vid),
				})
				if err != nil {
					atomic.AddInt32(&errCount, 1)
					ch <- -1
					return err
				}
				// A sweep skips a read-only copy unless low disk space is its
				// only read-only cause — that is the copy compaction exists for
				// — or it is held by a readonlyCanDelete mark, which keeps
				// taking deletes and so lets their space go too. The master's
				// own duplicate-id quarantine pushes that same mark; those
				// copies stay frozen.
				if skipReadOnly {
					v, lookErr := dn.GetVolumesById(vid)
					if lookErr != nil {
						atomic.AddInt32(&errCount, 1)
						ch <- -1
						return lookErr
					}
					canDeleteMark := resp.CanDeleteMark && !t.isQuarantined(dn, vid)
					if v.ReadOnly && !resp.DiskSpaceLow && !canDeleteMark {
						glog.V(0).Infof("skip vacuuming read-only volume %d on %s", vid, url)
						ch <- -1
						return nil
					}
				}
				if resp.GarbageRatio >= garbageThreshold {
					ch <- index
				} else {
					ch <- -1
				}
				return nil
			})
			if err != nil {
				glog.V(0).Infof("Checking vacuuming %d on %s: %v", vid, url, err)
			}
		}(index, dn, dn.ServerAddress(), vid)
	}
	vacuumLocationList := NewVolumeLocationList()

	for range locationlist.list {
		select {
		case index := <-ch:
			if index != -1 {
				vacuumLocationList.list = append(vacuumLocationList.list, locationlist.list[index])
			}
		case <-ctx.Done():
			return vacuumLocationList, false
		}
	}
	return vacuumLocationList, errCount == 0 && len(vacuumLocationList.list) > 0
}

// vacuumDeleteSyncSlots bounds the replica indexes the master holds in memory.
var vacuumDeleteSyncSlots = make(chan struct{}, 4)

// withoutMissedDeletes brings the copies the deletes they missed, and returns
// those of vacuumLocationList that no longer hold the only record of one.
func (t *Topology) withoutMissedDeletes(grpcDialOption grpc.DialOption, collection string, vid needle.VolumeId, vacuumLocationList, locationList *VolumeLocationList) *VolumeLocationList {
	if locationList.Length() < 2 {
		return vacuumLocationList
	}
	vacuumDeleteSyncSlots <- struct{}{}
	defer func() { <-vacuumDeleteSyncSlots }()
	ctx, cancel := context.WithTimeout(context.Background(), t.vacuumRPCTimeout())
	defer cancel()
	servers := make([]pb.ServerAddress, 0, locationList.Length())
	for _, dn := range locationList.list {
		servers = append(servers, dn.ServerAddress())
	}
	_, safe, err := volume_replica.SyncMissedDeletes(ctx, grpcDialOption, vid, collection, servers)
	if err == nil {
		return vacuumLocationList
	}
	kept := NewVolumeLocationList()
	for _, dn := range vacuumLocationList.list {
		if slices.Contains(safe, dn.ServerAddress()) {
			kept.list = append(kept.list, dn)
		}
	}
	glog.Warningf("vacuuming %d of %d copies of volume %d, whose deletes are not on every copy: %v", kept.Length(), vacuumLocationList.Length(), vid, err)
	return kept
}

func (t *Topology) batchVacuumVolumeCompact(grpcDialOption grpc.DialOption, vl *VolumeLayout, vid needle.VolumeId,
	locationlist *VolumeLocationList, preallocate int64) bool {
	vl.DrainAndRemoveFromWritable(vid)

	ch := make(chan bool, locationlist.Length())
	ctx, cancel := context.WithTimeout(context.Background(), 3*t.vacuumRPCTimeout())
	defer cancel()
	for index, dn := range locationlist.list {
		go func(index int, url pb.ServerAddress, vid needle.VolumeId) {
			glog.V(0).Infoln(index, "Start vacuuming", vid, "on", url)
			err := operation.WithVolumeServerClient(true, url, grpcDialOption, func(volumeServerClient volume_server_pb.VolumeServerClient) error {
				stream, err := volumeServerClient.VacuumVolumeCompact(ctx, &volume_server_pb.VacuumVolumeCompactRequest{
					VolumeId:    uint32(vid),
					Preallocate: preallocate,
				})
				if err != nil {
					return err
				}

				for {
					resp, recvErr := stream.Recv()
					if recvErr != nil {
						if recvErr == io.EOF {
							break
						} else {
							return recvErr
						}
					}
					glog.V(0).Infof("%d vacuum %d on %s processed %d bytes, loadAvg %.02f%%",
						index, vid, url, resp.ProcessedBytes, resp.LoadAvg_1M*100)
				}
				return nil
			})
			if err != nil {
				glog.Errorf("Error when vacuuming %d on %s: %v", vid, url, err)
				ch <- false
			} else {
				glog.V(0).Infof("Complete vacuuming %d on %s", vid, url)
				ch <- true
			}
		}(index, dn.ServerAddress(), vid)
	}
	isVacuumSuccess := true

	for range locationlist.list {
		select {
		case canCommit := <-ch:
			isVacuumSuccess = isVacuumSuccess && canCommit
		case <-ctx.Done():
			return false
		}
	}
	return isVacuumSuccess
}

func (t *Topology) batchVacuumVolumeCommit(grpcDialOption grpc.DialOption, vl *VolumeLayout, vid needle.VolumeId, vacuumLocationList, locationList *VolumeLocationList) bool {
	isCommitSuccess := true
	isReadOnly := false
	isFullCapacity := false
	freshSizes := make(map[*DataNode]uint64)
	for _, dn := range vacuumLocationList.list {
		glog.V(0).Infoln("Start Committing vacuum", vid, "on", dn.Url())
		err := operation.WithVolumeServerClient(false, dn.ServerAddress(), grpcDialOption, func(volumeServerClient volume_server_pb.VolumeServerClient) error {
			ctx, cancel := context.WithTimeout(context.Background(), t.vacuumRPCTimeout())
			defer cancel()
			resp, err := volumeServerClient.VacuumVolumeCommit(ctx, &volume_server_pb.VacuumVolumeCommitRequest{
				VolumeId: uint32(vid),
			})
			if resp != nil {
				freshSizes[dn] = resp.VolumeSize
				if resp.IsReadOnly {
					isReadOnly = true
				}
				if resp.VolumeSize >= t.volumeSizeLimit {
					isFullCapacity = true
				}
			}
			return err
		})
		if err != nil {
			glog.Errorf("Error when committing vacuum %d on %s: %v", vid, dn.Url(), err)
			isCommitSuccess = false
		} else {
			glog.V(0).Infof("Complete Committing vacuum %d on %s", vid, dn.Url())
		}
	}

	//we should check the status of all replicas
	if len(locationList.list) > len(vacuumLocationList.list) {
		for _, dn := range locationList.list {
			isFound := false
			for _, dnVaccum := range vacuumLocationList.list {
				if dn.id == dnVaccum.id {
					isFound = true
					break
				}
			}
			if !isFound {
				err := operation.WithVolumeServerClient(false, dn.ServerAddress(), grpcDialOption, func(volumeServerClient volume_server_pb.VolumeServerClient) error {
					ctx, cancel := context.WithTimeout(context.Background(), t.vacuumRPCTimeout())
					defer cancel()
					resp, err := volumeServerClient.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{
						VolumeId: uint32(vid),
					})
					if resp != nil {
						if resp.IsReadOnly {
							isReadOnly = true
						}
						if resp.VolumeSize >= t.volumeSizeLimit {
							isFullCapacity = true
						}
					}
					return err
				})
				if err != nil {
					glog.Errorf("Error when checking volume %d status on %s: %v", vid, dn.Url(), err)
					//we mark volume read-only, since the volume state is unknown
					isReadOnly = true
				}
			}
		}
	}

	if isCommitSuccess {

		//record vacuum time of volume
		vl.accessLock.Lock()
		vl.vacuumedVolumes[vid] = time.Now()
		vl.accessLock.Unlock()

		for _, dn := range vacuumLocationList.list {
			t.quarantineLock.Lock()
			vl.SetVolumeAvailable(dn, vid, freshSizes[dn], isReadOnly, isFullCapacity, t.isQuarantined(dn, vid))
			t.quarantineLock.Unlock()
		}
	}
	return isCommitSuccess
}

func (t *Topology) batchVacuumVolumeCleanup(grpcDialOption grpc.DialOption, vl *VolumeLayout, vid needle.VolumeId, locationlist *VolumeLocationList) {
	for _, dn := range locationlist.list {
		glog.V(0).Infoln("Start cleaning up", vid, "on", dn.Url())
		err := operation.WithVolumeServerClient(false, dn.ServerAddress(), grpcDialOption, func(volumeServerClient volume_server_pb.VolumeServerClient) error {
			ctx, cancel := context.WithTimeout(context.Background(), t.vacuumRPCTimeout())
			defer cancel()
			_, err := volumeServerClient.VacuumVolumeCleanup(ctx, &volume_server_pb.VacuumVolumeCleanupRequest{
				VolumeId: uint32(vid),
			})
			return err
		})
		if err != nil {
			glog.Errorf("Error when cleaning up vacuum %d on %s: %v", vid, dn.Url(), err)
		} else {
			glog.V(0).Infof("Complete cleaning up vacuum %d on %s", vid, dn.Url())
		}
	}
}

// ErrVacuumRunning is what Vacuum returns when another vacuum holds the
// topology-wide guard. The request was dropped, not queued: nothing waits for
// the running vacuum, so the caller has to ask again.
var ErrVacuumRunning = errors.New("another vacuum is running, try again later")

// Vacuum runs one vacuum at a time. A call that finds another one running,
// the automatic vacuum or an earlier request, does nothing and returns
// ErrVacuumRunning, so that a request for a volume cannot look done when it
// never started.
func (t *Topology) Vacuum(grpcDialOption grpc.DialOption, garbageThreshold float64, maxParallelVacuumPerServer int, maxParallelVacuumPerRack int, volumeId uint32, collection string, preallocate int64, automatic bool, deleteEmptyAfter time.Duration) error {

	// if there is vacuum going on, return immediately
	swapped := atomic.CompareAndSwapInt64(&t.vacuumLockCounter, 0, 1)
	if !swapped {
		glog.V(0).Infof("Vacuum is already running")
		return ErrVacuumRunning
	}
	defer atomic.StoreInt64(&t.vacuumLockCounter, 0)

	// now only one vacuum process going on

	glog.V(1).Infof("Start vacuum on demand with threshold: %f collection: %s volumeId: %d",
		garbageThreshold, collection, volumeId)
	for _, col := range t.collectionMap.Items() {
		c := col.(*Collection)
		if collection != "" && collection != c.Name {
			continue
		}
		for _, vl := range c.storageType2VolumeLayout.Items() {
			if vl != nil {
				volumeLayout := vl.(*VolumeLayout)
				if volumeId > 0 {
					vid := needle.VolumeId(volumeId)
					volumeLayout.accessLock.RLock()
					locationList, ok := volumeLayout.vid2location[vid]
					if ok {
						locationList = locationList.Copy()
					}
					volumeLayout.accessLock.RUnlock()
					if ok {
						t.vacuumOneVolumeId(grpcDialOption, volumeLayout, c, garbageThreshold, locationList, vid, preallocate, false)
					}
				} else {
					t.vacuumOneVolumeLayout(grpcDialOption, volumeLayout, c, garbageThreshold, maxParallelVacuumPerServer, maxParallelVacuumPerRack, preallocate, automatic, deleteEmptyAfter)
				}
			}
			if automatic && t.IsVacuumDisabled() {
				break
			}
		}
		if automatic && t.IsVacuumDisabled() {
			glog.V(0).Infof("Vacuum is disabled")
			break
		}
	}
	return nil
}

func (t *Topology) vacuumOneVolumeLayout(grpcDialOption grpc.DialOption, volumeLayout *VolumeLayout, c *Collection, garbageThreshold float64, maxParallelVacuumPerServer int, maxParallelVacuumPerRack int, preallocate int64, automatic bool, deleteEmptyAfter time.Duration) {

	volumeLayout.accessLock.RLock()
	todoVolumeMap := make(map[needle.VolumeId]*VolumeLocationList)
	for vid, locationList := range volumeLayout.vid2location {
		todoVolumeMap[vid] = locationList.Copy()
	}
	volumeLayout.accessLock.RUnlock()

	// Empty volumes hold their slots forever: deleting them here also spares
	// compacting bytes that are all deleted already.
	if deleteEmptyAfter > 0 {
		t.deleteEmptyVolumes(grpcDialOption, volumeLayout, todoVolumeMap, deleteEmptyAfter)
	}

	// Most volumes have no garbage to speak of, which the heartbeats tell. A
	// request may come before the heartbeat with the deletes it is about.
	if automatic {
		for vid, locationList := range todoVolumeMap {
			if !mayNeedVacuum(locationList, vid, garbageThreshold) {
				delete(todoVolumeMap, vid)
			}
		}
	}

	// limiter for each volume server, and for each rack when a rack cap is
	// set — several volume servers can share one rack's disks and network.
	// Rack keys are resolved once up front: a node that unregisters mid-sweep
	// loses its parent, and a later GetRack call would panic.
	limiter := make(map[NodeId]int)
	rackLimiter := make(map[Node]int)
	dnRack := make(map[*DataNode]Node)
	var limiterLock sync.Mutex
	for _, locationList := range todoVolumeMap {
		for _, dn := range locationList.list {
			if _, ok := limiter[dn.Id()]; !ok {
				limiter[dn.Id()] = maxParallelVacuumPerServer
			}
			if maxParallelVacuumPerRack > 0 {
				if _, ok := dnRack[dn]; !ok {
					dnRack[dn] = vacuumRackKey(dn)
				}
				if _, ok := rackLimiter[dnRack[dn]]; !ok {
					rackLimiter[dnRack[dn]] = maxParallelVacuumPerRack
				}
			}
		}
	}

	executor := util.NewLimitedConcurrentExecutor(100)

	var wg sync.WaitGroup
	quotaFreed := make(chan struct{}, 1)

	for len(todoVolumeMap) > 0 {
		pendingVolumeMap := make(map[needle.VolumeId]*VolumeLocationList)
		for vid, locationList := range todoVolumeMap {
			// copies on the same server or rack reserve together; a volume
			// that alone exceeds a cap waits for the whole bucket to be free
			// instead of pending forever
			serverNeeds := make(map[NodeId]int)
			rackNeeds := make(map[Node]int)
			for _, dn := range locationList.list {
				serverNeeds[dn.Id()]++
				if maxParallelVacuumPerRack > 0 {
					rackNeeds[dnRack[dn]]++
				}
			}
			limiterLock.Lock()
			hasEnoughQuota := true
			for id, need := range serverNeeds {
				serverNeeds[id] = min(need, maxParallelVacuumPerServer)
				if limiter[id] < serverNeeds[id] {
					hasEnoughQuota = false
				}
			}
			for id, need := range rackNeeds {
				rackNeeds[id] = min(need, maxParallelVacuumPerRack)
				if rackLimiter[id] < rackNeeds[id] {
					hasEnoughQuota = false
				}
			}
			if !hasEnoughQuota {
				limiterLock.Unlock()
				pendingVolumeMap[vid] = locationList
				continue
			}

			// debit the quota
			for id, need := range serverNeeds {
				limiter[id] -= need
			}
			for id, need := range rackNeeds {
				rackLimiter[id] -= need
			}
			limiterLock.Unlock()

			wg.Add(1)
			executor.Execute(func() {
				defer wg.Done()
				t.vacuumOneVolumeId(grpcDialOption, volumeLayout, c, garbageThreshold, locationList, vid, preallocate, true)
				// credit the quota
				limiterLock.Lock()
				for id, need := range serverNeeds {
					limiter[id] += need
				}
				for id, need := range rackNeeds {
					rackLimiter[id] += need
				}
				limiterLock.Unlock()
				select {
				case quotaFreed <- struct{}{}:
				default:
				}
			})
			if automatic && t.IsVacuumDisabled() {
				break
			}
		}
		if automatic && t.IsVacuumDisabled() {
			break
		}
		if len(todoVolumeMap) == len(pendingVolumeMap) {
			select {
			case <-quotaFreed:
			case <-time.After(10 * time.Second):
			}
		}
		todoVolumeMap = pendingVolumeMap
	}

	wg.Wait()

}

// mayNeedVacuum tells whether the servers are to be asked for the garbage of a
// volume. Half the threshold leaves room for bytes in the .dat that no index
// counts, as after a failed write of the index: as many as the content has.
func mayNeedVacuum(locationList *VolumeLocationList, vid needle.VolumeId, garbageThreshold float64) bool {
	for _, dn := range locationList.list {
		if v, err := dn.GetVolumesById(vid); err != nil || maxGarbageRatio(v) >= garbageThreshold/2 {
			return true
		}
	}
	return false
}

// maxRecordOverhead is the most that a record takes besides the size in its header.
const maxRecordOverhead = types.NeedleHeaderSize + needle.NeedleChecksumSize + types.TimestampSize + types.NeedlePaddingSize

// maxGarbageRatio is the most garbage a copy can have by its last heartbeat. Its
// server divides the deleted bytes by the content, all without the overhead of
// the records, and the heartbeat has the size of the .dat only.
func maxGarbageRatio(v storage.VolumeInfo) float64 {
	if v.DeletedByteCount == 0 && v.DeleteCount == 0 {
		return 0
	}
	records := int64(v.FileCount) + int64(v.DeleteCount)
	content := int64(v.Size) - super_block.SuperBlockSize - records*maxRecordOverhead
	if v.DeletedByteCount == 0 || content <= int64(v.DeletedByteCount) {
		return 1 // some indexes lack the sizes of what was deleted
	}
	return float64(v.DeletedByteCount) / float64(content)
}

// vacuumRackKey identifies a data node's rack by the rack node itself, so
// racks that share a name in different data centers still get separate
// quotas. A node that already lost its parent falls back to itself,
// degrading to the per-server cap.
func vacuumRackKey(dn *DataNode) Node {
	if rack := dn.Parent(); rack != nil {
		return rack
	}
	return dn
}

// skipReadOnly is set by the background scan and all-volumes sweep, where a
// read-only flag usually means an unhealthy disk. Even then a copy that is
// read-only because its disk is low on space stays eligible — compaction is
// how the space comes back — and so does one held by a readonlyCanDelete
// mark, whose deletes keep landing. An explicit volumeId clears the rule
// entirely.
func (t *Topology) vacuumOneVolumeId(grpcDialOption grpc.DialOption, volumeLayout *VolumeLayout, c *Collection, garbageThreshold float64, locationList *VolumeLocationList, vid needle.VolumeId, preallocate int64, skipReadOnly bool) {
	volumeLayout.accessLock.RLock()
	isReadOnly := volumeLayout.vid2location[vid].AnyReadOnly()
	isEnoughCopies := volumeLayout.enoughCopies(vid)
	volumeLayout.accessLock.RUnlock()

	if isReadOnly && !skipReadOnly {
		glog.V(0).Infof("vacuuming read-only volume %d on explicit request", vid)
	}
	if !isEnoughCopies {
		glog.Warningf("skip vacuuming: not enough copies for volume:%d", vid)
		return
	}

	glog.V(1).Infof("check vacuum on collection:%s volume:%d", c.Name, vid)
	if vacuumLocationList, needVacuum := t.batchVacuumVolumeCheck(
		grpcDialOption, vid, locationList, garbageThreshold, skipReadOnly); needVacuum {
		if vacuumLocationList = t.withoutMissedDeletes(grpcDialOption, c.Name, vid, vacuumLocationList, locationList); vacuumLocationList.Length() == 0 {
			return
		}
		if t.batchVacuumVolumeCompact(grpcDialOption, volumeLayout, vid, vacuumLocationList, preallocate) {
			t.batchVacuumVolumeCommit(grpcDialOption, volumeLayout, vid, vacuumLocationList, locationList)
		} else {
			t.batchVacuumVolumeCleanup(grpcDialOption, volumeLayout, vid, vacuumLocationList)
		}
	}
}

// deleteEmptyVolumes removes a volume whose every replica copy has stayed
// empty and quiet for quietPeriod, the same rule volume.deleteEmpty applies
// on demand. A copy that still holds data or was written recently keeps the
// whole volume: deleting only the empty copies would silently cut the
// surviving copy's replica count. Fully deleted vids leave the sweep's work
// map; anything else falls through to the normal compaction path.
func (t *Topology) deleteEmptyVolumes(grpcDialOption grpc.DialOption, vl *VolumeLayout, todoVolumeMap map[needle.VolumeId]*VolumeLocationList, quietPeriod time.Duration) {
	quietSeconds := int64(quietPeriod / time.Second)
	nowUnixSeconds := time.Now().Unix()
	for vid, locationList := range todoVolumeMap {
		// A missing replica may still hold data; deleting the listed copies
		// would leave it as the only one when it returns. A vid still marked
		// deleting lost copies to an earlier partial delete, so finish it.
		resuming := vl.IsMarkedDeleting(vid)
		if len(locationList.list) < vl.rp.GetCopyCount() && !resuming {
			continue
		}
		eligible, changed := true, false
		for _, dn := range locationList.list {
			v, err := dn.GetVolumesById(vid)
			if err == nil && !isQuietEmptyVolume(v, quietSeconds, nowUnixSeconds) {
				eligible, changed = false, true
				break
			}
			if err != nil || !isEmptyVolumeDeleteCandidate(v, quietSeconds, nowUnixSeconds) {
				eligible = false
			}
		}
		if !eligible {
			// a copy that is only read-only or missing postpones the cleanup
			if resuming && changed {
				vl.UnmarkDeleting(vid)
			}
			continue
		}
		// keep the volume out of assignments for the whole delete: a heartbeat
		// landing mid-delete must not re-add it while replicas are dropping
		vl.MarkDeleting(vid)
		deleted := 0
		kept := locationList.list[:0]
		for _, dn := range locationList.list {
			v, err := dn.GetVolumesById(vid)
			if err == nil {
				onlyGarbage := v.FileCount > 0 && v.FileCount <= v.DeleteCount
				glog.V(0).Infof("deleting empty volume %d on %s", vid, dn.ServerAddress())
				if err = t.deleteEmptyVolume(grpcDialOption, dn, vid, onlyGarbage); err == nil {
					t.UnRegisterVolumeLayout(v, dn)
					deleted++
					continue
				}
			}
			glog.Warningf("delete empty volume %d on %s: %v", vid, dn.ServerAddress(), err)
			kept = append(kept, dn)
		}
		// a partly deleted vid stays marked so the next sweep finishes it
		if len(kept) == 0 || deleted == 0 && !resuming {
			vl.UnmarkDeleting(vid)
		}
		locationList.list = kept
		if len(kept) == 0 {
			delete(todoVolumeMap, vid)
		}
	}
}

func (t *Topology) deleteEmptyVolume(grpcDialOption grpc.DialOption, dn *DataNode, vid needle.VolumeId, onlyGarbage bool) error {
	return operation.WithVolumeServerClient(false, dn.ServerAddress(), grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		// onlyEmpty stays set so a pre-upgrade server checks emptiness and
		// refuses instead of deleting a volume that changed since the report.
		ctx, cancel := context.WithTimeout(context.Background(), allocateVolumeTimeout)
		defer cancel()
		_, err := client.VolumeDelete(ctx, &volume_server_pb.VolumeDeleteRequest{
			VolumeId:    uint32(vid),
			OnlyEmpty:   true,
			OnlyGarbage: onlyGarbage,
		})
		return err
	})
}

func isEmptyVolumeDeleteCandidate(v storage.VolumeInfo, quietSeconds, nowUnixSeconds int64) bool {
	return (!v.ReadOnly || v.ReadOnlyCanDelete) && isQuietEmptyVolume(v, quietSeconds, nowUnixSeconds)
}

func isQuietEmptyVolume(v storage.VolumeInfo, quietSeconds, nowUnixSeconds int64) bool {
	return v.RemoteStorageName == "" &&
		(v.Size <= super_block.SuperBlockSize || v.FileCount > 0 && v.FileCount <= v.DeleteCount) &&
		v.ModifiedAtSecond > 0 &&
		v.ModifiedAtSecond+quietSeconds < nowUnixSeconds
}
