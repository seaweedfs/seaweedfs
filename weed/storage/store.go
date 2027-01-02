package storage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
	"github.com/seaweedfs/seaweedfs/weed/util"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	. "github.com/seaweedfs/seaweedfs/weed/storage/types"
)

const (
	MAX_TTL_VOLUME_REMOVAL_DELAY = 10 // 10 minutes
	HEARTBEAT_CHAN_SIZE          = 1024
)

type ReadOption struct {
	// request
	ReadDeleted bool
	// AttemptMetaOnly alone skips the payload only for needles larger than
	// PagedReadLimit. Setting MustMetaOnly or HasRange as well skips it at
	// any size: MustMetaOnly when the request ends at the metadata, HasRange
	// when a range of the payload is read next and reports the outcome.
	// A chunk manifest is always read in full, because the caller needs its
	// data, and so is a compressed needle unless MustMetaOnly is set. After
	// the read, IsMetaOnly reports whether the payload was skipped.
	AttemptMetaOnly bool
	MustMetaOnly    bool
	HasRange        bool
	// response
	IsMetaOnly     bool // read status
	VolumeRevision uint16
	metaOffset     Offset // the record a metadata-only read resolved
	IsOutOfRange   bool   // whether read over MaxPossibleVolumeSize

	// If HasSlowRead is set to true:
	//  * read requests and write requests compete for the lock.
	//  * large file read P99 latency on busy sites will go up, due to the need to get locks multiple times.
	//  * write requests will see lower latency.
	// If HasSlowRead is set to false:
	//  * read requests should complete asap, not blocking other requests.
	//  * write requests may see high latency when downloading large files.
	HasSlowRead bool

	// increasing ReadBufferSize can reduce the number of get locks times and shorten read P99 latency.
	// but will increase memory usage a bit. Use with hasSlowRead normally.
	ReadBufferSize int
}

// masterAddress returns the master to ask for volume and shard locations, or
// "" while no leader is known.
func (s *Store) masterAddress() pb.ServerAddress {
	if s.MasterFn == nil {
		return ""
	}
	return s.MasterFn()
}

/*
 * A VolumeServer contains one Store
 */
type Store struct {
	// MasterFn reports the master the volume server currently takes as leader.
	// The heartbeat loop owns that answer; the store only reads it.
	MasterFn            func() pb.ServerAddress
	grpcDialOption      grpc.DialOption
	volumeSizeLimit     atomic.Uint64 // read from the master
	preallocate         atomic.Bool   // read from the master
	Ip                  string
	Port                int
	GrpcPort            int
	PublicUrl           string
	Id                  string // volume server id, independent of ip:port for stable identification
	Locations           []*DiskLocation
	dataCenter          string // optional information, overwriting master setting if exists
	rack                string // optional information, overwriting master setting if exists
	connected           bool
	NeedleMapKind       NeedleMapKind
	State               *State
	StateUpdateChan     chan *volume_server_pb.VolumeServerState
	NewVolumesChan      chan *master_pb.VolumeShortInformationMessage
	DeletedVolumesChan  chan *master_pb.VolumeShortInformationMessage
	NewEcShardsChan     chan *master_pb.VolumeEcShardInformationMessage
	DeletedEcShardsChan chan *master_pb.VolumeEcShardInformationMessage
	isStopping          atomic.Bool
	// ecLifecycleLocks holds a per-vid *sync.Mutex serializing EC ops that
	// install or remove a vid's files. Entries are never reaped.
	ecLifecycleLocks sync.Map
	volumeReport     volumeReportState
	// One heartbeat at a time: the report state is marked in place as the scan
	// runs, so two overlapping scans would each forget what the other marked
	// and name every volume it holds as departed.
	collectHeartbeatLock sync.Mutex
	// Collections the last heartbeat set per-collection gauges for. Those gauges
	// are only ever set for collections still held here, so one whose last
	// volume leaves - moved away by volume.balance, say - would keep reporting
	// the heartbeat that saw it. Written only from the heartbeat goroutine.
	reportedCollections   map[string]struct{}
	reportedEcCollections map[string]struct{}
	maxVolumeIdSeen       atomic.Uint32
	lastSeenTopologyId    atomic.Value // string
	vidStampReady         atomic.Bool
	vidStampDirty         atomic.Bool
	vidStampLock          sync.Mutex
	// volumeCreateLock serializes addVolume, so each room check sees the
	// preallocation of every volume created before it.
	volumeCreateLock sync.Mutex
}

func (s *Store) String() (str string) {
	str = fmt.Sprintf("Id:%s, Ip:%s, Port:%d, GrpcPort:%d PublicUrl:%s, dataCenter:%s, rack:%s, connected:%v, volumeSizeLimit:%d", s.Id, s.Ip, s.Port, s.GrpcPort, s.PublicUrl, s.dataCenter, s.rack, s.connected, s.GetVolumeSizeLimit())
	return
}

func NewStore(
	grpcDialOption grpc.DialOption,
	ip string, port int, grpcPort int, publicUrl string, id string,
	dirnames []string, maxVolumeCounts []int32, minFreeSpaces []util.MinFreeSpace,
	idxFolder string,
	needleMapKind NeedleMapKind,
	diskTypes []DiskType,
	diskTags [][]string,
	ldbTimeout int64,
	diskProbeConfig stats.DiskIOProbeConfig,
) (s *Store) {
	s = &Store{
		grpcDialOption: grpcDialOption,
		Port:           port,
		Ip:             ip,
		GrpcPort:       grpcPort,
		PublicUrl:      publicUrl,
		Id:             id,
		NeedleMapKind:  needleMapKind,
		Locations:      make([]*DiskLocation, 0),

		StateUpdateChan:     make(chan *volume_server_pb.VolumeServerState, HEARTBEAT_CHAN_SIZE),
		NewVolumesChan:      make(chan *master_pb.VolumeShortInformationMessage, HEARTBEAT_CHAN_SIZE),
		DeletedVolumesChan:  make(chan *master_pb.VolumeShortInformationMessage, HEARTBEAT_CHAN_SIZE),
		NewEcShardsChan:     make(chan *master_pb.VolumeEcShardInformationMessage, HEARTBEAT_CHAN_SIZE),
		DeletedEcShardsChan: make(chan *master_pb.VolumeEcShardInformationMessage, HEARTBEAT_CHAN_SIZE),
	}

	storeDirs := make([]string, len(dirnames))
	for i, dir := range dirnames {
		storeDirs[i] = util.ResolvePath(dir)
	}
	for i := 0; i < len(dirnames); i++ {
		var tags []string
		if i < len(diskTags) {
			tags = diskTags[i]
		}
		location := NewDiskLocation(dirnames[i], int32(maxVolumeCounts[i]), minFreeSpaces[i], idxFolder, diskTypes[i], tags, diskProbeConfig)
		location.storeDirs = storeDirs
		s.Locations = append(s.Locations, location)
		stats.VolumeServerMaxVolumeCounter.Add(float64(maxVolumeCounts[i]))

		diskId := uint32(i) // Track disk ID

		location.ecShardNotifyHandler = func(collection string, vid needle.VolumeId, shardId erasure_coding.ShardId, ecVolume *erasure_coding.EcVolume) {
			s.UpdateMaxVolumeIdSeen(vid)
			if _, _, quarantined := ecVolume.GetIoErrorState(); quarantined {
				return
			}
			si := erasure_coding.NewShardsInfo()
			si.Set(erasure_coding.NewShardInfo(shardId, erasure_coding.ShardSize(ecVolume.ShardSize())))
			fileCount, deleteCount := ecVolume.FileAndDeleteCount()

			// Use non-blocking send during startup to avoid deadlock
			// The channel reader only starts after connecting to master, but we're loading during startup
			select {
			case s.NewEcShardsChan <- &master_pb.VolumeEcShardInformationMessage{
				Id:          uint32(vid),
				Collection:  collection,
				EcIndexBits: si.Bitmap(),
				ShardSizes:  si.SizesInt64(),
				DiskType:    string(location.DiskType),
				ExpireAtSec: ecVolume.ExpireAtSec,
				DiskId:      diskId,
				FileCount:   fileCount,
				DeleteCount: deleteCount,
				EncodeTsNs:  ecVolume.EncodeTsNs,
			}:
			default:
				// Channel full during startup - this is OK, heartbeat will report EC shards later
				glog.V(2).Infof("NewEcShardsChan full during startup for shard %d.%d, will be reported in heartbeat", vid, shardId)
			}
		}
	}

	// Locations can share one -dir.idx, so every sweep finishes before any
	// loader starts writing index rebuilds there.
	var wg sync.WaitGroup
	for _, location := range s.Locations {
		wg.Add(1)
		go func(diskLoc *DiskLocation) {
			defer wg.Done()
			diskLoc.removeStaleStagingFiles()
		}(location)
	}
	wg.Wait()
	for i, location := range s.Locations {
		wg.Add(1)
		go func(id uint32, diskLoc *DiskLocation) {
			defer wg.Done()
			diskLoc.loadExistingVolumesWithId(needleMapKind, ldbTimeout, id)
		}(uint32(i), location)
	}
	wg.Wait()

	// First, scrub partial EC artefacts left on one disk by an interrupted
	// encode while the source .dat still lives on a sibling disk of the
	// same store. The per-disk loader cannot see the sibling .dat and so
	// loads the partial shards as if they were a distributed-EC layout,
	// which makes the volume server heartbeat both a regular replica and
	// an EC shard set for the same vid (issue #9478). Running before the
	// cross-disk reconcile keeps that pass from later re-loading shards
	// we just cleaned up.
	s.pruneIncompleteEcWithSiblingDat()

	// Physically mirror EC sidecars onto every shard-bearing disk so
	// each disk mounts self-contained. Must run before the cross-disk
	// reconciler so the orphan pass can prefer the local IdxDirectory.
	s.mirrorEcMetadataToShardDisks()

	// Cross-disk fallback for orphan shards — ec.balance can land
	// shards on one disk while leaving the index on another. Still
	// needed after the mirror pass for volumes whose mirror failed
	// (read-only target, out of space, partial copy).
	s.reconcileEcShardsAcrossDisks()

	// Resolve state.pb's directory via the first disk location so it inherits
	// the same `~` expansion and empty-idxFolder fallback used for .idx files,
	// and is never written as a relative path against the process CWD (#9173).
	stateDir := idxFolder
	if len(s.Locations) > 0 {
		stateDir = s.Locations[0].IdxDirectory
	} else if stateDir != "" {
		stateDir = util.ResolvePath(stateDir)
	}
	var err error
	s.State, err = NewState(stateDir)
	if err != nil {
		glog.Fatalf("failed to resolve state for volume %s: %v", id, err)
	}

	s.bootstrapMaxVolumeIdSeen()

	return
}

func (s *Store) LoadState() error {
	err := s.State.Load()
	if s.State.Proto() != nil && err == nil {
		select {
		case s.StateUpdateChan <- s.State.Proto():
		default:
			glog.V(2).Infof("StateUpdateChan full during LoadState, state will be reported in heartbeat")
		}
	}
	return err
}

func (s *Store) SaveState() error {
	if s.State.Proto() == nil {
		glog.Warningf("tried to save empty state for store %s", s.Id)
		return nil
	}

	err := s.State.Save()
	if s.State.Proto() != nil && err == nil {
		select {
		case s.StateUpdateChan <- s.State.Proto():
		default:
			glog.V(2).Infof("StateUpdateChan full during SaveState, state will be reported in heartbeat")
		}
	}
	return err
}

func (s *Store) AddVolume(volumeId needle.VolumeId, collection string, needleMapKind NeedleMapKind, replicaPlacement string, ttlString string, preallocate int64, ver needle.Version, MemoryMapMaxSizeMb uint32, diskType DiskType, ldbTimeout int64) error {
	rt, e := super_block.NewReplicaPlacementFromString(replicaPlacement)
	if e != nil {
		return e
	}
	ttl, e := needle.ReadTTL(ttlString)
	if e != nil {
		return e
	}
	e = s.addVolume(volumeId, collection, needleMapKind, rt, ttl, preallocate, ver, MemoryMapMaxSizeMb, diskType, ldbTimeout)
	return e
}

// DiscardVolume takes back an AddVolume that nobody waits for any more. Files
// that were there before it stay, unmounted.
func (s *Store) DiscardVolume(vid needle.VolumeId) error {
	v := s.findVolume(vid)
	if v != nil && !v.datCreated {
		return s.UnmountVolume(vid, v)
	}
	return s.DeleteVolume(vid, true, false, true)
}

func (s *Store) DeleteCollection(collection string) (e error) {
	var errs []error
	for _, location := range s.Locations {
		deleted, err := location.DeleteCollectionFromDiskLocation(collection)
		// Name every volume destroyed. Waiting for the next heartbeat to say so
		// by omission only works while heartbeats carry the whole list, and a
		// volume grown and destroyed between two of them was never reported at
		// all, so nothing else would ever tell the master its slot came free.
		for _, v := range deleted {
			readOnly, readOnlyCanDelete := v.reportedReadOnly()
			s.DeletedVolumesChan <- &master_pb.VolumeShortInformationMessage{
				Id:                uint32(v.Id),
				Collection:        v.Collection,
				ReplicaPlacement:  uint32(v.ReplicaPlacement.Byte()),
				Version:           uint32(v.Version()),
				Ttl:               v.Ttl.ToUint32(),
				DiskType:          string(location.DiskType),
				DiskId:            v.diskId,
				ReadOnly:          readOnly,
				ReadOnlyCanDelete: readOnlyCanDelete,
			}
		}
		// A disk that cannot remove its volumes must not stop the others.
		if err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	stats.DeleteCollectionMetrics(collection)
	return
}

func (s *Store) findVolume(vid needle.VolumeId) *Volume {
	for _, location := range s.Locations {
		if v, found := location.FindVolume(vid); found {
			return v
		}
	}
	return nil
}
func (s *Store) FindFreeLocation(filterFn func(location *DiskLocation) bool, replaceVid ...needle.VolumeId) (ret *DiskLocation) {
	max := int32(0)
	var replace needle.VolumeId
	if len(replaceVid) > 0 {
		replace = replaceVid[0]
	}
	for _, location := range s.Locations {
		if filterFn != nil && !filterFn(location) {
			continue
		}
		if location.isDiskSpaceLow.Load() || location.isReadOnly() {
			continue
		}
		currentFreeCount := atomic.LoadInt32(&location.MaxVolumeCount) - int32(location.VolumesLen())
		if replace != 0 {
			if _, found := location.FindVolume(replace); found {
				currentFreeCount++
			}
		}
		currentFreeCount *= erasure_coding.DataShardsCount
		currentFreeCount -= int32(location.EcShardCount())
		currentFreeCount /= erasure_coding.DataShardsCount
		if currentFreeCount > max {
			max = currentFreeCount
			ret = location
		}
	}
	return ret
}

// ReserveFreeLocation picks like FindFreeLocation, but under volumeCreateLock
// and against live disk stats rather than the once-a-minute probe, then
// charges need against the location's pending reservations. A VolumeCopy's
// pick and its .dat reservation are separate steps; without this a second
// copy can spend the same headroom and drive the disk under -volume.minFreeSpace.
func (s *Store) ReserveFreeLocation(need uint64, filterFn func(location *DiskLocation) bool, replaceVid ...needle.VolumeId) *DiskLocation {
	s.volumeCreateLock.Lock()
	defer s.volumeCreateLock.Unlock()
	location := s.FindFreeLocation(func(location *DiskLocation) bool {
		if location.AvailableSpace.Load() <= need {
			return false
		}
		if filterFn != nil && !filterFn(location) {
			return false
		}
		status := diskStatusOf(location.Directory)
		if low, _ := location.MinFreeSpace.IsLow(status.Free, status.PercentFree); low {
			return false
		}
		return location.MinFreeSpace.AvailableSpace(status.Free, status.All) > location.ReservedSpace.Load()+need
	}, replaceVid...)
	if location == nil {
		return nil
	}
	location.reserveSpace(need)
	return location
}

func (l *DiskLocation) reserveSpace(need uint64) {
	status := diskStatusOf(l.Directory)
	l.ReservedSpace.Add(need)
	if available := l.MinFreeSpace.AvailableSpace(status.Free, status.All); available > l.ReservedSpace.Load() {
		l.AvailableSpace.Store(available - l.ReservedSpace.Load())
	} else {
		l.AvailableSpace.Store(0)
	}
}

// ReserveReplacedLocation reserves need on the location where a remote-backed
// copy can replace the replica of vid although ReserveFreeLocation refuses the
// disk as low on space: one .idx takes the place of another and a local .dat
// goes away, so the index disk only has to hold need bytes until the swap, and
// the data disk the .vif and the .note.
func (s *Store) ReserveReplacedLocation(vid needle.VolumeId, diskType DiskType, need uint64) *DiskLocation {
	s.volumeCreateLock.Lock()
	defer s.volumeCreateLock.Unlock()
	for _, location := range s.Locations {
		if location.DiskType != diskType || location.isReadOnly() || location.isDiskUnavailable.Load() {
			continue
		}
		if _, found := location.FindVolume(vid); !found {
			continue
		}
		if diskStatusOf(location.Directory).Free <= volumeCreateVifBytes {
			continue
		}
		if diskStatusOf(location.IdxDirectory).Free > location.ReservedSpace.Load()+need {
			location.reserveSpace(need)
			return location
		}
	}
	return nil
}

// ReleaseFreeLocation returns space ReserveFreeLocation charged when the copy
// it paid for does not land. Removing the pending charge first keeps a probe
// that already rebased the cache from seeing the refund twice.
func (s *Store) ReleaseFreeLocation(location *DiskLocation, need uint64) {
	location.ReservedSpace.Add(-need)
	location.AvailableSpace.Add(need)
}

// CommitFreeLocation settles a reservation whose copy landed: the bytes are
// real on disk, so only the pending charge ends — the cache keeps the charge,
// which now matches the live usage the next probe will read.
func (s *Store) CommitFreeLocation(location *DiskLocation, need uint64) {
	location.ReservedSpace.Add(-need)
}
func (s *Store) addVolume(vid needle.VolumeId, collection string, needleMapKind NeedleMapKind, replicaPlacement *super_block.ReplicaPlacement, ttl *needle.TTL, preallocate int64, ver needle.Version, memoryMapMaxSizeMb uint32, diskType DiskType, ldbTimeout int64) error {
	s.volumeCreateLock.Lock()
	defer s.volumeCreateLock.Unlock()
	s.UpdateMaxVolumeIdSeen(vid)
	if s.findVolume(vid) != nil {
		return fmt.Errorf("Volume Id %d already exists!", vid)
	}

	// Find the location with the fewest writable volumes of this collection, so
	// they do not share one disk's write bandwidth, then the lowest local
	// volume count (load balancing). A stalled disk is the last choice.
	var location *DiskLocation
	var diskId uint32
	var lowest [3]int
	volumeSizeLimit := s.GetVolumeSizeLimit()
	for i, loc := range s.Locations {
		if loc.DiskType == diskType && s.hasFreeDiskLocation(loc) && hasRoomForNewVolume(loc, preallocate) {
			load := [3]int{2: loc.LocalVolumesLen()}
			if loc.writeStalled.Load() {
				load[0] = 1 // and counting its writable volumes could wait for the disk
			} else {
				load[1] = loc.WritableCollectionVolumesLen(collection, volumeSizeLimit)
			}
			if location == nil || slices.Compare(load[:], lowest[:]) < 0 {
				location, diskId, lowest = loc, uint32(i), load
			}
		}
	}

	if location != nil {
		glog.V(0).Infof("In dir %s (disk ID %d) adds volume:%v collection:%s replicaPlacement:%v ttl:%v",
			location.Directory, diskId, vid, collection, replicaPlacement, ttl)
		dataBase := VolumeFileName(location.Directory, collection, int(vid))
		indexBase := VolumeFileName(location.IdxDirectory, collection, int(vid))
		hadFiles := false
		for _, base := range []string{dataBase, indexBase} {
			for _, ext := range []string{".dat", ".idx", ".vif"} {
				_, statErr := os.Lstat(base + ext) // a link whose disk is away counts as well
				hadFiles = hadFiles || !os.IsNotExist(statErr)
			}
		}
		if volume, err := NewVolume(location.Directory, location.IdxDirectory, collection, vid, needleMapKind, replicaPlacement, ttl, preallocate, ver, memoryMapMaxSizeMb, ldbTimeout); err == nil {
			volume.diskId = diskId // Set the disk ID
			location.SetVolume(vid, volume)
			glog.V(0).Infof("add volume %d on disk ID %d", vid, diskId)
			readOnly, readOnlyCanDelete := volume.reportedReadOnly()
			s.NewVolumesChan <- &master_pb.VolumeShortInformationMessage{
				Id:                uint32(vid),
				Collection:        collection,
				ReplicaPlacement:  uint32(replicaPlacement.Byte()),
				Version:           uint32(volume.Version()),
				Ttl:               ttl.ToUint32(),
				DiskType:          string(diskType),
				DiskId:            diskId,
				ReadOnly:          readOnly,
				ReadOnlyCanDelete: readOnlyCanDelete,
			}
			return nil
		} else {
			location.checkReadOnly(true)
			if !hadFiles {
				// the master goes on with another id, so nobody would use them again
				return errors.Join(err, removeVolumeFiles(dataBase, false), removeVolumeFiles(indexBase, false))
			}
			return err
		}
	}
	return fmt.Errorf("No more free space left")
}

// Create-time metadata a location must still fit after a preallocation: .vif
// always lands beside the data file; the .idx a writable volume keeps
// appending counts only when dir_idx shares the filesystem. Holding these
// back keeps an exact-fit reservation from dipping under the floor once the
// metadata is written.
const (
	volumeCreateVifBytes = 1 << 20
	volumeCreateIdxBytes = 4 << 20
)

// hasRoomForNewVolume reports whether a preallocated volume may be created on
// location. A preallocated volume reserves its full size up front, so it must
// fit in the free space above -volume.minFreeSpace; this reads the disk now
// rather than the once-a-minute low-disk flag, so a burst of creates cannot run
// the disk through the floor between two probes. A volume without preallocation
// reserves nothing — nor does one on a platform where CreateVolumeFile cannot
// preallocate — and copying existing data into one (a merge) is always allowed.
func hasRoomForNewVolume(location *DiskLocation, preallocate int64) bool {
	if preallocate <= 0 || !createVolumeFilePreallocates {
		return true
	}
	status := diskStatusOf(location.Directory)
	if low, _ := location.MinFreeSpace.IsLow(status.Free, status.PercentFree); low {
		return false
	}
	need := uint64(preallocate) + volumeCreateVifBytes
	if sameFilesystem(location.Directory, location.IdxDirectory) {
		need += volumeCreateIdxBytes
	}
	return location.MinFreeSpace.AvailableSpace(status.Free, status.All) >= need+location.ReservedSpace.Load()
}

// hasFreeDiskLocation checks if a disk location has free space
func (s *Store) hasFreeDiskLocation(location *DiskLocation) bool {
	// Check if disk space is low first
	if location.isDiskSpaceLow.Load() || location.isReadOnly() {
		return false
	}

	// Check if disk is available
	if location.isDiskUnavailable.Load() {
		return false
	}

	// If MaxVolumeCount is 0, it means unlimited volumes are allowed
	maxVolumeCount := atomic.LoadInt32(&location.MaxVolumeCount)
	if maxVolumeCount == 0 {
		return true
	}

	// Check if current volume count is below the maximum
	return int64(location.VolumesLen()) < int64(maxVolumeCount)
}

func (s *Store) VolumeInfos() (allStats []*VolumeInfo) {
	for _, location := range s.Locations {
		stats := collectStatsForOneLocation(location)
		allStats = append(allStats, stats...)
	}
	sortVolumeInfos(allStats)
	return allStats
}

func collectStatsForOneLocation(location *DiskLocation) (stats []*VolumeInfo) {
	location.volumesLock.RLock()
	defer location.volumesLock.RUnlock()

	for k, v := range location.volumes {
		s := collectStatForOneVolume(k, v)
		stats = append(stats, s)
	}
	return stats
}

func collectStatForOneVolume(vid needle.VolumeId, v *Volume) (s *VolumeInfo) {

	readOnly, readOnlyCanDelete := v.reportedReadOnly()
	s = &VolumeInfo{
		Id:               vid,
		Collection:       v.Collection,
		ReplicaPlacement: v.ReplicaPlacement,
		Version:          v.Version(),
		ReadOnly:         readOnly,
		Ttl:              v.Ttl,
		CompactRevision:  uint32(v.CompactionRevision),
		DiskType:         v.DiskType().String(),
		DiskId:           v.diskId,
	}
	s.ReadOnlyCanDelete = readOnlyCanDelete
	s.RemoteStorageName, _ = v.RemoteStorageNameKey()

	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()

	if v.nm == nil {
		return
	}

	s.FileCount = countAsUint32(uint64(v.nm.FileCount()))
	s.DeleteCount = countAsUint32(uint64(v.nm.DeletedCount()))
	s.DeletedByteCount = v.nm.DeletedSize()
	s.Size = v.nm.ContentSize()
	if v.DataBackend != nil {
		if _, modTime, e := v.DataBackend.GetStat(); e == nil {
			s.ModifiedAtSecond = modTime.Unix()
		}
	}
	return
}

func (s *Store) SetDataCenter(dataCenter string) {
	s.dataCenter = dataCenter
}
func (s *Store) SetRack(rack string) {
	s.rack = rack
}
func (s *Store) GetDataCenter() string {
	return s.dataCenter
}
func (s *Store) GetRack() string {
	return s.rack
}

func (s *Store) CollectHeartbeat() *master_pb.Heartbeat {
	s.collectHeartbeatLock.Lock()
	defer s.collectHeartbeatLock.Unlock()

	var volumeMessages []*master_pb.VolumeInformationMessage
	// Covers every volume held, whether or not this heartbeat names it, so the
	// master can tell whether applying what it was sent leaves it current.
	// Volumes skipped below -- quarantined, phantom, expired -- are in neither.
	var volumeDigest uint64
	var quarantinedVolumes int
	sendFullList, reportGeneration, reportPass := s.volumeReport.begin()
	maxVolumeCounts := make(map[string]uint32)
	// Per-disk effective max and capacity for DiskTag, captured alongside the
	// per-type sums.
	diskMaxByID := make(map[int]int32)
	diskTotalBytesByID := make(map[int]uint64)
	diskFreeBytesByID := make(map[int]uint64)
	diskTotalBytes := make(map[string]uint64)
	diskFreeBytes := make(map[string]uint64)
	for _, location := range s.Locations {
		// The master keeps what it knows of a type it is not told, so one whose
		// disks are all unavailable is reported too.
		diskType := string(location.DiskType)
		maxVolumeCounts[diskType], diskTotalBytes[diskType], diskFreeBytes[diskType] = 0, 0, 0
	}
	var maxFileKey NeedleId
	collectionVolumeSize := make(map[string]int64)
	collectionVolumeDeletedBytes := make(map[string]int64)
	collectionVolumeReadOnlyCount := make(map[string]map[string]int)
	// Filled once per volume and kept only by the heartbeat that carries it, so
	// a server with nothing to say fills the same message all the way through.
	scratchMessage := &master_pb.VolumeInformationMessage{}
	for diskID, location := range s.Locations {
		if location.isDiskUnavailable.Load() {
			continue
		}
		var deleteVids []needle.VolumeId
		effectiveMaxCount := atomic.LoadInt32(&location.MaxVolumeCount)
		if location.isDiskSpaceLow.Load() || location.isReadOnly() {
			usedSlots := int32(location.LocalVolumesLen())
			usedSlots += int32(erasure_coding.VolumeSlots(int64(location.EcShardCount())))
			effectiveMaxCount = usedSlots
		}
		if effectiveMaxCount < 0 {
			effectiveMaxCount = 0
		}
		maxVolumeCounts[string(location.DiskType)] += uint32(effectiveMaxCount)
		diskTotalBytesByID[diskID] = location.diskTotalBytes.Load()
		diskFreeBytesByID[diskID] = location.diskFreeBytes.Load()
		diskMaxByID[diskID] = effectiveMaxCount
		// Sum physical capacity per disk type. This assumes one location per
		// filesystem; if several -dir on one mount share a disk type, its total and
		// free are both counted once per location, so the used ratio the balance
		// gate relies on stays correct, but absolute capacity is over-reported.
		diskTotalBytes[string(location.DiskType)] += location.diskTotalBytes.Load()
		diskFreeBytes[string(location.DiskType)] += location.diskFreeBytes.Load()
		writeStalled := false
		location.volumesLock.RLock()
		for _, v := range location.volumes {
			writeStalled = writeStalled || v.writeStalled()
			curMaxFileKey, volumeMessage := v.ToVolumeInformationMessage(scratchMessage)
			if maxFileKey < curMaxFileKey {
				maxFileKey = curMaxFileKey
			}
			if volumeMessage == nil {
				continue
			}

			ioErr, ioCount, quarantined := v.getIoErrorState()
			if quarantined || (ioErr != nil && ioCount >= IoErrorTolerance) {
				// Sustained EIO: stop announcing this replica so the master
				// re-replicates from healthy peers, and mark it read-only
				// so further writes fail fast instead of producing more
				// EIOs. Never physically delete the data — the disk may
				// be transiently bad and this could be the last good
				// copy. The quarantine is sticky: a stray successful read
				// clears the streak counter but must not silently put a
				// known-bad replica back into rotation; recovery is via
				// MarkVolumeWritable.
				if !quarantined {
					glog.Warningf("volume %d quarantined after %d consecutive IO errors: %v",
						v.Id, ioCount, ioErr)
					v.markIoQuarantined()
				}
				quarantinedVolumes++
				v.noWriteLock.Lock()
				v.noWriteOrDelete = true
				v.noWriteLock.Unlock()
				// Skip per-volume size and read-only bookkeeping: a
				// quarantined replica should not be summed into the
				// collection's reported total nor counted in the
				// read-only stats.
				continue
			}

			shouldDeleteVolume := false
			if v.beingWritten() || !v.expired(volumeMessage.Size, s.GetVolumeSizeLimit()) {
				reportHash := reportHashOf(volumeMessage)
				volumeDigest ^= reportHash
				if s.volumeReport.record(volumeMessage, reportHash, reportPass) || sendFullList {
					volumeMessages = append(volumeMessages, volumeMessage)
					scratchMessage = &master_pb.VolumeInformationMessage{}
				}
			} else {
				if v.expiredLongEnough(MAX_TTL_VOLUME_REMOVAL_DELAY) {
					deleteVids = append(deleteVids, v.Id)
					shouldDeleteVolume = true
				} else {
					glog.V(0).Infof("volume %d is expired", v.Id)
				}
			}

			// The totals are rebuilt from scratch every heartbeat, so a volume
			// on its way out is simply not added. Subtracting it took the
			// surviving volumes' sizes down with it, and an entry here is also
			// what says the collection is still on this server.
			if !shouldDeleteVolume {
				collectionVolumeSize[v.Collection] += int64(volumeMessage.Size)
				collectionVolumeDeletedBytes[v.Collection] += int64(volumeMessage.DeletedByteCount)

				counts, exist := collectionVolumeReadOnlyCount[v.Collection]
				if !exist {
					counts = map[string]int{
						stats.IsReadOnly:       0,
						stats.NoWriteOrDelete:  0,
						stats.NoWriteCanDelete: 0,
						stats.IsDiskSpaceLow:   0,
					}
					collectionVolumeReadOnlyCount[v.Collection] = counts
				}
				if readOnly, noWriteOrDelete, noWriteCanDelete, diskSpaceLow := v.ReadOnlyReasons(); readOnly {
					counts[stats.IsReadOnly] += 1
					if noWriteOrDelete {
						counts[stats.NoWriteOrDelete] += 1
					}
					if noWriteCanDelete {
						counts[stats.NoWriteCanDelete] += 1
					}
					if diskSpaceLow {
						counts[stats.IsDiskSpaceLow] += 1
					}
				}
			}
		}
		location.volumesLock.RUnlock()
		if location.writeStalled.Swap(writeStalled) != writeStalled {
			glog.Warningf("disk %s stalled (a write running for over %v): %t", location.Directory, stalledWriteTime, writeStalled)
		}

		if len(deleteVids) > 0 {
			// delete expired volumes.
			location.volumesLock.Lock()
			for _, vid := range deleteVids {
				deleted, err := location.deleteExpiredVolumeById(vid, s.GetVolumeSizeLimit())
				if err == nil {
					if deleted {
						glog.V(0).Infof("volume %d is deleted", vid)
					}
				} else {
					glog.Warningf("delete volume %d: %v", vid, err)
				}
			}
			location.volumesLock.Unlock()
		}
	}

	// delete expired ec volumes
	ecVolumeMessages, deletedEcVolumes := s.deleteExpiredEcVolumes()

	var uuidList []string
	for _, loc := range s.Locations {
		uuidList = append(uuidList, loc.DirectoryUuid)
	}
	var diskTags []*master_pb.DiskTag
	for diskID, loc := range s.Locations {
		diskTags = append(diskTags, &master_pb.DiskTag{
			DiskId:         uint32(diskID),
			Tags:           append([]string(nil), loc.Tags...),
			Type:           string(loc.DiskType),
			TotalBytes:     diskTotalBytesByID[diskID],
			FreeBytes:      diskFreeBytesByID[diskID],
			MaxVolumeCount: int64(diskMaxByID[diskID]),
			WriteStalled:   loc.writeStalled.Load(),
		})
	}

	for col, size := range collectionVolumeSize {
		stats.VolumeServerDiskSizeGauge.WithLabelValues(col, "normal").Set(float64(size))
	}

	for col, deletedBytes := range collectionVolumeDeletedBytes {
		stats.VolumeServerDiskSizeGauge.WithLabelValues(col, "deleted_bytes").Set(float64(deletedBytes))
	}

	for col, types := range collectionVolumeReadOnlyCount {
		for t, count := range types {
			stats.VolumeServerReadOnlyVolumeGauge.WithLabelValues(col, t).Set(float64(count))
		}
	}

	// collectionVolumeReadOnlyCount has an entry for every collection that kept
	// a volume through this pass, including the ones counting zero read-only
	// volumes.
	for col := range s.reportedCollections {
		if _, stillHere := collectionVolumeReadOnlyCount[col]; !stillHere {
			stats.DeleteVolumeServerCollectionMetrics(col)
		}
	}
	s.reportedCollections = make(map[string]struct{}, len(collectionVolumeReadOnlyCount))
	for col := range collectionVolumeReadOnlyCount {
		s.reportedCollections[col] = struct{}{}
	}

	departedVolumes := s.volumeReport.commit(reportPass, reportGeneration, sendFullList)

	// has_no_volumes says the server holds nothing, so it may only be derived
	// from a full list. Deriving it from a changed-only heartbeat would make a
	// quiet one read as an empty server and drop every volume on it.
	heartbeatVolumes, changedVolumes := volumeMessages, []*master_pb.VolumeInformationMessage(nil)
	hasNoVolumes := len(volumeMessages) == 0
	if !sendFullList {
		heartbeatVolumes, changedVolumes = nil, volumeMessages
		hasNoVolumes = false
	}

	// The state rides along on every heartbeat, not only when it changes: the
	// first heartbeat to a master that just took the lead is how that master
	// learns this server is in maintenance mode.
	var state *volume_server_pb.VolumeServerState
	if s.State != nil {
		state = s.State.Proto()
	}

	quarantinedEcShards := 0
	for _, location := range s.Locations {
		location.ecVolumesLock.RLock()
		for _, ev := range location.ecVolumes {
			if _, _, quarantined := ev.GetIoErrorState(); quarantined {
				quarantinedEcShards += len(ev.Shards)
			}
		}
		location.ecVolumesLock.RUnlock()
	}
	stats.VolumeServerIoQuarantineGauge.WithLabelValues("volume").Set(float64(quarantinedVolumes))
	stats.VolumeServerIoQuarantineGauge.WithLabelValues("ec_shard").Set(float64(quarantinedEcShards))

	return &master_pb.Heartbeat{
		Ip:                 s.Ip,
		Port:               uint32(s.Port),
		GrpcPort:           uint32(s.GrpcPort),
		PublicUrl:          s.PublicUrl,
		Id:                 s.Id,
		MaxVolumeCounts:    maxVolumeCounts,
		DiskTotalBytes:     diskTotalBytes,
		DiskFreeBytes:      diskFreeBytes,
		MaxFileKey:         NeedleIdToUint64(maxFileKey),
		DataCenter:         s.dataCenter,
		Rack:               s.rack,
		Volumes:            heartbeatVolumes,
		ChangedVolumes:     changedVolumes,
		DeletedVolumes:     departedVolumes,
		VolumeDigest:       &volumeDigest,
		DeletedEcShards:    deletedEcVolumes,
		HasNoVolumes:       hasNoVolumes,
		HasNoEcShards:      len(ecVolumeMessages) == 0,
		LocationUuids:      uuidList,
		DiskTags:           diskTags,
		State:              state,
		MaxVolumeIdSeen:    uint32(s.MaxVolumeIdSeen()),
		LastSeenTopologyId: s.LastSeenTopologyId(),
	}

}

// reportHashOf digests a volume exactly as the master will digest what it
// stores for that volume, by running the master's own hash over the same
// conversion the master applies to the message.
func reportHashOf(m *master_pb.VolumeInformationMessage) uint64 {
	vi, err := NewVolumeInfo(m)
	if err != nil {
		glog.Warningf("volume %d: cannot digest heartbeat report: %v", m.Id, err)
		return 0
	}
	return vi.ReportHash()
}

// ResetVolumeReporting forgets what the master was told, so the next heartbeat
// carries the whole list. Called when a connection is established, since a
// reconnect may reach a master that knows nothing about this server. That list
// is read from the volumes: a status kept from before the connection misses
// the writes that landed while no master heard from this server, and a new
// leader checks the file ids of a server's first report against what other
// masters recorded.
func (s *Store) ResetVolumeReporting() {
	s.volumeReport.reset()
	for _, location := range s.Locations {
		location.volumesLock.RLock()
		for _, v := range location.volumes {
			v.forgetStatus()
			// so that a volume that hangs is the only one waited for
			v.refreshSnapshot()
		}
		location.volumesLock.RUnlock()
	}
}

// AcceptVolumeChanges records that the master compares digests, so heartbeats
// may carry only what changed.
func (s *Store) AcceptVolumeChanges() {
	s.volumeReport.acceptDeltas()
}

// RequestFullVolumeList makes the next heartbeat carry the whole list.
func (s *Store) RequestFullVolumeList() {
	s.volumeReport.requestFullList()
}

func (s *Store) deleteExpiredEcVolumes() (ecShards, deleted []*master_pb.VolumeEcShardInformationMessage) {
	for diskId, location := range s.Locations {
		if location.isDiskUnavailable.Load() {
			continue
		}

		// Collect ecVolume to be deleted
		var toDeleteEvs []*erasure_coding.EcVolume
		var ioQuarantinedEvs []*erasure_coding.EcVolume
		location.ecVolumesLock.RLock()
		for _, ev := range location.ecVolumes {
			if ev.IsTimeToDestroy() {
				toDeleteEvs = append(toDeleteEvs, ev)
			} else if ioErr, ioCount, quarantined := ev.GetIoErrorState(); quarantined || (ioErr != nil && ioCount >= IoErrorTolerance) {
				ioQuarantinedEvs = append(ioQuarantinedEvs, ev)
			} else {
				messages := ev.ToVolumeEcShardInformationMessage(uint32(diskId))
				ecShards = append(ecShards, messages...)
			}
		}
		location.ecVolumesLock.RUnlock()

		// Delete expired volumes
		for _, ev := range toDeleteEvs {
			location.ecVolumesLock.RLock()
			messages := ev.ToVolumeEcShardInformationMessage(uint32(diskId))
			location.ecVolumesLock.RUnlock()
			// deleteEcVolumeById has its own lock
			err := location.deleteEcVolumeById(ev.VolumeId)
			if err != nil {
				ecShards = append(ecShards, messages...)
				glog.Errorf("delete EcVolume err %d: %v", ev.VolumeId, err)
				continue
			}
			// No need for additional lock here since we only need the messages
			// from volumes that were already collected
			deleted = append(deleted, messages...)
		}

		// Quarantine EC volumes on faulty media: keep them in memory (so
		// healthz can observe the quarantine state and an operator can
		// recover) but stop reporting them so the master re-replicates
		// from healthy peers. Mirrors the regular volume quarantine. The
		// shards go out as deleted once, so the master drops them now rather
		// than at the next full EC heartbeat.
		for _, ev := range ioQuarantinedEvs {
			ioErr, ioCount, quarantined := ev.GetIoErrorState()
			if !quarantined {
				ev.MarkIoQuarantined()
				glog.Warningf("ec volume %d quarantined after %d consecutive IO errors: %v",
					ev.VolumeId, ioCount, ioErr)
				location.ecVolumesLock.RLock()
				deleted = append(deleted, ev.ToVolumeEcShardInformationMessage(uint32(diskId))...)
				location.ecVolumesLock.RUnlock()
			}
		}
	}
	return
}

func (s *Store) SetStopping() {
	s.isStopping.Store(true)
	for _, location := range s.Locations {
		location.SetStopping()
	}
}

func (s *Store) IsStopping() bool {
	return s.isStopping.Load()
}

// HasIoQuarantine reports whether any local volume or EC shard is currently
// quarantined due to sustained storage-media EIO. Used by /healthz so a
// load balancer can drain a server whose underlying media is faulty.
func (s *Store) HasIoQuarantine() bool {
	for _, location := range s.Locations {
		location.volumesLock.RLock()
		for _, v := range location.volumes {
			if _, _, quarantined := v.getIoErrorState(); quarantined {
				location.volumesLock.RUnlock()
				return true
			}
		}
		location.volumesLock.RUnlock()
		location.ecVolumesLock.RLock()
		for _, ev := range location.ecVolumes {
			if _, _, quarantined := ev.GetIoErrorState(); quarantined {
				location.ecVolumesLock.RUnlock()
				return true
			}
		}
		location.ecVolumesLock.RUnlock()
	}
	return false
}

func (s *Store) LoadNewVolumes() {
	for diskId, location := range s.Locations {
		location.loadExistingVolumesWithId(s.NeedleMapKind, 0, uint32(diskId))
	}
}

// SetVolumeLoadGuard installs the server-side hook every location consults
// before loading a volume from disk, so a reload cannot register or clean
// files out from under an in-flight VolumeCopy.
func (s *Store) SetVolumeLoadGuard(guard func(vid needle.VolumeId) (release func(), skip bool)) {
	for _, location := range s.Locations {
		location.loadGuard = guard
	}
}

func (s *Store) Close() {
	for _, location := range s.Locations {
		location.Close()
	}
}

func (s *Store) WriteVolumeNeedle(i needle.VolumeId, n *needle.Needle, checkCookie bool, fsync bool) (isUnchanged bool, err error) {
	if v := s.findVolume(i); v != nil {
		return s.WriteNeedle(v, n, checkCookie, fsync)
	}
	glog.V(0).Infoln("volume", i, "not found!")
	err = fmt.Errorf("volume %d not found on %s:%d", i, s.Ip, s.Port)
	return
}

// WriteNeedle writes to v itself, and fails if v no longer serves its id: it
// was unmounted, or a copy on another disk is now found first.
func (s *Store) WriteNeedle(v *Volume, n *needle.Needle, checkCookie bool, fsync bool) (isUnchanged bool, err error) {
	if err = v.CheckWritable(); err != nil {
		return
	}
	if s.findVolume(v.Id) != v {
		return false, fmt.Errorf("volume %d was replaced during the write", v.Id)
	}
	_, _, isUnchanged, err = v.writeNeedle2(n, checkCookie, fsync, s.isStopping.Load())
	return
}

func (s *Store) DeleteVolumeNeedle(i needle.VolumeId, n *needle.Needle, fsync bool) (Size, error) {
	return s.DeleteVolumeNeedleAppendedBy(i, n, 0, fsync)
}

// DeleteVolumeNeedleAppendedBy keeps a needle appended after appendedByNs,
// unless that is zero.
func (s *Store) DeleteVolumeNeedleAppendedBy(i needle.VolumeId, n *needle.Needle, appendedByNs uint64, fsync bool) (Size, error) {
	if v := s.findVolume(i); v != nil {
		v.noWriteLock.RLock()
		noWriteOrDelete := v.noWriteOrDelete
		v.noWriteLock.RUnlock()
		if noWriteOrDelete {
			return 0, fmt.Errorf("volume %d is read only", i)
		}
		var size Size
		var err error
		if appendedByNs > 0 {
			size, err = v.syncDeleteAppendedBy(n, appendedByNs, fsync)
		} else {
			size, err = v.deleteNeedle2(n, fsync)
		}
		if err == nil || !v.closed.Load() {
			return size, err
		}
	}
	return 0, fmt.Errorf("volume %d not found on %s:%d", i, s.Ip, s.Port)
}

func (s *Store) ReadVolumeNeedle(i needle.VolumeId, n *needle.Needle, readOption *ReadOption, onReadSizeFn func(size Size)) (int, error) {
	if v := s.findVolume(i); v != nil {
		return v.readNeedle(n, readOption, onReadSizeFn)
	}
	return 0, fmt.Errorf("volume %d not found", i)
}

func (s *Store) ReadVolumeNeedleMetaAt(i needle.VolumeId, n *needle.Needle, offset int64, size int32) error {
	if v := s.findVolume(i); v != nil {
		return v.readNeedleMetaAt(n, offset, size)
	}
	return fmt.Errorf("volume %d not found", i)
}

func (s *Store) ReadVolumeNeedleDataInto(i needle.VolumeId, n *needle.Needle, readOption *ReadOption, writer io.Writer, offset int64, size int64) error {
	if v := s.findVolume(i); v != nil {
		return v.readNeedleDataInto(n, readOption, writer, offset, size)
	}
	return fmt.Errorf("volume %d not found", i)
}
func (s *Store) GetVolume(i needle.VolumeId) *Volume {
	return s.findVolume(i)
}

func (s *Store) HasVolume(i needle.VolumeId) bool {
	v := s.findVolume(i)
	return v != nil
}

func (s *Store) MarkVolumeReadonly(i needle.VolumeId, canDelete bool, persist bool) error {
	v := s.findVolume(i)
	if v == nil {
		return fmt.Errorf("volume %d not found", i)
	}
	// Wait for in-flight appends so a mark acked mid-write cannot race an
	// encode that reads the index and deletes the replica the write lands on.
	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()
	if canDelete && !v.HasRemoteFile() {
		// deletes append tombstones to .idx, which a readonly boot opened
		// O_RDONLY; remote volumes already delete through a RDWR idx
		if err := v.reopenIdxForWriteLocked(); err != nil {
			return fmt.Errorf("volume %d reopen idx for write: %v", i, err)
		}
	}
	v.noWriteLock.Lock()
	if v.writesStopped {
		v.noWriteLock.Unlock()
		return fmt.Errorf("volume %d is %w", i, ErrVolumeBeingReplaced)
	}
	prevReadOnlyByCheck := v.readOnlyByCheck
	v.readOnlyByCheck = false
	if canDelete && !persist && v.noWriteOrDelete {
		// a transient canDelete mark (the master's quarantine) must not
		// relax a strict freeze, such as an encode's, that it raced
		v.noWriteLock.Unlock()
		return nil
	}
	prevNoWriteOrDelete := v.noWriteOrDelete
	prevNoWriteCanDelete := v.noWriteCanDelete
	v.noWriteOrDelete = !canDelete
	if canDelete {
		v.noWriteCanDelete = true
	} else if !v.HasRemoteFile() {
		// downgrading a canDelete mark; remote volumes keep their derived flag
		v.noWriteCanDelete = false
	}
	if persist {
		if err := v.PersistReadOnly(true, canDelete); err != nil {
			// A pre-commit failure leaves the old .vif intact, so roll
			// back the in-memory flags. A NotCrashDurableError means the
			// rename already committed; keep flags aligned with the file.
			var ndErr *volume_info.NotCrashDurableError
			if !errors.As(err, &ndErr) {
				v.noWriteOrDelete = prevNoWriteOrDelete
				v.noWriteCanDelete = prevNoWriteCanDelete
				v.readOnlyByCheck = prevReadOnlyByCheck
			}
			v.noWriteLock.Unlock()
			return fmt.Errorf("volume %d persist read-only: %w", i, err)
		}
	}
	v.noWriteLock.Unlock()
	return nil
}

var ErrVolumeStrictReadOnly = fmt.Errorf("volume is read-only and refuses deletes")

// MarkVolumeWritable lifts the read-only mark. With onlyCanDelete a mark that
// refuses deletes too stays, and ErrVolumeStrictReadOnly reports it.
func (s *Store) MarkVolumeWritable(i needle.VolumeId, onlyCanDelete bool) error {
	v := s.findVolume(i)
	if v == nil {
		return fmt.Errorf("volume %d not found", i)
	}
	if err := v.UnavailableError(); err != nil {
		return fmt.Errorf("volume %d cannot be marked writable: %w", i, err)
	}
	// If the volume booted with .vif ReadOnly=true, .idx is opened O_RDONLY
	// and v.nm is a SortedFileNeedleMap that rejects Put. Swap to writable
	// form before flipping the flag so the next write doesn't race past a
	// stale read-only handle.
	if err := v.reopenIdxForWrite(); err != nil {
		return fmt.Errorf("volume %d reopen idx for write: %v", i, err)
	}
	v.noWriteLock.Lock()
	if v.ioUnavailable {
		v.noWriteLock.Unlock()
		return fmt.Errorf("volume %d cannot be marked writable: %w", i, v.UnavailableError())
	}
	if v.writesStopped {
		v.noWriteLock.Unlock()
		return fmt.Errorf("volume %d is %w", i, ErrVolumeBeingReplaced)
	}
	if onlyCanDelete && v.noWriteOrDelete {
		v.noWriteLock.Unlock()
		return ErrVolumeStrictReadOnly
	}
	prevNoWriteOrDelete := v.noWriteOrDelete
	prevNoWriteCanDelete := v.noWriteCanDelete
	v.noWriteOrDelete = false
	// A remote-tiered volume keeps the delete-only mode load() derives: its
	// .dat cannot take appends, so "writable" resolves to can-delete rather
	// than advertising writable with no local data file.
	v.noWriteCanDelete = v.HasRemoteFile()
	persistErr := v.PersistReadOnly(false, false)
	if persistErr != nil {
		var ndErr *volume_info.NotCrashDurableError
		if !errors.As(persistErr, &ndErr) {
			// Pre-commit failure: the old .vif is intact, so roll back
			// the in-memory flags and return early.
			v.noWriteOrDelete = prevNoWriteOrDelete
			v.noWriteCanDelete = prevNoWriteCanDelete
			v.noWriteLock.Unlock()
			return fmt.Errorf("volume %d persist writable: %w", i, persistErr)
		}
		// Post-rename durability failure: the file already holds the new
		// mode. Wrap the error but continue with post-commit work so the
		// volume is usable in memory even though the rename may not
		// survive a crash.
		persistErr = fmt.Errorf("volume %d persist writable: %w", i, persistErr)
	}
	v.readOnlyByCheck = false
	v.noWriteLock.Unlock()
	// Clear the EIO streak and the sticky quarantine flag so the next
	// CollectHeartbeat can announce the volume again. If the disk is
	// still bad, the next failed op will re-arm the streak.
	v.resetIoErrorState()
	return persistErr
}

// MountVolume loads a volume and announces it after all optional validators
// succeed. A validator failure unloads the volume before returning the error,
// so an invalid newly copied replica is never announced to the master.
func (s *Store) MountVolume(i needle.VolumeId, collection *string, validators ...func(*Volume) error) error {
	return s.mountVolume(s.Locations, i, collection, false, nil, validators...)
}

// MountVolumeClaimed mounts a volume whose copy guard the caller already
// holds, so the load guard does not skip the owner's own load.
func (s *Store) MountVolumeClaimed(i needle.VolumeId, collection *string, validators ...func(*Volume) error) error {
	return s.mountVolume(s.Locations, i, collection, true, nil, validators...)
}

// MountVolumeAt is MountVolumeClaimed for the files on one disk: another may
// hold older files of the volume. It runs prepare before the volume can be
// found.
func (s *Store) MountVolumeAt(location *DiskLocation, i needle.VolumeId, collection *string, prepare func(*Volume), validators ...func(*Volume) error) error {
	return s.mountVolume([]*DiskLocation{location}, i, collection, true, []func(*Volume){prepare}, validators...)
}

func (s *Store) mountVolume(locations []*DiskLocation, i needle.VolumeId, collection *string, ownLoad bool, prepare []func(*Volume), validators ...func(*Volume) error) error {
	for diskId, location := range s.Locations {
		if !slices.Contains(locations, location) {
			continue
		}
		if found := location.LoadVolume(uint32(diskId), i, s.NeedleMapKind, collection, ownLoad, prepare...); found == true {
			glog.V(0).Infof("mount volume %d", i)
			v, mounted := location.FindVolume(i)
			if !mounted {
				return fmt.Errorf("volume %d was deleted while it was being mounted", i)
			}
			for _, validator := range validators {
				if validator == nil {
					continue
				}
				if err := validator(v); err != nil {
					if unloadErr := location.UnloadVolume(i); unloadErr != nil {
						return fmt.Errorf("%w; failed to unload volume %d after validation error: %v", err, i, unloadErr)
					}
					return err
				}
			}
			s.announceVolume(v)
			s.UpdateMaxVolumeIdSeen(i)
			return nil
		}
	}

	return fmt.Errorf("volume %d not found on disk", i)
}

func (s *Store) announceVolume(v *Volume) {
	readOnly, readOnlyCanDelete := v.reportedReadOnly()
	s.NewVolumesChan <- &master_pb.VolumeShortInformationMessage{
		Id:                uint32(v.Id),
		Collection:        v.Collection,
		ReplicaPlacement:  uint32(v.ReplicaPlacement.Byte()),
		Version:           uint32(v.Version()),
		Ttl:               v.Ttl.ToUint32(),
		DiskType:          string(v.location.DiskType),
		DiskId:            v.diskId,
		ReadOnly:          readOnly,
		ReadOnlyCanDelete: readOnlyCanDelete,
	}
}

// ResumeVolumeWrites resumes a volume that was mounted with its writes stopped,
// and so announced as read-only. One deleted since then is not announced again.
func (s *Store) ResumeVolumeWrites(v *Volume) {
	v.ResumeWrites()
	if mounted, _ := v.location.FindVolume(v.Id); mounted == v {
		s.announceVolume(v)
	}
}

// DropUnreportedVolumes drops queued announcements of volumes that the full
// heartbeat leaves out: removed since, on an unavailable disk, closed or without
// its .dat, expired, or quarantined. A removal is queued once the volume is
// gone, so the master hears of it after the announcement of a volume that is
// still here.
func (s *Store) DropUnreportedVolumes(announced []*master_pb.VolumeShortInformationMessage) []*master_pb.VolumeShortInformationMessage {
	return slices.DeleteFunc(announced, func(m *master_pb.VolumeShortInformationMessage) bool {
		location := s.Locations[m.DiskId]
		v, found := location.FindVolume(needle.VolumeId(m.Id))
		if !found || location.isDiskUnavailable.Load() {
			return true
		}
		_, reported := v.ToVolumeInformationMessage(nil)
		if reported == nil || (!v.beingWritten() && v.expired(reported.Size, s.GetVolumeSizeLimit())) {
			return true
		}
		ioErr, ioCount, quarantined := v.getIoErrorState()
		return quarantined || (ioErr != nil && ioCount >= IoErrorTolerance)
	})
}

// UnmountVolume unloads every copy of the volume, or only the given ones.
func (s *Store) UnmountVolume(i needle.VolumeId, only ...*Volume) error {
	// A volume id can be mounted on more than one disk of this server (e.g. a stale
	// twin re-attached after a disk repair, since NewStore has no cross-disk
	// duplicate guard). Unmount every copy, not just the first match, so a stale
	// twin cannot survive and re-register as the volume's content. A no-op unmount
	// (no copy present) is not an error, matching the prior behavior.
	var errs []error
	for _, location := range s.Locations {
		v, found := location.FindVolume(i)
		if !found || (len(only) > 0 && !slices.Contains(only, v)) {
			continue
		}
		readOnly, readOnlyCanDelete := v.reportedReadOnly()
		message := master_pb.VolumeShortInformationMessage{
			Id:                uint32(v.Id),
			Collection:        v.Collection,
			ReplicaPlacement:  uint32(v.ReplicaPlacement.Byte()),
			Version:           uint32(v.Version()),
			Ttl:               v.Ttl.ToUint32(),
			DiskType:          string(location.DiskType),
			DiskId:            v.diskId,
			ReadOnly:          readOnly,
			ReadOnlyCanDelete: readOnlyCanDelete,
		}
		if err := location.UnloadVolume(i); err != nil {
			if err == ErrVolumeNotFound {
				continue
			}
			// Keep going so the other copies are still unmounted; surface the
			// failure so a copy left mounted is not reported as success.
			glog.Errorf("UnmountVolume %d on %s: %v", i, location.Directory, err)
			errs = append(errs, err)
			continue
		}
		glog.V(0).Infof("UnmountVolume %d disk_id:%d", i, v.diskId)
		s.DeletedVolumesChan <- &message
	}
	return errors.Join(errs...)
}

// ConsolidateVolumeIndex returns a volume's index to the configured -dir.idx
// directory when it is currently co-located with the data. A decode/reconstruct
// leaves the rebuilt .idx next to the .dat so the on-demand mount can find the
// volume while the old EC .ecx still coexists in the index directory; once the
// shards are gone this puts the index back on its own tier. It is a no-op when
// no separate index directory is configured or the index is already there.
//
// The relocation happens in place under the volume lock (see RelocateIndexTo),
// so the volume never leaves the mounted set and a concurrent read blocks
// briefly rather than failing.
func (s *Store) ConsolidateVolumeIndex(i needle.VolumeId) error {
	for _, location := range s.Locations {
		if v, found := location.FindVolume(i); found {
			if location.IdxDirectory == location.Directory {
				return nil
			}
			return v.RelocateIndexTo(location.IdxDirectory)
		}
	}
	return fmt.Errorf("volume %d not found on disk", i)
}

// RenameOrCopyFile moves src to dst, falling back to a copy when the two sit on
// different filesystems (os.Rename returns EXDEV across the data and -dir.idx
// disks, the separate media the flag exists to use).
func RenameOrCopyFile(src, dst string) error {
	if err := os.Rename(src, dst); err == nil {
		return nil
	} else if !errors.Is(err, syscall.EXDEV) {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	// Copy under a temp name so a crash never leaves a partial dst, which the
	// loader would prefer over the complete src. Any failure also drops an
	// older dst, so only src remains and two divergent copies never coexist.
	tmp := dst + ".tmp"
	fail := func(err error) error {
		os.Remove(tmp)
		if rmErr := os.Remove(dst); rmErr != nil && !os.IsNotExist(rmErr) {
			return errors.Join(err, rmErr)
		}
		return err
	}
	out, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return fail(err)
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return fail(err)
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return fail(err)
	}
	if err := out.Close(); err != nil {
		return fail(err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		return fail(err)
	}
	if err := util.FsyncDir(filepath.Dir(dst)); err != nil {
		return fail(err)
	}
	if err := os.Remove(src); err != nil {
		return fail(err)
	}
	return nil
}

func (s *Store) DeleteVolume(i needle.VolumeId, onlyEmpty bool, onlyGarbage bool, keepRemoteData bool) error {
	// Delete every copy of the volume id across disks, not just the first match, so
	// a stale twin (e.g. a re-attached disk; NewStore has no cross-disk duplicate
	// guard) cannot survive a delete and re-register as the volume's content.
	if onlyEmpty || onlyGarbage {
		return s.deleteVolumeGuarded(i, onlyEmpty, onlyGarbage, keepRemoteData)
	}
	deletedAny := false
	var errs []error
	for _, location := range s.Locations {
		v, found := location.FindVolume(i)
		if !found {
			continue
		}
		readOnly, readOnlyCanDelete := v.reportedReadOnly()
		message := master_pb.VolumeShortInformationMessage{
			Id:                uint32(v.Id),
			Collection:        v.Collection,
			ReplicaPlacement:  uint32(v.ReplicaPlacement.Byte()),
			Version:           uint32(v.Version()),
			Ttl:               v.Ttl.ToUint32(),
			DiskType:          string(location.DiskType),
			DiskId:            v.diskId,
			ReadOnly:          readOnly,
			ReadOnlyCanDelete: readOnlyCanDelete,
		}
		err := location.DeleteVolume(i, onlyEmpty, onlyGarbage, keepRemoteData)
		if err == nil {
			glog.V(0).Infof("DeleteVolume %d disk_id:%d", i, v.diskId)
			s.DeletedVolumesChan <- &message
			deletedAny = true
		} else if err == ErrVolumeNotFound {
			continue
		} else if err == ErrVolumeNotEmpty {
			// onlyEmpty: a non-empty copy aborts the delete rather than leaving a
			// partial result across disks.
			return fmt.Errorf("DeleteVolume %d: %w", i, err)
		} else {
			// A real failure on one disk must not be masked by another copy's
			// success: a stale copy left on the failing disk would re-register.
			glog.Errorf("DeleteVolume %d: %v", i, err)
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("DeleteVolume %d failed on some disks: %w", i, errors.Join(errs...))
	}
	// Also with a loaded copy deleted: another disk can have the source of EC
	// shards beside them.
	for _, location := range s.Locations {
		deleted, err := location.deleteSourceOfEcShards(i)
		if err != nil {
			return fmt.Errorf("DeleteVolume %d: %w", i, err)
		}
		deletedAny = deletedAny || deleted
	}
	if !deletedAny {
		return fmt.Errorf("delete volume %d not found on disk: %w", i, ErrVolumeNotFound)
	}
	return nil
}

// deleteVolumeGuarded removes a volume only when every duplicate copy passes
// the emptiness guards. Each copy's locks are held across validation and
// removal, so a write or mount cannot slip between the check on one copy and
// the destroy of another and leave a partial delete.
func (s *Store) deleteVolumeGuarded(i needle.VolumeId, onlyEmpty bool, onlyGarbage bool, keepRemoteData bool) error {
	var lockedLocations []*DiskLocation
	var lockedVolumes []*Volume
	unlockAll := func() {
		for _, v := range lockedVolumes {
			v.dataFileAccessLock.Unlock()
			v.dataFileSyncLock.Unlock()
		}
		for _, location := range lockedLocations {
			location.volumesLock.Unlock()
		}
		lockedVolumes, lockedLocations = nil, nil
	}
	defer unlockAll()
	for _, location := range s.Locations {
		location.volumesLock.Lock()
		if v, ok := location.volumes[i]; ok {
			v.dataFileSyncLock.Lock()
			v.dataFileAccessLock.Lock()
			lockedLocations = append(lockedLocations, location)
			lockedVolumes = append(lockedVolumes, v)
		} else {
			location.volumesLock.Unlock()
		}
	}

	for _, v := range lockedVolumes {
		if err := v.checkDeletableLocked(onlyEmpty, onlyGarbage); err != nil {
			return fmt.Errorf("DeleteVolume %d: %w", i, err)
		}
	}

	deletedAny := false
	var errs []error
	var deletedMessages []*master_pb.VolumeShortInformationMessage
	for _, location := range lockedLocations {
		v := location.volumes[i]
		readOnly, readOnlyCanDelete := v.reportedReadOnly()
		message := &master_pb.VolumeShortInformationMessage{
			Id:                uint32(v.Id),
			Collection:        v.Collection,
			ReplicaPlacement:  uint32(v.ReplicaPlacement.Byte()),
			Version:           uint32(v.Version()),
			Ttl:               v.Ttl.ToUint32(),
			DiskType:          string(location.DiskType),
			DiskId:            v.diskId,
			ReadOnly:          readOnly,
			ReadOnlyCanDelete: readOnlyCanDelete,
		}
		if err := v.destroyLocked(onlyEmpty, onlyGarbage, keepRemoteData); err != nil {
			// A real failure on one disk must not be masked by another copy's
			// success: a stale copy left on the failing disk would re-register.
			glog.Errorf("DeleteVolume %d: %v", i, err)
			errs = append(errs, err)
			continue
		}
		delete(location.volumes, i)
		glog.V(0).Infof("DeleteVolume %d disk_id:%d", i, v.diskId)
		deletedMessages = append(deletedMessages, message)
		deletedAny = true
	}
	// Send after the locks are released: a full channel would otherwise block
	// here while the draining heartbeat loop waits on these same locks.
	unlockAll()
	for _, m := range deletedMessages {
		s.DeletedVolumesChan <- m
	}
	if len(errs) > 0 {
		return fmt.Errorf("DeleteVolume %d failed on some disks: %w", i, errors.Join(errs...))
	}
	if !deletedAny {
		return fmt.Errorf("delete volume %d not found on disk: %w", i, ErrVolumeNotFound)
	}
	return nil
}

func (s *Store) ConfigureVolume(i needle.VolumeId, replication string) error {

	rp, err := super_block.NewReplicaPlacementFromString(replication)
	if err != nil {
		return fmt.Errorf("volume %d replication %q: %v", i, replication, err)
	}

	for _, location := range s.Locations {
		fileInfo, found := location.LocateVolume(i)
		if !found {
			continue
		}
		// load, modify, save
		baseFileName := strings.TrimSuffix(fileInfo.Name(), filepath.Ext(fileInfo.Name()))
		vifFile := filepath.Join(location.Directory, baseFileName+".vif")
		volumeInfo, _, _, err := volume_info.MaybeLoadVolumeInfo(vifFile)
		if err != nil {
			return fmt.Errorf("volume %d failed to load vif: %v", i, err)
		}
		volumeInfo.Replication = replication
		err = volume_info.SaveVolumeInfo(vifFile, volumeInfo)
		if err != nil {
			return fmt.Errorf("volume %d failed to save vif: %v", i, err)
		}
		if v := s.GetVolume(i); v != nil {
			return v.UpdateReplicaPlacement(rp)
		}
		return updateDatReplicaPlacement(filepath.Join(location.Directory, baseFileName+".dat"), i, rp)
	}

	return fmt.Errorf("volume %d not found on disk", i)
}

// updateDatReplicaPlacement rewrites the replica placement in a .dat header
// for a volume that is not mounted; a mounted volume goes through
// UpdateReplicaPlacement so the change lands under its data-file locks.
func updateDatReplicaPlacement(datFileName string, vid needle.VolumeId, rp *super_block.ReplicaPlacement) error {
	f, err := os.OpenFile(datFileName, os.O_RDWR, 0644)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // remote-only volume: the .vif carries the placement
		}
		return fmt.Errorf("volume %d failed to open %s: %v", vid, datFileName, err)
	}
	defer f.Close()
	datBackend := backend.NewDiskFile(f)
	superBlock, err := super_block.ReadSuperBlock(datBackend)
	if err != nil {
		return fmt.Errorf("volume %d failed to parse superblock: %v", vid, err)
	}
	superBlock.ReplicaPlacement = rp
	if _, err := datBackend.WriteAt(superBlock.Bytes(), 0); err != nil {
		return fmt.Errorf("volume %d failed to write superblock: %v", vid, err)
	}
	if err := datBackend.Sync(); err != nil {
		return fmt.Errorf("volume %d failed to sync superblock: %v", vid, err)
	}
	return nil
}

func (s *Store) SetVolumeSizeLimit(x uint64) {
	s.volumeSizeLimit.Store(x)
}

func (s *Store) GetVolumeSizeLimit() uint64 {
	return s.volumeSizeLimit.Load()
}

// SetSyncBatchOption applies the durable-write batch window to every disk.
// It runs at startup, before any volume takes a write.
func (s *Store) SetSyncBatchOption(syncBatch SyncBatchOption) {
	for _, location := range s.Locations {
		location.syncBatch = syncBatch
	}
}

func (s *Store) SetPreallocate(x bool) {
	s.preallocate.Store(x)
}

func (s *Store) GetPreallocate() bool {
	return s.preallocate.Load()
}

// diskStatusOf reads the usage of the disk holding a directory. It is a
// variable so a test can stand in for a disk that is full or near its floor.
var diskStatusOf = stats.NewDiskStatus

// createVolumeFilePreallocates reports whether CreateVolumeFile reserves the
// requested size on this platform. It is a variable so a test can exercise
// the guard off Linux.
var createVolumeFilePreallocates = backend.PreallocateSupported

func (s *Store) MaybeAdjustVolumeMax() (hasChanges bool) {
	volumeSizeLimit := s.GetVolumeSizeLimit()
	if volumeSizeLimit == 0 {
		return
	}
	var newMaxVolumeCount int32
	for _, diskLocation := range s.Locations {
		if diskLocation.OriginalMaxVolumeCount == 0 {
			currentMaxVolumeCount := atomic.LoadInt32(&diskLocation.MaxVolumeCount)
			diskStatus := diskStatusOf(diskLocation.Directory)
			unusedSpace := diskLocation.UnUsedSpace(volumeSizeLimit)
			// Free space under -volume.minFreeSpace is not available for new volumes.
			unclaimedSpaces := int64(diskLocation.MinFreeSpace.AvailableSpace(diskStatus.Free, diskStatus.All)) - int64(unusedSpace)
			volCount := diskLocation.VolumesLen()
			ecShardCount := diskLocation.EcShardCount()
			maxVolumeCount := int32(volCount) + int32((ecShardCount+erasure_coding.DataShardsCount-1)/erasure_coding.DataShardsCount)
			// One slot per full volume that fits in the unclaimed space.
			// A "- 1" here used to zero the count when the disk had room for
			// exactly one volume (free between 1x and 2x the limit), stranding
			// auto-sized disks at maxVolumeCount 0 with no writable volume.
			if unclaimedSpaces > 0 {
				maxVolumeCount += int32(uint64(unclaimedSpaces) / volumeSizeLimit)
			}
			// An auto-sized disk with free space always hosts at least one volume.
			if maxVolumeCount < 1 {
				maxVolumeCount = 1
			}
			newMaxVolumeCount = newMaxVolumeCount + maxVolumeCount
			atomic.StoreInt32(&diskLocation.MaxVolumeCount, maxVolumeCount)
			glog.V(4).Infof("disk %s max %d unclaimedSpace:%dMB, unused:%dMB volumeSizeLimit:%dMB",
				diskLocation.Directory, maxVolumeCount, unclaimedSpaces/1024/1024, unusedSpace/1024/1024, volumeSizeLimit/1024/1024)
			hasChanges = hasChanges || currentMaxVolumeCount != atomic.LoadInt32(&diskLocation.MaxVolumeCount)
		} else {
			newMaxVolumeCount = newMaxVolumeCount + diskLocation.OriginalMaxVolumeCount
		}
	}
	stats.VolumeServerMaxVolumeCounter.Set(float64(newMaxVolumeCount))
	return
}
