package storage

import (
	"errors"
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
	"github.com/seaweedfs/seaweedfs/weed/util"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

type Volume struct {
	Id                 needle.VolumeId
	dir                string
	dirIdx             string
	Collection         string
	DataBackend        backend.BackendStorageFile
	nm                 NeedleMapper
	tmpNm              TempNeedleMapper
	needleMapKind      NeedleMapKind
	noWriteOrDelete    bool // if readonly, either noWriteOrDelete or noWriteCanDelete
	noWriteCanDelete   bool // if readonly, either noWriteOrDelete or noWriteCanDelete
	writesStopped      bool // between StopWrites and ResumeWrites
	readOnlyByCheck    bool // noWriteOrDelete is set only as the load found the ends of .dat and .idx not to match
	ioUnavailable      bool
	ioUnavailableError string
	noWriteLock        sync.RWMutex
	hasRemoteFile      atomic.Bool // if the volume is tiered: data lives in a remote backend
	datCreated         bool        // the load found no .dat and created it
	closed             atomic.Bool // set by doClose, after which this volume is never loaded again
	MemoryMapMaxSizeMb uint32

	super_block.SuperBlock

	dataFileAccessLock sync.RWMutex
	// Serializes a data-file mutation with the sync that makes it durable:
	// write, delete, lifecycle and compaction paths hold it for their whole
	// critical section, while the fsync itself runs with dataFileAccessLock
	// released so readers of this volume do not wait on it.
	dataFileSyncLock     sync.Mutex
	superBlockAccessLock sync.Mutex
	// statusLock orders a compaction commit's start against status reads, so
	// that while commitStatus is set no read queues behind the commit's
	// exclusive dataFileAccessLock. It also guards known, the last status read
	// from the live volume, which status reads report while a write holds it.
	statusLock      sync.Mutex
	commitStatus    *volumeStatus
	commitFootprint uint64
	known           *statusSnapshot
	knownAt         time.Time
	maxFileKeyRead  types.NeedleId // of the last status read, also when that was dropped
	refreshing      atomic.Bool
	refreshAsked    atomic.Uint64

	// The batch worker exists only once the volume takes a durable write. Most
	// never do -- read-only, remote-tiered, or written without fsync -- and a
	// parked worker costs its goroutine stack plus a 128-slot channel, which a
	// server holding millions of volumes cannot pay for all of them.
	asyncWorkerLock   sync.Mutex
	asyncRequestsChan chan *needle.AsyncRequest
	asyncWorkerClosed bool

	pendingWrites pendingWrites
	// writingSince is when the write, delete or batch that holds
	// dataFileSyncLock began, in unix nanoseconds, and 0 without one.
	writingSince atomic.Int64

	lastModifiedTsSeconds    uint64         // unix time in seconds
	lastAppendAtNs           uint64         // unix time in nanoseconds
	lastWriteAppendAtNs      uint64         // AppendAtNs of the newest write; tombstones don't move it
	lastWriteNeedleKey       types.NeedleId // the write behind the watermark
	lastWriteDeleted         bool           // that write was deleted, so recovery has to rescan
	keepLastModifiedTsOnLoad bool

	lastCompactIndexOffset uint64
	lastCompactRevision    uint16
	ldbTimeout             int64

	isCompactionInProgress atomic.Bool
	unloading              atomic.Bool   // an unload has begun: no new compaction step starts
	loadGeneration         atomic.Uint64 // changes on every load, including a compaction commit
	lastDiskCheckNs        atomic.Int64  // unix time in nanoseconds for phantom volume detection

	// Client reads, kept in memory for picking volumes by read recency: the
	// unix second of the last one, and the second counting started, when the
	// volume was first loaded. A compaction commit reloads but keeps both.
	lastReadAtSecond  atomic.Int64
	readsCountedSince atomic.Int64

	// Serializes tier changes with .vif saves made through Volume methods.
	// Tier moves also take superBlockAccessLock to publish the file list to
	// heartbeats.
	volumeInfoRWLock sync.RWMutex
	volumeInfo       *volume_server_pb.VolumeInfo
	location         *DiskLocation
	diskId           uint32 // ID of this volume's disk in Store.Locations array

	IoErrorTracker
}

func NewVolume(dirname string, dirIdx string, collection string, id needle.VolumeId, needleMapKind NeedleMapKind, replicaPlacement *super_block.ReplicaPlacement, ttl *needle.TTL, preallocate int64, ver needle.Version, memoryMapMaxSizeMb uint32, ldbTimeout int64) (v *Volume, e error) {
	// if replicaPlacement is nil, the superblock will be loaded from disk
	v = &Volume{dir: dirname, dirIdx: dirIdx, Collection: collection, Id: id, MemoryMapMaxSizeMb: memoryMapMaxSizeMb}
	v.SuperBlock = super_block.SuperBlock{ReplicaPlacement: replicaPlacement, Ttl: ttl}
	v.needleMapKind = needleMapKind
	v.ldbTimeout = ldbTimeout
	e = v.load(true, true, needleMapKind, preallocate, ver)
	return
}

func (v *Volume) String() string {
	v.noWriteLock.RLock()
	defer v.noWriteLock.RUnlock()
	return fmt.Sprintf("Id:%v dir:%s dirIdx:%s Collection:%s dataFile:%v nm:%v noWrite:%v canDelete:%v", v.Id, v.dir, v.dirIdx, v.Collection, v.DataBackend, v.nm, v.noWriteOrDelete || v.noWriteCanDelete, v.noWriteCanDelete)
}

func VolumeFileName(dir string, collection string, id int) (fileName string) {
	idString := strconv.Itoa(id)
	if collection == "" {
		fileName = path.Join(dir, idString)
	} else {
		fileName = path.Join(dir, collection+"_"+idString)
	}
	return
}

func (v *Volume) DataFileName() (fileName string) {
	return VolumeFileName(v.dir, v.Collection, int(v.Id))
}

func (v *Volume) IndexFileName() (fileName string) {
	return VolumeFileName(v.dirIdx, v.Collection, int(v.Id))
}

// useIndexBesideData adjusts for existing volumes with .idx together with .dat files
func (v *Volume) useIndexBesideData() {
	if v.dirIdx != v.dir && util.FileExists(v.DataFileName()+".idx") {
		v.dirIdx = v.dir
	}
}

func (v *Volume) FileName(ext string) (fileName string) {
	switch ext {
	case ".idx", ".cpx", ".ldb", ".cpldb", ".rdb":
		return VolumeFileName(v.dirIdx, v.Collection, int(v.Id)) + ext
	}
	// .dat, .cpd, .vif
	return VolumeFileName(v.dir, v.Collection, int(v.Id)) + ext
}

// RelocateIndexTo moves the volume's index to newIdxDir and reopens the volume
// against it in place, without unmounting. It takes the data-file write lock —
// so a concurrent read blocks briefly instead of failing — closes the needle
// map and data backend, moves the .idx (and the derived .sdx best-effort), then
// retargets dirIdx and reloads, mirroring CommitCompact's close-swap-load. A
// decode co-locates the rebuilt index with the data so the on-demand mount can
// find the volume; this returns it to the -dir.idx tier once the EC shards are
// gone. A no-op when the index already lives in newIdxDir. A derived .ldb is
// not moved: the reload rebuilds it in newIdxDir from the .idx.
func (v *Volume) RelocateIndexTo(newIdxDir string) error {
	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()

	if v.dirIdx == newIdxDir {
		return nil
	}
	oldBase := VolumeFileName(v.dirIdx, v.Collection, int(v.Id))
	if _, err := os.Stat(oldBase + ".idx"); err != nil {
		return nil // nothing co-located to move
	}
	newBase := VolumeFileName(newIdxDir, v.Collection, int(v.Id))

	if v.nm != nil {
		_ = v.nm.Sync()
		v.nm.Close()
		v.nm = nil
	}
	if v.DataBackend != nil {
		_ = v.DataBackend.Sync()
		_ = v.DataBackend.Close()
		v.DataBackend = nil
	}

	if err := RenameOrCopyFile(oldBase+".idx", newBase+".idx"); err != nil {
		// Reopen against the old dir so the volume is not left down; surface a
		// failed reopen since it leaves the volume unusable until the next load.
		if reopenErr := v.load(true, false, v.needleMapKind, 0, v.Version()); reopenErr != nil {
			glog.Errorf("relocate volume %d: reopen after failed .idx move: %v", v.Id, reopenErr)
		}
		return fmt.Errorf("relocate index for volume %d: move .idx: %w", v.Id, err)
	}
	// The .sdx is a derived sorted index; move it when present, but a failure is
	// not fatal — drop the stale copy so the reload rebuilds it in the new dir.
	if _, err := os.Stat(oldBase + ".sdx"); err == nil {
		if err := RenameOrCopyFile(oldBase+".sdx", newBase+".sdx"); err != nil {
			glog.Warningf("relocate volume %d: move .sdx: %v (will rebuild)", v.Id, err)
			_ = os.Remove(oldBase + ".sdx")
		}
	}
	v.dirIdx = newIdxDir
	return v.load(true, false, v.needleMapKind, 0, v.Version())
}

func (v *Volume) Version() needle.Version {
	v.superBlockAccessLock.Lock()
	defer v.superBlockAccessLock.Unlock()
	if v.volumeInfo.Version != 0 && v.SuperBlock.Version != needle.Version(v.volumeInfo.Version) {
		v.SuperBlock.Version = needle.Version(v.volumeInfo.Version)
	}
	return v.SuperBlock.Version
}

// UpdateReplicaPlacement records rp in the live volume — the in-memory .vif
// copy and the superblock — and rewrites the .dat header when the data file
// is local. Keeps a mounted volume consistent with the .vif the caller just
// configured on disk, so heartbeats and later compactions report and rewrite
// the same placement.
func (v *Volume) UpdateReplicaPlacement(rp *super_block.ReplicaPlacement) error {
	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()
	v.superBlockAccessLock.Lock()
	defer v.superBlockAccessLock.Unlock()
	v.volumeInfoRWLock.Lock()
	defer v.volumeInfoRWLock.Unlock()

	v.SuperBlock.ReplicaPlacement = rp
	if v.volumeInfo != nil {
		v.volumeInfo.Replication = rp.String()
	}
	diskFile, ok := v.DataBackend.(*backend.DiskFile)
	if !ok {
		return nil // remote-tiered: the .vif carries the placement
	}
	if _, err := diskFile.WriteAt(v.SuperBlock.Bytes(), 0); err != nil {
		return fmt.Errorf("volume %d failed to write superblock: %v", v.Id, err)
	}
	return diskFile.Sync()
}

func (v *Volume) FileStat() (datSize uint64, idxSize uint64, modTime time.Time) {
	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()

	if v.DataBackend == nil {
		return
	}

	datFileSize, modTime, e := v.DataBackend.GetStat()
	if e == nil {
		return uint64(datFileSize), v.nm.IndexFileSize(), modTime
	}
	glog.V(0).Infof("Failed to read file size %s %v", v.DataBackend.Name(), e)
	return // -1 causes integer overflow and the volume to become unwritable.
}

// diskFootprint is the .dat and .idx bytes UnUsedSpace counts against the
// volume, a preallocated .dat in full. While a commit holds the volume it is
// the footprint the commit started from.
func (v *Volume) diskFootprint() uint64 {
	snap, _ := v.snapshot()
	return snap.footprint
}

func (v *Volume) ContentSize() uint64 {
	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()
	if v.nm == nil {
		return 0
	}
	return v.nm.ContentSize()
}

func (v *Volume) doIsEmpty() (bool, error) {
	// check v.DataBackend.GetStat()
	if v.DataBackend == nil {
		return false, fmt.Errorf("v.DataBackend is nil")
	} else {
		datFileSize, _, e := v.DataBackend.GetStat()
		if e != nil {
			glog.V(0).Infof("Failed to read file size %s %v", v.DataBackend.Name(), e)
			return false, fmt.Errorf("v.DataBackend.GetStat(): %v", e)
		}
		if datFileSize > super_block.SuperBlockSize {
			return false, nil
		}
	}
	// check v.nm.ContentSize()
	if v.nm != nil {
		if v.nm.ContentSize() > 0 {
			return false, nil
		}
	}
	return true, nil
}

// doIsGarbage reports whether every byte ever written is already deleted —
// the same all-garbage state vacuum measures, checked against the byte
// counters because the count counters drift on reload.
func (v *Volume) doIsGarbage() bool {
	if v.nm == nil {
		return false
	}
	contentSize := v.nm.ContentSize()
	return contentSize > 0 && v.nm.DeletedSize() >= contentSize
}

func (v *Volume) DeletedSize() uint64 {
	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()
	if v.nm == nil {
		return 0
	}
	return v.nm.DeletedSize()
}

func (v *Volume) FileCount() uint64 {
	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()
	if v.nm == nil {
		return 0
	}
	return uint64(v.nm.FileCount())
}

func (v *Volume) DeletedCount() uint64 {
	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()
	if v.nm == nil {
		return 0
	}
	return uint64(v.nm.DeletedCount())
}

func (v *Volume) MaxFileKey() types.NeedleId {
	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()
	if v.nm == nil {
		return 0
	}
	return v.nm.MaxFileKey()
}

func (v *Volume) IndexFileSize() uint64 {
	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()
	if v.nm == nil {
		return 0
	}
	return v.nm.IndexFileSize()
}

func (v *Volume) DiskType() types.DiskType {
	return v.location.DiskType
}

func (v *Volume) Location() *DiskLocation {
	return v.location
}

// SyncToDisk syncs the index and the data; a failure of one does not keep the
// other from being synced.
func (v *Volume) SyncToDisk() (err error) {
	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()
	// Flush with the access lock dropped so readers are not stalled by the
	// fsync; writers and file swaps stay excluded by dataFileSyncLock.
	nm, backend := v.nm, v.DataBackend
	v.dataFileAccessLock.Unlock()
	if nm == nil || backend == nil {
		err = fmt.Errorf("volume %d is closed", v.Id)
	}
	if nm != nil {
		if syncErr := nm.Sync(); syncErr != nil {
			glog.Warningf("Volume Close fail to sync volume idx %d", v.Id)
			v.checkReadOnlyDisk(syncErr)
			err = errors.Join(err, syncErr)
		}
	}
	if backend != nil {
		if syncErr := backend.Sync(); syncErr != nil {
			glog.Warningf("Volume Close fail to sync volume %d", v.Id)
			v.checkReadOnlyDisk(syncErr)
			err = errors.Join(err, syncErr)
		} else {
			v.checkSyncError(nil)
		}
	}
	v.dataFileAccessLock.Lock()
	return err
}

// Close cleanly shuts down this volume
func (v *Volume) Close() {
	for !v.closeUnlessCompacting() {
		time.Sleep(521 * time.Millisecond)
		glog.Warningf("Volume Close wait for compaction %d", v.Id)
	}
}

// closeUnlessCompacting closes the volume and returns true, or false while a
// compaction runs. It claims the compaction flag so no new one can start. This
// must happen BEFORE acquiring dataFileSyncLock and dataFileAccessLock to avoid
// deadlocking with CommitCompact which holds the flag while waiting for the
// locks.
func (v *Volume) closeUnlessCompacting() bool {
	if !v.isCompactionInProgress.CompareAndSwap(false, true) {
		return false
	}
	defer v.isCompactionInProgress.Store(false)

	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()

	v.doClose()
	return true
}

// SwapDataBackend atomically replaces the data backend and updates the
// remote-tier flag under dataFileAccessLock, closing the old backend. Both tier
// directions go through here so hasRemoteFile always matches the live backend:
// tier-down passes hasRemoteFile=false (now serving a local .dat), tier-up
// passes true. Keeping the swap and the flag under one lock means the heartbeat
// never observes a half-swapped backend or a flag that disagrees with it — a
// stale-false flag would make doDeleteRequest skip the new .dat's tombstones and
// disable the phantom-.dat guard.
func (v *Volume) SwapDataBackend(newBackend backend.BackendStorageFile, hasRemoteFile bool) {
	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()
	v.swapDataBackendLocked(newBackend, hasRemoteFile)
}

// swapDataBackendLocked is the body of SwapDataBackend for callers that already
// hold dataFileAccessLock (e.g. load() reached while CommitCompact holds the
// lock). Reusing it from those under-lock paths avoids re-entering the
// non-reentrant lock, which would deadlock.
func (v *Volume) swapDataBackendLocked(newBackend backend.BackendStorageFile, hasRemoteFile bool) {
	if v.DataBackend != nil {
		v.DataBackend.Close()
	}
	v.DataBackend = newBackend
	v.hasRemoteFile.Store(hasRemoteFile)
	v.useDatReadMode()
}

// LoadGeneration changes when the volume's files are replaced or read again, as by
// a vacuum. It waits for one that is replacing them.
func (v *Volume) LoadGeneration() uint64 {
	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()
	return v.loadGeneration.Load()
}

func (v *Volume) useDatReadMode() {
	if df, ok := v.DataBackend.(*backend.DiskFile); ok {
		df.UseDatReadMode(v.IsReadOnly)
	}
}

func (v *Volume) doClose() {
	v.closed.Store(true)
	if v.nm != nil {
		if err := v.nm.Sync(); err != nil {
			glog.Warningf("Volume Close fail to sync volume idx %d", v.Id)
		}
		v.nm.Close()
		v.nm = nil
	}
	if v.DataBackend != nil {
		if err := v.DataBackend.Close(); err != nil {
			glog.Warningf("Volume Close fail to sync volume %d", v.Id)
		}
		v.DataBackend = nil
		stats.VolumeServerVolumeGauge.WithLabelValues(v.Collection, "volume").Dec()
	}
}

func (v *Volume) NeedToReplicate() bool {
	return v.ReplicaPlacement.GetCopyCount() > 1
}

// volume is expired if modified time + volume ttl < now
// except when volume is empty
// or when the volume does not have a ttl
// or when volumeSizeLimit is 0 when server just starts
func (v *Volume) expired(contentSize uint64, volumeSizeLimit uint64) bool {
	if volumeSizeLimit == 0 {
		// skip if we don't know size limit
		return false
	}
	if contentSize <= super_block.SuperBlockSize {
		return false
	}
	if v.Ttl == nil || v.Ttl.Minutes() == 0 {
		return false
	}
	glog.V(2).Infof("volume %d now:%v lastModified:%v", v.Id, time.Now().Unix(), v.lastModifiedTsSeconds)
	livedMinutes := (time.Now().Unix() - int64(v.lastModifiedTsSeconds)) / 60
	glog.V(2).Infof("volume %d ttl:%v lived:%v", v.Id, v.Ttl, livedMinutes)
	if int64(v.Ttl.Minutes()) < livedMinutes {
		return true
	}
	return false
}

// ExpireAtSec is when this volume's data becomes garbage, counted from its last
// write. Counting from the current time instead let every .vif rewrite -- a
// read-only mark, a tier upload, an EC encode -- hand an already expiring volume
// another full TTL. Zero when the volume has no TTL.
func (v *Volume) ExpireAtSec() uint64 {
	if v.Ttl == nil {
		return 0
	}
	ttlSeconds := v.Ttl.ToSeconds()
	if ttlSeconds == 0 {
		return 0
	}
	lastWriteSec := v.lastModifiedTsSeconds
	if lastWriteSec == 0 {
		lastWriteSec = uint64(time.Now().Unix())
	}
	return lastWriteSec + ttlSeconds
}

// wait either maxDelayMinutes or 10% of ttl minutes
func (v *Volume) expiredLongEnough(maxDelayMinutes uint32) bool {
	if v.Ttl == nil || v.Ttl.Minutes() == 0 {
		return false
	}
	removalDelay := v.Ttl.Minutes() / 10
	if removalDelay > maxDelayMinutes {
		removalDelay = maxDelayMinutes
	}

	if uint64(v.Ttl.Minutes()+removalDelay)*60+v.lastModifiedTsSeconds < uint64(time.Now().Unix()) {
		return true
	}
	return false
}

// volumeStatus is what collectStatus reports about a loaded volume.
type volumeStatus struct {
	maxFileKey      types.NeedleId
	datFileSize     int64
	modTime         time.Time
	fileCount       uint64
	deletedCount    uint64
	deletedSize     uint64
	compactRevision uint16
}

func (v *Volume) collectStatus() (status volumeStatus, ok bool) {
	snap, ok := v.snapshot()
	return snap.status, ok
}

// peekDatSize returns the size of the .dat without waiting for a write or the
// disk: ok is false for a volume that a write holds and whose status was not
// read yet.
func (v *Volume) peekDatSize() (size uint64, ok bool) {
	if v.dataFileAccessLock.TryRLock() {
		defer v.dataFileAccessLock.RUnlock()
		if v.DataBackend == nil {
			return 0, false
		}
		datSize, _, err := v.DataBackend.GetStat()
		return uint64(datSize), err == nil
	}
	v.statusLock.Lock()
	defer v.statusLock.Unlock()
	if v.known == nil {
		return 0, false
	}
	return uint64(v.known.status.datFileSize), true
}

// statusSnapshot is the status and disk footprint of a volume, read together
// from the live volume at readAt.
type statusSnapshot struct {
	status    volumeStatus
	footprint uint64
	readAt    time.Time
}

// snapshot is what status reads report about the volume, without waiting for
// a write in progress. A write holds dataFileAccessLock for its whole append,
// and under memory pressure one append can take seconds. The heartbeat reads
// every writable volume in turn, twice per pulse (MaybeAdjustVolumeMax, then
// CollectHeartbeat), so waiting on each write added up past the master's
// timeout, and the master dropped the server with all its volumes. While a
// write holds the volume, the last status read from it is reported, and a read
// in the background replaces it once the write is done. Only a volume not read
// yet, for firstStatusWait at most, or one being closed, is waited for.
func (v *Volume) snapshot() (statusSnapshot, bool) {
	v.statusLock.Lock()
	if pinned := v.commitStatus; pinned != nil {
		snap := statusSnapshot{status: *pinned, footprint: v.commitFootprint}
		v.statusLock.Unlock()
		return snap, true
	}
	if !v.dataFileAccessLock.TryRLock() {
		// A volume being closed holds the lock while it syncs its files, with
		// closed already set: wait for the close rather than report the
		// volume as it was before.
		if !v.closed.Load() {
			if v.knownAt.IsZero() {
				v.knownAt = time.Now()
			}
			known, deadline := v.known, v.knownAt.Add(firstStatusWait)
			v.statusLock.Unlock()
			v.refreshSnapshot()
			if known != nil {
				return *known, true
			}
			return v.awaitSnapshot(deadline)
		}
		v.dataFileAccessLock.RLock()
	}
	v.statusLock.Unlock()
	return v.readSnapshot()
}

// firstStatusWait is how long after the status of a volume was dropped a status
// read still waits for a write in progress. On a disk that hangs the write may
// never be done, and the first report to a master, with the server's other
// disks, would never go out.
var firstStatusWait = 10 * time.Second

// awaitSnapshot waits for the read that refreshSnapshot started.
func (v *Volume) awaitSnapshot(deadline time.Time) (statusSnapshot, bool) {
	for {
		reading := v.refreshing.Load()
		v.statusLock.Lock()
		known := v.known
		v.statusLock.Unlock()
		if known != nil {
			return *known, true
		}
		if !reading || !time.Now().Before(deadline) {
			return statusSnapshot{}, false
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// refreshSnapshot reads the volume once the write holding it is done, so the
// next status read reports it as of then. One such read per volume waits for
// the lock at a time. A write may queue behind that read once it holds the
// lock, so a status read asking during that write is not covered by it: the
// read goes again for any asked after it set out.
func (v *Volume) refreshSnapshot() {
	v.refreshAsked.Add(1)
	if !v.refreshing.CompareAndSwap(false, true) {
		return
	}
	go func() {
		for {
			asked := v.refreshAsked.Load()
			v.dataFileAccessLock.RLock()
			v.readSnapshot()
			if v.refreshAsked.Load() != asked {
				continue
			}
			v.refreshing.Store(false)
			// One asked between the check and the store found this read under way.
			if v.refreshAsked.Load() == asked || !v.refreshing.CompareAndSwap(false, true) {
				return
			}
		}
	}()
}

// readSnapshot reads the live volume under the read lock the caller holds,
// releases it, and keeps the result unless a later read was kept already.
func (v *Volume) readSnapshot() (snap statusSnapshot, ok bool) {
	snap, ok = v.readSnapshotLocked()
	v.dataFileAccessLock.RUnlock()

	v.statusLock.Lock()
	defer v.statusLock.Unlock()
	if snap.readAt.Before(v.knownAt) {
		return snap, ok
	}
	v.knownAt, v.known = snap.readAt, nil
	if ok {
		known := snap
		v.known = &known
		v.maxFileKeyRead = known.status.maxFileKey
	}
	return snap, ok
}

func (v *Volume) readSnapshotLocked() (snap statusSnapshot, ok bool) {
	snap.readAt = time.Now()
	if v.nm == nil || v.DataBackend == nil {
		return snap, false
	}

	status := &snap.status
	status.maxFileKey = v.nm.MaxFileKey()
	status.datFileSize, status.modTime, _ = v.DataBackend.GetStat()
	status.fileCount = uint64(v.nm.FileCount())
	status.deletedCount = uint64(v.nm.DeletedCount())
	status.deletedSize = v.nm.DeletedSize()
	status.compactRevision = v.SuperBlock.CompactionRevision

	var datSize, idxSize uint64
	if datFileSize, _, e := v.DataBackend.GetStat(); e == nil {
		datSize, idxSize = uint64(datFileSize), v.nm.IndexFileSize()
	}
	if df, ok := v.DataBackend.(*backend.DiskFile); ok {
		if fi, err := df.File.Stat(); err == nil {
			datSize = max(datSize, AllocatedSize(fi))
		}
	}
	snap.footprint = datSize + idxSize
	return snap, true
}

// forgetStatus drops the status last read, and refuses any read of the volume
// made before, so status reads report the volume as read after this call.
func (v *Volume) forgetStatus() {
	v.statusLock.Lock()
	v.known, v.knownAt = nil, time.Now()
	v.statusLock.Unlock()
}

// beingWritten reports whether a write holds the volume, which status reads
// do not wait for. Such a write renews a TTL volume's modified time only once
// it is done, so the volume is not taken for expired meanwhile. A durable
// write keeps only dataFileSyncLock while it fsyncs.
func (v *Volume) beingWritten() bool {
	if !v.dataFileSyncLock.TryLock() {
		return true
	}
	defer v.dataFileSyncLock.Unlock()
	if !v.dataFileAccessLock.TryRLock() {
		return true
	}
	v.dataFileAccessLock.RUnlock()
	return false
}

// holdStatusForCommit pins what collectStatus reports to the volume's status
// as a compaction commit starts. The commit holds dataFileAccessLock across
// makeupDiff and the reload, which on a large volume outlasts the master's
// heartbeat timeout, and the heartbeat reads every volume of the server in
// turn. The returned func lets status reads see the live volume again; the
// commit calls it while it still holds dataFileAccessLock.
func (v *Volume) holdStatusForCommit() (release func()) {
	snap, ok := v.snapshot()
	if !ok {
		return func() {}
	}
	v.statusLock.Lock()
	v.commitStatus, v.commitFootprint = &snap.status, snap.footprint
	v.statusLock.Unlock()
	return func() {
		v.statusLock.Lock()
		// The status last read is the volume before the commit, read above
		// or by a read that started before the commit took the lock. Dropped,
		// and any such read still to be kept refused, so that a write right
		// after the commit does not get the pre-commit size, revision and
		// deleted counts reported. No read after this one can start before
		// the commit releases the lock.
		v.commitStatus = nil
		v.known, v.knownAt = nil, time.Now()
		v.statusLock.Unlock()
	}
}

// dataFileMissing confirms a missing .dat while holding the compaction claim:
// a commit on Windows removes the .dat before it renames the compacted one in.
// settled is false when a compaction holds the claim and the check must wait.
func (v *Volume) dataFileMissing() (missing, settled bool) {
	if _, err := os.Stat(v.FileName(".dat")); !os.IsNotExist(err) {
		return false, true
	}
	if !v.isCompactionInProgress.CompareAndSwap(false, true) {
		return false, false
	}
	defer v.isCompactionInProgress.Store(false)
	_, err := os.Stat(v.FileName(".dat"))
	return os.IsNotExist(err), true
}

// ToVolumeInformationMessage fills into with what the master is told about this
// volume, allocating a message when into is nil. A heartbeat that keeps only
// the volumes it reports fills the same message for all the rest. Without a
// message it still returns the largest needle id known, since the master goes on
// from there with new ones.
func (v *Volume) ToVolumeInformationMessage(into *master_pb.VolumeInformationMessage) (types.NeedleId, *master_pb.VolumeInformationMessage) {

	status, ok := v.collectStatus()

	if !ok {
		glog.Warningf("Volume %d: closed, or held by a write for over %v - not reporting to master", v.Id, firstStatusWait)
		v.statusLock.Lock()
		defer v.statusLock.Unlock()
		return v.maxFileKeyRead, nil
	}

	// Detect phantom volumes: the .dat was unlinked from disk but is still held
	// open as a deleted FD, so the volume keeps serving and heartbeating while no
	// disk-path operation can ever succeed. Skip remote-tiered volumes, whose .dat
	// legitimately lives in cloud storage. Only a present .dat is cached for 30s; a
	// missing one is re-checked every heartbeat so the volume stays suppressed until
	// the file returns.
	if status.fileCount > 0 && !v.HasRemoteFile() {
		const diskCheckIntervalNs = 30 * int64(time.Second)
		now := time.Now().UnixNano()
		if now-v.lastDiskCheckNs.Load() > diskCheckIntervalNs {
			missing, settled := v.dataFileMissing()
			if missing {
				glog.Warningf("Volume %d: data file %s missing (held open as deleted FD) - not reporting to master", v.Id, v.FileName(".dat"))
				return 0, nil
			}
			if settled {
				v.lastDiskCheckNs.Store(now)
			}
		}
	}

	volumeInfo := into
	if volumeInfo == nil {
		volumeInfo = &master_pb.VolumeInformationMessage{}
	}
	volumeInfo.Id = uint32(v.Id)
	volumeInfo.Size = uint64(status.datFileSize)
	volumeInfo.Collection = v.Collection
	volumeInfo.FileCount = status.fileCount
	volumeInfo.DeleteCount = status.deletedCount
	volumeInfo.DeletedByteCount = status.deletedSize
	volumeInfo.ReadOnly, volumeInfo.ReadOnlyCanDelete = v.reportedReadOnly()
	volumeInfo.ReplicaPlacement = uint32(v.ReplicaPlacement.Byte())
	volumeInfo.Version = uint32(v.Version())
	volumeInfo.Ttl = v.Ttl.ToUint32()
	volumeInfo.CompactRevision = uint32(status.compactRevision)
	volumeInfo.ModifiedAtSecond = status.modTime.Unix()
	volumeInfo.DiskType = string(v.location.DiskType)
	volumeInfo.DiskId = v.diskId
	volumeInfo.RemoteStorageName, volumeInfo.RemoteStorageKey = v.RemoteStorageNameKey()

	return status.maxFileKey, volumeInfo
}

func (v *Volume) RemoteStorageNameKey() (storageName, storageKey string) {
	// Like Version, the heartbeat reads the live value even when status is
	// pinned. Don't wait on volumeInfoRWLock across a vacuum's .vif I/O.
	v.superBlockAccessLock.Lock()
	defer v.superBlockAccessLock.Unlock()
	files := v.volumeInfo.GetFiles()
	if len(files) == 0 {
		return
	}
	return files[0].BackendName(), files[0].GetKey()
}

func (v *Volume) IsReadOnly() bool {
	readOnly, _, _, _ := v.ReadOnlyReasons()
	return readOnly
}

// CheckWritable is the up-front refusal WriteVolumeNeedle applies before it
// touches the volume: it returns an error wrapping ErrorReadOnly when the volume
// refuses writes (read-only flags, unavailable I/O or a low disk), another error
// when it is closed, nil otherwise.
// Callers that act before the write, such as a replica fan-out, use it to refuse
// a write the local volume is bound to reject. The volume can still turn
// read-only or close after this returns, so the write itself re-checks.
func (v *Volume) CheckWritable() error {
	if v.IsReadOnly() {
		return fmt.Errorf("volume %d is %w", v.Id, ErrorReadOnly)
	}
	if v.closed.Load() {
		return fmt.Errorf("volume %d is closed", v.Id)
	}
	return nil
}

// ReadOnlyReasons reports whether the volume refuses writes and why, reading the
// flags once so the reasons cannot disagree with the verdict.
func (v *Volume) ReadOnlyReasons() (readOnly, noWriteOrDelete, noWriteCanDelete, diskSpaceLow bool) {
	v.noWriteLock.RLock()
	noWriteOrDelete, noWriteCanDelete = v.noWriteOrDelete, v.noWriteCanDelete
	if v.ioUnavailable || v.writesStopped {
		noWriteOrDelete = true
	}
	v.noWriteLock.RUnlock()
	// The location is attached when the volume joins a disk location, which is
	// after NewVolume hands it back.
	diskSpaceLow = v.location != nil && v.location.isDiskSpaceLow.Load()
	noWriteOrDelete = noWriteOrDelete || v.location != nil && v.location.turnedReadOnly.Load() > 0
	return noWriteOrDelete || noWriteCanDelete || diskSpaceLow, noWriteOrDelete, noWriteCanDelete, diskSpaceLow
}

// reportedReadOnly is what the master is told: low disk space still lets
// deletes through, only noWriteOrDelete refuses them.
func (v *Volume) reportedReadOnly() (readOnly, readOnlyCanDelete bool) {
	readOnly, noWriteOrDelete, _, _ := v.ReadOnlyReasons()
	return readOnly, readOnly && !noWriteOrDelete
}

// checkReadWriteError counts the errors that tell of a failing disk.
func (v *Volume) checkReadWriteError(err error) {
	v.IoErrorTracker.checkReadWriteError(err)
	v.checkReadOnlyDisk(err)
}

// checkSyncError counts the syncs of the .dat that fail.
func (v *Volume) checkSyncError(err error) {
	v.IoErrorTracker.checkSyncError(err)
	v.checkReadOnlyDisk(err)
}

// checkReadOnlyDisk stops the writes to all volumes of a disk when one finds
// the filesystem read-only.
func (v *Volume) checkReadOnlyDisk(err error) {
	if errors.Is(err, syscall.EROFS) && v.location != nil {
		v.location.foundReadOnly()
	}
}

var errVolumeUnavailable = errors.New("volume unavailable")

// UnavailableReason is why the volume refuses all I/O, if it does.
func (v *Volume) UnavailableReason() (reason string, unavailable bool) {
	v.noWriteLock.RLock()
	defer v.noWriteLock.RUnlock()
	return v.ioUnavailableError, v.ioUnavailable
}

// ClaimCompaction keeps a compaction from swapping the volume's files until
// release is called.
func (v *Volume) ClaimCompaction() (release func(), err error) {
	if !v.isCompactionInProgress.CompareAndSwap(false, true) {
		return nil, v.compactingError()
	}
	return func() { v.isCompactionInProgress.Store(false) }, nil
}

// ErrVolumeBeingReplaced refuses a read-only or writable mark between
// StopWrites and ResumeWrites.
var ErrVolumeBeingReplaced = errors.New("being replaced by a copy")

// StopWrites refuses writes and deletes until ResumeWrites, and returns what
// the volume refused before. It waits for the write in flight: one whose fsync
// fails can still make the volume unavailable. Marks are refused too: a copy
// that fails mounts the volume again with the ones returned here. What the check
// at the load found is not among them, as the next load finds it again.
func (v *Volume) StopWrites() (noWriteOrDelete, noWriteCanDelete, unavailable bool, unavailableReason string) {
	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.noWriteLock.Lock()
	defer v.noWriteLock.Unlock()
	v.writesStopped = true
	_, _, quarantined := v.getIoErrorState()
	marked := v.noWriteOrDelete && (!v.readOnlyByCheck || quarantined)
	return marked || v.ioUnavailable, v.noWriteCanDelete, v.ioUnavailable, v.ioUnavailableError
}

// RestoreMarks sets the marks StopWrites returned on the volume mounted again.
// A mark its files already hold stays.
func (v *Volume) RestoreMarks(noWriteOrDelete, noWriteCanDelete bool) {
	v.noWriteLock.Lock()
	v.noWriteOrDelete = v.noWriteOrDelete || noWriteOrDelete
	v.noWriteCanDelete = v.noWriteCanDelete || noWriteCanDelete
	v.readOnlyByCheck = v.readOnlyByCheck && !noWriteOrDelete && !noWriteCanDelete
	v.noWriteLock.Unlock()
}

func (v *Volume) ResumeWrites() {
	v.noWriteLock.Lock()
	v.writesStopped = false
	v.noWriteLock.Unlock()
}

func (v *Volume) UnavailableError() error {
	reason, unavailable := v.UnavailableReason()
	if !unavailable {
		return nil
	}
	if reason == "" {
		return fmt.Errorf("volume %d is unavailable: %w", v.Id, errVolumeUnavailable)
	}
	return fmt.Errorf("volume %d is unavailable: %s: %w", v.Id, reason, errVolumeUnavailable)
}

// MarkUnavailable is markIoUnavailable for callers outside the volume's locks.
func (v *Volume) MarkUnavailable(reason string) {
	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()
	v.markIoUnavailable(errors.New(reason))
}

func (v *Volume) markIoUnavailable(err error) {
	v.noWriteLock.Lock()
	v.noWriteOrDelete = true
	v.ioUnavailable = true
	v.ioUnavailableError = err.Error()
	v.noWriteLock.Unlock()
	v.markIoQuarantined()

	if persistErr := v.persistUnavailable(err.Error()); persistErr != nil {
		glog.Warningf("volume %d: failed to persist unavailable marker: %v", v.Id, persistErr)
	}
	if v.volumeInfo != nil {
		if persistErr := v.PersistReadOnly(true, false); persistErr != nil {
			glog.Warningf("volume %d: failed to persist unavailable state: %v", v.Id, persistErr)
		}
	}
	glog.Errorf("volume %d entered unavailable state after failed recovery: %v", v.Id, err)
}

// persistUnavailable records the failed-recovery state so a reload keeps the
// volume unavailable instead of serving an unverified .dat/index pair.
func (v *Volume) persistUnavailable(reason string) error {
	marker := v.FileName(".unavailable")
	f, err := os.OpenFile(marker, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(reason); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return util.FsyncDir(v.dir)
}

// restoreUnavailable re-arms the in-memory state the .unavailable marker
// recorded. The marker is deleted manually once the volume pair is verified.
func (v *Volume) restoreUnavailable() {
	reason, err := os.ReadFile(v.FileName(".unavailable"))
	if err != nil {
		return
	}
	v.noWriteLock.Lock()
	v.noWriteOrDelete = true
	v.ioUnavailable = true
	v.ioUnavailableError = strings.TrimSpace(string(reason))
	v.noWriteLock.Unlock()
	v.markIoQuarantined()
	glog.Warningf("volume %d is unavailable: %s", v.Id, v.ioUnavailableError)
}

func (v *Volume) PersistReadOnly(readOnly bool, canDelete bool) error {
	v.volumeInfoRWLock.Lock()
	defer v.volumeInfoRWLock.Unlock()
	prevReadOnly := v.volumeInfo.ReadOnly
	prevReadOnlyCanDelete := v.volumeInfo.ReadOnlyCanDelete
	v.volumeInfo.ReadOnly = readOnly
	v.volumeInfo.ReadOnlyCanDelete = readOnly && canDelete
	if err := v.saveVolumeInfoLocked(v.volumeInfo); err != nil {
		// A pre-commit failure (write/sync/close/rename) leaves the old
		// .vif intact, so roll back in-memory state to match it. A
		// NotCrashDurableError means the rename already committed the
		// new mode to disk; rolling back would split in-memory state
		// from the durable file, so keep the new state and propagate.
		var ndErr *volume_info.NotCrashDurableError
		if !errors.As(err, &ndErr) {
			v.volumeInfo.ReadOnly = prevReadOnly
			v.volumeInfo.ReadOnlyCanDelete = prevReadOnlyCanDelete
		}
		return fmt.Errorf("persist volume read-only state: %w", err)
	}
	return nil
}
