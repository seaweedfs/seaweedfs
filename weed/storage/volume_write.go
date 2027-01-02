package storage

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	. "github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var ErrorNotFound = errors.New("not found")
var ErrorDeleted = errors.New("already deleted")
var ErrorSizeMismatch = errors.New("size mismatch")
var ErrorReadOnly = errors.New("read only")

// isFileUnchanged checks whether this needle to write is same as last one.
// It requires serialized access in the same volume. A needle with a TTL is
// always rewritten, so the rewrite restarts its expiry on every replica.
func (v *Volume) isFileUnchanged(n *needle.Needle) bool {
	if v.Ttl.String() != "" || n.HasTtl() {
		return false
	}

	nv, ok := v.nm.Get(n.Id)
	if ok && !nv.Offset.IsZero() && nv.Size.IsValid() {
		oldNeedle := new(needle.Needle)
		err := oldNeedle.ReadData(v.DataBackend, nv.Offset.ToActualOffset(), nv.Size, v.Version())
		if err != nil {
			glog.V(0).Infof("Failed to check updated file at offset %d size %d: %v", nv.Offset.ToActualOffset(), nv.Size, err)
			return false
		}
		if oldNeedle.Id == n.Id && oldNeedle.Cookie == n.Cookie && oldNeedle.Checksum == n.Checksum && bytes.Equal(oldNeedle.Data, n.Data) {
			n.DataSize = oldNeedle.DataSize
			return !oldNeedle.HasTtl()
		}
	}
	return false
}

var ErrVolumeNotEmpty = fmt.Errorf("volume not empty")

// Destroy removes everything related to this volume. When keepRemoteData is
// true the cloud-tier object backing the volume is left intact — used by
// moves where another server is taking over the same .vif.
func (v *Volume) Destroy(onlyEmpty bool, onlyGarbage bool, keepRemoteData bool) (err error) {
	// A compaction commit claims the volume before it takes these locks and
	// holds them across its reload; claiming first refuses it instead of
	// waiting it out under the location's volumes lock.
	if !v.isCompactionInProgress.CompareAndSwap(false, true) {
		return v.compactingError()
	}
	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()
	v.isCompactionInProgress.Store(false)
	return v.destroyLocked(onlyEmpty, onlyGarbage, keepRemoteData)
}

// destroyIfExpired is Destroy for a TTL volume the heartbeat found expired and
// past its removal delay. The heartbeat decides from the status last read,
// which does not wait for a write in progress, and from the modified time,
// which that write renews only once it is done. So the volume is checked
// again here, under the locks a write holds until it is done: a write that
// landed first keeps the volume, and none can land after. A write still in
// progress keeps the volume for this heartbeat instead of being waited for,
// since the caller holds the location's volumesLock for writing; the next
// heartbeat decides with the time that write renews. destroyed is false when
// the volume is kept.
func (v *Volume) destroyIfExpired(volumeSizeLimit uint64) (destroyed bool, err error) {
	// Claimed and locked as Destroy does.
	if !v.isCompactionInProgress.CompareAndSwap(false, true) {
		return false, v.compactingError()
	}
	if !v.dataFileSyncLock.TryLock() {
		v.isCompactionInProgress.Store(false)
		glog.V(0).Infof("volume %d is expired but being written, keeping it for now", v.Id)
		return false, nil
	}
	defer v.dataFileSyncLock.Unlock()
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()
	v.isCompactionInProgress.Store(false)

	// The live size, read directly: a status read would wait on the lock
	// held here, or report the status read before.
	var contentSize uint64
	if v.DataBackend != nil {
		if datFileSize, _, e := v.DataBackend.GetStat(); e == nil {
			contentSize = uint64(datFileSize)
		}
	}
	if !v.expired(contentSize, volumeSizeLimit) || !v.expiredLongEnough(MAX_TTL_VOLUME_REMOVAL_DELAY) {
		glog.V(0).Infof("volume %d was written since it expired, keeping it", v.Id)
		return false, nil
	}
	if err = v.destroyLocked(false, false, false); err != nil {
		return false, err
	}
	return true, nil
}

// destroyLocked is Destroy for callers already holding dataFileAccessLock,
// e.g. a guarded multi-copy delete that pins every copy under one lock span
// so validation and removal cannot be split by a write.
func (v *Volume) destroyLocked(onlyEmpty bool, onlyGarbage bool, keepRemoteData bool) (err error) {
	if err = v.checkDeletableLocked(onlyEmpty, onlyGarbage); err != nil {
		return
	}
	if !v.isCompactionInProgress.CompareAndSwap(false, true) {
		err = v.compactingError()
		return
	}
	storageName, storageKey := v.RemoteStorageNameKey()
	if !keepRemoteData && v.HasRemoteFile() && storageName != "" && storageKey != "" {
		if backendStorage, found := backend.BackendStorages[storageName]; found {
			if remoteErr := backendStorage.DeleteFile(storageKey); remoteErr != nil {
				// Stop short of local cleanup: a failed remote delete must
				// not strand a registered replica with no local files.
				v.isCompactionInProgress.Store(false)
				err = fmt.Errorf("volume %d remote object %s/%s delete failed: %w", v.Id, storageName, storageKey, remoteErr)
				return
			}
		}
	}
	v.stopWorker()
	// A regular volume and an EC volume for the same id share <base>.vif. When
	// EC artefacts coexist on this disk (e.g. shards distributed onto a source
	// replica before it is deleted), keep the .vif so removing the regular
	// volume does not strip the EC volume's info file.
	keepVif := v.sharesVifWithEcVolume()
	v.doClose()
	if err = removeVolumeFiles(v.DataFileName(), keepVif); err == nil {
		err = removeVolumeFiles(v.IndexFileName(), keepVif)
	}
	if err != nil {
		// What is left can load again on restart, so the volume stays
		// registered: closed, refusing I/O, and open to a retried delete.
		v.noWriteLock.Lock()
		v.noWriteOrDelete = true
		v.ioUnavailable = true
		v.ioUnavailableError = err.Error()
		v.noWriteLock.Unlock()
		v.isCompactionInProgress.Store(false)
	}
	return
}

// checkDeletableLocked enforces the guards Destroy applies before removing
// any file: either enabled check may pass, since a volume with no live data
// qualifies whether it reads empty or as all garbage.
func (v *Volume) checkDeletableLocked(onlyEmpty bool, onlyGarbage bool) (err error) {
	if !onlyEmpty && !onlyGarbage {
		return nil
	}
	emptyOk := false
	if onlyEmpty {
		isEmpty, e := v.doIsEmpty()
		if e != nil {
			return fmt.Errorf("failed to read isEmpty %v", e)
		}
		emptyOk = isEmpty
	}
	if !emptyOk && !(onlyGarbage && v.doIsGarbage()) {
		return ErrVolumeNotEmpty
	}
	return nil
}

// sharesVifWithEcVolume reports whether an EC volume for this volume id lives
// on the same disk, in which case its .vif is the same file as the regular
// volume's and must outlive the regular volume's deletion.
func (v *Volume) sharesVifWithEcVolume() bool {
	if v.location == nil {
		return false
	}
	if _, found := v.location.FindEcVolume(v.Id); found {
		return true
	}
	return v.location.HasEcxFileOnDisk(v.Collection, v.Id)
}

// removeVolumeFiles stops at the first .dat, .idx or .vif it cannot remove:
// a reload finds a volume by those, and stopping in order leaves either the
// whole volume or no .dat, never a .dat stripped of its index. The other
// files are derived or temporary, so a failed removal there is only logged.
func removeVolumeFiles(filename string, keepVif bool) error {
	// .dat/.idx removals log at V(0) so destructive calls are traceable.
	deleteAndLog := func(ext string) error {
		fullFilename := filename + "." + ext
		st, statErr := os.Stat(fullFilename)
		err := os.RemoveAll(fullFilename)
		if err != nil {
			glog.V(0).Infof("failed to remove volume file %s: %s", fullFilename, err)
			return err
		}
		if statErr == nil && (ext == "dat" || ext == "idx") {
			glog.Infof("removed volume file %s (size=%d)", fullFilename, st.Size())
		}
		return nil
	}
	if err := deleteAndLog("dat"); err != nil {
		return err
	}
	if err := deleteAndLog("idx"); err != nil {
		return err
	}
	if !keepVif {
		if err := deleteAndLog("vif"); err != nil {
			return err
		}
	}
	// sorted index file
	deleteAndLog("sdx")
	// compaction
	deleteAndLog("cpd")
	deleteAndLog("cpx")
	// compaction commit marker
	deleteAndLog("cpc")
	// level db index file
	deleteAndLog("ldb")
	// redb index file (Rust volume server)
	deleteAndLog("rdb")
	// marker for damaged or incomplete volume
	deleteAndLog("note")
	// marker for a volume whose failed-batch recovery could not be verified
	deleteAndLog("unavailable")
	return nil
}

// asyncRequestAppend queues a request for the batch worker, starting it on the
// first one. It reports false for a destroyed volume, so the caller writes
// inline rather than wait on a worker that will never answer.
func (v *Volume) asyncRequestAppend(request *needle.AsyncRequest) (queued bool) {
	requests := v.startWorker()
	if requests == nil {
		return false
	}
	// stopWorker may close the channel between startWorker and the send.
	defer func() {
		if recover() != nil {
			queued = false
		}
	}()
	requests <- request
	return true
}

// stalledWriteTime is how long a write may take before heartbeats report its
// disk as stalled, for the master to assign volumes on others.
var stalledWriteTime = 5 * time.Second

func (v *Volume) writeStalled() bool {
	since := v.writingSince.Load()
	return since != 0 && time.Since(time.Unix(0, since)) > stalledWriteTime
}

func (v *Volume) syncWrite(n *needle.Needle, checkCookie bool, fsync bool) (offset uint64, size Size, isUnchanged bool, err error) {
	// glog.V(4).Infof("writing needle %s", needle.NewFileIdFromNeedle(v.Id, n).String())
	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.writingSince.Store(time.Now().UnixNano())
	defer v.writingSince.Store(0)
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()

	if err := v.UnavailableError(); err != nil {
		return 0, 0, false, err
	}
	if v.IsReadOnly() {
		return 0, 0, false, fmt.Errorf("volume %d is %w", v.Id, ErrorReadOnly)
	}

	// A caller can still hold the volume after it was closed or destroyed, which
	// leaves both of these nil. Refuse the write rather than dereference them.
	if v.nm == nil || v.DataBackend == nil {
		return 0, 0, false, fmt.Errorf("volume %d is closed", v.Id)
	}

	if !fsync {
		return v.doWriteRequest(n, checkCookie, fsync)
	}

	end, _, statErr := v.DataBackend.GetStat()
	if statErr != nil {
		return 0, 0, false, fmt.Errorf("cannot read current volume position: %v", statErr)
	}

	before := v.lastAppendAtNs
	offset, size, isUnchanged, err = v.appendWriteRequest(n, checkCookie, fsync)
	if err != nil {
		return
	}
	// fsync with the access lock dropped so same-volume reads do not wait on
	// it; writers and compaction stay excluded by dataFileSyncLock. Nothing
	// has been published yet, so no reader can capture the appended offset.
	backend := v.DataBackend
	v.dataFileAccessLock.Unlock()
	syncErr := backend.Sync()
	v.dataFileAccessLock.Lock()
	v.checkSyncError(syncErr)
	if syncErr != nil {
		v.lastAppendAtNs = before
		if !isUnchanged {
			// Nothing was published, so the whole rollback is taking the
			// unflushed append back off the .dat.
			if te := v.DataBackend.Truncate(end); te != nil {
				v.markIoUnavailable(fmt.Errorf("truncate %s back to %d after a failed fsync: %w",
					v.DataBackend.Name(), end, te))
			}
		}
		return 0, 0, false, syncErr
	}
	if !isUnchanged {
		if err = v.publishWriteRequest(n, offset, &before, fsync); err != nil {
			return
		}
		err = v.dropCancelledWrite(n, offset)
	}
	// The .idx row goes down before the write is acknowledged, same as the
	// .dat record above; the access lock is dropped for the fsync the same
	// way, since the row is already published.
	v.dataFileAccessLock.Unlock()
	var idxErr error
	if errors.Is(err, ErrorDeleted) {
		idxErr = v.syncTakenBack(backend)
	}
	if idxErr == nil {
		idxErr = v.syncIndex()
	}
	if err == nil {
		err = idxErr
	}
	v.dataFileAccessLock.Lock()
	return
}

// syncTakenBack flushes the tombstones dropCancelledWrite appended after the
// .dat sync, so their .idx rows never outlive them. Like syncIndex, a failure
// cannot be undone and stops the volume taking writes.
func (v *Volume) syncTakenBack(backend backend.BackendStorageFile) error {
	if err := backend.Sync(); err != nil {
		v.checkReadWriteError(err)
		v.noWriteLock.Lock()
		v.noWriteOrDelete = true
		v.noWriteLock.Unlock()
		return fmt.Errorf("sync volume %d tombstone: %w", v.Id, err)
	}
	return nil
}

// syncIndex flushes the .idx, the second half of a durable write: the row is
// already published and cannot be taken back, so a failed sync stops the
// volume taking writes rather than acknowledge an index entry that may not
// survive — the same split the Rust volume server makes between flush_dat
// and flush_idx.
func (v *Volume) syncIndex() (err error) {
	if v.nm == nil {
		return nil
	}
	if err = v.nm.Sync(); err != nil {
		v.checkReadWriteError(err)
		v.noWriteLock.Lock()
		v.noWriteOrDelete = true
		v.noWriteLock.Unlock()
		err = fmt.Errorf("sync volume %d index: %w", v.Id, err)
	}
	return
}

// writeNeedle2 appends a needle. A durable write normally goes through the
// async batch worker, which fsyncs once for the whole batch; while the server
// is stopping the worker is winding down, so it is flushed inline instead. Both
// paths only return once the .dat is on disk.
func (v *Volume) writeNeedle2(n *needle.Needle, checkCookie bool, fsync bool, isStopping bool) (offset uint64, size Size, isUnchanged bool, err error) {
	// glog.V(4).Infof("writing needle %s", needle.NewFileIdFromNeedle(v.Id, n).String())
	if err := v.UnavailableError(); err != nil {
		return 0, 0, false, err
	}

	pending := v.trackVolumeWrite(n)
	defer pending.Untrack()
	v.noteRewrite(pending, v.checkRewrite(n, pending))

	if n.Ttl == needle.EMPTY_TTL && v.Ttl != needle.EMPTY_TTL {
		n.SetHasTtl()
		n.Ttl = v.Ttl
	}

	if !fsync || isStopping {
		return v.syncWrite(n, checkCookie, fsync)
	} else {
		asyncRequest := needle.NewAsyncRequest(n, true)
		// using len(n.Data) here instead of n.Size before n.Size is populated in n.Append()
		asyncRequest.ActualSize = needle.GetActualSize(Size(len(n.Data)), v.Version())

		if !v.asyncRequestAppend(asyncRequest) {
			return v.syncWrite(n, checkCookie, fsync)
		}
		offset, _, isUnchanged, err = asyncRequest.WaitComplete()

		return
	}
}

func (v *Volume) doWriteRequest(n *needle.Needle, checkCookie bool, fsync bool) (offset uint64, size Size, isUnchanged bool, err error) {
	before := v.lastAppendAtNs
	offset, size, isUnchanged, err = v.appendWriteRequest(n, checkCookie, fsync)
	if err != nil || isUnchanged {
		return
	}
	if err = v.publishWriteRequest(n, offset, &before, fsync); err == nil {
		err = v.dropCancelledWrite(n, offset)
	}
	return
}

// appendWriteRequest is doWriteRequest through the .dat append, leaving the
// needle-map update to publishWriteRequest.
func (v *Volume) appendWriteRequest(n *needle.Needle, checkCookie bool, fsync bool) (offset uint64, size Size, isUnchanged bool, err error) {
	// glog.V(4).Infof("writing needle %s", needle.NewFileIdFromNeedle(v.Id, n).String())
	// Re-check under the write lock: the outer checks run before the needle
	// is assembled, and VolumeMarkReadonly can land in between.
	if v.IsReadOnly() {
		return 0, 0, false, fmt.Errorf("volume %d is %w", v.Id, ErrorReadOnly)
	}
	// A write cancelled before it got here must not append: its delete may
	// already be durable, and an unsynced row could outlive its tombstone.
	if err := v.CheckCancelledWrite(n); err != nil {
		return 0, 0, false, err
	}
	nv, ok, err := v.lookup(n.Id)
	if err != nil {
		return 0, 0, false, err
	}
	rewrite := v.rewriteFor(n, nv, ok)
	if rewrite != nil {
		// isFileUnchanged's rule: a needle with a TTL is always rewritten.
		if rewrite.same && v.Ttl.String() == "" && !n.HasTtl() && !rewrite.header.HasTtl() {
			n.DataSize = uint32(len(n.Data))
			size = Size(n.DataSize)
			isUnchanged = true
			return
		}
	} else if v.isFileUnchanged(n) {
		size = Size(n.DataSize)
		isUnchanged = true
		return
	}

	// check whether existing needle cookie matches
	if ok && !nv.Offset.IsZero() {
		existingNeedle := rewrite.storedHeader()
		if existingNeedle == nil {
			var existingNeedleReadErr error
			existingNeedle, _, _, existingNeedleReadErr = needle.ReadNeedleHeader(v.DataBackend, v.Version(), nv.Offset.ToActualOffset())
			if existingNeedleReadErr != nil {
				err = fmt.Errorf("reading existing needle: %w", existingNeedleReadErr)
				return
			}
		}
		if existingNeedle.Id != n.Id && existingNeedle.Size != nv.Size &&
			OffsetSize == 4 && nv.Offset.ToActualOffset() < int64(MaxPossibleVolumeSize) {
			// a 4-byte index entry can index past the 32 GiB wrap: the low
			// offset may hold another needle while the real record sits at
			// the wrapped offset, where reads already retry on a mismatch
			wrapped, _, _, wrappedErr := needle.ReadNeedleHeader(v.DataBackend, v.Version(),
				nv.Offset.ToActualOffset()+int64(MaxPossibleVolumeSize))
			if wrappedErr == nil {
				existingNeedle = wrapped
			} else if wrappedErr != io.EOF {
				err = fmt.Errorf("reading existing needle at wrapped offset: %w", wrappedErr)
				return
			}
		}
		if existingNeedle.Id != n.Id && existingNeedle.Size != nv.Size {
			// the entry resolves to a record that is neither the indexed key
			// nor the indexed size, so it is stale rather than a duplicate —
			// skip the cookie check and let the publish step overwrite it
			// once the append commits
			glog.V(0).Infof("volume %d index entry for %s resolves to %s; overwriting stale index entry",
				v.Id, needle.NewFileIdFromNeedle(v.Id, n), needle.NewFileIdFromNeedle(v.Id, existingNeedle))
		} else {
			if n.Cookie == 0 && !checkCookie {
				// this is from batch deletion, and read back again when tailing a remote volume
				// which only happens when checkCookie == false and fsync == false
				n.Cookie = existingNeedle.Cookie
			}
			if existingNeedle.Cookie != n.Cookie {
				glog.V(0).Infof("write cookie mismatch: existing %s, new %s",
					needle.NewFileIdFromNeedle(v.Id, existingNeedle), needle.NewFileIdFromNeedle(v.Id, n))
				err = fmt.Errorf("mismatching cookie %x", n.Cookie)
				return
			}
		}
	}

	// append to dat file
	n.UpdateAppendAtNs(v.lastAppendAtNs)
	var actualSize int64
	offset, size, actualSize, err = n.Append(v.DataBackend, v.Version())
	v.checkReadWriteError(err)
	if err != nil {
		err = fmt.Errorf("append to volume %d size %d actualSize %d: %v", v.Id, size, actualSize, err)
		return
	}
	v.lastAppendAtNs = n.AppendAtNs

	return
}

// takeBack cuts the record at offset, and those after it, off the .dat again if there
// was no room for its row in the index. No reader has resolved them, so the volume goes
// on as after an append that found no room in the .dat. before is lastAppendAtNs before
// the append, or nil if the record has to stay: then the volume stops taking writes, as
// when it cannot be cut off. It reports false for that, and for any other indexErr.
func (v *Volume) takeBack(offset uint64, before *uint64, indexErr error) bool {
	if !errors.Is(indexErr, errIndexDiskFull) {
		return false
	}
	if before != nil {
		var err error
		if !v.HasRemoteFile() { // else a delete has no record
			err = v.DataBackend.Truncate(int64(offset))
		}
		if err == nil {
			v.lastAppendAtNs = *before
			return true
		}
		glog.Errorf("volume %d: truncate %s back to %d: %v", v.Id, v.DataBackend.Name(), offset, err)
	}
	v.noWriteLock.Lock()
	v.noWriteOrDelete = true
	v.noWriteLock.Unlock()
	return false
}

// publishWriteRequest indexes an already-appended needle. It is split from
// appendWriteRequest so a durable write can fsync before the mapping exists:
// an index entry that outlives the bytes it points at loads read-only, and
// an unpublished offset can never be captured by an in-flight read before a
// failed sync truncates it. before is as in takeBack.
func (v *Volume) publishWriteRequest(n *needle.Needle, offset uint64, before *uint64, fsync bool) (err error) {
	nv, ok := v.nm.Get(n.Id)
	if !ok || uint64(nv.Offset.ToActualOffset()) < offset {
		if err = v.nm.Put(n.Id, ToOffset(int64(offset)), n.Size); err != nil {
			v.checkReadOnlyDisk(err)
			err = fmt.Errorf("index needle %d of volume %d at offset %d: %w", n.Id, v.Id, offset, err)
			glog.V(0).Info(err)
			if v.takeBack(offset, before, err) {
				return err
			}
			if fsync {
				// The record is down but nothing indexes it. Stop taking
				// writes rather than append past it, same as the Rust
				// volume server.
				v.noWriteLock.Lock()
				v.noWriteOrDelete = true
				v.noWriteLock.Unlock()
			}
		}
	}
	v.noteWrite(n.Id, n.AppendAtNs)
	return
}

// noteWrite takes in that a needle was written and indexed.
func (v *Volume) noteWrite(id NeedleId, appendAtNs uint64) {
	v.lastWriteAppendAtNs = appendAtNs
	v.lastWriteNeedleKey = id
	v.lastWriteDeleted = false
	v.advanceLastModified(appendAtNs)
}

// advanceLastModified moves the clock the whole volume expires by. It takes the
// append time, as a needle's LastModified is whatever the uploader sent.
func (v *Volume) advanceLastModified(appendAtNs uint64) {
	v.lastModifiedTsSeconds = max(v.lastModifiedTsSeconds, appendAtNs/uint64(time.Second))
}

func (v *Volume) CheckDeletable() error {
	if err := v.UnavailableError(); err != nil {
		return err
	}
	if _, noWriteOrDelete, _, _ := v.ReadOnlyReasons(); noWriteOrDelete {
		return fmt.Errorf("volume %d is read only", v.Id)
	}
	return nil
}

func (v *Volume) syncDelete(n *needle.Needle, fsync bool) (Size, error) {
	return v.syncDeleteAppendedBy(n, 0, fsync)
}

// syncDeleteAppendedBy keeps a needle appended after appendedByNs, unless that
// is zero. With fsync it syncs in any case, so it also settles earlier deletes.
func (v *Volume) syncDeleteAppendedBy(n *needle.Needle, appendedByNs uint64, fsync bool) (Size, error) {
	// glog.V(4).Infof("delete needle %s", needle.NewFileIdFromNeedle(v.Id, n).String())
	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.writingSince.Store(time.Now().UnixNano())
	defer v.writingSince.Store(0)
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()

	if err := v.CheckDeletable(); err != nil {
		return 0, err
	}

	if v.nm == nil {
		return 0, v.noIndexError()
	}

	keep := false
	if appendedByNs > 0 {
		var err error
		if keep, err = v.isAppendedAfter(n.Id, appendedByNs); err != nil {
			return 0, err
		}
	}
	if !fsync {
		if keep {
			return 0, nil
		}
		return v.doDeleteRequest(n)
	}

	end, _, statErr := v.DataBackend.GetStat()
	if statErr != nil {
		return 0, fmt.Errorf("cannot read current volume position: %v", statErr)
	}
	before := v.lastAppendAtNs
	var size Size
	var offset uint64
	var tombstoned bool
	var err error
	if !keep {
		size, offset, tombstoned, err = v.appendDeleteRequest(n)
	}
	if err != nil {
		return size, err
	}
	// Same order as a durable write: the tombstone is down before the map
	// drops the needle, and its .idx row before the delete is acknowledged.
	// An already-deleted needle still syncs: an earlier delete may have skipped it.
	backend := v.DataBackend
	v.dataFileAccessLock.Unlock()
	syncErr := backend.Sync()
	v.dataFileAccessLock.Lock()
	v.checkSyncError(syncErr)
	if syncErr != nil {
		v.lastAppendAtNs = before
		if !v.HasRemoteFile() {
			if te := v.DataBackend.Truncate(end); te != nil {
				v.markIoUnavailable(fmt.Errorf("truncate %s back to %d after a failed fsync: %w",
					v.DataBackend.Name(), end, te))
			}
		}
		return 0, syncErr
	}
	if tombstoned {
		if err = v.publishDeleteRequest(n, offset, &before); err != nil {
			return size, err
		}
	}
	v.dataFileAccessLock.Unlock()
	err = v.syncIndex()
	v.dataFileAccessLock.Lock()
	return size, err
}

// deleteNeedle2 acknowledges a durable delete only once its tombstone and .idx
// row are on disk, through the batch worker like a durable write.
func (v *Volume) deleteNeedle2(n *needle.Needle, fsync bool) (Size, error) {
	// A refused delete must not cancel a write that can still land.
	if err := v.CheckDeletable(); err != nil {
		return 0, err
	}
	v.CancelPendingWrites(n.Id, n.Cookie)

	if !fsync {
		return v.syncDelete(n, false)
	}
	asyncRequest := needle.NewAsyncRequest(n, false)
	asyncRequest.ActualSize = needle.GetActualSize(0, v.Version())

	if !v.asyncRequestAppend(asyncRequest) {
		return v.syncDelete(n, true)
	}
	_, size, _, err := asyncRequest.WaitComplete()

	return Size(size), err
}

// isAppendedAfter reports whether the live needle was appended after ns, or may
// have been: a version before 3 records no append time. The caller holds the
// write lock.
func (v *Volume) isAppendedAfter(id NeedleId, ns uint64) (bool, error) {
	nv, ok, err := v.lookup(id)
	if err != nil || !ok || nv.Size.IsDeleted() {
		return false, err
	}
	if v.Version() < needle.Version3 {
		return true, nil
	}
	n := new(needle.Needle)
	offset := nv.Offset.ToActualOffset()
	err = n.ReadNeedleMeta(v.DataBackend, offset, nv.Size, v.Version())
	if err == needle.ErrorSizeMismatch && OffsetSize == 4 {
		err = n.ReadNeedleMeta(v.DataBackend, offset+int64(MaxPossibleVolumeSize), nv.Size, v.Version())
	}
	if err != nil {
		return false, fmt.Errorf("read append time of needle %s: %w", id, err)
	}
	return n.AppendAtNs > ns, nil
}

func (v *Volume) doDeleteRequest(n *needle.Needle) (Size, error) {
	glog.V(4).Infof("delete needle %s", needle.NewFileIdFromNeedle(v.Id, n))
	before := v.lastAppendAtNs
	size, offset, tombstoned, err := v.appendDeleteRequest(n)
	if err != nil || !tombstoned {
		return size, err
	}
	if err = v.publishDeleteRequest(n, offset, &before); err != nil {
		return size, err
	}
	return size, nil
}

// appendDeleteRequest writes the tombstone record but leaves the map update
// to publishDeleteRequest, so a batch can fsync before any deletion is
// visible — same publication-after-sync ordering as writes.
func (v *Volume) appendDeleteRequest(n *needle.Needle) (size Size, offset uint64, tombstoned bool, err error) {
	nv, ok, err := v.lookup(n.Id)
	// fmt.Println("key", n.Id, "volume offset", nv.Offset, "data_size", n.Size, "cached size", nv.Size)
	if err != nil || !ok || nv.Size.IsDeleted() {
		return 0, 0, false, err
	}
	size = nv.Size
	if !v.HasRemoteFile() {
		n.Data = nil
		n.Checksum = needle.TombstoneChecksum
		n.UpdateAppendAtNs(v.lastAppendAtNs)
		offset, _, _, err = n.Append(v.DataBackend, v.Version())
		v.checkReadWriteError(err)
		if err != nil {
			return size, 0, false, err
		}
	}
	v.lastAppendAtNs = n.AppendAtNs
	return size, offset, true, nil
}

// publishDeleteRequest drops the needle from the map. before is as in takeBack.
func (v *Volume) publishDeleteRequest(n *needle.Needle, offset uint64, before *uint64) error {
	if err := v.nm.Delete(n.Id, ToOffset(int64(offset))); err != nil {
		v.checkReadOnlyDisk(err)
		if v.takeBack(offset, before, err) {
			return err
		}
		// The tombstone is down but may not be indexed. Stop taking writes
		// rather than append past it.
		v.noWriteLock.Lock()
		v.noWriteOrDelete = true
		v.noWriteLock.Unlock()
		return err
	}
	if n.Id == v.lastWriteNeedleKey {
		v.lastWriteAppendAtNs, v.lastWriteNeedleKey = 0, 0
		v.lastWriteDeleted = true
	}
	return nil
}

func (v *Volume) processBatch(currentRequests []*needle.AsyncRequest) {
	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.writingSince.Store(time.Now().UnixNano())
	defer v.writingSince.Store(0)

	// The batch is applied in runs of distinct needle ids: a repeated id
	// starts a new run so its dedup, cookie and delete checks see the earlier
	// operation's published result — the same rule as Rust's
	// write_needles_grouped.
	seen := make(map[NeedleId]bool, len(currentRequests))
	start := 0
	for i := 0; i < len(currentRequests); i++ {
		if seen[currentRequests[i].N.Id] {
			v.processBatchRun(currentRequests[start:i])
			seen = make(map[NeedleId]bool, len(currentRequests)-i)
			start = i
		}
		seen[currentRequests[i].N.Id] = true
	}
	if start < len(currentRequests) {
		v.processBatchRun(currentRequests[start:])
	}
}

// refusedAfter is what the requests of a run are told that come after one that failed
// to index.
func (v *Volume) refusedAfter(err error) error {
	if v.IsReadOnly() {
		return fmt.Errorf("volume %d is read only", v.Id)
	}
	return fmt.Errorf("taken back with a request before it: %w", err)
}

// processBatchRun applies one run of distinct-id requests: every .dat
// mutation is staged, the run is synced once with the access lock dropped,
// and only then are the map changes published — in request order, and only
// over an older offset — so a failed sync rolls back bytes no reader ever
// resolved. An entry that fails to index is taken back with the entries after
// it in the run, or stops the volume taking writes, and those are refused.
func (v *Volume) processBatchRun(run []*needle.AsyncRequest) {
	v.dataFileAccessLock.Lock()

	end, e := int64(0), error(nil)
	if unavailableErr := v.UnavailableError(); unavailableErr != nil {
		e = unavailableErr
	} else if v.nm == nil || v.DataBackend == nil {
		e = fmt.Errorf("volume %d is closed", v.Id)
	} else {
		end, _, e = v.DataBackend.GetStat()
	}
	if e != nil {
		v.dataFileAccessLock.Unlock()
		for i := 0; i < len(run); i++ {
			run[i].Complete(0, 0, false,
				fmt.Errorf("cannot read current volume position: %v", e))
		}
		return
	}

	// lastAppendAtNs before the run, and before each append in it, for takeBack
	batchLastAppendAtNs := v.lastAppendAtNs
	before := make([]*uint64, len(run))
	stagedWriteOffsets := make([]uint64, len(run))
	stagedWriteOk := make([]bool, len(run))
	stagedDeleteOffsets := make([]uint64, len(run))
	stagedDeleteOk := make([]bool, len(run))
	needIndexSync := false
	for i := 0; i < len(run); i++ {
		lastAppendAtNs := v.lastAppendAtNs
		before[i] = &lastAppendAtNs
		// Every queued request meets the same refusal it would get sent on
		// its own: once a durable index update fails the volume stops taking
		// writes, and a lone write is turned away before it appends.
		if run[i].IsWriteRequest {
			if unavailableErr := v.UnavailableError(); unavailableErr != nil {
				run[i].UpdateResult(0, 0, false, unavailableErr)
			} else if v.IsReadOnly() {
				run[i].UpdateResult(0, 0, false, fmt.Errorf("volume %d is %w", v.Id, ErrorReadOnly))
			} else {
				offset, size, isUnchanged, err := v.appendWriteRequest(run[i].N, true, true)
				if err == nil {
					needIndexSync = true
					if !isUnchanged {
						stagedWriteOffsets[i] = offset
						stagedWriteOk[i] = true
					}
				}
				run[i].UpdateResult(offset, uint64(size), isUnchanged, err)
			}
		} else {
			if refusedErr := v.CheckDeletable(); refusedErr != nil {
				run[i].UpdateResult(0, 0, false, refusedErr)
			} else {
				size, offset, tombstoned, err := v.appendDeleteRequest(run[i].N)
				if err == nil {
					needIndexSync = true
					if tombstoned {
						stagedDeleteOffsets[i] = offset
						stagedDeleteOk[i] = true
					}
				}
				run[i].UpdateResult(0, uint64(size), false, err)
			}
		}
	}

	// The sync excludes writers and compaction via dataFileSyncLock but not
	// readers: nothing is published yet, so dropping the access lock here
	// lets same-volume reads proceed during the fsync.
	backend := v.DataBackend
	v.dataFileAccessLock.Unlock()
	syncErr := backend.Sync()
	v.dataFileAccessLock.Lock()
	v.checkSyncError(syncErr)
	if syncErr != nil {
		v.lastAppendAtNs = batchLastAppendAtNs
		batchErr := syncErr
		// Nothing was published: truncating the run's bytes is the whole
		// rollback, and no reader ever resolved them.
		if te := v.DataBackend.Truncate(end); te != nil {
			batchErr = errors.Join(syncErr,
				fmt.Errorf("truncate %s to %d: %w", v.DataBackend.Name(), end, te))
			v.markIoUnavailable(batchErr)
		}
		for i := 0; i < len(run); i++ {
			run[i].UpdateResult(0, 0, false, batchErr)
		}
		v.dataFileAccessLock.Unlock()
		for i := 0; i < len(run); i++ {
			run[i].Submit()
		}
		return
	}

	var refused error
	tookBack := false
	for i := 0; i < len(run); i++ {
		if refused != nil {
			run[i].UpdateResult(0, 0, false, refused)
			continue
		}
		if run[i].IsWriteRequest {
			if stagedWriteOk[i] {
				if perr := v.publishWriteRequest(run[i].N, stagedWriteOffsets[i], before[i], true); perr != nil {
					run[i].UpdateResult(0, 0, false, perr)
					refused = v.refusedAfter(perr)
				} else if derr := v.dropCancelledWrite(run[i].N, stagedWriteOffsets[i]); derr != nil {
					run[i].UpdateResult(0, 0, false, derr)
					tookBack = tookBack || errors.Is(derr, ErrorDeleted)
					// Its tombstone is behind the records of the run, so those stay.
					clear(before)
				}
			}
		} else if stagedDeleteOk[i] {
			if perr := v.publishDeleteRequest(run[i].N, stagedDeleteOffsets[i], before[i]); perr != nil {
				run[i].UpdateResult(0, 0, false, perr)
				refused = v.refusedAfter(perr)
			}
		}
	}
	v.dataFileAccessLock.Unlock()
	// One .idx sync per run, paired with the .dat sync above: the published
	// rows cannot be rolled back, so a failed sync fails every request in the
	// run instead of acknowledging an index entry that may not survive.
	if needIndexSync {
		var idxErr error
		if tookBack {
			idxErr = v.syncTakenBack(backend)
		}
		if idxErr == nil {
			idxErr = v.syncIndex()
		}
		if idxErr != nil {
			for i := 0; i < len(run); i++ {
				run[i].UpdateResult(0, 0, false, idxErr)
			}
		}
	}
	for i := 0; i < len(run); i++ {
		run[i].Submit()
	}
}

const (
	syncBatchMaxBytes    = 4 * 1024 * 1024
	syncBatchMaxRequests = 128
)

// SyncBatchOption tunes the volume's durable-write worker. Once the queue
// drains with the batch still below MinBytes and MinRequests, the batch stays
// open up to Wait for stragglers instead of paying an fsync per request.
type SyncBatchOption struct {
	MinBytes    int64
	MinRequests int
	Wait        time.Duration
}

var DefaultSyncBatchOption = SyncBatchOption{
	MinBytes:    1 * 1024 * 1024,
	MinRequests: syncBatchMaxRequests,
	Wait:        500 * time.Microsecond,
}

// syncBatchAfter arms the batch window; a var so tests can drive it.
var syncBatchAfter = time.After

// startWorker returns the volume's batch-write channel, creating it and its
// goroutine on first use, and nil once stopWorker has run.
func (v *Volume) startWorker() chan *needle.AsyncRequest {
	v.asyncWorkerLock.Lock()
	defer v.asyncWorkerLock.Unlock()
	if v.asyncWorkerClosed {
		return nil
	}
	if v.asyncRequestsChan != nil {
		return v.asyncRequestsChan
	}
	requests := make(chan *needle.AsyncRequest, syncBatchMaxRequests)
	v.asyncRequestsChan = requests
	syncBatch := DefaultSyncBatchOption
	if v.location != nil {
		syncBatch = v.location.syncBatch
	}
	go func() {
		chanClosed := false
		for {
			// chan closed. go thread will exit
			if chanClosed {
				break
			}
			currentRequests := make([]*needle.AsyncRequest, 0, syncBatchMaxRequests)
			currentBytesToWrite := int64(0)
			var batchDeadline time.Time
			var batchWait <-chan time.Time
			for {
				var request *needle.AsyncRequest
				queueOpen := true
				select {
				case request, queueOpen = <-requests:
				case <-batchWait:
				}
				// volume may be closed
				if !queueOpen {
					chanClosed = true
					break
				}
				if request == nil {
					break
				}
				if request.IsWriteRequest && MaxPossibleVolumeSize < v.ContentSize()+uint64(currentBytesToWrite+request.ActualSize) {
					request.Complete(0, 0, false,
						fmt.Errorf("volume size limit %d exceeded! current size is %d", MaxPossibleVolumeSize, v.ContentSize()))
					break
				}
				currentRequests = append(currentRequests, request)
				currentBytesToWrite += request.ActualSize
				// submit at most 4M bytes or 128 requests at one time to decrease request delay.
				if currentBytesToWrite >= syncBatchMaxBytes || len(currentRequests) >= syncBatchMaxRequests {
					break
				}
				// a refilled queue must not outwait the armed deadline
				if !batchDeadline.IsZero() && !time.Now().Before(batchDeadline) {
					break
				}
				if len(requests) > 0 {
					continue
				}
				if syncBatch.Wait <= 0 || currentBytesToWrite >= syncBatch.MinBytes || len(currentRequests) >= syncBatch.MinRequests {
					// a drained queue flushes right away once it holds enough
					break
				}
				// flushing now would sync a singleton batch; hold the window
				// open for stragglers, armed once per batch so the added
				// latency stays bounded by Wait
				if batchWait == nil {
					batchDeadline = time.Now().Add(syncBatch.Wait)
					batchWait = syncBatchAfter(syncBatch.Wait)
				}
			}
			if len(currentRequests) == 0 {
				continue
			}
			v.processBatch(currentRequests)
		}
	}()
	return requests
}

// stopWorker closes the batch-write channel so the worker drains what is queued
// and exits. It stays closed: a destroyed volume takes no more writes.
func (v *Volume) stopWorker() {
	v.asyncWorkerLock.Lock()
	defer v.asyncWorkerLock.Unlock()
	if v.asyncWorkerClosed {
		return
	}
	v.asyncWorkerClosed = true
	if v.asyncRequestsChan != nil {
		close(v.asyncRequestsChan)
		v.asyncRequestsChan = nil
	}
}

func (v *Volume) WriteNeedleBlob(needleId NeedleId, needleBlob []byte, size Size) error {
	return v.writeNeedleBlob(needleId, needleBlob, size, false)
}

// ErrNotRepaired marks a needle that RepairNeedle leaves as it is.
var ErrNotRepaired = errors.New("not repaired")

// RepairNeedle writes the record that another replica has of a needle, if the one of this
// volume is damaged. It leaves a needle alone that was deleted or written again meanwhile,
// and one of which the replica may have another version.
func (v *Volume) RepairNeedle(needleId NeedleId, needleBlob []byte, size Size) error {
	return v.writeNeedleBlob(needleId, needleBlob, size, true)
}

// checkRepair is for a caller that holds the locks of a write.
func (v *Volume) checkRepair(needleId NeedleId, needleBlob []byte, size Size, nv *needle_map.NeedleValue, found bool) error {
	if !found || nv.Size.IsDeleted() {
		return fmt.Errorf("%w: it was deleted", ErrNotRepaired)
	}
	if nv.Size != size {
		return fmt.Errorf("%w: it was written again", ErrNotRepaired)
	}
	offset, version := nv.Offset.ToActualOffset(), v.Version()
	intact, damaged := new(needle.Needle), new(needle.Needle)
	if err := intact.ReadBytes(needleBlob, offset, size, version); err != nil {
		return fmt.Errorf("%w: the other record is damaged, too: %v", ErrNotRepaired, err)
	}
	// The time of the write counts for the TTL, so the needle would come back.
	if isNeedleTtlExpired(intact, time.Now()) {
		return fmt.Errorf("%w: its TTL has passed", ErrNotRepaired)
	}
	record, err := needle.ReadNeedleBlob(v.DataBackend, offset, size, version)
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: the volume ends before its record, so nothing tells which version it was", ErrNotRepaired)
	}
	if isStorageIoError(err) {
		return fmt.Errorf("%w: its record cannot be read, so nothing tells which version it was: %v", ErrNotRepaired, err)
	}
	if err != nil {
		return err
	}
	if err := damaged.ReadBytes(record, offset, size, version); err == nil && damaged.Id == needleId {
		return fmt.Errorf("%w: it is not damaged", ErrNotRepaired)
	}
	// It is the same needle if the cookie is, and the data or the checksum of it.
	at := NeedleHeaderSize + int(size)
	checksum := util.BytesToUint32(record[at : at+needle.NeedleChecksumSize])
	if damaged.Cookie != intact.Cookie || checksum != uint32(intact.Checksum) && checksum != intact.Checksum.Value() && !bytes.Equal(damaged.Data, intact.Data) {
		return fmt.Errorf("%w: the other record may be another version of it", ErrNotRepaired)
	}
	return nil
}

func (v *Volume) writeNeedleBlob(needleId NeedleId, needleBlob []byte, size Size, repair bool) error {

	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.writingSince.Store(time.Now().UnixNano())
	defer v.writingSince.Store(0)
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()

	if err := v.UnavailableError(); err != nil {
		return err
	}

	if v.nm == nil || v.DataBackend == nil {
		return fmt.Errorf("volume %d is closed", v.Id)
	}
	// nm.Put on a read-only volume fails only after the blob is appended to .dat.
	if v.IsReadOnly() {
		return fmt.Errorf("volume %d is read only", v.Id)
	}
	if size.IsDeleted() {
		return fmt.Errorf("needle %d has invalid size %d", needleId, size)
	}

	// size indexes the needle and places the v3 append timestamp, so a caller using
	// the payload-only DataSize corrupts both, silently until the needle is read back.
	if len(needleBlob) < NeedleHeaderSize {
		return fmt.Errorf("needle %d blob of %d bytes is shorter than a needle header", needleId, len(needleBlob))
	}
	var blobHeader needle.Needle
	blobHeader.ParseNeedleHeader(needleBlob)
	if blobHeader.Size != size {
		return fmt.Errorf("needle %d size %d does not match its blob header size %d", needleId, size, blobHeader.Size)
	}
	if blobHeader.Id != needleId {
		return fmt.Errorf("needle %d blob header holds needle %d", needleId, blobHeader.Id)
	}
	// The blob is appended as is: its length must be the record this size takes in this volume's version.
	if actualSize := needle.GetActualSize(size, v.Version()); int64(len(needleBlob)) != actualSize {
		return fmt.Errorf("needle %d blob of %d bytes does not match the %d bytes size %d takes in a version %d volume", needleId, len(needleBlob), actualSize, size, v.Version())
	}

	if MaxPossibleVolumeSize < v.nm.ContentSize()+uint64(len(needleBlob)) {
		return fmt.Errorf("volume size limit %d exceeded! current size is %d", MaxPossibleVolumeSize, v.nm.ContentSize())
	}

	nv, ok, err := v.lookup(needleId)
	if err != nil {
		return err
	}
	if repair {
		if err := v.checkRepair(needleId, needleBlob, size, nv, ok); err != nil {
			return err
		}
	} else if ok && nv.Size == size {
		oldNeedle := new(needle.Needle)
		err := oldNeedle.ReadData(v.DataBackend, nv.Offset.ToActualOffset(), nv.Size, v.Version())
		if err == nil {
			newNeedle := new(needle.Needle)
			err = newNeedle.ReadBytes(needleBlob, nv.Offset.ToActualOffset(), size, v.Version())
			if err == nil && !oldNeedle.HasTtl() && !newNeedle.HasTtl() && oldNeedle.Id == newNeedle.Id && oldNeedle.Cookie == newNeedle.Cookie && oldNeedle.Checksum == newNeedle.Checksum && bytes.Equal(oldNeedle.Data, newNeedle.Data) {
				glog.V(0).Infof("needle %v already exists", needleId)
				return nil
			}
		}
	}
	if v.IsReadOnly() {
		return fmt.Errorf("volume %d is read only", v.Id)
	}
	before := v.lastAppendAtNs
	appendAtNs := needle.GetAppendAtNs(v.lastAppendAtNs)
	offset, err := needle.WriteNeedleBlob(v.DataBackend, needleBlob, size, appendAtNs, v.Version())

	v.checkReadWriteError(err)
	if err != nil {
		return err
	}
	v.lastAppendAtNs = appendAtNs

	// add to needle map
	if err = v.nm.Put(needleId, ToOffset(int64(offset)), size); err != nil {
		v.checkReadOnlyDisk(err)
		err = fmt.Errorf("index needle %d of volume %d at offset %d: %w", needleId, v.Id, offset, err)
		glog.V(0).Info(err)
		v.takeBack(offset, &before, err)
		return err
	}
	v.noteWrite(needleId, appendAtNs)
	return nil
}
