package storage

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
)

// GetVolumeInfo returns live metadata. Callers must exclude concurrent changes.
// Use VolumeInfoSnapshot for a mounted volume.
func (v *Volume) GetVolumeInfo() *volume_server_pb.VolumeInfo {
	v.superBlockAccessLock.Lock()
	defer v.superBlockAccessLock.Unlock()
	return v.volumeInfo
}

// VolumeInfoSnapshot returns a copy that can be marshaled after the locks are
// released. dataFileAccessLock excludes a compaction or relocation reload.
func (v *Volume) VolumeInfoSnapshot() *volume_server_pb.VolumeInfo {
	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()
	v.volumeInfoRWLock.RLock()
	defer v.volumeInfoRWLock.RUnlock()
	return proto.CloneOf(v.volumeInfo)
}

func (v *Volume) maybeLoadVolumeInfo() (found bool) {

	var err error
	var hasRemoteFile bool
	v.volumeInfo, hasRemoteFile, found, err = volume_info.MaybeLoadVolumeInfo(v.FileName(".vif"))
	v.hasRemoteFile.Store(hasRemoteFile)
	internVolumeInfoStrings(v.volumeInfo)

	if v.volumeInfo.Version == 0 {
		v.volumeInfo.Version = uint32(needle.GetCurrentVersion())
	}

	if hasRemoteFile {
		glog.V(0).Infof("volume %d is tiered to %s as %s and read only", v.Id,
			v.volumeInfo.Files[0].BackendName(), v.volumeInfo.Files[0].Key)
	} else {
		if v.volumeInfo.BytesOffset == 0 {
			v.volumeInfo.BytesOffset = uint32(types.OffsetSize)
		}
	}

	if v.volumeInfo.BytesOffset != 0 && v.volumeInfo.BytesOffset != uint32(types.OffsetSize) {
		var m string
		if types.OffsetSize == 5 {
			m = "without"
		} else {
			m = "with"
		}
		glog.Exitf("BytesOffset mismatch in volume info file %s, try use binary version %s large_disk", v.FileName(".vif"), m)
		return
	}

	if err != nil {
		glog.Warningf("load volume %d.vif file: %v", v.Id, err)
		return
	}

	return

}

// internVolumeInfoStrings shares the values every volume's .vif repeats. A
// tiered volume names its replication and its backend on every load, and the
// decode allocates a fresh copy of each, so a server holding millions of them
// otherwise holds millions of copies of the same handful of names. The remote
// key is left alone: it names one volume.
func internVolumeInfoStrings(volumeInfo *volume_server_pb.VolumeInfo) {
	volumeInfo.Replication = internVolumeString(volumeInfo.Replication)
	for _, remoteFile := range volumeInfo.GetFiles() {
		remoteFile.BackendType = internVolumeString(remoteFile.BackendType)
		remoteFile.BackendId = internVolumeString(remoteFile.BackendId)
		remoteFile.Extension = internVolumeString(remoteFile.Extension)
	}
}

func (v *Volume) HasRemoteFile() bool {
	return v.hasRemoteFile.Load()
}

// LoadRemoteFile swaps the data backend to the remote tier object under
// dataFileAccessLock. Call this from a context that does NOT already hold the
// lock — the live tier-upload handler, where the heartbeat may be reading the
// backend concurrently. load() must instead use loadRemoteFileLocked, since it
// can be reached with the lock already held (CommitCompact).
func (v *Volume) LoadRemoteFile() error {
	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()
	return v.loadRemoteFileLocked()
}

// MarkTieredDeletable gives a volume whose data has just moved to the remote
// tier the flags a restart gives it (load(): a tiered volume refuses writes and
// accepts deletes). volume.tier.upload marks the volume read-only without
// deletes before the upload; left that way, every delete until the next
// restart is refused, the filer drops it, and the needle's bytes stay in the
// remote object where no vacuum can find them.
//
// Only for a single-copy volume: the shell copies the uploaded replica's .idx
// and .vif to the other replicas after the upload, and a tombstone written
// before that copy would reach one replica only; a replicated volume keeps
// refusing deletes until its next load, as before. An I/O quarantine is left
// alone, and so is a volume past the I/O error tolerance that the next
// heartbeat will quarantine. Otherwise the flags are the ones load() gives
// every tiered volume.
func (v *Volume) MarkTieredDeletable() bool {
	if rp := v.SuperBlock.ReplicaPlacement; rp != nil && rp.GetCopyCount() > 1 {
		return false
	}
	// Check the I/O state under noWriteLock: CollectHeartbeat marks the
	// quarantine before it takes noWriteLock to refuse deletes, so either the
	// check below sees the quarantine, or the heartbeat's refusal lands after
	// this change and stays.
	v.noWriteLock.Lock()
	defer v.noWriteLock.Unlock()
	if !v.HasRemoteFile() {
		return false
	}
	if ioErr, ioCount, quarantined := v.getIoErrorState(); quarantined || (ioErr != nil && ioCount >= IoErrorTolerance) {
		return false
	}
	v.noWriteOrDelete = false
	v.noWriteCanDelete = true
	return true
}

// loadRemoteFileLocked swaps the data backend to the remote tier object. The
// caller must hold dataFileAccessLock or be single-threaded (load() during
// construction or a compaction-commit reload). It marks the volume tiered in the
// same locked step so a later heartbeat does not treat a removed local .dat as a
// phantom volume and stop reporting it to the master.
func (v *Volume) loadRemoteFileLocked() error {
	// Callers only reach here for a tiered volume (HasRemoteFile / a just-appended
	// remote file), but guard the index so a stray call is a clean error, not a panic.
	if len(v.volumeInfo.GetFiles()) == 0 {
		return fmt.Errorf("volume %d has no remote file to load", v.Id)
	}
	tierFile := v.volumeInfo.GetFiles()[0]
	backendStorage, found := backend.BackendStorages[tierFile.BackendName()]
	if !found {
		return fmt.Errorf("backend storage %s not found", tierFile.BackendName())
	}
	v.swapDataBackendLocked(backendStorage.NewStorageFile(tierFile.Key, v.volumeInfo), true)
	// The remote file takes no appends. Refuse them before the data-file locks
	// are released to a waiting write, and after the swap: MarkVolumeWritable
	// clears the flag while HasRemoteFile is false. A mark that refuses deletes
	// too stays.
	v.noWriteLock.Lock()
	if !v.noWriteOrDelete {
		v.noWriteCanDelete = true
	}
	v.noWriteLock.Unlock()
	return nil
}

// AttachRemoteDatFile records remoteFile, a copy of the .dat read from source,
// in the volume's .vif and switches the data backend to it. It refuses when
// source is no longer the volume's data backend: a compaction commit since the
// copy replaced the .dat and the index, and the copy has the old layout. It
// also refuses when source is no longer the size of the copy: a write landed
// after the copy read the file, and the copy does not hold it. The checks, the
// .vif write and the switch happen under the data-file locks, so a commit or a
// write either lands before (and is seen here) or after (and refuses a tiered
// volume).
func (v *Volume) AttachRemoteDatFile(source backend.BackendStorageFile, remoteFile *volume_server_pb.RemoteFile) error {
	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()
	if v.DataBackend != source {
		return fmt.Errorf("volume %d data file changed during the copy (compacted or reloaded)", v.Id)
	}
	diskFile, ok := source.(*backend.DiskFile)
	if !ok {
		return fmt.Errorf("volume %d data file is not on local disk", v.Id)
	}
	// The physical size, as the copy read it: GetStat pads an unaligned tail.
	stat, err := diskFile.File.Stat()
	if err != nil {
		return fmt.Errorf("stat volume %d data file: %w", v.Id, err)
	}
	if uint64(stat.Size()) != remoteFile.FileSize {
		return fmt.Errorf("volume %d data file is %d bytes, the copy holds %d: written during the copy", v.Id, stat.Size(), remoteFile.FileSize)
	}
	// Release volumeInfoRWLock before loadRemoteFileLocked takes noWriteLock:
	// MarkVolumeWritable holds noWriteLock while persisting the mark.
	v.volumeInfoRWLock.Lock()
	// Save the prospective list before publishing it to the heartbeat.
	pending := proto.CloneOf(v.volumeInfo)
	pending.Files = append(v.volumeInfo.GetFiles(), remoteFile)
	err = v.saveVolumeInfoLocked(pending)
	var ndErr *volume_info.NotCrashDurableError
	if err != nil && !errors.As(err, &ndErr) {
		v.volumeInfoRWLock.Unlock()
		return fmt.Errorf("save remote file info: %w", err)
	}
	if pending.ExpireAtSec != v.volumeInfo.ExpireAtSec {
		v.volumeInfo.ExpireAtSec = pending.ExpireAtSec
	}
	v.superBlockAccessLock.Lock()
	v.volumeInfo.Files = pending.Files
	v.superBlockAccessLock.Unlock()
	v.volumeInfoRWLock.Unlock()
	// A NotCrashDurableError means the rename committed: serve from the
	// copy but report the error so the caller keeps the local .dat.
	loadErr := v.loadRemoteFileLocked()
	if err != nil {
		if loadErr != nil {
			return fmt.Errorf("save remote file info: %w; load remote file: %v", err, loadErr)
		}
		return fmt.Errorf("save remote file info: %w", err)
	}
	return loadErr
}

// RemoveLeftDat removes the .dat that an earlier upload left beside the remote copy of a
// tiered volume: one that was to keep it, or that failed after the copy was recorded.
// The remote copy is the only one then, so its end is read and compared first.
func (v *Volume) RemoveLeftDat() error {
	name := v.FileName(".dat")
	dat, err := os.Open(name)
	if os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return fmt.Errorf("open data file %s: %w", name, err)
	}
	v.dataFileAccessLock.RLock()
	remote := v.DataBackend
	v.dataFileAccessLock.RUnlock()
	if _, isLocal := remote.(*backend.DiskFile); remote == nil || isLocal {
		err = errors.New("the volume does not read a remote copy")
	} else {
		err = sameEnd(dat, remote)
	}
	dat.Close()
	if err == nil {
		// While the remote copy was read, the volume can have been deleted, and the
		// file be that of a new one.
		v.dataFileAccessLock.Lock()
		defer v.dataFileAccessLock.Unlock()
		if v.DataBackend == remote {
			err = os.Remove(name)
		} else {
			err = errors.New("the volume was deleted or loaded again meanwhile")
		}
	}
	if err != nil {
		return fmt.Errorf("volume %d keeps its data file %s: %w", v.Id, name, err)
	}
	return nil
}

func sameEnd(dat *os.File, remote backend.BackendStorageFile) error {
	stat, err := dat.Stat()
	if err != nil {
		return err
	}
	size, _, err := remote.GetStat()
	if err != nil {
		return fmt.Errorf("stat the remote copy: %w", err)
	}
	if stat.Size() != size {
		return fmt.Errorf("it has %d bytes, and the remote copy %d", stat.Size(), size)
	}
	start := size - 4096
	if start < 0 {
		start = 0
	}
	local, copied := make([]byte, size-start), make([]byte, size-start)
	if _, err := dat.ReadAt(local, start); err != nil && err != io.EOF {
		return err
	}
	if n, err := remote.ReadAt(copied, start); n < len(copied) {
		return fmt.Errorf("read the remote copy: %w", err)
	}
	if !bytes.Equal(local, copied) {
		return errors.New("the remote copy is another one")
	}
	return nil
}

// RemoveRemoteFileInfo drops the downloaded file from the .vif. Reject a
// stale completion rather than removing a different file.
func (v *Volume) RemoveRemoteFileInfo(name, key string) error {
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()
	v.volumeInfoRWLock.Lock()
	defer v.volumeInfoRWLock.Unlock()
	files := v.volumeInfo.GetFiles()
	if len(files) == 0 || files[0].BackendName() != name || files[0].Key != key {
		return fmt.Errorf("volume %d remote file changed during the download", v.Id)
	}
	// The remote backend keeps the old VolumeInfo for GetStat and ReadAt.
	// Leave its Files intact for readers already using that backend.
	local := proto.CloneOf(v.volumeInfo)
	local.Files = files[1:]
	err := v.saveVolumeInfoLocked(local)
	var ndErr *volume_info.NotCrashDurableError
	if err != nil && !errors.As(err, &ndErr) {
		return err
	}
	v.superBlockAccessLock.Lock()
	v.volumeInfo = local
	v.superBlockAccessLock.Unlock()
	return err
}

func (v *Volume) SaveVolumeInfo() error {
	v.volumeInfoRWLock.Lock()
	defer v.volumeInfoRWLock.Unlock()
	return v.saveVolumeInfoLocked(v.volumeInfo)
}

func (v *Volume) saveVolumeInfoLocked(info *volume_server_pb.VolumeInfo) error {

	tierFileName := v.FileName(".vif")
	if expireAtSec := v.ExpireAtSec(); expireAtSec > 0 {
		info.ExpireAtSec = expireAtSec
	}

	return saveVolumeInfoFile(tierFileName, info)

}

// saveVolumeInfoFile writes a .vif; tests replace it to inject failures.
var saveVolumeInfoFile = volume_info.SaveVolumeInfo
