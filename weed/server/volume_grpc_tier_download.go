package weed_server

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// VolumeTierMoveDatFromRemote copy dat file from a remote tier to local volume server
func (vs *VolumeServer) VolumeTierMoveDatFromRemote(req *volume_server_pb.VolumeTierMoveDatFromRemoteRequest, stream volume_server_pb.VolumeServer_VolumeTierMoveDatFromRemoteServer) error {
	if err := vs.checkGrpcAdminAuth(stream.Context()); err != nil {
		return err
	}
	release, err := vs.claimTierMove(req.VolumeId)
	if err != nil {
		return err
	}
	defer release()

	// find existing volume
	v := vs.store.GetVolume(needle.VolumeId(req.VolumeId))
	if v == nil {
		return fmt.Errorf("volume %d not found", req.VolumeId)
	}

	// verify the collection
	if v.Collection != req.Collection {
		return fmt.Errorf("existing collection:%v unexpected input: %v", v.Collection, req.Collection)
	}

	// locate the disk file
	files := v.VolumeInfoSnapshot().GetFiles()
	if len(files) == 0 || files[0].GetKey() == "" {
		return fmt.Errorf("volume %d is already on local disk", req.VolumeId)
	}
	storageName, storageKey := files[0].BackendName(), files[0].Key
	remoteFileModifiedTime := files[0].GetModifiedTime()

	// check whether the local .dat already exists
	_, ok := v.DataBackend.(*backend.DiskFile)
	if ok {
		return fmt.Errorf("volume %d is already on local disk", req.VolumeId)
	}

	// check valid storage backend type
	backendStorage, found := backend.BackendStorages[storageName]
	if !found {
		var keys []string
		for key := range backend.BackendStorages {
			keys = append(keys, key)
		}
		return fmt.Errorf("remote storage %s not found from supported: %v", storageName, keys)
	}

	startTime := time.Now()
	fn := func(progressed int64, percentage float32) error {
		now := time.Now()
		if now.Sub(startTime) < time.Second {
			return nil
		}
		startTime = now
		return stream.Send(&volume_server_pb.VolumeTierMoveDatFromRemoteResponse{
			Processed:           progressed,
			ProcessedPercentage: percentage,
		})
	}
	// Download beside the .dat: a file left by a crash or kept by the upload is
	// only replaced by a complete one.
	datFileName := v.FileName(".dat")
	stagedDatFileName := datFileName + ".tmp"
	size, err := backendStorage.DownloadFile(stagedDatFileName, storageKey, fn, clampTierConcurrency(int(req.Concurrency)))
	if err != nil {
		os.Remove(stagedDatFileName)
		return fmt.Errorf("backend %s copy file %s: %v", storageName, datFileName, err)
	}
	if want := files[0].GetFileSize(); want > 0 && uint64(size) != want {
		os.Remove(stagedDatFileName)
		return status.Errorf(codes.FailedPrecondition, "volume %d: %s on %s has %d bytes, the volume has %d", v.Id, storageKey, storageName, size, want)
	}
	if remoteFileModifiedTime > 0 {
		modifiedTime := time.Unix(int64(remoteFileModifiedTime), 0)
		// best-effort: a cosmetic mtime failure should not abort an otherwise
		// complete tier-down, matching the EC copy path
		if err := os.Chtimes(stagedDatFileName, modifiedTime, modifiedTime); err != nil {
			glog.Warningf("volume %d restore data file %s modified time: %v", v.Id, datFileName, err)
		}
	}
	if vs.store.GetVolume(v.Id) != v {
		os.Remove(stagedDatFileName)
		return fmt.Errorf("volume %d was deleted or loaded again during the download", v.Id)
	}
	if err := os.Rename(stagedDatFileName, datFileName); err != nil {
		os.Remove(stagedDatFileName)
		return fmt.Errorf("volume %d rename %s: %v", v.Id, stagedDatFileName, err)
	}

	// fsync the containing directory so the new .dat and the about-to-be-rewritten
	// .vif are durably linked before we touch the shared remote object.
	if err := fsyncDir(filepath.Dir(datFileName)); err != nil {
		return fmt.Errorf("volume %d fsync dir for %s: %v", v.Id, datFileName, err)
	}

	// Trim the remote file reference and persist the .vif (util.WriteFile fsyncs it)
	// BEFORE deleting the remote object. After this the .vif no longer references the
	// remote object, so a crash before DeleteFile merely leaks the remote object while
	// the volume reloads its local .dat as non-remote. The volume must NEVER be left
	// with a .vif referencing the remote object while that object is deleted.
	if err := v.RemoveRemoteFileInfo(storageName, storageKey); err != nil {
		var ndErr *volume_info.NotCrashDurableError
		if !errors.As(err, &ndErr) {
			return fmt.Errorf("volume %d failed to save remote file info: %v", v.Id, err)
		}
		// The .vif is committed but may not be crash-durable. Continue
		// with the backend switch and remote deletion since the metadata
		// already reflects the local-only state.
		glog.Warningf("volume %d saved remote file info but not crash-durable: %v", v.Id, err)
	}

	// Swap the data backend from the remote storage to the now-local .dat on BOTH
	// paths, so a KeepRemoteDatFile=true download still leaves the replica serving
	// from local disk (hasRemoteFile=false) rather than the shared remote object.
	if err := swapToLocalDatBackend(v, datFileName); err != nil {
		return fmt.Errorf("volume %d failed to open local dat file %s: %v", v.Id, datFileName, err)
	}

	// fsync the directory again so the rewritten .vif is durable before the
	// remote object is removed. The swap comes first: the .vif no longer names
	// the remote object, so a failed sync must not leave the volume on it.
	if err := fsyncDir(filepath.Dir(datFileName)); err != nil {
		return fmt.Errorf("volume %d fsync dir after saving volume info: %v", v.Id, err)
	}

	if req.KeepRemoteDatFile {
		// Surviving replicas still reference this object; keep it intact.
		return nil
	}

	// remove remote file: only the last replica to download deletes the shared object.
	if err := backendStorage.DeleteFile(storageKey); err != nil {
		return fmt.Errorf("volume %d failed to delete remote file %s: %v", v.Id, storageKey, err)
	}

	return nil
}

// swapToLocalDatBackend closes the remote data backend and opens the downloaded
// local .dat as a DiskFile so reads are served from local disk.
func swapToLocalDatBackend(v *storage.Volume, datFileName string) error {
	dataFile, err := backend.OpenVolumeFile(datFileName, os.O_RDWR)
	if err != nil {
		return err
	}
	// Swap under the volume's data lock so concurrent reads never see a closed
	// or half-swapped backend, clearing hasRemoteFile in the same step since the
	// volume now serves from the local .dat.
	v.SwapDataBackend(backend.NewDiskFile(dataFile), false)
	return nil
}

// fsyncDir flushes a directory entry so renamed/created files within it survive
// a crash. Directory fsync is unsupported on Windows, so it is skipped there.
func fsyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
