package weed_server

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// clampTierConcurrency bounds a per-request transfer concurrency so a direct
// gRPC caller cannot spawn an unbounded number of network workers.
const maxTierConcurrency = 1024

func clampTierConcurrency(n int) int {
	if n < 0 {
		return 0
	}
	if n > maxTierConcurrency {
		return maxTierConcurrency
	}
	return n
}

// claimTierMove also refuses while a copy replaces the volume's files. It runs
// under the copy guard, so a copy either holds the guard first or sees the claim.
func (vs *VolumeServer) claimTierMove(vid uint32) (release func(), err error) {
	guard := vs.volumeCopyGuard(vid)
	guard.Lock()
	defer guard.Unlock()
	if guard.copying {
		return nil, status.Errorf(codes.Unavailable, "volume %d is being copied", vid)
	}
	if _, loaded := vs.tierMovesInFlight.LoadOrStore(vid, struct{}{}); loaded {
		return nil, status.Errorf(codes.Unavailable, "volume %d tier move already in progress", vid)
	}
	return func() { vs.tierMovesInFlight.Delete(vid) }, nil
}

// VolumeTierMoveDatToRemote copy dat file to a remote tier
func (vs *VolumeServer) VolumeTierMoveDatToRemote(req *volume_server_pb.VolumeTierMoveDatToRemoteRequest, stream volume_server_pb.VolumeServer_VolumeTierMoveDatToRemoteServer) error {
	if err := vs.checkGrpcAdminAuth(stream.Context()); err != nil {
		return err
	}
	if err := vs.CheckMaintenanceMode(); err != nil {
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
	diskFile, ok := v.DataBackend.(*backend.DiskFile)
	if !ok {
		// Already on the remote tier. An earlier call may have failed only to
		// sync the .vif rename, and success means it is durable.
		if err := util.FsyncDir(filepath.Dir(v.FileName(".vif"))); err != nil {
			return fmt.Errorf("volume %d is tiered, fsync dir of its .vif: %w", req.VolumeId, err)
		}
		if !req.KeepLocalDatFile {
			return removeLeftDat(v)
		}
		return nil
	}
	_, modTime, err := diskFile.GetStat()
	if err != nil {
		return fmt.Errorf("stat data file %s: %v", diskFile.Name(), err)
	}

	// check valid storage backend type
	backendStorage, found := backend.BackendStorages[req.DestinationBackendName]
	if !found {
		var keys []string
		for key := range backend.BackendStorages {
			keys = append(keys, key)
		}
		return fmt.Errorf("destination %s not found, supported: %v", req.DestinationBackendName, keys)
	}

	// check whether the existing backend storage is the same as requested
	// if same, skip
	backendType, backendId := backend.BackendNameToTypeId(req.DestinationBackendName)
	for _, remoteFile := range v.VolumeInfoSnapshot().GetFiles() {
		if remoteFile.BackendType == backendType && remoteFile.BackendId == backendId {
			return fmt.Errorf("destination %s already exists", req.DestinationBackendName)
		}
	}

	startTime := time.Now()
	fn := func(progressed int64, percentage float32) error {
		now := time.Now()
		if now.Sub(startTime) < time.Second {
			return nil
		}
		startTime = now
		return stream.Send(&volume_server_pb.VolumeTierMoveDatToRemoteResponse{
			Processed:           progressed,
			ProcessedPercentage: percentage,
		})
	}

	// copy the data file
	key, size, err := backendStorage.CopyFile(diskFile.File, fn, clampTierConcurrency(int(req.Concurrency)))
	if err != nil {
		return fmt.Errorf("backend %s copy file %s: %v", req.DestinationBackendName, diskFile.Name(), err)
	}

	// record the remote file and switch to it, unless a compaction commit
	// replaced the .dat while it was being copied
	if err := v.AttachRemoteDatFile(diskFile, &volume_server_pb.RemoteFile{
		BackendType:  backendType,
		BackendId:    backendId,
		Key:          key,
		Offset:       0,
		FileSize:     uint64(size),
		ModifiedTime: uint64(modTime.Unix()),
		Extension:    ".dat",
	}); err != nil {
		// Remove the copy unless the .vif already names it.
		recorded := false
		for _, f := range v.VolumeInfoSnapshot().GetFiles() {
			if f.Key == key && f.BackendType == backendType && f.BackendId == backendId {
				recorded = true
			}
		}
		if !recorded {
			if delErr := backendStorage.DeleteFile(key); delErr != nil {
				glog.Warningf("volume %d: remove unused remote copy %s: %v", v.Id, key, delErr)
			}
		}
		return fmt.Errorf("volume %d failed to attach remote file: %v", v.Id, err)
	}
	// Deletes must reach the index now, not only after the next restart.
	v.MarkTieredDeletable()

	if !req.KeepLocalDatFile {
		os.Remove(v.FileName(".dat"))
	}

	return nil
}

// removeLeftDat removes the .dat that an earlier upload left beside the remote copy of a
// tiered volume: one that was to keep it, or that failed after the copy was recorded.
// The remote copy is the only one then, so its end is read and compared first.
func removeLeftDat(v *storage.Volume) error {
	name := v.FileName(".dat")
	dat, err := os.Open(name)
	if os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return fmt.Errorf("open data file %s: %w", name, err)
	}
	err = sameEnd(dat, v.DataBackend)
	dat.Close()
	if err != nil {
		return fmt.Errorf("volume %d keeps its data file %s: %w", v.Id, name, err)
	}
	if err := os.Remove(name); err != nil {
		return fmt.Errorf("remove data file %s: %w", name, err)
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
	local, copied := make([]byte, min(size, 4096)), make([]byte, min(size, 4096))
	if _, err := dat.ReadAt(local, size-int64(len(local))); err != nil && err != io.EOF {
		return err
	}
	if n, err := remote.ReadAt(copied, size-int64(len(copied))); n < len(copied) {
		return fmt.Errorf("read the remote copy: %w", err)
	}
	if !bytes.Equal(local, copied) {
		return errors.New("the remote copy is another one")
	}
	return nil
}
