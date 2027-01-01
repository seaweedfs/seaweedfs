package storage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	"slices"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
)

var (
	// Match .ec00 through .ec999 (currently only .ec00-.ec31 are used)
	// Using \d{2,3} for future-proofing if MaxShardCount is ever increased beyond 99
	re = regexp.MustCompile(`\.ec\d{2,3}`)
)

// markEcDestroying records a pending destroy for vid and returns the channel
// closed when it finishes. Callers must hold ecVolumesLock for writing.
func (l *DiskLocation) markEcDestroying(vid needle.VolumeId) chan struct{} {
	if l.ecVolumesDestroying == nil {
		l.ecVolumesDestroying = make(map[needle.VolumeId]chan struct{})
	}
	done := make(chan struct{})
	l.ecVolumesDestroying[vid] = done
	return done
}

func (l *DiskLocation) FindEcVolume(vid needle.VolumeId) (*erasure_coding.EcVolume, bool) {
	l.ecVolumesLock.RLock()
	defer l.ecVolumesLock.RUnlock()

	ecVolume, ok := l.ecVolumes[vid]
	if ok {
		return ecVolume, true
	}
	return nil, false
}

func (l *DiskLocation) DestroyEcVolume(vid needle.VolumeId) {
	l.ecVolumesLock.Lock()
	ecVolume, found := l.ecVolumes[vid]
	var done chan struct{}
	if found {
		done = l.markEcDestroying(vid)
		delete(l.ecVolumes, vid)
	}
	l.ecVolumesLock.Unlock()

	if !found {
		return
	}
	// Destroy outside the write lock: EcVolume.Destroy's Close waits on the
	// deletion-journal lock, which a running ec.decode can hold — under the
	// map lock that wait would stall every EC lookup and invert the
	// map->journal lock order.
	ecVolume.Destroy()

	// The tombstone stays after close() as this vid's destroy generation: a
	// remount compares it before and after opening files to spot a destroy
	// that ran inside the window. The next successful mount clears it.
	close(done)
}

// UnloadEcVolume drops the in-memory EcVolume for vid from this one disk without
// deleting files. Exported for the generation-fenced teardown, which unloads only
// the strictly-older disks rather than node-wide.
func (l *DiskLocation) UnloadEcVolume(vid needle.VolumeId) {
	l.unloadEcVolume(vid)
}

// unloadEcVolume removes an EC volume from memory without deleting its files on disk.
// This is useful for distributed EC volumes where shards may be on other servers.
func (l *DiskLocation) unloadEcVolume(vid needle.VolumeId) {
	var toClose *erasure_coding.EcVolume
	l.ecVolumesLock.Lock()
	if ecVolume, found := l.ecVolumes[vid]; found {
		toClose = ecVolume
		delete(l.ecVolumes, vid)
	}
	l.ecVolumesLock.Unlock()

	// Close outside the lock to avoid holding write lock during I/O
	if toClose != nil {
		toClose.Close()
	}
}

func (l *DiskLocation) CollectEcShards(vid needle.VolumeId, shardFileNames []string) (ecVolume *erasure_coding.EcVolume, found bool) {
	l.ecVolumesLock.RLock()
	defer l.ecVolumesLock.RUnlock()

	ecVolume, found = l.ecVolumes[vid]
	if !found {
		return
	}
	for _, ecShard := range ecVolume.Shards {
		if ecShard.ShardId < erasure_coding.ShardId(len(shardFileNames)) {
			shardFileNames[ecShard.ShardId] = erasure_coding.EcShardFileName(ecVolume.Collection, l.Directory, int(ecVolume.VolumeId)) + erasure_coding.ToExt(int(ecShard.ShardId))
		}
	}
	return
}

func (l *DiskLocation) FindEcShard(vid needle.VolumeId, shardId erasure_coding.ShardId) (*erasure_coding.EcVolumeShard, bool) {
	l.ecVolumesLock.RLock()
	defer l.ecVolumesLock.RUnlock()

	ecVolume, ok := l.ecVolumes[vid]
	if !ok {
		return nil, false
	}
	for _, ecShard := range ecVolume.Shards {
		if ecShard.ShardId == shardId {
			return ecShard, true
		}
	}
	return nil, false
}

// HasEcxFileOnDisk reports whether this disk has a sealed .ecx index file
// for the given (collection, vid). Unlike FindEcVolume this does not
// require the EC volume to be mounted in memory, which makes it the right
// primitive for placement decisions during ec.balance / ec.rebuild flows
// where shards may arrive before any mount has happened on the receiving
// disk. Without checking the on-disk state, auto-select can split shards
// from the .ecx that travels with the first shard, which is the source of
// the orphan-shard layout reported in #9212.
func (l *DiskLocation) HasEcxFileOnDisk(collection string, vid needle.VolumeId) bool {
	// Prefer the local data directory, where the index sits co-located with the
	// shards during a move or reconstruct, then the shared IdxDirectory.
	// A 0-byte .ecx is a corrupt stub left by a failed EC distribute copy;
	// it cannot drive mount and must not steer placement decisions toward
	// this disk. Treat it as absent so the caller falls through to a
	// sibling disk that may hold a valid index.
	dataBase := erasure_coding.EcShardFileName(collection, l.Directory, int(vid))
	if info, err := os.Stat(dataBase + ".ecx"); err == nil && !info.IsDir() && info.Size() > 0 {
		return true
	}
	if l.IdxDirectory != l.Directory {
		idxBase := erasure_coding.EcShardFileName(collection, l.IdxDirectory, int(vid))
		if info, err := os.Stat(idxBase + ".ecx"); err == nil && !info.IsDir() && info.Size() > 0 {
			return true
		}
	}
	return false
}

func (l *DiskLocation) LoadEcShard(collection string, vid needle.VolumeId, shardId erasure_coding.ShardId) (*erasure_coding.EcVolume, error) {
	return l.loadEcShardWithIdxDir(collection, vid, shardId, l.IdxDirectory, nil)
}

// loadEcShardWithIdxDir is like LoadEcShard but uses the supplied idxDir as
// the source of .ecx / .ecj rather than this disk's own IdxDirectory. The
// orphan-shard reconciliation calls this with a sibling disk's idx folder
// when shards live on a disk that does not own the index files itself
// (issue #9212).
func (l *DiskLocation) loadEcShardWithIdxDir(collection string, vid needle.VolumeId, shardId erasure_coding.ShardId, idxDir string, mount *ecShardMount) (*erasure_coding.EcVolume, error) {

	// A destroy-in-progress or already-finished one leaves a tombstone; it
	// stays in the map until a mount clears it, so comparing the channel
	// before and after opening the shard detects any destroy that could have
	// unlinked the files in between — including one that ran to completion
	// inside the window.
	var ecVolumeShard *erasure_coding.EcVolumeShard
	for {
		l.ecVolumesLock.Lock()
		gen := l.ecVolumesDestroying[vid]
		l.ecVolumesLock.Unlock()
		if gen != nil {
			select {
			case <-gen:
				// Destroy already finished; the closed tombstone is the
				// generation token the post-open recheck compares against.
			default:
				// Destroy in flight: its unlinks could detach anything this
				// mount opens, so wait it out and take a fresh generation.
				<-gen
				continue
			}
		}

		var err error
		ecVolumeShard, err = erasure_coding.NewEcVolumeShard(l.DiskType, l.Directory, collection, vid, shardId)
		if err != nil {
			if err == os.ErrNotExist {
				return nil, os.ErrNotExist
			}
			return nil, fmt.Errorf("failed to create ec shard %d.%d: %w", vid, shardId, err)
		}

		l.ecVolumesLock.Lock()
		if cur := l.ecVolumesDestroying[vid]; cur != gen {
			// A destroy intervened while the shard was being opened; its
			// unlink may have detached the file. Drop the handle, wait for
			// the destroy, and retry on a clean slate.
			l.ecVolumesLock.Unlock()
			ecVolumeShard.Unmount() // release the gauge the constructor's Mount took
			ecVolumeShard.Close()
			if cur != nil {
				<-cur
			}
			continue
		}
		break
	}
	defer l.ecVolumesLock.Unlock()
	ecVolume, found := l.ecVolumes[vid]
	if !found {
		var err error
		ecVolume, err = erasure_coding.NewEcVolume(l.DiskType, l.Directory, idxDir, collection, vid, l.storeDirs...)
		if err != nil {
			ecVolumeShard.Unmount()
			ecVolumeShard.Close()
			// Wrap with %w so MountEcShards / startup reconcile can use
			// errors.Is(err, os.ErrNotExist) to decide whether to try the
			// next local disk vs. surface the failure.
			return nil, fmt.Errorf("failed to create ec volume %d: %w", vid, err)
		}
		l.ecVolumes[vid] = ecVolume
		// Fresh generation for this vid: the next destroy sets a new
		// tombstone rather than matching the cleared one.
		delete(l.ecVolumesDestroying, vid)
	}
	added, err := ecVolume.AddEcVolumeShard(ecVolumeShard)
	if err != nil {
		// The shard could not be registered (e.g. a 0-byte file beside an
		// index with entries). Leave nothing behind: close the opened shard,
		// and remove the EcVolume if this call just created it and it holds
		// no shards — a zero-shard registration would advertise a mount that
		// serves no data while pinning its descriptors.
		ecVolumeShard.Unmount() // release the gauge the constructor's Mount took
		ecVolumeShard.Close()
		if !found && len(ecVolume.Shards) == 0 {
			delete(l.ecVolumes, vid)
			ecVolume.Close()
		}
		return nil, err
	}
	if !added {
		// Already registered on this disk (a mount retry): the existing
		// shard keeps serving; release the duplicate's fd and gauge so
		// repeated LoadEcShard calls don't leak either.
		ecVolumeShard.Unmount()
		ecVolumeShard.Close()
	}

	if mount != nil {
		// Use one quarantine decision for the override and the mount result.
		_, _, mount.quarantined = ecVolume.GetIoErrorState()
		if mount.quarantined {
			return ecVolume, nil
		}
		// Apply the orchestrator-supplied source disk type so the EC
		// volume reports under it instead of the location's. Empty means
		// "fall back to location's disk type" (#9423).
		if mount.sourceDiskType != "" {
			ecVolume.SetDiskType(types.ToDiskType(mount.sourceDiskType))
		}
		mount.diskType = ecVolume.DiskType()
		mount.shardSize = ecVolume.ShardSize()
	}
	return ecVolume, nil
}

// ReopenEcShard swaps the mounted shard's descriptor for a fresh open of its
// on-disk file while leaving the volume's registration — and therefore the
// master's view — untouched. It exists for the in-place rebuild path:
// RebuildEcFiles renames a regenerated shard over the file a mounted handle is
// still serving, and reopening repoints reads at the repaired file without
// the delete/add heartbeat flip-flop an unmount+remount would send.
func (l *DiskLocation) ReopenEcShard(vid needle.VolumeId, shardId erasure_coding.ShardId) (bool, error) {
	l.ecVolumesLock.Lock()
	defer l.ecVolumesLock.Unlock()

	ecVolume, found := l.ecVolumes[vid]
	if !found {
		return false, nil
	}
	var oldShard *erasure_coding.EcVolumeShard
	position := -1
	for i, s := range ecVolume.Shards {
		if s.ShardId == shardId {
			position = i
			oldShard = s
			break
		}
	}
	if oldShard == nil {
		return false, nil
	}

	newShard, err := erasure_coding.NewEcVolumeShard(oldShard.DiskType, l.Directory, oldShard.Collection, vid, shardId)
	if err != nil {
		return true, fmt.Errorf("reopen ec shard %d.%d: %w", vid, shardId, err)
	}
	ecVolume.ShardsLock.Lock()
	ecVolume.Shards[position] = newShard
	ecVolume.ShardsLock.Unlock()

	// Readers that already resolved the old shard keep their object; its Close
	// turns their next ReadAt into a clean error recovered via parity, the same
	// contract eviction relies on. Mount/Unmount balance out, so the shard
	// gauge does not move.
	oldShard.Unmount()
	oldShard.Close()
	return true, nil
}

// MountedEcShardIds returns the ids of shards this disk currently serves for
// the volume, or nil when the volume is not mounted here.
func (l *DiskLocation) MountedEcShardIds(vid needle.VolumeId) []erasure_coding.ShardId {
	l.ecVolumesLock.RLock()
	defer l.ecVolumesLock.RUnlock()
	if ecVolume, found := l.ecVolumes[vid]; found {
		return ecVolume.ShardIdList()
	}
	return nil
}

func (l *DiskLocation) UnloadEcShard(vid needle.VolumeId, shardId erasure_coding.ShardId) bool {

	l.ecVolumesLock.Lock()
	defer l.ecVolumesLock.Unlock()

	ecVolume, found := l.ecVolumes[vid]
	if !found {
		return false
	}
	if _, deleted := ecVolume.DeleteEcVolumeShard(shardId); deleted {
		if len(ecVolume.Shards) == 0 {
			delete(l.ecVolumes, vid)
			ecVolume.Close()
		}
		return true
	}

	return true
}

func (l *DiskLocation) loadEcShards(shards []string, collection string, vid needle.VolumeId, onShardLoad func(collection string, vid needle.VolumeId, shardId erasure_coding.ShardId, ecVolume *erasure_coding.EcVolume)) (err error) {

	for _, shard := range l.skipShortEcShards(shards, collection, vid, l.IdxDirectory) {
		shardId, err := strconv.ParseInt(path.Ext(shard)[3:], 10, 64)
		if err != nil {
			return fmt.Errorf("failed to parse ec shard name %v: %w", shard, err)
		}

		// Validate shardId range before converting to uint8
		if shardId < 0 || shardId > 255 {
			return fmt.Errorf("shard ID out of range: %d", shardId)
		}

		ecVolume, err := l.LoadEcShard(collection, vid, erasure_coding.ShardId(shardId))
		if errors.Is(err, erasure_coding.ErrShortShard) {
			glog.Warningf("leaving ec shard %v unmounted: %v", shard, err)
			continue
		}
		if err != nil {
			return fmt.Errorf("failed to load ec shard %v: %w", shard, err)
		}
		if onShardLoad != nil {
			onShardLoad(collection, vid, erasure_coding.ShardId(shardId), ecVolume)
		}
	}

	return nil
}

// staleZeroShardAge guards the zero-sized-shard cleanup in loadAllEcShards: a
// just-created file of an in-flight VolumeEcShardsCopy is legitimately empty
// for a moment, while failed-operation residue is old by the next scan.
const staleZeroShardAge = time.Hour

func (l *DiskLocation) loadAllEcShards(onShardLoad func(collection string, vid needle.VolumeId, shardId erasure_coding.ShardId, ecVolume *erasure_coding.EcVolume)) (err error) {

	// Keep only the shard and index files this scan acts on: a disk of regular
	// volumes has millions of .dat/.idx/.vif entries that would otherwise each
	// cost a slot in the sorted slice below and a stat() for its size.
	type ecDirEntry struct {
		name string
		size int64
	}
	var dirEntries []ecDirEntry
	collect := func(dir string) error {
		return eachDirEntry(dir, func(entry os.DirEntry) bool {
			if entry.IsDir() {
				return true
			}
			ext := path.Ext(entry.Name())
			if !re.MatchString(ext) && ext != ".ecx" {
				return true
			}
			info, infoErr := entry.Info()
			if infoErr != nil {
				return true
			}
			dirEntries = append(dirEntries, ecDirEntry{name: entry.Name(), size: info.Size()})
			return true
		})
	}
	if err := collect(l.Directory); err != nil {
		return fmt.Errorf("load all ec shards in dir %s: %v", l.Directory, err)
	}
	if l.IdxDirectory != l.Directory {
		if err := collect(l.IdxDirectory); err != nil {
			return fmt.Errorf("load all ec shards in dir %s: %v", l.IdxDirectory, err)
		}
	}
	slices.SortFunc(dirEntries, func(a, b ecDirEntry) int {
		return strings.Compare(a.name, b.name)
	})

	var sameVolumeShards []string
	var prevVolumeId needle.VolumeId
	var prevCollection string

	// Helper to reset state between volume processing
	reset := func() {
		sameVolumeShards = nil
		prevVolumeId = 0
		prevCollection = ""
	}

	for _, fileInfo := range dirEntries {
		name := fileInfo.name
		ext := path.Ext(name)
		baseName := name[:len(name)-len(ext)]

		collection, volumeId, err := parseCollectionVolumeId(baseName)
		if err != nil {
			continue
		}

		// A zero-sized shard file is residue of a failed operation (never
		// loaded, but its presence poisons later rebuilds, which select
		// inputs from the directory). Delete it once it is old enough that
		// it cannot be an in-flight copy's just-created file — this scan
		// also runs from LoadNewVolumes while the server is serving. The
		// scan merges the Directory and IdxDirectory listings, so the entry
		// and a candidate path can be different files with one name: each
		// candidate's own age decides, and a same-named fresh file (possibly
		// an in-flight copy's just-created one) always survives.
		if re.MatchString(ext) && fileInfo.size == 0 {
			for _, dir := range []string{l.Directory, l.IdxDirectory} {
				p := path.Join(dir, name)
				fi, statErr := os.Stat(p)
				if statErr != nil || fi.IsDir() || fi.Size() != 0 {
					continue
				}
				if time.Since(fi.ModTime()) <= staleZeroShardAge {
					continue
				}
				if rmErr := os.Remove(p); rmErr != nil {
					glog.Warningf("remove zero-sized ec shard %s: %v", p, rmErr)
				} else {
					glog.Warningf("removed zero-sized ec shard %s (residue of a failed operation)", p)
				}
			}
			continue
		}

		// 0 byte files should be only appearing erroneously for ec data files
		// so we ignore them
		if re.MatchString(ext) && fileInfo.size > 0 {
			// Group shards by both collection and volumeId to avoid mixing collections
			if prevVolumeId == 0 || (volumeId == prevVolumeId && collection == prevCollection) {
				sameVolumeShards = append(sameVolumeShards, name)
			} else {
				// Before starting a new group, check if previous group had orphaned shards
				l.checkOrphanedShards(sameVolumeShards, prevCollection, prevVolumeId)
				sameVolumeShards = []string{name}
			}
			prevVolumeId = volumeId
			prevCollection = collection
			continue
		}

		if ext == ".ecx" && volumeId == prevVolumeId && collection == prevCollection {
			l.handleFoundEcxFile(sameVolumeShards, collection, volumeId, onShardLoad)
			reset()
			continue
		}

	}

	// Check for orphaned EC shards without .ecx file at the end of the directory scan
	// This handles the last group of shards in the directory
	l.checkOrphanedShards(sameVolumeShards, prevCollection, prevVolumeId)

	return nil
}

// loadEcShardsWithIdxDir loads each shard file in shards into l.ecVolumes,
// using idxDir as the source of .ecx / .ecj / .vif (NewEcVolume falls back
// to dirIdx for .vif when the data dir does not have one). Used by the
// store-level orphan-shard reconciliation in #9212; stops on the first
// failure so the caller can log and continue with other volumes.
func (l *DiskLocation) loadEcShardsWithIdxDir(shards []string, collection string, vid needle.VolumeId, idxDir string, onShardLoad func(collection string, vid needle.VolumeId, shardId erasure_coding.ShardId, ecVolume *erasure_coding.EcVolume)) error {

	for _, shard := range l.skipShortEcShards(shards, collection, vid, idxDir) {
		ext := path.Ext(shard)
		if len(ext) < 4 {
			return fmt.Errorf("unexpected ec shard name %v", shard)
		}
		shardId, err := strconv.ParseInt(ext[3:], 10, 64)
		if err != nil {
			return fmt.Errorf("failed to parse ec shard name %v: %w", shard, err)
		}
		if shardId < 0 || shardId > 255 {
			return fmt.Errorf("shard ID out of range: %d", shardId)
		}

		ecVolume, err := l.loadEcShardWithIdxDir(collection, vid, erasure_coding.ShardId(shardId), idxDir, nil)
		if errors.Is(err, erasure_coding.ErrShortShard) {
			glog.Warningf("leaving ec shard %v unmounted: %v", shard, err)
			continue
		}
		if err != nil {
			return fmt.Errorf("failed to load ec shard %v: %w", shard, err)
		}
		if onShardLoad != nil {
			onShardLoad(collection, vid, erasure_coding.ShardId(shardId), ecVolume)
		}
	}

	return nil
}

func (l *DiskLocation) deleteEcVolumeById(vid needle.VolumeId) (e error) {
	l.ecVolumesLock.Lock()
	ecVolume, ok := l.ecVolumes[vid]
	var done chan struct{}
	if ok {
		done = l.markEcDestroying(vid)
		delete(l.ecVolumes, vid)
	}
	l.ecVolumesLock.Unlock()

	if !ok {
		return
	}
	// Destroy outside the map lock — see DestroyEcVolume.
	ecVolume.Destroy()
	close(done)
	return
}

func (l *DiskLocation) unmountEcVolumeByCollection(collectionName string) map[needle.VolumeId]*erasure_coding.EcVolume {
	deltaVols := make(map[needle.VolumeId]*erasure_coding.EcVolume, 0)
	for k, v := range l.ecVolumes {
		if v.Collection == collectionName {
			deltaVols[k] = v
		}
	}

	for k := range deltaVols {
		delete(l.ecVolumes, k)
		// Caller destroys these outside the lock; tombstone until then so a
		// remount can't open files the destroy is about to unlink.
		l.markEcDestroying(k)
	}
	return deltaVols
}

func (l *DiskLocation) EcShardCount() int {
	l.ecVolumesLock.RLock()
	defer l.ecVolumesLock.RUnlock()

	shardCount := 0
	for _, ecVolume := range l.ecVolumes {
		shardCount += len(ecVolume.Shards)
	}
	return shardCount
}

// handleFoundEcxFile processes a complete group of EC shards when their .ecx file is found.
// This includes validation, loading, and cleanup of incomplete/invalid EC volumes.
func (l *DiskLocation) handleFoundEcxFile(shards []string, collection string, volumeId needle.VolumeId, onShardLoad func(collection string, vid needle.VolumeId, shardId erasure_coding.ShardId, ecVolume *erasure_coding.EcVolume)) {
	// Check if this is an incomplete EC encoding (not a distributed EC volume)
	// Key distinction: if .dat file still exists, EC encoding may have failed
	// If .dat file is gone, this is likely a distributed EC volume with shards on multiple servers
	baseFileName := erasure_coding.EcShardFileName(collection, l.Directory, int(volumeId))
	datFileName := baseFileName + ".dat"

	// Determine .dat presence robustly; unexpected errors are treated as "exists"
	datExists := l.checkDatFileExists(datFileName)

	// Validate EC volume if .dat file exists (incomplete EC encoding scenario)
	// This checks shard count, shard size consistency, and expected size vs .dat file
	// If .dat is gone, EC encoding completed and shards are distributed across servers
	if datExists && !l.validateEcVolume(collection, volumeId) {
		glog.Warningf("Incomplete or invalid EC volume %d: .dat exists but validation failed, cleaning up EC files...", volumeId)
		l.removeEcVolumeFiles(collection, volumeId)
		return
	}

	// A load failure (corrupt/locked .ecx, EMFILE, transient I/O) is not proof
	// the shards are disposable -- validateEcVolume already decided they may be
	// the only copy. Release FDs but keep the files for retry; never delete here.
	if err := l.loadEcShards(shards, collection, volumeId, onShardLoad); err != nil {
		glog.Warningf("Failed to load EC shards for volume %d: %v; keeping files for retry", volumeId, err)
		l.unloadEcVolume(volumeId)
		return
	}
}

// skipShortEcShards leaves out the shards shorter than the size most of the
// volume's shard files on this disk share, for an encode whose .vif, found
// through idxDir as the mount finds it, records no source size to check them
// against (AddEcVolumeShard does that otherwise).
// The majority counts every non-empty local shard file, mounted or not, so a
// shard left out at startup stays out when a later pass retries it alone. Without a
// strict majority, or when the sibling .vif lookup is ambiguous, it keeps them
// all. The skipped files stay on disk.
func (l *DiskLocation) skipShortEcShards(shards []string, collection string, vid needle.VolumeId, idxDir string) []string {
	if info, ambiguous := l.ecEncodeVolumeInfo(collection, vid, idxDir); ambiguous || info.GetDatFileSize() > 0 {
		return shards
	}
	base := erasure_coding.EcShardFileName(collection, l.Directory, int(vid))
	sizes := make(map[string]int64)
	counts := make(map[int64]int)
	for i := 0; i < erasure_coding.MaxShardCount; i++ {
		fi, err := os.Stat(base + erasure_coding.ToExt(i))
		if err != nil || fi.Size() == 0 {
			continue
		}
		sizes[path.Base(base+erasure_coding.ToExt(i))] = fi.Size()
		counts[fi.Size()]++
	}
	var majority int64
	for size, n := range counts {
		if n*2 > len(sizes) {
			majority = size
		}
	}
	if majority == 0 {
		return shards
	}
	var kept []string
	for _, shard := range shards {
		if size, ok := sizes[path.Base(shard)]; ok && size < majority {
			glog.Warningf("ec volume %d: %s is %d bytes, short of the %d bytes the other local shards have; leaving it unmounted",
				vid, path.Join(l.Directory, shard), size, majority)
			continue
		}
		kept = append(kept, shard)
	}
	return kept
}

// checkDatFileExists checks if a .dat file with actual data exists with robust
// error handling. An empty .dat (<= a superblock, zero needles) is a leftover
// stub, not an encode source, and is treated as absent so it never justifies
// deleting shards. Unexpected errors (permission, I/O) are treated as "exists"
// to avoid misclassifying local EC as distributed EC, which is the safer fallback.
func (l *DiskLocation) checkDatFileExists(datFileName string) bool {
	if fi, err := os.Stat(datFileName); err == nil {
		return fi.Size() > int64(super_block.SuperBlockSize)
	} else if !os.IsNotExist(err) {
		glog.Warningf("Failed to stat .dat file %s: %v", datFileName, err)
		// Safer to assume local .dat exists to avoid misclassifying as distributed EC
		return true
	}
	return false
}

// checkOrphanedShards checks if the given shards are orphaned (no .ecx file) and cleans them up if needed.
// Returns true if orphaned shards were found and cleaned up.
// This handles the case where EC encoding was interrupted before creating the .ecx file.
func (l *DiskLocation) checkOrphanedShards(shards []string, collection string, volumeId needle.VolumeId) bool {
	if len(shards) == 0 || volumeId == 0 {
		return false
	}

	// Check if .dat file exists (incomplete encoding, not distributed EC)
	baseFileName := erasure_coding.EcShardFileName(collection, l.Directory, int(volumeId))
	datFileName := baseFileName + ".dat"

	if l.checkDatFileExists(datFileName) {
		glog.Warningf("Found %d EC shards without .ecx file for volume %d (incomplete encoding interrupted before .ecx creation), cleaning up...",
			len(shards), volumeId)
		l.removeEcVolumeFiles(collection, volumeId)
		return true
	}
	return false
}

// calculateExpectedShardSize computes the exact expected shard size based on .dat file size
// The EC encoding process is deterministic:
// 1. Data is processed in batches of (LargeBlockSize * dataShardCount) for large blocks
// 2. Remaining data is processed in batches of (SmallBlockSize * dataShardCount) for small blocks
// 3. Each shard gets exactly its portion, with zero-padding applied to incomplete blocks
//
// dataShardCount is taken as a parameter rather than read from
// erasure_coding.DataShardsCount so that tests writing a custom layout
// to .vif compute the matching shard size, and so custom-ratio builds
// (e.g. enterprise) can swap the default without touching this helper.
// The padded shard length is the same number under both layouts —
// TestUniformBlockSizeMatchesLegacyShardSize asserts the equivalence for every
// input — so defer to the encoder's own helper instead of keeping a second copy
// of the padding rule that a future change would have to be made in twice. An
// empty .dat keeps its historic answer: the legacy encoder emits no block for
// it, where UniformBlockSize floors at one.
func calculateExpectedShardSize(datFileSize int64, dataShardCount int) int64 {
	if dataShardCount <= 0 || datFileSize <= 0 {
		return 0
	}
	return erasure_coding.UniformBlockSize(datFileSize, dataShardCount)
}

// validateEcVolume reports whether the EC files for (collection, vid) on this
// disk may be deleted to reclaim the local .dat. It returns false (delete)
// only when that provably loses no data; every ambiguity returns true (keep),
// since the shards may be the only copy of distributed-EC data.
func (l *DiskLocation) validateEcVolume(collection string, vid needle.VolumeId) bool {
	baseFileName := erasure_coding.EcShardFileName(collection, l.Directory, int(vid))
	datFileName := baseFileName + ".dat"

	// Custom ratio and source size come from the encode's own .vif; the
	// server holds no cluster EC config in memory.
	encodeInfo, ambiguous := l.ecEncodeVolumeInfo(collection, vid, l.IdxDirectory)
	if ambiguous {
		glog.Warningf("EC volume %d: sibling .vif files disagree on the encode; keeping EC shards", vid)
		return true
	}
	dataShards := erasure_coding.DataShardsCount
	if ds := encodeInfo.GetEcShardConfig().GetDataShards(); ds > 0 {
		dataShards = int(ds)
	}

	// On-disk .dat size, or -1 when absent (an empty <= superblock .dat is a
	// stub). A transient stat error keeps the shards rather than deleting.
	var datSize, expectedShardSize int64 = -1, -1
	datExists := false
	if datFileInfo, err := os.Stat(datFileName); err == nil {
		if datFileInfo.Size() > int64(super_block.SuperBlockSize) {
			datExists = true
			datSize = datFileInfo.Size()
			expectedShardSize = calculateExpectedShardSize(datSize, dataShards)
		}
	} else if !os.IsNotExist(err) {
		glog.Warningf("EC volume %d: cannot stat .dat %s (%v); keeping EC shards", vid, datFileName, err)
		return true
	}

	// Count local shards; a transient stat error or inconsistent sizes -> keep.
	shardCount := 0
	var actualShardSize int64 = -1
	for i := 0; i < erasure_coding.MaxShardCount; i++ {
		shardFileName := baseFileName + erasure_coding.ToExt(i)
		fi, err := os.Stat(shardFileName)
		if err == nil {
			if fi.Size() > 0 {
				if actualShardSize == -1 {
					actualShardSize = fi.Size()
				} else if fi.Size() != actualShardSize {
					glog.Warningf("EC volume %d shard %d size %d != %d; keeping EC shards", vid, i, fi.Size(), actualShardSize)
					return true
				}
				shardCount++
			}
		} else if !os.IsNotExist(err) {
			glog.Warningf("EC volume %d: cannot stat shard %s (%v); keeping EC shards", vid, shardFileName, err)
			return true
		}
	}

	if !datExists {
		return true // distributed EC; any shard count is valid
	}

	// Reclaim only when it loses no data. Shards smaller than this .dat's full
	// encode are an interrupted encode whose .dat is the complete source ->
	// reclaim. Shards >= expected (valid/distributing EC, or a stale/partial
	// .dat beside larger real shards) may be the only copy -> keep.
	if shardCount == 0 {
		return false
	}
	// Shards that are exactly the full encode of the source size the .vif
	// records, under an .ecx indexing nothing past that size, were made from
	// that source. A .dat of any other size is not it (e.g. a replica that
	// kept taking writes), so its size says nothing about these shards: keep
	// them, and leave the .dat unloaded so it cannot collide with the EC
	// volume. The .ecx check catches a re-encode interrupted under an earlier
	// encode's .vif: it writes the .ecx of the grown .dat before the shards.
	if recorded := encodeInfo.GetDatFileSize(); recorded > 0 && datSize != recorded &&
		actualShardSize == calculateExpectedShardSize(recorded, dataShards) &&
		!l.ecxIndexesPast(collection, vid, encodeNeedleVersion(encodeInfo), recorded) {
		glog.Warningf("EC volume %d: .dat is %d bytes but the .vif records an encode source of %d bytes; keeping the EC shards and leaving the .dat in place untouched",
			vid, datSize, recorded)
		return true
	}
	if expectedShardSize > 0 && actualShardSize > 0 && actualShardSize < expectedShardSize {
		glog.Warningf("EC volume %d: %d shards of %d bytes are smaller than the .dat's full encode (%d bytes); reclaiming the complete .dat",
			vid, shardCount, actualShardSize, expectedShardSize)
		return false
	}
	return true
}

// deleteSourceOfEcShards removes the files of a volume that is not loaded, as the
// shards made from it are: the volume server was started again before the encode
// deleted the original. A .dat of another size than the encode recorded is not
// that original and stays, as in validateEcVolume.
func (l *DiskLocation) deleteSourceOfEcShards(vid needle.VolumeId) (deleted bool, err error) {
	ecVolume, found := l.FindEcVolume(vid)
	if !found {
		return false, nil
	}
	baseFileName := VolumeFileName(l.Directory, ecVolume.Collection, int(vid))
	datFileInfo, err := os.Stat(baseFileName + ".dat")
	if err != nil {
		if os.IsNotExist(err) {
			err = nil
		}
		return false, err
	}
	if datFileInfo.Size() != ecVolume.DatFileSize() {
		glog.Warningf("EC volume %d: %s.dat is not what its shards were made from, not deleted", vid, baseFileName)
		return false, nil
	}
	// The index disk first: while the .dat is there, a delete that failed can be
	// repeated. The shards need the .vif.
	if l.IdxDirectory != l.Directory {
		err = removeVolumeFiles(VolumeFileName(l.IdxDirectory, ecVolume.Collection, int(vid)), true)
	}
	if err == nil {
		err = removeVolumeFiles(baseFileName, true)
	}
	return err == nil, err
}

// ecxIndexesPast reports whether the .ecx the mount would open for
// (collection, vid) -- the data dir's when non-empty, else the idx dir's --
// indexes a live needle ending past size. A missing or unreadable file
// reports false: a doubt keeps the shards. A torn tail is what an
// interrupted write leaves, so the whole entries before it still count.
func (l *DiskLocation) ecxIndexesPast(collection string, vid needle.VolumeId, version needle.Version, size int64) bool {
	ecxBase := erasure_coding.EcShardFileName(collection, l.Directory, int(vid))
	if fi, err := os.Stat(ecxBase + ".ecx"); (err != nil || fi.Size() == 0) && l.IdxDirectory != l.Directory {
		ecxBase = erasure_coding.EcShardFileName(collection, l.IdxDirectory, int(vid))
	}
	extent, err := erasure_coding.EcxNeedleExtent(ecxBase, version)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		return false
	}
	return extent > size
}

// encodeNeedleVersion is the needle version the encode's .vif records, as the
// mount reads it, defaulting to the current version when unset.
func encodeNeedleVersion(info *volume_server_pb.VolumeInfo) needle.Version {
	if v := info.GetVersion(); v > 0 {
		return needle.Version(v)
	}
	return needle.GetCurrentVersion()
}

// ecEncodeVolumeInfo returns the .vif describing the encode of an EC volume:
// the first with an EC shard config in the data dir, idxDir, then the
// sibling data dir the mount takes it from under a shared idx dir. Without
// one it falls back to the first .vif found in the data or idx dir, which
// may be nil. ambiguous is set when sibling .vif files disagree on the run.
func (l *DiskLocation) ecEncodeVolumeInfo(collection string, vid needle.VolumeId, idxDir string) (info *volume_server_pb.VolumeInfo, ambiguous bool) {
	var fallback *volume_server_pb.VolumeInfo
	load := func(vifName string) *volume_server_pb.VolumeInfo {
		vi, _, found, _ := volume_info.MaybeLoadVolumeInfo(vifName)
		if !found {
			return nil
		}
		if fallback == nil {
			fallback = vi
		}
		if vi.GetEcShardConfig().GetDataShards() > 0 {
			return vi
		}
		return nil
	}
	if l.Directory != "" {
		if vi := load(erasure_coding.EcShardFileName(collection, l.Directory, int(vid)) + ".vif"); vi != nil {
			return vi, false
		}
	}
	if idxDir != "" && idxDir != l.Directory {
		if vi := load(erasure_coding.EcShardFileName(collection, idxDir, int(vid)) + ".vif"); vi != nil {
			return vi, false
		}
		vif, ambiguous := erasure_coding.SiblingEcConfigVif(collection, vid, l.Directory, idxDir, l.storeDirs)
		if ambiguous {
			return nil, true
		}
		if vif != "" {
			if vi, _, found, _ := volume_info.MaybeLoadVolumeInfo(vif); found && vi.GetEcShardConfig().GetDataShards() > 0 {
				return vi, false
			}
		}
	}
	return fallback, false
}

// removeEcVolumeFiles removes all EC-related files for a volume
func (l *DiskLocation) removeEcVolumeFiles(collection string, vid needle.VolumeId) {
	baseFileName := erasure_coding.EcShardFileName(collection, l.Directory, int(vid))
	indexBaseFileName := erasure_coding.EcShardFileName(collection, l.IdxDirectory, int(vid))

	// Helper to remove a file with consistent error handling
	removeFile := func(filePath, description string) {
		if err := os.Remove(filePath); err != nil {
			if !os.IsNotExist(err) {
				glog.Warningf("Failed to remove incomplete %s %s: %v", description, filePath, err)
			}
		} else {
			glog.V(2).Infof("Removed incomplete %s: %s", description, filePath)
		}
	}

	// Remove index files first (.ecx, .ecj) before shard files
	// This ensures that if cleanup is interrupted, the .ecx file won't trigger
	// EC loading for incomplete/missing shards on next startup
	removeFile(indexBaseFileName+".ecx", "EC index file")
	removeFile(indexBaseFileName+".ecj", "EC journal file")
	removeFile(indexBaseFileName+erasure_coding.EcjCompactTmpExt, "EC journal compaction tmp")
	// Also try the data directory in case .ecx/.ecj were created before -dir.idx was configured
	if l.IdxDirectory != l.Directory {
		removeFile(baseFileName+".ecx", "EC index file (fallback)")
		removeFile(baseFileName+".ecj", "EC journal file (fallback)")
		removeFile(baseFileName+erasure_coding.EcjCompactTmpExt, "EC journal compaction tmp (fallback)")
	}

	// Remove all EC shard files (.ec00 ~ .ec31) from data directory
	// Use MaxShardCount (32) to support custom EC ratios
	for i := 0; i < erasure_coding.MaxShardCount; i++ {
		removeFile(baseFileName+erasure_coding.ToExt(i), "EC shard file")
	}

	// Staged 2PC generations (<base>.ecNN.v<N>, versioned .ecx/.ecj/.vif)
	// belong to this volume's EC state too; leaving them orphans the files.
	for _, dir := range []string{indexBaseFileName, baseFileName} {
		if err := erasure_coding.RemoveEcGenerationFiles(dir, 0); err != nil {
			glog.Warningf("Failed to remove EC generation files for %s: %v", dir, err)
		}
	}
}
