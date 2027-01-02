package shell

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/bits"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"

	"github.com/seaweedfs/seaweedfs/weed/pb"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/operation/volume_move"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_replica"

	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// maxTierConcurrency caps per-request multipart transfer concurrency.
const maxTierConcurrency = 1024

// validateTierConcurrency rejects values that would wrap when narrowed to the
// int32 proto field or exhaust volume-server resources. 0 means backend default.
func validateTierConcurrency(n int) error {
	if n < 0 || n > math.MaxInt32 {
		return fmt.Errorf("concurrency must be between 0 and %d, got %d", math.MaxInt32, n)
	}
	if n > maxTierConcurrency {
		return fmt.Errorf("concurrency must be at most %d, got %d", maxTierConcurrency, n)
	}
	return nil
}

func init() {
	Commands = append(Commands, &commandVolumeTierUpload{})
}

type commandVolumeTierUpload struct {
}

func (c *commandVolumeTierUpload) Name() string {
	return "volume.tier.upload"
}

func (c *commandVolumeTierUpload) Help() string {
	return `upload the dat file of a volume to a remote tier

	volume.tier.upload [-collection=""] [-fullPercent=95] [-quietFor=1h] [-maxDiskUsagePercent=<n>]
	volume.tier.upload [-collection=""] -volumeId=<volume_id> -dest=<storage_backend> [-keepLocalDatFile] [-concurrency=<n>]

	e.g.:
	volume.tier.upload -volumeId=7 -dest=s3
	volume.tier.upload -volumeId=7 -dest=s3.default
	volume.tier.upload -volumeId=7 -dest=s3.telegram -concurrency=1

	The <storage_backend> is defined in master.toml.
	For example, "s3.default" in [storage.backend.s3.default]

	This command will move the dat file of a volume to a remote tier.

	SeaweedFS enables scalable and fast local access to lots of files, 
	and the cloud storage is slower by cost efficient. How to combine them together?

	Usually the data follows 80/20 rule: only 20% of data is frequently accessed.
	We can offload the old volumes to the cloud.

	With this, SeaweedFS can be both fast and scalable, and infinite storage space.
	Just add more local SeaweedFS volume servers to increase the throughput.

	The index file is still local, and the same O(1) disk read is applied to the remote file.

	With -maxDiskUsagePercent, only volumes with a local replica on a physical disk
	used at or above that percentage are uploaded, least recently written first,
	until each such disk is projected below 95% of the mark. Servers that do not
	report disk bytes, or report them only summed over several disks, are skipped.
	Volumes whose upload reached only some replicas are the exception: they are
	always uploaded first, whatever their disks report, so the upload finishes.
	Several -dir on one filesystem each report the whole filesystem, so more
	volumes may be uploaded than needed there.

	Each replica keeps its own local index pointing at the same remote object,
	so the volume keeps its replica count for reads after tiering. A volume is not
	uploaded if one replica lacks files that another one has: volume.check.disk -slow
	shows them. To repair that, it needs -apply and the options it names.

	The data of a volume with several replicas is read first, as only one of them is
	uploaded. If a needle is damaged on it, another replica is uploaded that has all
	needles intact. If there is none, but each needle is intact on some replica, the
	upload fails: run volume.scrub -repair before it. After an upload with
	-keepLocalDatFile, the one that ends the local copies reads the remote copy.

	-maxParallelization uploads that many volumes at a time in batch mode, at most
	one per source server; -concurrency sets the multipart parts of each upload.

`
}

func (c *commandVolumeTierUpload) HasTag(CommandTag) bool {
	return false
}

func (c *commandVolumeTierUpload) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	tierCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	volumeId := tierCommand.Int("volumeId", 0, "the volume id")
	collection := tierCommand.String("collection", "", "comma-separated collection names, wildcards, or regex patterns; empty matches the collection with no name")
	fullPercentage := tierCommand.Float64("fullPercent", 95, "the volume reaches the percentage of max volume size")
	quietPeriod := tierCommand.Duration("quietFor", 24*time.Hour, "select volumes without no writes for this period")
	maxParallelization := tierCommand.Int("maxParallelization", 1, "upload up to this many volumes at a time, at most one per source server")
	dest := tierCommand.String("dest", "", "the target tier name")
	keepLocalDatFile := tierCommand.Bool("keepLocalDatFile", false, "whether keep local dat file")
	disk := tierCommand.String("disk", "", "[hdd|ssd|<tag>] hard drive or solid state drive or any tag")
	concurrency := tierCommand.Int("concurrency", 0, "multipart upload concurrency (0 = backend default)")
	maxDiskUsagePercent := tierCommand.Int("maxDiskUsagePercent", 0, "only upload volumes from physical disks used at or above this percentage (0 = off)")
	if err = tierCommand.Parse(args); err != nil {
		return err
	}

	if *maxDiskUsagePercent < 0 || *maxDiskUsagePercent > 100 {
		return fmt.Errorf("maxDiskUsagePercent must be between 0 and 100, got %d", *maxDiskUsagePercent)
	}
	if *maxDiskUsagePercent > 0 && *volumeId != 0 {
		return fmt.Errorf("-maxDiskUsagePercent selects volumes and cannot be combined with -volumeId")
	}
	if *maxDiskUsagePercent > 0 && *keepLocalDatFile {
		return fmt.Errorf("-maxDiskUsagePercent cannot be combined with -keepLocalDatFile, which frees no disk space")
	}

	if err = validateTierConcurrency(*concurrency); err != nil {
		return err
	}
	if *maxParallelization < 1 {
		return fmt.Errorf("maxParallelization must be at least 1, got %d", *maxParallelization)
	}

	if err = commandEnv.confirmIsLocked(args); err != nil {
		return
	}

	// Fail before any volume is marked read-only when -dest is missing or
	// names a backend the master does not know about.
	if err = validateTierUploadDestination(commandEnv, *dest); err != nil {
		return err
	}

	vid := needle.VolumeId(*volumeId)

	// volumeId is provided
	if vid != 0 {
		return doVolumeTierUpload(commandEnv, writer, *collection, vid, "", *dest, *keepLocalDatFile, *concurrency)
	}

	// apply to all volumes in the collection
	topologyInfo, volumeSizeLimitMb, err := collectTopologyInfo(commandEnv, 0)
	if err != nil {
		return err
	}
	volumeIds, err := collectVolumeIdsForTierUpload(topologyInfo, volumeSizeLimitMb, tierUploadDiskType(*disk), *collection, *fullPercentage, *quietPeriod)
	if err != nil {
		return err
	}
	plan := slices.Clone[[]needle.VolumeId]
	if *maxDiskUsagePercent > 0 {
		plan = func(vids []needle.VolumeId) []needle.VolumeId {
			return filterTierUploadByDiskUsage(topologyInfo, vids, *maxDiskUsagePercent)
		}
	}
	if *maxParallelization > 1 {
		writer = &lockedWriter{w: writer}
	}
	sources := tierUploadSources(topologyInfo)
	return runTierUploadPlan(volumeIds, plan, sources, *maxParallelization, func(vid needle.VolumeId) error {
		plannedSource := ""
		if *maxParallelization > 1 {
			plannedSource = sources[vid]
		}
		err := doVolumeTierUpload(commandEnv, writer, *collection, vid, plannedSource, *dest, *keepLocalDatFile, *concurrency)
		if err != nil {
			fmt.Fprintf(writer, "volume %d tier upload failed: %v\n", vid, err)
		}
		return err
	})
}

// runTierUploadPlan hands the planned volumes out in order, up to
// maxParallelization at a time and at most one per source server. A volume
// whose upload fails is dropped from the candidates and the rest is planned
// again, so the disk space it was counted to free goes to the remaining volumes.
func runTierUploadPlan(candidates []needle.VolumeId, plan func([]needle.VolumeId) []needle.VolumeId, sources map[needle.VolumeId]string, maxParallelization int, upload func(needle.VolumeId) error) error {
	type result struct {
		vid needle.VolumeId
		err error
	}
	done := make(chan result)
	busy := make(map[string]bool)
	attempted := make(map[needle.VolumeId]bool)
	pending := plan(candidates)
	fmt.Printf("tier upload volumes: %v\n", pending)
	var errs []error
	running := 0
	for {
		for i := 0; i < len(pending) && running < maxParallelization; {
			vid := pending[i]
			if busy[sources[vid]] && !attempted[vid] {
				i++
				continue
			}
			pending = slices.Delete(pending, i, i+1)
			if attempted[vid] {
				continue
			}
			attempted[vid] = true
			busy[sources[vid]] = true
			running++
			go func() { done <- result{vid, upload(vid)} }()
		}
		if running == 0 {
			break
		}
		r := <-done
		running--
		delete(busy, sources[r.vid])
		if r.err != nil {
			errs = append(errs, fmt.Errorf("volume %d: %w", r.vid, r.err))
			candidates = slices.DeleteFunc(slices.Clone(candidates), func(v needle.VolumeId) bool { return v == r.vid })
			pending = plan(candidates)
		}
	}
	return errors.Join(errs...)
}

// tierUploadSources picks the server each volume uploads from the way
// collectVolumeTierUploadLocations orders replicas: tiered first, then by url.
func tierUploadSources(topologyInfo *master_pb.TopologyInfo) map[needle.VolumeId]string {
	sources := make(map[needle.VolumeId]string)
	tiered := make(map[needle.VolumeId]bool)
	eachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		for _, diskInfo := range dn.DiskInfos {
			for _, v := range diskInfo.VolumeInfos {
				vid := needle.VolumeId(v.Id)
				isTiered := v.RemoteStorageName != ""
				source, found := sources[vid]
				if url := dataNodeUrl(dn); !found || isTiered && !tiered[vid] || isTiered == tiered[vid] && url < source {
					sources[vid] = url
					tiered[vid] = isTiered
				}
			}
		}
	})
	return sources
}

// collectVolumeIdsForTierUpload selects the volumes that still have a local
// copy, are full enough and were not written within quietPeriod on any replica,
// least recently written first. Free volume slots do not matter: the upload
// needs none, and a disk under -minFreeSpace reports none.
func collectVolumeIdsForTierUpload(topologyInfo *master_pb.TopologyInfo, volumeSizeLimitMb uint64, sourceDiskType *types.DiskType, collectionPattern string, fullPercentage float64, quietPeriod time.Duration) (vids []needle.VolumeId, err error) {
	collectionMatcher, err := compileCollectionPattern(collectionPattern)
	if err != nil {
		return nil, fmt.Errorf("invalid collection pattern '%s': %v", collectionPattern, err)
	}

	quietSeconds := int64(quietPeriod / time.Second)
	nowUnixSeconds := time.Now().Unix()
	sizeThreshold := fullPercentage / 100 * float64(volumeSizeLimitMb) * 1024 * 1024

	lastWrite := make(map[needle.VolumeId]int64)
	selected := make(map[needle.VolumeId]bool)
	eachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		for _, diskInfo := range dn.DiskInfos {
			for _, v := range diskInfo.VolumeInfos {
				vid := needle.VolumeId(v.Id)
				lastWrite[vid] = max(lastWrite[vid], v.ModifiedAtSecond)
				if v.RemoteStorageName != "" || !collectionMatcher.Matches(v.Collection) {
					continue
				}
				if sourceDiskType != nil && types.ToDiskType(v.DiskType) != *sourceDiskType {
					continue
				}
				if float64(v.Size) > sizeThreshold {
					selected[vid] = true
				}
			}
		}
	})

	for vid := range selected {
		if lastWrite[vid]+quietSeconds < nowUnixSeconds {
			vids = append(vids, vid)
		}
	}
	sort.Slice(vids, func(i, j int) bool {
		if lastWrite[vids[i]] != lastWrite[vids[j]] {
			return lastWrite[vids[i]] < lastWrite[vids[j]]
		}
		return vids[i] < vids[j]
	})
	return vids, nil
}

// filterTierUploadByDiskUsage keeps, in order, the volumes with a local replica
// on a physical disk used at or above maxDiskUsagePercent, until uploading them
// is projected to bring every such disk below 95% of that mark. Volumes already
// on the remote tier on some replica are kept whatever their disks report, and
// come first so an earlier upload finishes.
func filterTierUploadByDiskUsage(topologyInfo *master_pb.TopologyInfo, vids []needle.VolumeId, maxDiskUsagePercent int) (selected []needle.VolumeId) {
	type physicalDisk struct {
		node, diskType string
		diskId         uint32
	}
	bytesToFree := make(map[physicalDisk]float64)
	replicaBytes := make(map[needle.VolumeId]map[physicalDisk]uint64)
	unfinished := make(map[needle.VolumeId]bool)
	eachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		for diskType, diskInfo := range dn.DiskInfos {
			for _, v := range diskInfo.VolumeInfos {
				if v.RemoteStorageName != "" {
					unfinished[needle.VolumeId(v.Id)] = true
				}
			}
			disks := diskInfo.SplitByPhysicalDisk()
			if len(disks) > 1 && len(diskInfo.DiskTotalBytesByDisk) == 0 {
				continue
			}
			for _, pd := range disks {
				if pd.DiskTotalBytes == 0 {
					continue
				}
				used := pd.DiskTotalBytes - min(pd.DiskFreeBytes, pd.DiskTotalBytes)
				usedHi, usedLo := bits.Mul64(used, 100)
				markHi, markLo := bits.Mul64(pd.DiskTotalBytes, uint64(maxDiskUsagePercent))
				if usedHi < markHi || usedHi == markHi && usedLo < markLo {
					continue
				}
				disk := physicalDisk{dn.Id, diskType, pd.DiskId}
				bytesToFree[disk] = float64(used) - float64(pd.DiskTotalBytes)*float64(maxDiskUsagePercent)/100*0.95
				for _, v := range pd.VolumeInfos {
					if v.RemoteStorageName != "" {
						continue
					}
					vid := needle.VolumeId(v.Id)
					if replicaBytes[vid] == nil {
						replicaBytes[vid] = make(map[physicalDisk]uint64)
					}
					replicaBytes[vid][disk] += v.Size
				}
			}
		}
	})

	pick := func(vid needle.VolumeId) {
		selected = append(selected, vid)
		for disk, size := range replicaBytes[vid] {
			if _, pressured := bytesToFree[disk]; !pressured {
				continue
			}
			if bytesToFree[disk] -= float64(size); bytesToFree[disk] < 0 {
				delete(bytesToFree, disk)
			}
		}
	}
	var fresh []needle.VolumeId
	for _, vid := range vids {
		if unfinished[vid] {
			pick(vid)
		} else {
			fresh = append(fresh, vid)
		}
	}
	for _, vid := range fresh {
		for disk := range replicaBytes[vid] {
			if _, pressured := bytesToFree[disk]; pressured {
				pick(vid)
				break
			}
		}
	}
	return selected
}

func doVolumeTierUpload(commandEnv *CommandEnv, writer io.Writer, collectionPattern string, vid needle.VolumeId, plannedSource string, dest string, keepLocalDatFile bool, concurrency int) (err error) {
	// find volume location
	topoInfo, _, err := collectTopologyInfo(commandEnv, 0)
	if err != nil {
		return fmt.Errorf("collect topology info: %v", err)
	}

	// The volume server verifies the request's collection against the volume's
	// own, so the pattern must resolve to the actual collection here.
	collection, found, err := findVolumeCollection(topoInfo, vid, collectionPattern)
	if err != nil {
		return err
	}
	if !found {
		if collectionPattern == "" {
			return fmt.Errorf("volume %d not found", vid)
		}
		return fmt.Errorf("volume %d not found in collections matching %s", vid, collectionPattern)
	}

	existingLocations, readOnly, copies := collectVolumeTierUploadLocations(topoInfo, vid, collection, writer)

	if len(existingLocations) == 0 {
		return fmt.Errorf("volume %d has no replicas in collection %s", vid, collection)
	}

	if plannedSource != "" && existingLocations[0].Url != plannedSource {
		return fmt.Errorf("volume %d now uploads from %s instead of %s; rerun to upload it", vid, existingLocations[0].Url, plannedSource)
	}

	source := existingLocations[0].ServerAddress()
	info, err := savedVolumeInfo(commandEnv, vid, source)
	if err != nil {
		return fmt.Errorf("read the status of volume %d on %s: %w", vid, existingLocations[0].Url, err)
	}
	attached := len(info.GetFiles()) > 0
	// The upload itself lifts the freeze on a single copy, but not when there is
	// nothing left to upload.
	liftFreeze := copies > 1 || attached

	// Deletes stay refused until the .idx reaches every replica: a tombstone
	// appended to the source .dat during the copy fails the attach, and one
	// landing after a replica's .idx copy is lost on that replica.
	marked, err := markVolumeReplicasWritable(context.Background(), commandEnv.option.GrpcDialOption, vid, existingLocations, false, false)
	if err != nil {
		// The failed replica may be half-marked: the volume server freezes
		// it locally before its last master notification.
		failed := existingLocations[len(marked)]
		restoreErr := restoreTierUploadReplicasWritable(commandEnv, vid, existingLocations[:len(marked)+1], readOnly)
		return errors.Join(fmt.Errorf("mark volume %d as readonly on %s: %v", vid, failed.Url, err), restoreErr)
	}

	// The remote copy and the .idx of the source replace the files of the other
	// replicas, so a needle that only they have, or have intact, would be lost, and a
	// delete that only they have undone.
	if !keepLocalDatFile {
		best, selectErr := selectTierUploadSource(commandEnv, writer, vid, collection, existingLocations, attached)
		if selectErr != nil {
			restoreErr := restoreTierUploadReplicasWritable(commandEnv, vid, existingLocations, readOnly)
			return errors.Join(fmt.Errorf("volume %d is not uploaded: %w", vid, selectErr), restoreErr)
		}
		i := slices.IndexFunc(existingLocations, func(l wdclient.Location) bool { return l.Url == best.Url })
		existingLocations[0], existingLocations[i] = existingLocations[i], existingLocations[0]
		source = best.ServerAddress()
	}

	// copy the .dat file to remote tier
	err = uploadDatToRemoteTier(commandEnv.option.GrpcDialOption, writer, vid, collection, source, dest, keepLocalDatFile, concurrency)
	if err != nil {
		// A stream that broke after the attach leaves the source serving the
		// remote copy; keep the other replicas frozen so a rerun finishes
		// from it instead of letting them take writes the copy lacks.
		var restoreErr error
		if !tierUploadSourceAttached(commandEnv, vid, source) {
			restoreErr = restoreTierUploadReplicasWritable(commandEnv, vid, existingLocations, readOnly)
		}
		return errors.Join(fmt.Errorf("copy dat file for volume %d on %s to %s: %v", vid, existingLocations[0].Url, dest, err), restoreErr)
	}

	if keepLocalDatFile {
		if !liftFreeze {
			return nil
		}
		// The other replicas keep their own copy, so no .idx has to reach them
		// first. Reload the source, which then takes deletes and no writes like
		// any tiered volume, and only then reopen them: the master must not see
		// every replica writable.
		if err = operation.WithVolumeServerClient(false, source, commandEnv.option.GrpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
			return remountVolume(client, vid)
		}); err != nil {
			return fmt.Errorf("allow deletes on volume %d at %s: %v", vid, existingLocations[0].Url, err)
		}
		for _, location := range existingLocations[1:] {
			if err = liftTierUploadFreeze(commandEnv, vid, location.ServerAddress(), copies); err != nil {
				return fmt.Errorf("allow deletes on volume %d at %s: %v", vid, location.Url, err)
			}
		}
		return nil
	}
	// Re-copy the uploaded replica's .idx/.vif onto the other replicas instead
	// of deleting them: the remote object key lives only in the .vif, so losing
	// the single server holding it would orphan the volume.
	for i, location := range existingLocations {
		if i == 0 {
			continue
		}
		fmt.Fprintf(writer, "replicate remote volume %d metadata from %s to %s\n", vid, existingLocations[0].Url, location.Url)
		err = replicateVolumeToServer(context.Background(), commandEnv.option.GrpcDialOption, writer, vid, source, location.ServerAddress(), "", 0)
		if err != nil {
			// The source replica is now backed by the remote object and must
			// stay read-only. This replica and the ones after it still hold
			// complete local copies, so reopen them for writes.
			restoreErr := restoreTierUploadReplicasWritable(commandEnv, vid, existingLocations[i:], readOnly)
			return errors.Join(fmt.Errorf("replicate volume %d from %s to %s: %v", vid, existingLocations[0].Url, location.Url, err), restoreErr)
		}
	}

	// Every replica now holds the source's .idx and loaded as a tiered volume
	// that accepts deletes; let the source accept them too, or every delete
	// fails until it is reloaded.
	if liftFreeze {
		if err = liftTierUploadFreeze(commandEnv, vid, source, copies); err != nil {
			return fmt.Errorf("allow deletes on volume %d at %s: %v", vid, existingLocations[0].Url, err)
		}
	}

	return nil
}

// selectTierUploadSource returns the replica that the others get their files from. If the
// first one is uploaded already, there is no choice: it is that one, or an error.
func selectTierUploadSource(commandEnv *CommandEnv, writer io.Writer, vid needle.VolumeId, collection string, locations []wdclient.Location, attached bool) (wdclient.Location, error) {
	first := locations[0]
	selectSource := func(readData bool) (wdclient.Location, error) {
		best, err := volume_replica.SelectSourceIfIndexesMatch(context.Background(), commandEnv.option.GrpcDialOption, vid, collection, locations, first.Url, readData, writer)
		if errors.Is(err, volume_replica.ErrNoLiveNeedle) {
			err = nil
		}
		return best, err
	}
	best, err := selectSource(!attached)
	if err != nil || !attached {
		return best, err
	}
	if best.Url != first.Url {
		return best, fmt.Errorf("the replica on %s, which is uploaded already, missed deletes that %s has, run volume.check.disk -volumeId %d -slow -syncDeleted -fixReadOnly -apply first", first.Url, best.Url, vid)
	}

	// With -keepLocalDatFile, nothing was given up, and so nothing read, when it was
	// uploaded. That is made up for before the last local copy goes, from the remote tier.
	local := false
	for _, location := range locations[1:] {
		info, err := savedVolumeInfo(commandEnv, vid, location.ServerAddress())
		if err != nil {
			return best, fmt.Errorf("read the status on %s: %w", location.Url, err)
		}
		local = local || len(info.GetFiles()) == 0
	}
	if !local {
		return best, nil
	}
	if best, err = selectSource(true); err == nil && best.Url != first.Url {
		err = fmt.Errorf("the replica on %s, which is uploaded already, has damaged needles that %s has intact, run volume.tier.download -volumeId %d and volume.scrub -volumeId %d -repair first", first.Url, best.Url, vid, vid)
	}
	return best, err
}

// liftTierUploadFreeze lets the uploaded replica accept deletes again; being
// tiered, it keeps refusing writes.
func liftTierUploadFreeze(commandEnv *CommandEnv, volumeId needle.VolumeId, source pb.ServerAddress, copies int) error {
	reloaded, err := thawTierUploadReplica(commandEnv, volumeId, source, false)
	if err != nil || reloaded || copies > 1 {
		return err
	}
	// Until the next heartbeat the master would hand out a single copy for
	// writes. With more copies this mark would fail deletes for that long.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return markVolumeState(ctx, commandEnv.option.GrpcDialOption, volumeId, source, false, true, false)
}

// thawTierUploadReplica lets a replica accept what it did before the freeze. A
// transient can-delete mark does not lift a freeze, and a writable mark clears a
// saved read-only mark, so a replica holding one is reloaded instead.
func thawTierUploadReplica(commandEnv *CommandEnv, volumeId needle.VolumeId, server pb.ServerAddress, reload bool) (reloaded bool, err error) {
	// The freeze itself is never saved, so a mark found now is an operator's.
	info, err := savedVolumeInfo(commandEnv, volumeId, server)
	if err != nil {
		return false, fmt.Errorf("read volume status: %w", err)
	}
	if reload || info.GetReadOnly() {
		return true, operation.WithVolumeServerClient(false, server, commandEnv.option.GrpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
			return remountVolume(client, volumeId)
		})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return false, markVolumeState(ctx, commandEnv.option.GrpcDialOption, volumeId, server, true, false, false)
}

// restoreTierUploadReplicasWritable reopens the replicas a failed upload
// froze, skipping those that refused deletes already before it. One that only
// refused writes is reloaded: marked writable, the master would hand out the
// volume until the next heartbeat. Each attempt is bounded, and it returns the
// replicas it could not reopen, to go with the upload error.
func restoreTierUploadReplicasWritable(commandEnv *CommandEnv, volumeId needle.VolumeId, locations []wdclient.Location, readOnly map[string]bool) error {
	var leftReadonly []error
	for _, location := range locations {
		refusedDeletes, refusedWrites := readOnly[location.Url]
		if refusedDeletes {
			continue
		}
		if _, markErr := thawTierUploadReplica(commandEnv, volumeId, location.ServerAddress(), refusedWrites); markErr != nil {
			leftReadonly = append(leftReadonly, fmt.Errorf("volume %d stays read-only on %s: %w", volumeId, location.Url, markErr))
		}
	}
	return errors.Join(leftReadonly...)
}

// savedVolumeInfo returns what the server keeps for the volume across restarts,
// such as a read-only mark.
func savedVolumeInfo(commandEnv *CommandEnv, volumeId needle.VolumeId, server pb.ServerAddress) (*volume_server_pb.VolumeInfo, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, err := volume_move.NewMover(commandEnv.option.GrpcDialOption).ReadVolumeFileStatus(ctx, volumeId, server)
	return resp.GetVolumeInfo(), err
}

// tierUploadSourceAttached reports whether the source already serves the
// volume from a remote copy. An unanswered check counts as attached.
func tierUploadSourceAttached(commandEnv *CommandEnv, volumeId needle.VolumeId, source pb.ServerAddress) bool {
	attached := true
	err := operation.WithVolumeServerClient(false, source, commandEnv.option.GrpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		resp, err := client.ReadVolumeFileStatus(ctx, &volume_server_pb.ReadVolumeFileStatusRequest{VolumeId: uint32(volumeId)})
		if err != nil {
			return err
		}
		attached = len(resp.GetVolumeInfo().GetFiles()) > 0
		return nil
	})
	if err != nil {
		glog.Errorf("check volume %d remote copy on %s: %v", volumeId, source, err)
	}
	return attached
}

// collectVolumeTierUploadLocations lists the replica locations of a volume,
// putting an already-tiered replica first so a rerun after a partial failure
// reuses its remote object instead of uploading a second copy. readOnly holds
// the replicas that refused writes before the upload, true for those that refused
// deletes too, and copies how many replicas the replica placement expects.
func collectVolumeTierUploadLocations(topoInfo *master_pb.TopologyInfo, vid needle.VolumeId, collection string, writer io.Writer) (locations []wdclient.Location, readOnly map[string]bool, copies int) {
	var tiered, local []wdclient.Location
	readOnly = make(map[string]bool)
	eachDataNode(topoInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		for _, disk := range dn.DiskInfos {
			for _, vi := range disk.VolumeInfos {
				if needle.VolumeId(vi.Id) == vid && vi.Collection == collection {
					fmt.Fprintf(writer, "find volume %d from Url:%s, GrpcPort:%d, DC:%s\n", vid, dataNodeUrl(dn), dn.GrpcPort, string(dc))
					loc := wdclient.Location{
						Url:        dataNodeUrl(dn),
						PublicUrl:  dataNodeUrl(dn),
						GrpcPort:   int(dn.GrpcPort),
						DataCenter: string(dc),
					}
					if vi.ReadOnly {
						readOnly[loc.Url] = readOnly[loc.Url] || !vi.ReadOnlyCanDelete
					}
					if rp, rpErr := super_block.NewReplicaPlacementFromByte(byte(vi.ReplicaPlacement)); rpErr == nil {
						copies = max(copies, rp.GetCopyCount())
					}
					if vi.RemoteStorageName != "" {
						tiered = append(tiered, loc)
					} else {
						local = append(local, loc)
					}
				}
			}
		}
	})
	byUrl := func(a, b wdclient.Location) int { return strings.Compare(a.Url, b.Url) }
	slices.SortFunc(tiered, byUrl)
	slices.SortFunc(local, byUrl)
	return append(tiered, local...), readOnly, copies
}

// tierUploadDiskType maps the -disk flag to the batch selector's disk filter.
// An empty flag must return nil ("any disk"): flag.String always yields a
// non-nil pointer, and ToDiskType("") is the hdd type, so treating "" as a
// filter would silently restrict the batch to hard drives.
func tierUploadDiskType(disk string) *types.DiskType {
	if disk == "" {
		return nil
	}
	diskType := types.ToDiskType(disk)
	return &diskType
}

// validateTierUploadDestination rejects an empty -dest or one the master does
// not have a storage backend for, before any volume is marked read-only. The
// volume server resolves the name against its own backend table, which the
// master distributes from the same configuration, so the master's list is the
// authoritative check available to the shell.
func validateTierUploadDestination(commandEnv *CommandEnv, dest string) error {
	if dest == "" {
		return fmt.Errorf("-dest is required, e.g. -dest=s3.default")
	}
	var backends []*master_pb.StorageBackend
	err := commandEnv.MasterClient.WithClient(context.Background(), false, func(client master_pb.SeaweedClient) error {
		resp, err := client.GetMasterConfiguration(context.Background(), &master_pb.GetMasterConfigurationRequest{})
		if err != nil {
			return err
		}
		backends = resp.GetStorageBackends()
		return nil
	})
	if err != nil {
		return fmt.Errorf("list storage backends from master: %v", err)
	}
	names := tierUploadBackendNames(backends)
	if !names[dest] {
		configured := make([]string, 0, len(names))
		for name := range names {
			configured = append(configured, name)
		}
		sort.Strings(configured)
		return fmt.Errorf("unknown tier destination %q; configured storage backends: %v", dest, configured)
	}
	return nil
}

// tierUploadBackendNames expands the master's storage backend list into the
// destination names the volume server accepts, mirroring how
// backend.LoadFromPbStorageBackends registers "type.id" plus a bare "type"
// alias for the "default" id.
func tierUploadBackendNames(backends []*master_pb.StorageBackend) map[string]bool {
	names := make(map[string]bool)
	for _, b := range backends {
		if b == nil || b.Type == "" {
			continue
		}
		names[b.Type+"."+b.Id] = true
		if b.Id == "default" {
			names[b.Type] = true
		}
	}
	return names
}

func uploadDatToRemoteTier(grpcDialOption grpc.DialOption, writer io.Writer, volumeId needle.VolumeId, collection string, sourceVolumeServer pb.ServerAddress, dest string, keepLocalDatFile bool, concurrency int) error {

	err := operation.WithVolumeServerClient(true, sourceVolumeServer, grpcDialOption, func(volumeServerClient volume_server_pb.VolumeServerClient) error {
		stream, copyErr := volumeServerClient.VolumeTierMoveDatToRemote(context.Background(), &volume_server_pb.VolumeTierMoveDatToRemoteRequest{
			VolumeId:               uint32(volumeId),
			Collection:             collection,
			DestinationBackendName: dest,
			KeepLocalDatFile:       keepLocalDatFile,
			Concurrency:            int32(concurrency),
		})

		if stream == nil {
			if copyErr == nil {
				// when the volume is already uploaded, VolumeTierMoveDatToRemote will return nil stream and nil error
				// so we should directly return in this caseAdd commentMore actions
				fmt.Fprintf(writer, "volume %v already uploaded", volumeId)
				return nil
			} else {
				return copyErr
			}
		}
		var lastProcessed int64
		for {
			resp, recvErr := stream.Recv()
			if recvErr != nil {
				if recvErr == io.EOF {
					break
				} else {
					return recvErr
				}
			}

			processingSpeed := float64(resp.Processed-lastProcessed) / 1024.0 / 1024.0

			fmt.Fprintf(writer, "copied %.2f%%, %d bytes, %.2fMB/s\n", resp.ProcessedPercentage, resp.Processed, processingSpeed)

			lastProcessed = resp.Processed
		}

		return copyErr
	})

	return err

}
