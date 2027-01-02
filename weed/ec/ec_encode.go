package ec

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/operation/volume_move"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_replica"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// markVolumeReplicaWritable marks one replica writable/readonly with a progress
// line, delegating to the canonical volume_move helper.
func markVolumeReplicaWritable(ctx context.Context, grpcDialOption grpc.DialOption, volumeId needle.VolumeId, location wdclient.Location, writable, persist bool) error {
	if writable {
		fmt.Printf("markVolumeWritable %d on %s ...\n", volumeId, location.Url)
	} else {
		fmt.Printf("markVolumeReadonly %d on %s persist=%v ...\n", volumeId, location.Url, persist)
	}
	return volume_move.NewMover(grpcDialOption).MarkVolumeWritable(ctx, volumeId, location.ServerAddress(), writable, persist)
}

// deleteVolume removes the volume from sourceVolumeServer via the canonical
// volume_move helper.
func deleteVolume(ctx context.Context, grpcDialOption grpc.DialOption, volumeId needle.VolumeId, sourceVolumeServer pb.ServerAddress, onlyEmpty bool, keepRemoteData bool) (err error) {
	return volume_move.NewMover(grpcDialOption).DeleteVolume(ctx, volumeId, sourceVolumeServer, onlyEmpty, false, keepRemoteData)
}

func ChunkVolumeIds(volumeIds []needle.VolumeId, batchSize int) [][]needle.VolumeId {
	if batchSize <= 0 || len(volumeIds) == 0 {
		return [][]needle.VolumeId{volumeIds}
	}
	var batches [][]needle.VolumeId
	for start := 0; start < len(volumeIds); start += batchSize {
		end := start + batchSize
		if end > len(volumeIds) {
			end = len(volumeIds)
		}
		batches = append(batches, volumeIds[start:end])
	}
	return batches
}

// emptyCheckTimeout bounds the check of one volume.
var emptyCheckTimeout = 30 * time.Second

// ExcludeEmptyVolumes drops the volumes that no replica holds a live file of.
// Their .ecx would be empty, which the servers refuse to copy, and that fails
// the whole batch. A volume with a replica that does not answer is kept.
func ExcludeEmptyVolumes(env *Env, writer io.Writer, volumeIds []needle.VolumeId, maxParallelization int) (kept []needle.VolumeId) {
	empty := make([]bool, len(volumeIds))
	ewg := util.NewErrorWaitGroup(maxParallelization)
	for i, vid := range volumeIds {
		ewg.Add(func() error {
			locations, _ := env.GetVolumeLocations(uint32(vid))
			ctx, cancel := context.WithTimeout(context.Background(), emptyCheckTimeout)
			defer cancel()
			empty[i] = len(locations) > 0 && !slices.ContainsFunc(locations, func(location wdclient.Location) bool {
				return mayHoldFiles(ctx, env.GrpcDialOption, vid, location)
			})
			return nil
		})
	}
	ewg.Wait()
	for i, vid := range volumeIds {
		if empty[i] {
			fmt.Fprintf(writer, "skip volume %d: it has no files to encode\n", vid)
			continue
		}
		kept = append(kept, vid)
	}
	return kept
}

// mayHoldFiles reports whether a replica has a live file, or cannot tell. The
// counts of a volume loaded read-only are estimates that can miss a live file,
// so the index has the last word.
func mayHoldFiles(ctx context.Context, grpcDialOption grpc.DialOption, vid needle.VolumeId, location wdclient.Location) bool {
	status := volume_replica.GetReplicaStatus(ctx, grpcDialOption, vid, location)
	if status.Error != nil || status.FileCount > status.FileDeletedCount {
		return true
	}
	index, err := volume_replica.ReadReplicaIndex(ctx, grpcDialOption, vid, "", location.ServerAddress())
	if err != nil {
		return true
	}
	defer index.Close()
	live, err := volume_replica.LiveNeedlesFromIndex(index)
	return err != nil || len(live) > 0
}

func ProcessEcEncodeBatch(env *Env, writer io.Writer, volumeIds []needle.VolumeId, rp *super_block.ReplicaPlacement, diskType types.DiskType, maxParallelization int, applyBalancing bool, collectionForMessage string) (err error) {
	topologyInfo, _, err := env.FetchTopology(0)
	if err != nil {
		return err
	}

	// Refuse to encode a volume that is already EC (present only as shards):
	// an EC volume has no .dat, so re-encoding it would tear down its only
	// copy before failing. A regular volume (with a .dat) passes. This closes
	// the operator-rerun / script-retry path; a worker racing the snapshot is
	// handled by encode fencing, not here.
	if err := AssertEncodableRegularVolumes(topologyInfo, volumeIds); err != nil {
		return err
	}

	volumeIdToCollection := CollectVolumeIdToCollection(topologyInfo, volumeIds)
	balanceCollections := CollectCollectionsForVolumeIds(topologyInfo, volumeIds)

	fmt.Printf("Collecting volume locations for %d volumes before EC encoding...\n", len(volumeIds))
	volumeLocationsMap, err := volumeLocations(env, volumeIds)
	if err != nil {
		return fmt.Errorf("failed to collect volume locations before EC encoding: %w", err)
	}

	if err := checkEcEncodeCapacity(topologyInfo, len(volumeIds), diskType, collectionForMessage); err != nil {
		return err
	}
	marks, err := readSavedMarks(env, volumeLocationsMap, maxParallelization)
	if err != nil {
		return fmt.Errorf("read the read-only marks before EC encoding: %w", err)
	}

	// From here doEcEncode marks the volumes readonly and generates EC shards.
	// If any step before the originals are deleted fails, roll the encode back:
	// tear down the shards produced this run and restore the sources to writable,
	// so a failed (and possibly abandoned) ec.encode does not strand volumes
	// readonly or leave orphan EC shards behind. Once the shards are verified
	// recoverable we are committed to the EC copy and must not roll back.
	committed := false
	defer func() {
		if err != nil && !committed {
			rollbackFailedEcEncode(env, writer, volumeIds, volumeIdToCollection, volumeLocationsMap, marks, maxParallelization)
		}
	}()

	originals := &originalSizes{}
	skippedNodes, err := doEcEncode(env, writer, volumeIdToCollection, volumeIds, maxParallelization, topologyInfo, originals)
	if err != nil {
		return fmt.Errorf("ec encode for volumes %v: %w", volumeIds, err)
	}
	// Mounting the new shards notifies the master asynchronously, and EcBalance
	// plans from a fresh topology snapshot: one taken before the mounts land
	// shows no shards for these volumes, so the balance plans no moves and
	// silently leaves every shard on the generation host.
	if err := waitForEcShardsToRegister(env, volumeIds); err != nil {
		return fmt.Errorf("wait for ec shards to register with the master: %w", err)
	}
	// EcBalance works at collection scope. In batch mode this intentionally
	// rebalances each collection after every batch so source volumes can be
	// safely verified and deleted without waiting for all batches to finish.
	// skippedNodes are excluded so a recovered node's stale orphan is never
	// paired with a new-generation shard.
	if err := EcBalance(env, balanceCollections, "", rp, diskType, maxParallelization, 0, applyBalancing, skippedNodes, nil, volumeIds); err != nil {
		return fmt.Errorf("re-balance ec shards for collection(s) %v: %w", balanceCollections, err)
	}
	if err := verifyEcShardsBeforeDelete(env, volumeIds, diskType, applyBalancing, rp); err != nil {
		return fmt.Errorf("verify EC shards before deleting originals: %w", err)
	}
	// Past verify the EC copy is recoverable; a delete failure below must not
	// tear the shards down.
	committed = true
	fmt.Printf("Deleting original volumes after EC encoding...\n")
	if err := doDeleteVolumesWithLocations(env, volumeIds, volumeLocationsMap, originals, maxParallelization); err != nil {
		return fmt.Errorf("delete original volumes after EC encoding: %w", err)
	}
	fmt.Printf("Successfully completed EC encoding for %d volumes\n", len(volumeIds))
	return nil
}

// rollbackFailedEcEncode is a best-effort cleanup for an ec.encode that failed
// after marking volumes readonly / generating shards but before the originals
// were deleted. It tears down the EC shards this run produced (so they do not
// survive as orphans until the next encode) and restores the source volumes to
// writable (so a failed and possibly abandoned encode does not strand them
// readonly), or to the read-only mark they had saved before. The files deleted
// from the shards meanwhile are deleted from the source volumes first, as the
// journals go with the shards. A volume of which no copy takes these deletes
// stays as the encode left it, and the next ec.encode repeats them, see
// repeatLeftoverEcDeletes. Errors are logged, not returned — we are already on the
// failure path. Both operations are idempotent: clearPreexistingEcShards is a
// no-op when no shards were generated, and marking an already-writable volume is
// a no-op, so it is safe even for a failure before the volumes were marked
// readonly.
func rollbackFailedEcEncode(env *Env, writer io.Writer, volumeIds []needle.VolumeId, volumeIdToCollection map[needle.VolumeId]string, volumeLocationsMap map[needle.VolumeId][]wdclient.Location, marks savedMarks, maxParallelization int) {
	fmt.Fprintf(writer, "rolling back failed EC encode for volumes %v...\n", volumeIds)

	// A fresh topology snapshot finds the shards of this run wherever
	// generate/balance left them.
	topologyInfo, _, topologyErr := env.FetchTopology(0)

	// doEcEncode re-reads the locations and marks every replica of that later
	// snapshot readonly, so re-read here too: a replica added or moved between the
	// batch's initial snapshot (volumeLocationsMap) and doEcEncode's
	// readonly-marking would otherwise be left readonly. A volume the master does
	// not know any more is where the initial snapshot has it, see
	// mountUnloadedVolume. For such a volume the lookup may still answer with the
	// servers of its shards.
	var registered map[needle.VolumeId]string
	if topologyInfo != nil {
		registered = CollectVolumeIdToCollection(topologyInfo, volumeIds)
	}
	replicas := make(map[needle.VolumeId][]wdclient.Location)
	var cleared []needle.VolumeId
	for _, vid := range volumeIds {
		locations, found := env.GetVolumeLocations(uint32(vid))
		if _, ok := registered[vid]; topologyInfo != nil && !ok {
			found = false
		}
		if !found {
			fmt.Fprintf(writer, "rollback: volume %d not found, using its pre-encode locations\n", vid)
			locations = volumeLocationsMap[vid]
		}
		replicas[vid] = locations

		var deleted takenEcDeletes
		if topologyInfo != nil {
			holders, dataShards := collectEcNodeShardsInfo(topologyInfo, vid)
			if shardId, found := missingDataShard(holders, dataShards); found && len(holders) > 0 {
				// The master drops a server that is down, and its shards with it.
				fmt.Fprintf(writer, "rollback: no server has ec shard %d of volume %d: files whose delete was recorded beside it may be back\n", shardId, vid)
			}
			deleted = takeEcDeletes(env, writer, topologyInfo, volumeIdToCollection[vid], vid, maxParallelization)
		}
		missed := repeatEcDeletes(env, writer, vid, locations, deleted, maxParallelization)
		if deleted.count() > 0 && len(missed) == len(locations) {
			fmt.Fprintf(writer, "rollback: volume %d stays read-only and keeps its ec shards, as no copy of it took the %d files deleted during the encode: %v\n", vid, deleted.count(), errors.Join(missed...))
			fmt.Fprintf(writer, "rollback: once a copy of volume %d is well again, repeat ec.encode, which deletes these files there first\n", vid)
			for _, err := range restoreEcShards(env, volumeIdToCollection[vid], vid, deleted, maxParallelization) {
				fmt.Fprintf(writer, "rollback: %v\n", err)
			}
			continue
		}
		cleared = append(cleared, vid)

		for _, err := range missed {
			fmt.Fprintf(writer, "rollback: %v\n", err)
		}
		// Why the master does not list a copy any more is not for the rollback to say.
		unlisted := 0
		for _, l := range volumeLocationsMap[vid] {
			if !slices.ContainsFunc(locations, func(listed wdclient.Location) bool { return listed.Url == l.Url }) {
				unlisted++
				fmt.Fprintf(writer, "rollback: volume %d is no longer listed on %s: unless it was moved, that copy may stay read-only, and up to %d files deleted during the encode may be back there\n", vid, l.Url, deleted.count())
			}
		}
		if deleted.count() > 0 && len(missed)+unlisted > 0 {
			fmt.Fprintf(writer, "rollback: another copy of volume %d took these deletes: once this one is listed, volume.check.disk -volumeId=%d -fixReadOnly -syncDeleted -apply repeats them there\n", vid, vid)
		}
	}

	if topologyErr != nil {
		fmt.Fprintf(writer, "rollback: collect topology to clear ec shards: %v\n", topologyErr)
	} else if _, err := clearPreexistingEcShards(env, topologyInfo, cleared, volumeIdToCollection, maxParallelization); err != nil {
		fmt.Fprintf(writer, "rollback: clear ec shards: %v\n", err)
	}

	ewg := util.NewErrorWaitGroup(maxParallelization)
	for _, vid := range cleared {
		for _, l := range replicas[vid] {
			if _, marked := marks[fmt.Sprintf("%d-%s", vid, l.Url)]; marked {
				fmt.Fprintf(writer, "rollback: volume %d on %s was read-only before and stays so, until volume.mark -writable\n", vid, l.Url)
			}
			ewg.Add(func() error {
				if err := restoreVolumeReplica(env.GrpcDialOption, vid, l, marks); err != nil {
					return fmt.Errorf("restore volume %d on %s: %w", vid, l.Url, err)
				}
				return nil
			})
		}
	}
	if err := ewg.Wait(); err != nil {
		fmt.Fprintf(writer, "rollback: %v\n", err)
	}
}

// journaledDeletes has the needles deleted from the shards of each encode run. A
// run is the time it was made, while the volume took no writes: what was appended
// to the volume later is a new upload, which a journal of that run does not mean.
type journaledDeletes map[int64]map[types.NeedleId]struct{}

func (d journaledDeletes) count() (n int) {
	for _, ids := range d {
		n += len(ids)
	}
	return n
}

// takenEcDeletes has the deletes read from the journals of a volume, and the
// shards that were unmounted for that.
type takenEcDeletes struct {
	journaledDeletes
	unmounted    map[pb.ServerAddress]erasure_coding.ShardBits
	stillMounted map[pb.ServerAddress]error
}

// mountedEcShards returns the shards a server has mounted and their encode run,
// which is 0 when it does not tell.
func mountedEcShards(grpcDialOption grpc.DialOption, server pb.ServerAddress, vid needle.VolumeId) (erasure_coding.ShardBits, int64) {
	ctx, cancel := context.WithTimeout(context.Background(), ecCopyIdleTimeout)
	defer cancel()
	_, perServer := erasure_coding.VerifyShardsAcrossServers(ctx, uint32(vid), []string{string(server)}, grpcDialOption)
	mounted := perServer[string(server)]
	return mounted.Bits, max(mounted.EncodeTsNs, 0) // mixed runs are negative
}

// takeEcDeletes unmounts the shards of a volume, so that they take no more
// deletes, and returns the needles deleted from them. It asks every server, as
// clearPreexistingEcShards does: the master may not list a shard just moved.
func takeEcDeletes(env *Env, writer io.Writer, topologyInfo *master_pb.TopologyInfo, collection string, vid needle.VolumeId, maxParallelization int) takenEcDeletes {
	taken := takenEcDeletes{
		journaledDeletes: make(journaledDeletes),
		unmounted:        make(map[pb.ServerAddress]erasure_coding.ShardBits),
		stillMounted:     make(map[pb.ServerAddress]error),
	}
	var servers []pb.ServerAddress
	EachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		servers = append(servers, pb.NewServerAddressFromDataNode(dn))
	})
	allShardIds := make([]erasure_coding.ShardId, erasure_coding.MaxShardCount)
	for i := range allShardIds {
		allShardIds[i] = erasure_coding.ShardId(i)
	}
	listed, _ := collectEcNodeShardsInfo(topologyInfo, vid)
	runs := make([]int64, len(servers))
	var mu sync.Mutex
	ewg := util.NewErrorWaitGroup(maxParallelization)
	for i, server := range servers {
		ewg.Add(func() error {
			shards, run := mountedEcShards(env.GrpcDialOption, server, vid)
			err := UnmountEcShards(env.GrpcDialOption, vid, server, allShardIds)
			mu.Lock()
			defer mu.Unlock()
			runs[i] = run
			if si := listed[server]; shards == 0 && si != nil { // it did not answer
				shards = erasure_coding.ShardBits(si.Bitmap())
			}
			if shards != 0 {
				taken.unmounted[server] = shards
			}
			if err != nil {
				taken.stillMounted[server] = err
				fmt.Fprintf(writer, "unmount ec shards of volume %d on %s: %v: files deleted there from now on may be back\n", vid, server, err)
			}
			return nil
		})
	}
	ewg.Wait()
	ewg.Reset()
	for i, server := range servers {
		ewg.Add(func() error {
			ids, err := readEcDeletionJournal(env.GrpcDialOption, server, collection, vid)
			mu.Lock()
			defer mu.Unlock()
			if len(ids) > 0 && runs[i] == 0 {
				err = errors.Join(err, errors.New("the encode run of its shards is not known"))
			} else if len(ids) > 0 { // also those read before an error
				if taken.journaledDeletes[runs[i]] == nil {
					taken.journaledDeletes[runs[i]] = make(map[types.NeedleId]struct{})
				}
				maps.Copy(taken.journaledDeletes[runs[i]], ids)
			}
			if err != nil {
				fmt.Fprintf(writer, "files of volume %d whose delete was recorded on %s may be back: %v\n", vid, server, err)
			}
			return nil
		})
	}
	ewg.Wait()
	return taken
}

// repeatEcDeletes repeats the deletes in the copies of a volume, and returns an
// error for each copy that did not take them. It only reports a volume that never
// can, see checkRecordsAppendTimes.
func repeatEcDeletes(env *Env, writer io.Writer, vid needle.VolumeId, locations []wdclient.Location, deleted takenEcDeletes, maxParallelization int) (missed []error) {
	if deleted.count() == 0 {
		return nil
	}
	var mu sync.Mutex
	ewg := util.NewErrorWaitGroup(maxParallelization)
	for _, l := range locations {
		ewg.Add(func() error {
			err := repeatDeletesInReplica(env.GrpcDialOption, vid, l.ServerAddress(), deleted)
			tookThem := err == nil
			if tookThem {
				err = checkRecordsAppendTimes(env.GrpcDialOption, l.ServerAddress(), vid)
			}
			if err == nil {
				return nil
			}
			err = fmt.Errorf("volume %d on %s: up to %d files deleted during the encode may be back there: %w", vid, l.Url, deleted.count(), err)
			mu.Lock()
			defer mu.Unlock()
			if tookThem {
				fmt.Fprintln(writer, err)
			} else {
				missed = append(missed, err)
			}
			return nil
		})
	}
	ewg.Wait()
	return missed
}

// repeatDeletesInReplica lets a copy take deletes but no writes, as a file can be
// uploaded again under the same id. A copy that fails to delete refuses both again.
func repeatDeletesInReplica(grpcDialOption grpc.DialOption, vid needle.VolumeId, server pb.ServerAddress, deleted takenEcDeletes) error {
	for holder, err := range deleted.stillMounted {
		if holder.ToGrpcAddress() == server.ToGrpcAddress() {
			return fmt.Errorf("its ec shards would take the deletes: %w", err)
		}
	}
	if err := mountUnloadedVolume(grpcDialOption, vid, server); err != nil {
		return err
	}
	// A server in maintenance mode takes the mark but no deletes. The mark rewrites
	// the .vif, and with it the encode run of shards beside the volume is gone.
	if err := operation.WithVolumeServerClient(false, server, grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		_, err := client.BatchDelete(context.Background(), &volume_server_pb.BatchDeleteRequest{})
		return err
	}); err != nil {
		return err
	}
	if err := markReplicaReadonly(grpcDialOption, vid, server, true); err != nil {
		return err
	}
	for run, ids := range deleted.journaledDeletes {
		if err := deleteJournaledNeedles(grpcDialOption, server, vid, ids, uint64(run)); err != nil {
			return errors.Join(err, markReplicaReadonly(grpcDialOption, vid, server, false))
		}
	}
	return nil
}

// restoreEcShards mounts the shards again that takeEcDeletes unmounted.
func restoreEcShards(env *Env, collection string, vid needle.VolumeId, taken takenEcDeletes, maxParallelization int) (errs []error) {
	var mu sync.Mutex
	ewg := util.NewErrorWaitGroup(maxParallelization)
	for server, shards := range taken.unmounted {
		ewg.Add(func() error {
			if err := MountEcShards(env.GrpcDialOption, collection, vid, server, slices.Collect(shards.All())); err != nil {
				mu.Lock()
				defer mu.Unlock()
				errs = append(errs, fmt.Errorf("mount the ec shards of volume %d on %s again: %w", vid, server, err))
			}
			return nil
		})
	}
	ewg.Wait()
	return errs
}

// repeatLeftoverEcDeletes repeats the deletes taken by the shards of an earlier
// encode, which was killed or could not repeat them, before these shards are
// removed. It fails while a copy of the volume does not take them. The rollback
// after that keeps the shards only if no copy did.
func repeatLeftoverEcDeletes(env *Env, writer io.Writer, topologyInfo *master_pb.TopologyInfo, volumeIds []needle.VolumeId, volumeIdToCollection map[needle.VolumeId]string, locations map[needle.VolumeId][]wdclient.Location, maxParallelization int) error {
	for _, vid := range volumeIds {
		if holders, _ := collectEcNodeShardsInfo(topologyInfo, vid); len(holders) == 0 {
			continue
		}
		deleted := takeEcDeletes(env, writer, topologyInfo, volumeIdToCollection[vid], vid, maxParallelization)
		if deleted.count() == 0 {
			continue
		}
		fmt.Fprintf(writer, "repeating %d deletes of an earlier encode in volume %d\n", deleted.count(), vid)
		if missed := repeatEcDeletes(env, writer, vid, locations[vid], deleted, maxParallelization); len(missed) > 0 {
			if len(missed) < len(locations[vid]) {
				// The rollback removes the shards, and may not find these deletes again:
				// the mark for them has taken the encode run from the shards beside that copy.
				fmt.Fprintf(writer, "another copy of volume %d took these deletes: once that one is writable, see volume.mark, volume.check.disk -volumeId=%d -fixReadOnly -syncDeleted -apply repeats them in the rest\n", vid, vid)
			}
			return errors.Join(append(missed, restoreEcShards(env, volumeIdToCollection[vid], vid, deleted, maxParallelization)...)...)
		}
	}
	return nil
}

// savedMarks has the replicas with a read-only mark that outlasts a restart, as
// volume.mark sets it, and whether they take deletes.
type savedMarks map[string]bool

func readSavedMarks(env *Env, locations map[needle.VolumeId][]wdclient.Location, maxParallelization int) (savedMarks, error) {
	marks := make(savedMarks)
	var mu sync.Mutex
	ewg := util.NewErrorWaitGroup(maxParallelization)
	for vid, replicas := range locations {
		for _, l := range replicas {
			ewg.Add(func() error {
				files, err := volume_move.NewMover(env.GrpcDialOption).ReadVolumeFileStatus(context.Background(), vid, l.ServerAddress())
				if err != nil {
					return fmt.Errorf("volume %d on %s: %w", vid, l.Url, err)
				}
				if info := files.GetVolumeInfo(); info.GetReadOnly() {
					mu.Lock()
					defer mu.Unlock()
					marks[fmt.Sprintf("%d-%s", vid, l.Url)] = info.GetReadOnlyCanDelete()
				}
				return nil
			})
		}
	}
	return marks, ewg.Wait()
}

// checkRecordsAppendTimes fails for a volume of a version before 3. Its server
// can not tell a new upload there, so it keeps every needle, without an error.
func checkRecordsAppendTimes(grpcDialOption grpc.DialOption, server pb.ServerAddress, vid needle.VolumeId) error {
	files, err := volume_move.NewMover(grpcDialOption).ReadVolumeFileStatus(context.Background(), vid, server)
	if err != nil {
		return fmt.Errorf("read the version of volume %d: %w", vid, err)
	}
	if version := needle.Version(files.GetVersion()); version == needle.Version1 || version == needle.Version2 {
		return fmt.Errorf("volume %d has version %d, which does not record when a file was uploaded", vid, version)
	}
	return nil
}

// mountUnloadedVolume mounts a volume its server has not loaded. A volume server
// that is started again after it made the shards loads those, and not the volume
// beside them.
func mountUnloadedVolume(grpcDialOption grpc.DialOption, vid needle.VolumeId, server pb.ServerAddress) error {
	if exists, err := volume_move.NewMover(grpcDialOption).ProbeVolume(context.Background(), vid, server); err == nil && !exists {
		return mountVolume(grpcDialOption, server, vid)
	}
	return nil
}

func markReplicaReadonly(grpcDialOption grpc.DialOption, vid needle.VolumeId, server pb.ServerAddress, canDelete bool) error {
	return operation.WithVolumeServerClient(false, server, grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		_, err := client.VolumeMarkReadonly(context.Background(), &volume_server_pb.VolumeMarkReadonlyRequest{
			VolumeId: uint32(vid), Persist: true, CanDelete: canDelete,
		})
		return err
	})
}

// restoreVolumeReplica makes a replica writable again, or puts back the
// read-only mark it had: the encode may have replaced or lost that. Without the
// shards nothing serves a volume its server has not loaded, so it is mounted.
func restoreVolumeReplica(grpcDialOption grpc.DialOption, vid needle.VolumeId, location wdclient.Location, marks savedMarks) error {
	if err := mountUnloadedVolume(grpcDialOption, vid, location.ServerAddress()); err != nil {
		return err
	}
	if canDelete, marked := marks[fmt.Sprintf("%d-%s", vid, location.Url)]; marked {
		return markReplicaReadonly(grpcDialOption, vid, location.ServerAddress(), canDelete)
	}
	return markVolumeReplicaWritable(context.Background(), grpcDialOption, vid, location, true, false)
}

func checkEcEncodeCapacity(topologyInfo *master_pb.TopologyInfo, volumeCount int, diskType types.DiskType, collectionForMessage string) error {
	// Pre-flight check: verify the target disk type has capacity for EC shards.
	// This prevents encoding shards only to fail during rebalance. Reuse the
	// caller's topology snapshot instead of issuing another VolumeList to the
	// master per batch.
	_, totalFreeEcSlots := CollectEcVolumeServersByDc(topologyInfo, "", diskType)

	// Each volume needs TotalShardsCount (14) shards distributed.
	requiredSlots := volumeCount * erasure_coding.TotalShardsCount
	if totalFreeEcSlots < 1 {
		if diskType != types.HardDriveType {
			tryDiskTypeMessage := "Try passing -diskType=hdd, or omit -diskType to use the default (hdd)"
			if collectionForMessage != "" {
				tryDiskTypeMessage = fmt.Sprintf("Try:\n  ec.encode -collection=%s -diskType=hdd\nOr omit -diskType to use the default (hdd)", collectionForMessage)
			}
			return fmt.Errorf("no free ec shard slots on disk type '%s'. The target disk type has no capacity.\n"+
				"Your volumes are likely on a different disk type. %s", diskType, tryDiskTypeMessage)
		}
		return fmt.Errorf("no free ec shard slots. only %d left on disk type '%s'", totalFreeEcSlots, diskType)
	}

	if totalFreeEcSlots < requiredSlots {
		fmt.Printf("Warning: limited EC shard capacity. Need %d slots for %d volumes, but only %d slots available on disk type '%s'.\n",
			requiredSlots, volumeCount, totalFreeEcSlots, diskType)
		fmt.Printf("Rebalancing may not achieve optimal distribution.\n")
	}
	return nil
}

func volumeLocations(env *Env, volumeIds []needle.VolumeId) (map[needle.VolumeId][]wdclient.Location, error) {
	res := map[needle.VolumeId][]wdclient.Location{}
	for _, vid := range volumeIds {
		ls, ok := env.GetVolumeLocations(uint32(vid))
		if !ok {
			return nil, fmt.Errorf("volume %d not found", vid)
		}
		res[vid] = ls
	}

	return res, nil
}

// collectSourceFreeVolumeCounts maps "volumeId-serverAddress" to the free
// volume slots on the disk holding that volume, for the source health check.
// Key by dn.Address so it matches wdclient.Location.Url: in deployments where
// dn.Id is a short name (e.g. a Kubernetes StatefulSet pod name) while
// dn.Address is a FQDN:port, keying by dn.Id would never match the location
// Url during the lookup.
//
// The topology snapshot predates clearPreexistingEcShards, so shards of the
// very volumes being encoded (leftovers of an interrupted run the sweep just
// removed) may still be charged against a disk's FreeVolumeCount. Refund their
// slots, or a retried encode fails the health check on capacity the sweep
// already freed. A node the sweep skipped as unreachable keeps its charge: its
// leftovers are still there.
func collectSourceFreeVolumeCounts(topologyInfo *master_pb.TopologyInfo, volumeIds []needle.VolumeId, sweepSkippedNodes map[pb.ServerAddress]struct{}) map[string]int {
	encoding := make(map[uint32]bool, len(volumeIds))
	for _, vid := range volumeIds {
		encoding[uint32(vid)] = true
	}
	freeVolumeCountMap := make(map[string]int) // key: volumeId-serverAddress
	EachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		addr := dn.Address
		if addr == "" {
			addr = dn.Id // older nodes use ip:port as id
		}
		_, skipped := sweepSkippedNodes[pb.NewServerAddressFromDataNode(dn)]
		for _, diskInfo := range dn.DiskInfos {
			free := diskInfo.FreeVolumeCount
			if !skipped {
				var total, cleared int64
				for _, ecInfo := range diskInfo.EcShardInfos {
					n := int64(erasure_coding.GetShardCount(ecInfo))
					total += n
					if encoding[ecInfo.Id] {
						cleared += n
					}
				}
				if cleared > 0 {
					free += erasure_coding.VolumeSlots(total) - erasure_coding.VolumeSlots(total-cleared)
				}
			}
			for _, v := range diskInfo.VolumeInfos {
				key := fmt.Sprintf("%d-%s", v.Id, addr)
				freeVolumeCountMap[key] = int(free)
			}
		}
	})
	return freeVolumeCountMap
}

// originalSizes keeps how large the volumes were when they were marked readonly.
// One that has another size at the end took writes that its shards may not have.
type originalSizes struct {
	mu    sync.Mutex
	sizes map[string][2]uint64
}

func readVolumeFileSizes(env *Env, vid needle.VolumeId, l wdclient.Location) ([2]uint64, error) {
	files, err := volume_move.NewMover(env.GrpcDialOption).ReadVolumeFileStatus(context.Background(), vid, l.ServerAddress())
	if err == nil && files.GetDatFileSize() == 0 {
		// how the servers answer when they cannot read the size
		err = status.Error(codes.Internal, "no size of the .dat")
	}
	return [2]uint64{files.GetDatFileSize(), files.GetIdxFileSize()}, err
}

func (o *originalSizes) record(env *Env, vid needle.VolumeId, l wdclient.Location) error {
	size, err := readVolumeFileSizes(env, vid, l)
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.sizes == nil {
		o.sizes = make(map[string][2]uint64)
	}
	o.sizes[fmt.Sprintf("%d-%s", vid, l.Url)] = size
	return err
}

func (o *originalSizes) check(env *Env, vid needle.VolumeId, l wdclient.Location) error {
	o.mu.Lock()
	before, found := o.sizes[fmt.Sprintf("%d-%s", vid, l.Url)]
	o.mu.Unlock()
	if !found {
		return fmt.Errorf("volume %d on %s was not marked readonly for the encode: not deleted, run ec.encode for it once more", vid, l.Url)
	}
	now, err := readVolumeFileSizes(env, vid, l)
	if code := status.Code(err); code == codes.Unknown || code == codes.NotFound {
		// see ProbeVolume: the server has no such volume loaded, and the delete says so
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the size of volume %d on %s, not deleted: %w", vid, l.Url, err)
	}
	if now != before {
		return fmt.Errorf("volume %d on %s has changed since the encode began (.dat and .idx of %v bytes => %v): not deleted, run ec.encode for it once more", vid, l.Url, before, now)
	}
	return nil
}

func doEcEncode(env *Env, writer io.Writer, volumeIdToCollection map[needle.VolumeId]string, volumeIds []needle.VolumeId, maxParallelization int, topologyInfo *master_pb.TopologyInfo, originals *originalSizes) (skippedNodes map[pb.ServerAddress]struct{}, err error) {
	if !env.isLocked() {
		return nil, fmt.Errorf("lock is lost")
	}
	locations, err := volumeLocations(env, volumeIds)
	if err != nil {
		return nil, fmt.Errorf("failed to get volume locations for EC encoding: %w", err)
	}

	if err := repeatLeftoverEcDeletes(env, writer, topologyInfo, volumeIds, volumeIdToCollection, locations, maxParallelization); err != nil {
		return nil, fmt.Errorf("repeat the deletes taken by the ec shards of an earlier encode: %w", err)
	}

	// Clear EC shards left by a previous failed/partial encode so a retry
	// starts clean and never mixes two encode runs. A node skipped here as
	// unreachable is excluded from the later balance: it may still hold a stale
	// orphan that, paired with a new-generation shard from a balance copy, would
	// mix generations on that node.
	skippedNodes, err = clearPreexistingEcShards(env, topologyInfo, volumeIds, volumeIdToCollection, maxParallelization)
	if err != nil {
		return nil, fmt.Errorf("clear pre-existing ec shards before encoding: %w", err)
	}

	freeVolumeCountMap := collectSourceFreeVolumeCounts(topologyInfo, volumeIds, skippedNodes)

	// Filter replicas by free capacity BEFORE marking volumes readonly so that
	// a failed health check does not strand volumes in readonly state.
	filteredLocations := make(map[needle.VolumeId][]wdclient.Location)
	for _, vid := range volumeIds {
		var filteredLocs []wdclient.Location
		for _, l := range locations[vid] {
			key := fmt.Sprintf("%d-%s", vid, l.Url)
			if freeCount, found := freeVolumeCountMap[key]; found && freeCount >= 2 {
				filteredLocs = append(filteredLocs, l)
			}
		}
		if len(filteredLocs) == 0 {
			return nil, fmt.Errorf("no healthy replicas (FreeVolumeCount >= 2) found for volume %d to use as source for EC encoding", vid)
		}
		filteredLocations[vid] = filteredLocs
	}

	// mark volumes as readonly. The mark is persisted: a volume server that is started again before
	// the originals are deleted would take writes for them, and the shards do not have those.
	ewg := util.NewErrorWaitGroup(maxParallelization)
	for _, vid := range volumeIds {
		for _, l := range locations[vid] {
			ewg.Add(func() error {
				if err := markVolumeReplicaWritable(context.Background(), env.GrpcDialOption, vid, l, false, true); err != nil {
					return fmt.Errorf("mark volume %d as readonly on %s: %v", vid, l.Url, err)
				}
				if err := originals.record(env, vid, l); err != nil {
					return fmt.Errorf("read the size of volume %d on %s: %v", vid, l.Url, err)
				}
				return nil
			})
		}
	}
	if err := ewg.Wait(); err != nil {
		return nil, err
	}

	// Compare live .idx sets across all replicas, not only the capacity
	// subset — a filtered-out replica with a divergent live set still gets
	// deleted below, so it must refuse encode here. The generation host
	// must come from filteredLocations, so those replicas are listed first.
	// The data of the source is read as well, which takes minutes for a full volume.
	bestReplicas := make(map[needle.VolumeId]wdclient.Location)
	var bestReplicasLock sync.Mutex
	ewg.Reset()
	for _, vid := range volumeIds {
		ewg.Add(func() error {
			collection := volumeIdToCollection[vid]
			prefer := filteredLocations[vid][0].Url
			compared := slices.Clone(filteredLocations[vid])
			for _, l := range locations[vid] {
				if !slices.ContainsFunc(filteredLocations[vid], func(f wdclient.Location) bool { return f.Url == l.Url }) {
					compared = append(compared, l)
				}
			}
			var output bytes.Buffer
			bestLoc, err := volume_replica.SelectSourceIfIndexesMatch(context.Background(), env.GrpcDialOption, vid, collection, compared, prefer, true, &output)
			bestReplicasLock.Lock()
			defer bestReplicasLock.Unlock()
			output.WriteTo(writer)
			if err != nil {
				return fmt.Errorf("failed to compare the replicas of volume %d: %v", vid, err)
			}
			if bestLoc, err = volume_replica.RequireCapacitySource(vid, bestLoc, filteredLocations[vid]); err != nil {
				return err
			}
			bestReplicas[vid] = bestLoc
			return nil
		})
	}
	if err := ewg.Wait(); err != nil {
		return nil, err
	}

	// Re-attempt the orphan sweep on the nodes skipped as unreachable, now that
	// any node that recovered during readonly-marking and replica sync answers
	// again. A node whose teardown now succeeds is clean (and the generation host
	// re-wipes its own disks regardless), so it leaves the skipped set and can be
	// a balance source/target — otherwise its shards would never distribute off
	// it. A node that is still down stays skipped and excluded, preserving the
	// leniency for a genuinely-down node; such a node also cannot be the
	// generation host below, since VolumeEcShardsGenerate would fail to read .dat.
	if err := resweepSkippedNodes(env, skippedNodes, volumeIds, volumeIdToCollection, maxParallelization); err != nil {
		return nil, err
	}

	// A selected generation host still in skippedNodes after the re-sweep was
	// transport-down when we tried to clean it, so its stale orphans were never
	// removed and EcBalance excludes it as both source and target. If it recovers
	// just in time for generation, all shards land on a node we can neither clean
	// nor balance off — a single point of failure that union-only verification
	// still accepts, after which the originals are deleted. Abort instead.
	for _, vid := range volumeIds {
		genHost := bestReplicas[vid].ServerAddress()
		if _, stillSkipped := skippedNodes[genHost]; stillSkipped {
			return nil, fmt.Errorf("generate ec shards for volume %d aborted: selected source %s is still skipped after the orphan re-sweep", vid, genHost)
		}
	}

	// generate ec shards using the best replica for each volume
	ewg.Reset()
	for _, vid := range volumeIds {
		target := bestReplicas[vid]
		collection := volumeIdToCollection[vid]
		ewg.Add(func() error {
			if err := generateEcShards(env.GrpcDialOption, vid, collection, target.ServerAddress()); err != nil {
				return fmt.Errorf("generate ec shards for volume %d on %s: %v", vid, target.Url, err)
			}
			return nil
		})
	}
	if err := ewg.Wait(); err != nil {
		return nil, err
	}

	// mount all ec shards for the converted volume
	shardIds := erasure_coding.AllShardIds()

	ewg.Reset()
	for _, vid := range volumeIds {
		target := bestReplicas[vid]
		collection := volumeIdToCollection[vid]
		ewg.Add(func() error {
			if err := MountEcShards(env.GrpcDialOption, collection, vid, target.ServerAddress(), shardIds); err != nil {
				return fmt.Errorf("mount ec shards for volume %d on %s: %v", vid, target.Url, err)
			}
			return nil
		})
	}
	if err := ewg.Wait(); err != nil {
		return nil, err
	}

	return skippedNodes, nil
}

// clearPreexistingEcShards removes EC shards and index files left over from a
// previous (failed or partial) encode of the given volume ids, on every node
// that still reports them, so a fresh encode regenerates from a clean slate.
// Scans all disk types. The normal .dat/.idx — the source of truth for this
// encode — is untouched; only orphaned EC artifacts are deleted.
//
// Returns the set of nodes skipped as unreachable. A skipped node may still hold
// an un-deleted orphan from a prior run; if it recovers it must be kept out of
// this encode's shard distribution, or the balance could install the new
// generation alongside the stale orphan and mix generations on one node.
func clearPreexistingEcShards(env *Env, topologyInfo *master_pb.TopologyInfo, volumeIds []needle.VolumeId, volumeIdToCollection map[needle.VolumeId]string, maxParallelization int) (skipped map[pb.ServerAddress]struct{}, err error) {
	wanted := make(map[uint32]bool, len(volumeIds))
	for _, vid := range volumeIds {
		wanted[uint32(vid)] = true
	}

	// Note which (node, vid) pairs the topology already reports EC shards for:
	// those are mounted leftovers and cleaning them is required (fatal on
	// error). Every other (node, vid) is swept best-effort to catch UNMOUNTED
	// orphans left by a failed copy — invisible to the heartbeat, so absent
	// here. A node that is down or holds nothing is a harmless no-op; a node
	// unreachable now also cannot receive this encode's new generation, so a
	// surviving orphan there keeps its old identity and the read guard rejects
	// it. Always delete the full shard-id range so a wider custom ratio's
	// leftovers are covered too.
	reportedKey := func(addr pb.ServerAddress, vid uint32) string {
		return string(addr) + "\x00" + strconv.FormatUint(uint64(vid), 10)
	}
	reported := make(map[string]struct{})
	var nodes []pb.ServerAddress
	EachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		addr := pb.NewServerAddressFromDataNode(dn)
		nodes = append(nodes, addr)
		for _, diskInfo := range dn.DiskInfos {
			for _, ecInfo := range diskInfo.EcShardInfos {
				if wanted[ecInfo.Id] {
					reported[reportedKey(addr, ecInfo.Id)] = struct{}{}
				}
			}
		}
	})

	allShardIds := make([]erasure_coding.ShardId, erasure_coding.MaxShardCount)
	for i := range allShardIds {
		allShardIds[i] = erasure_coding.ShardId(i)
	}

	if len(reported) > 0 {
		fmt.Printf("clearing stale EC shards reported for %d (node,volume) pair(s) before regenerating...\n", len(reported))
	}
	// Nodes skipped as unreachable, accumulated across the concurrent sweep tasks.
	skipped = make(map[pb.ServerAddress]struct{})
	var skippedMu sync.Mutex
	ewg := util.NewErrorWaitGroup(maxParallelization)
	for _, addr := range nodes {
		for _, vid := range volumeIds {
			fatal := false
			if _, ok := reported[reportedKey(addr, uint32(vid))]; ok {
				fatal = true
			}
			collection := volumeIdToCollection[vid]
			ewg.Add(func() error {
				if err := UnmountAndDeleteEcShardsQuiet(env.GrpcDialOption, collection, vid, addr, allShardIds); err != nil {
					// Surface a reachable node whose delete genuinely failed (its orphan would
					// be re-stamped by a later copy installing the new .vif). A missing
					// full_teardown ack from a reachable pre-upgrade node is fatal too: it may
					// still hold an orphan a later copy would re-stamp into the new generation.
					// Stay best-effort only for a node that is truly unreachable: codes.Unavailable
					// alone is ambiguous — a genuinely-down node and a reachable Rust volume
					// server in maintenance mode both return it (a Go server returns Unknown for
					// maintenance, already fatal above). Confirm with a non-maintenance-gated Ping
					// before skipping; skip only when the Ping itself transport-failed (NodeDown).
					// A reachable maintenance node (nodeUp) CAN receive this generation, and an
					// inconclusive Ping (nodeLivenessUnknown, e.g. a pre-Ping server returning
					// Unimplemented — which means the node is up) does not prove the node is down,
					// so both stay fatal rather than silently leaving a stale EC generation.
					if fatal || errors.Is(err, ErrFullTeardownNotAcked) || !IsNodeUnreachable(err) ||
						ClassifyNodeLiveness(PingVolumeServer(env.GrpcDialOption, addr)) != NodeDown {
						return fmt.Errorf("clear stale ec shards for volume %d on %s: %w", vid, addr, err)
					}
					glog.V(1).Infof("orphan sweep: volume %d on %s skipped (unreachable): %v", vid, addr, err)
					skippedMu.Lock()
					skipped[addr] = struct{}{}
					skippedMu.Unlock()
				}
				return nil
			})
		}
	}
	if err := ewg.Wait(); err != nil {
		return nil, err
	}
	return skipped, nil
}

// resweepSkippedNodes re-attempts the orphan teardown on the nodes that the
// initial sweep skipped as unreachable, just before shard generation. A node
// that recovered in the meantime — and is therefore eligible to host this
// encode's generation — has its teardown retried; if it now fully succeeds it is
// removed from skipped so the rebalance can use it as a source and move its
// shards off, instead of stranding all shards on the single generation host and
// collapsing fault tolerance. A node still transport-down stays skipped (the
// same leniency the initial sweep grants), and a node that came back reachable
// but whose delete genuinely failed is fatal, exactly as in the initial sweep,
// so a stale generation is never silently left behind. Mutates skipped in place.
func resweepSkippedNodes(env *Env, skipped map[pb.ServerAddress]struct{}, volumeIds []needle.VolumeId, volumeIdToCollection map[needle.VolumeId]string, maxParallelization int) error {
	if len(skipped) == 0 {
		return nil
	}

	allShardIds := make([]erasure_coding.ShardId, erasure_coding.MaxShardCount)
	for i := range allShardIds {
		allShardIds[i] = erasure_coding.ShardId(i)
	}

	addrs := make([]pb.ServerAddress, 0, len(skipped))
	for addr := range skipped {
		addrs = append(addrs, addr)
	}

	fmt.Printf("re-checking %d node(s) skipped by the orphan sweep before generating shards...\n", len(addrs))

	// A node still down on every retried vid stays skipped; one that fully
	// succeeds is un-skipped. Track per-node whether any retry still failed
	// (down) so a node whose state is mixed across vids never gets un-skipped.
	stillDown := make(map[pb.ServerAddress]struct{})
	var mu sync.Mutex
	ewg := util.NewErrorWaitGroup(maxParallelization)
	for _, addr := range addrs {
		for _, vid := range volumeIds {
			collection := volumeIdToCollection[vid]
			ewg.Add(func() error {
				if err := UnmountAndDeleteEcShardsQuiet(env.GrpcDialOption, collection, vid, addr, allShardIds); err != nil {
					// Same decision as the initial sweep: a reachable node whose delete
					// genuinely failed (or did not ack a full teardown, or whose liveness is
					// inconclusive) is fatal, since it could hold an orphan a later copy
					// re-stamps into this generation. Only a node still transport-down stays
					// skipped.
					if errors.Is(err, ErrFullTeardownNotAcked) || !IsNodeUnreachable(err) ||
						ClassifyNodeLiveness(PingVolumeServer(env.GrpcDialOption, addr)) != NodeDown {
						return fmt.Errorf("re-clear stale ec shards for volume %d on %s: %w", vid, addr, err)
					}
					glog.V(1).Infof("orphan re-sweep: volume %d on %s still skipped (unreachable): %v", vid, addr, err)
					mu.Lock()
					stillDown[addr] = struct{}{}
					mu.Unlock()
				}
				return nil
			})
		}
	}
	if err := ewg.Wait(); err != nil {
		return err
	}

	for _, addr := range addrs {
		if _, down := stillDown[addr]; !down {
			delete(skipped, addr)
			glog.V(0).Infof("orphan re-sweep: node %s recovered and was cleaned; it will participate in the EC rebalance", addr)
		}
	}
	return nil
}

// collectEcShardBitsByNode returns, for one volume, the EC shard bits each node
// reports, unioned across all its disk types. Freshly generated shards sit on
// the disk that held the source .dat, which may differ from the balance target
// disk type, so visibility questions ("has the master heard about these shards
// at all?") must not filter by disk type. Only the newest encode generation
// (largest EncodeTsNs) counts: an orphaned older generation — a failed earlier
// encode on a node the pre-encode sweep could not reach but the master still
// hears from — must neither satisfy the registration wait nor pose as a second
// holder in the clump check. Entries without a timestamp form the legacy
// generation zero, so they only count when no stamped generation exists;
// dropping them otherwise errs toward keeping the source volume.
func CollectEcShardBitsByNode(topoInfo *master_pb.TopologyInfo, vid needle.VolumeId) map[pb.ServerAddress]erasure_coding.ShardBits {
	type shardEntry struct {
		addr pb.ServerAddress
		ts   int64
		bits erasure_coding.ShardBits
	}
	var entries []shardEntry
	var newestTs int64
	EachDataNode(topoInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		for _, diskInfo := range dn.DiskInfos {
			for _, ecInfo := range diskInfo.EcShardInfos {
				if ecInfo.Id != uint32(vid) {
					continue
				}
				entries = append(entries, shardEntry{pb.NewServerAddressFromDataNode(dn), ecInfo.EncodeTsNs, erasure_coding.ShardBits(ecInfo.EcIndexBits)})
				if ecInfo.EncodeTsNs > newestTs {
					newestTs = ecInfo.EncodeTsNs
				}
			}
		}
	})
	res := make(map[pb.ServerAddress]erasure_coding.ShardBits)
	for _, e := range entries {
		if e.ts == newestTs {
			res[e.addr] |= e.bits
		}
	}
	return res
}

// collectNewestGenerationShardsInfo answers the same question as
// CollectEcShardBitsByNode -- which shards belong to the newest encode
// generation -- and keeps the sizes with them.
//
// The two have to agree on the generation. A re-encode can change the ratio,
// so an orphaned older generation's shards are a different length by nature:
// merging them into the size comparison makes a healthy current set look
// inconsistent, and since the orphan keeps being reported, every retry fails
// and the encode is left holding both the volume and its shards forever.
func collectNewestGenerationShardsInfo(topoInfo *master_pb.TopologyInfo, vid needle.VolumeId) map[pb.ServerAddress]*erasure_coding.ShardsInfo {
	type shardEntry struct {
		addr pb.ServerAddress
		ts   int64
		info *erasure_coding.ShardsInfo
	}
	var entries []shardEntry
	var newestTs int64
	EachDataNode(topoInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		for _, diskInfo := range dn.DiskInfos {
			if diskInfo == nil {
				continue
			}
			for _, ecInfo := range diskInfo.EcShardInfos {
				if ecInfo.Id != uint32(vid) {
					continue
				}
				entries = append(entries, shardEntry{
					addr: pb.NewServerAddressFromDataNode(dn),
					ts:   ecInfo.EncodeTsNs,
					info: erasure_coding.ShardsInfoFromVolumeEcShardInformationMessage(ecInfo),
				})
				if ecInfo.EncodeTsNs > newestTs {
					newestTs = ecInfo.EncodeTsNs
				}
			}
		}
	})

	res := make(map[pb.ServerAddress]*erasure_coding.ShardsInfo)
	for _, e := range entries {
		if e.ts != newestTs {
			continue
		}
		if existing, ok := res[e.addr]; ok {
			existing.Add(e.info)
		} else {
			res[e.addr] = e.info
		}
	}
	return res
}

// waitForEcShardsToRegister polls the master topology until every given volume
// reports a full EC shard set. Mounting shards notifies the master
// asynchronously (mount -> NewEcShardsChan -> delta heartbeat), so a topology
// snapshot taken right after doEcEncode can predate the mounts. Failing after
// the retries keeps the source volumes, and a re-run of ec.encode starts clean.
func waitForEcShardsToRegister(env *Env, volumeIds []needle.VolumeId) error {
	const maxAttempts = 10
	const retryInterval = 2 * time.Second

	var lastMissing []string
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			time.Sleep(retryInterval)
		}
		topoInfo, _, err := env.FetchTopology(0)
		if err != nil {
			return fmt.Errorf("fetch topology while waiting for ec shards to register: %w", err)
		}
		lastMissing = lastMissing[:0]
		for _, vid := range volumeIds {
			var union erasure_coding.ShardBits
			for _, bits := range CollectEcShardBitsByNode(topoInfo, vid) {
				union |= bits
			}
			if union.Count() < erasure_coding.TotalShardsCount {
				lastMissing = append(lastMissing, fmt.Sprintf("volume %d: %d/%d shards", vid, union.Count(), erasure_coding.TotalShardsCount))
			}
		}
		if len(lastMissing) == 0 {
			return nil
		}
		glog.V(0).Infof("waiting for newly generated ec shards to register with the master (attempt %d/%d): %v",
			attempt+1, maxAttempts, lastMissing)
	}
	return fmt.Errorf("newly generated ec shards did not register with the master after %d attempts: %v", maxAttempts, lastMissing)
}

// ecShardsClumpedOnOneNode reports whether every EC shard the master sees for
// vid sits on a single node while at least one other node has free EC shard
// slots on the target disk type — i.e. the preceding rebalance could have
// spread the shards but did not. Zero visible shards is not a clump; the
// recoverability check owns that case.
func ecShardsClumpedOnOneNode(topoInfo *master_pb.TopologyInfo, vid needle.VolumeId, diskType types.DiskType) (holder pb.ServerAddress, clumped bool) {
	byNode := CollectEcShardBitsByNode(topoInfo, vid)
	if len(byNode) != 1 {
		return "", false
	}
	for addr := range byNode {
		holder = addr
	}
	ecNodes, _ := CollectEcVolumeServersByDc(topoInfo, "", diskType)
	for _, en := range ecNodes {
		if pb.NewServerAddressFromDataNode(en.Info) == holder {
			continue
		}
		if en.FreeEcSlot > 0 {
			return holder, true
		}
	}
	return "", false
}

// verifyEcShardAttempts and verifyEcShardRetryInterval bound how long
// verifyEcShardsBeforeDelete waits for post-rebalance shard locations to
// propagate through volume-server heartbeats before giving up. They are
// package vars so tests can shrink the wait.
var verifyEcShardAttempts = 10
var verifyEcShardRetryInterval = 2 * time.Second

// ecShardRackByNode maps every volume server's address to its "dc:rack"
// failure-domain key, matching how the balance planner keys racks.
func ecShardRackByNode(topoInfo *master_pb.TopologyInfo) map[pb.ServerAddress]string {
	rackOf := make(map[pb.ServerAddress]string)
	EachDataNode(topoInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		rackOf[pb.NewServerAddressFromDataNode(dn)] = fmt.Sprintf("%s:%s", dc, rack)
	})
	return rackOf
}

// EncodeReplicaPlacement is the placement ec.encode balances and checks with.
// A requested one is taken as it is. The master's default says how many volume
// servers, or racks, a volume can lose. Where the volume servers that can take
// shards of diskType do not hold a volume's shards under it, a limit becomes the
// shards a volume can lose, shared among as many servers or racks, and writer is
// told. Where they do not hold them that way either, the default stays.
func EncodeReplicaPlacement(writer io.Writer, topoInfo *master_pb.TopologyInfo, diskType types.DiskType, rp *super_block.ReplicaPlacement, requested bool) *super_block.ReplicaPlacement {
	if requested || rp == nil || !rp.HasReplication() {
		return rp
	}
	freeByRack := make(map[string][]int)
	servers := 0
	EachDataNode(topoInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		if free := CountFreeShardSlots(dn, diskType); free > 0 {
			servers++
			key := fmt.Sprintf("%s:%s", dc, rack)
			freeByRack[key] = append(freeByRack[key], free)
		}
	})
	holds := func(perServer, perRack int) bool {
		total := 0
		for _, frees := range freeByRack {
			inRack := 0
			for _, free := range frees {
				if perServer > 0 {
					free = min(free, perServer)
				}
				inRack += free
			}
			if perRack > 0 {
				inRack = min(inRack, perRack)
			}
			total += inRack
		}
		return total >= erasure_coding.TotalShardsCount
	}
	if holds(rp.SameRackCount, rp.DiffRackCount) {
		return rp
	}
	// The default survives the loss of as many servers as there are extra copies,
	// and of as many racks as they are on. A volume does with at most this many
	// shards on each.
	perServer, perRack := erasure_coding.ParityShardsCount/(rp.GetCopyCount()-1), 0
	if rp.DiffRackCount > 0 {
		perRack = erasure_coding.ParityShardsCount / rp.DiffRackCount
	}
	if perServer == 0 || rp.DiffRackCount > 0 && perRack == 0 {
		return rp
	}
	// a limit of the default stays where it is the tighter one
	keep := func(limit, survives int) int {
		if limit > 0 {
			return min(limit, survives)
		}
		return survives
	}
	for _, eased := range []super_block.ReplicaPlacement{
		{SameRackCount: keep(rp.SameRackCount, perServer), DiffRackCount: perRack},
		{SameRackCount: perServer, DiffRackCount: keep(rp.DiffRackCount, perRack)},
		{SameRackCount: perServer, DiffRackCount: perRack},
	} {
		if eased.DiffRackCount > 0 && eased.SameRackCount >= eased.DiffRackCount {
			eased.SameRackCount = 0 // the limit of the rack is enough
		}
		if holds(eased.SameRackCount, eased.DiffRackCount) {
			fmt.Fprintf(writer, "%d volume servers in %d racks cannot hold the %d shards of a volume with the master default replication %s: using %s, under which a volume survives the loss of as many servers or racks; -shardReplicaPlacement sets another limit\n",
				servers, len(freeByRack), erasure_coding.TotalShardsCount, rp, &eased)
			return &eased
		}
	}
	return rp
}

// ecShardPlacementViolations reports where the newest-generation placement of
// vid breaches the caps the encode asked for: the replica placement's node
// digit (SameRackCount) bounds the shards of the volume one node may hold and
// its rack digit (DiffRackCount) the shards one rack may hold. A zero digit
// leaves that level unbounded; a nil placement binds nothing. byNode counts
// only the newest encode generation -- a stale orphan's shards do not weaken
// the fresh set.
func ecShardPlacementViolations(vid needle.VolumeId, byNode map[pb.ServerAddress]erasure_coding.ShardBits, rackOf map[pb.ServerAddress]string, rp *super_block.ReplicaPlacement) []string {
	if rp == nil || (rp.SameRackCount <= 0 && rp.DiffRackCount <= 0) {
		return nil
	}
	rackCount := make(map[string]int)
	var violations []string
	for addr, bits := range byNode {
		count := bits.Count()
		if rp.SameRackCount > 0 && count > rp.SameRackCount {
			violations = append(violations, fmt.Sprintf("volume %d: %d shards on node %s, over the requested %d per node", vid, count, addr, rp.SameRackCount))
		}
		rackCount[rackOf[addr]] += count
	}
	if rp.DiffRackCount > 0 {
		for rack, count := range rackCount {
			if count > rp.DiffRackCount {
				violations = append(violations, fmt.Sprintf("volume %d: %d shards on rack %s, over the requested %d per rack", vid, count, rack, rp.DiffRackCount))
			}
		}
	}
	sort.Strings(violations)
	return violations
}

// ecShardsLeftAfterLosses is the fewest distinct shards that can remain when as
// many nodes, and racks, are lost as rp's limits let a complete set survive.
func ecShardsLeftAfterLosses(byNode map[pb.ServerAddress]erasure_coding.ShardBits, rackOf map[pb.ServerAddress]string, rp *super_block.ReplicaPlacement, parityShards int) int {
	var all erasure_coding.ShardBits
	byRack := make(map[string]erasure_coding.ShardBits)
	var nodeCounts, rackCounts []int
	for addr, bits := range byNode {
		all |= bits
		byRack[rackOf[addr]] |= bits
		nodeCounts = append(nodeCounts, bits.Count())
	}
	for _, bits := range byRack {
		rackCounts = append(rackCounts, bits.Count())
	}
	if rp == nil {
		return all.Count()
	}
	mostLost := func(counts []int, limit int) (lost int) {
		if limit <= 0 {
			return 0
		}
		sort.Sort(sort.Reverse(sort.IntSlice(counts)))
		for i := 0; i < len(counts) && i < parityShards/limit; i++ {
			lost += counts[i]
		}
		return lost
	}
	return all.Count() - max(mostLost(nodeCounts, rp.SameRackCount), mostLost(rackCounts, rp.DiffRackCount))
}

// ecShardSummaryByNode says where a volume's shards are, one entry per node,
// sorted so the message is stable. It names the ids and not just the count: a
// set holding shards 0-9 and one holding 4-13 are both "10 shards", and which
// ones survived is what says whether the set is recoverable and from where.
// requireUniformShardSizes reports shards whose size disagrees with the rest.
// Every shard of a volume takes one piece of each block row, so they are all
// written to the same length -- an odd one out is a shard that was truncated,
// half copied, or written to a disk that filled up. Counting shards cannot see
// that, and the encode is about to delete the volume they were made from.
//
// Sizes the cluster does not report (zero) are skipped rather than treated as
// a disagreement: an older volume server, or one that has not yet heartbeated
// its shard sizes, must not block an encode that is otherwise sound.
func requireUniformShardSizes(vid needle.VolumeId, byNode map[pb.ServerAddress]*erasure_coding.ShardsInfo) error {
	type holder struct {
		server pb.ServerAddress
		shard  erasure_coding.ShardId
	}
	sizes := make(map[int64][]holder)
	for server, si := range byNode {
		if si == nil {
			continue
		}
		for _, id := range si.Ids() {
			size := int64(si.Size(id))
			if size == 0 {
				continue
			}
			sizes[size] = append(sizes[size], holder{server: server, shard: id})
		}
	}
	if len(sizes) <= 1 {
		return nil
	}

	described := make([]string, 0, len(sizes))
	for size, holders := range sizes {
		sort.Slice(holders, func(i, j int) bool {
			if holders[i].server == holders[j].server {
				return holders[i].shard < holders[j].shard
			}
			return holders[i].server < holders[j].server
		})
		shards := make([]string, 0, len(holders))
		for _, h := range holders {
			shards = append(shards, fmt.Sprintf("%s.%d", h.server, h.shard))
		}
		described = append(described, fmt.Sprintf("%d bytes: %s", size, strings.Join(shards, " ")))
	}
	sort.Strings(described)
	return fmt.Errorf("volume %d ec shards disagree on size, so at least one is incomplete (%s)", vid, strings.Join(described, "; "))
}

func ecShardSummaryByNode(byNode map[pb.ServerAddress]erasure_coding.ShardBits) []string {
	summary := make([]string, 0, len(byNode))
	for node, bits := range byNode {
		summary = append(summary, fmt.Sprintf("%s=%d shards %v", node, bits.Count(), slices.Collect(bits.All())))
	}
	sort.Strings(summary)
	return summary
}

func verifyEcShardsBeforeDelete(env *Env, volumeIds []needle.VolumeId, diskType types.DiskType, expectSpread bool, rp *super_block.ReplicaPlacement) error {
	// Shard relocations from the preceding EC balance reach the master via
	// volume-server heartbeats, so freshly distributed shards may not all be
	// visible in the master topology immediately. Poll a few times before
	// concluding the shard set is incomplete, so a heartbeat-propagation lag is
	// not mistaken for missing data. After the retries: a volume below the
	// recoverable threshold (dataShards) aborts the deletion; a recoverable
	// but degraded set that can still lose as many nodes and racks as the
	// placement caps let a complete set lose proceeds with a warning, since the missing shards can
	// be rebuilt from the survivors while keeping the source next to live
	// shards is the more dangerous mixed state. When expectSpread is set (the
	// rebalance ran in apply mode), a volume whose shards all still sit on one
	// node while another node has free slots also aborts the deletion: losing
	// that node would lose the volume, so the original is the safer copy.
	// The replica-placement caps the encode asked for are requirements, not
	// preferences: a volume still over the node or rack limit aborts the
	// deletion the same way.
	maxAttempts := verifyEcShardAttempts
	retryInterval := verifyEcShardRetryInterval

	var lastErr error
	var lastDegraded []string
	var lastClumped []string
	var lastPlacement []string
	for attempt := 0; attempt < maxAttempts; attempt++ {
		topoInfo, _, err := env.FetchTopology(0)
		if err != nil {
			return fmt.Errorf("fetch topology for shard verification: %w", err)
		}

		lastErr = nil
		lastDegraded = lastDegraded[:0]
		lastClumped = lastClumped[:0]
		lastPlacement = lastPlacement[:0]
		var rackOf map[pb.ServerAddress]string
		if rp != nil && (rp.SameRackCount > 0 || rp.DiffRackCount > 0) {
			rackOf = ecShardRackByNode(topoInfo)
		}
		for _, vid := range volumeIds {
			// Count the shards wherever they landed, as waitForEcShardsToRegister
			// above already does. generateEcShards writes them beside the source
			// volume, so encoding a volume that lives on a non-default medium
			// puts them on that medium while -diskType still says hdd. Counting
			// only the -diskType bucket then reports a complete set as entirely
			// missing and aborts an encode that in fact succeeded, leaving the
			// volume as both a .dat and a full set of shards.
			byNode := CollectEcShardBitsByNode(topoInfo, vid)

			var union erasure_coding.ShardBits
			for _, bits := range byNode {
				union |= bits
			}

			dataShards, totalShards := erasure_coding.DataShardsCount, erasure_coding.TotalShardsCount
			degraded, err := erasure_coding.RequireRecoverableShardSet(uint32(vid), union, dataShards, totalShards)
			if err != nil {
				lastErr = fmt.Errorf("volume %d: %w (observed: %v)", vid, err, ecShardSummaryByNode(byNode))
				break
			}
			// Counting the shards says they exist, not that they are whole. The
			// source volume is about to be deleted on their word, so also require
			// the sizes to agree -- judging the same generation the count above
			// judged, or an orphaned older encode would veto a healthy set.
			if err := requireUniformShardSizes(vid, collectNewestGenerationShardsInfo(topoInfo, vid)); err != nil {
				lastErr = err
				break
			}
			if expectSpread {
				if holder, clumped := ecShardsClumpedOnOneNode(topoInfo, vid, diskType); clumped {
					lastClumped = append(lastClumped, fmt.Sprintf("volume %d: all shards on %s", vid, holder))
					continue
				}
			}
			if violations := ecShardPlacementViolations(vid, byNode, rackOf, rp); len(violations) > 0 {
				lastPlacement = append(lastPlacement, violations...)
				continue
			}
			if degraded {
				if left := ecShardsLeftAfterLosses(byNode, rackOf, rp, totalShards-dataShards); left < dataShards {
					lastPlacement = append(lastPlacement, fmt.Sprintf("volume %d: %d/%d shards, as few as %d left after the losses its placement must survive", vid, union.Count(), totalShards, left))
					continue
				}
				lastDegraded = append(lastDegraded, fmt.Sprintf("volume %d: %d/%d shards", vid, union.Count(), totalShards))
				continue
			}

			glog.V(0).Infof("EC shard verification ok for volume %d: %d/%d shards present across %d nodes",
				vid, union.Count(), totalShards, len(byNode))
		}

		if lastErr == nil && len(lastDegraded) == 0 && len(lastClumped) == 0 && len(lastPlacement) == 0 {
			return nil
		}
		if attempt < maxAttempts-1 {
			glog.V(0).Infof("EC shard verification incomplete (attempt %d/%d), waiting for shard locations to propagate: %v %v %v %v",
				attempt+1, maxAttempts, lastErr, lastDegraded, lastClumped, lastPlacement)
			time.Sleep(retryInterval)
		}
	}

	if lastErr != nil {
		glog.Errorf("EC shard verification failed after %d attempts: %v", maxAttempts, lastErr)
		return lastErr
	}
	if len(lastClumped) > 0 {
		return fmt.Errorf("EC shards still sit on a single node after rebalance even though other nodes have free slots (%v); keeping the original volumes. Run ec.balance -apply, verify the spread, then delete the originals or re-run ec.encode", lastClumped)
	}
	if len(lastPlacement) > 0 {
		return fmt.Errorf("EC shard placement does not meet the requested replica placement limits (%v); keeping the original volumes. Loosen -shardReplicaPlacement or add capacity, then re-run ec.encode", lastPlacement)
	}
	glog.Warningf("EC shard set incomplete but recoverable after %d attempts, proceeding with source deletion (rebuild missing shards with ec.rebuild): %v",
		maxAttempts, lastDegraded)
	return nil
}

// doDeleteVolumesWithLocations deletes volumes using pre-collected location information
// This avoids race conditions where master metadata is updated after EC encoding
func doDeleteVolumesWithLocations(env *Env, volumeIds []needle.VolumeId, volumeLocationsMap map[needle.VolumeId][]wdclient.Location, originals *originalSizes, maxParallelization int) error {
	if !env.isLocked() {
		return fmt.Errorf("lock is lost")
	}

	ewg := util.NewErrorWaitGroup(maxParallelization)
	for _, vid := range volumeIds {
		locations, found := volumeLocationsMap[vid]
		if !found {
			fmt.Printf("warning: no locations found for volume %d, skipping deletion\n", vid)
			continue
		}

		for _, l := range locations {
			ewg.Add(func() error {
				if err := originals.check(env, vid, l); err != nil {
					return err
				}
				if err := deleteVolume(context.Background(), env.GrpcDialOption, vid, l.ServerAddress(), false, false); err != nil {
					return fmt.Errorf("deleteVolume %s volume %d: %v", l.Url, vid, err)
				}
				fmt.Printf("deleted volume %d from %s\n", vid, l.Url)
				return nil
			})
		}
	}
	if err := ewg.Wait(); err != nil {
		return err
	}

	return nil
}

func generateEcShards(grpcDialOption grpc.DialOption, volumeId needle.VolumeId, collection string, sourceVolumeServer pb.ServerAddress) error {

	fmt.Printf("generateEcShards %d (collection %q) on %s ...\n", volumeId, collection, sourceVolumeServer)

	err := operation.WithVolumeServerClient(false, sourceVolumeServer, grpcDialOption, func(volumeServerClient volume_server_pb.VolumeServerClient) error {
		_, genErr := volumeServerClient.VolumeEcShardsGenerate(context.Background(), &volume_server_pb.VolumeEcShardsGenerateRequest{
			VolumeId:   uint32(volumeId),
			Collection: collection,
		})
		return genErr
	})

	return err

}

func SelectVolumeIdsFromTopology(topologyInfo *master_pb.TopologyInfo, volumeSizeLimitMb uint64, collectionMatcher *wildcard.CollectionMatcher, sourceDiskType *types.DiskType, quietSeconds int64, nowUnixSeconds int64, fullPercentage float64, verbose bool) (vids []needle.VolumeId, matchedCollections []string) {
	// Statistics for verbose mode
	var (
		totalVolumes    int
		remoteVolumes   int
		wrongCollection int
		wrongDiskType   int
		tooRecent       int
		tooSmall        int
		noFreeDisk      int
	)

	vidMap := make(map[uint32]bool)
	collectionSet := make(map[string]bool)
	EachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		for _, diskInfo := range dn.DiskInfos {
			for _, v := range diskInfo.VolumeInfos {
				totalVolumes++

				// ignore remote volumes
				if v.RemoteStorageName != "" {
					remoteVolumes++
					if verbose {
						fmt.Printf("skip volume %d on %s: remote volume (storage: %s)\n",
							v.Id, dn.Id, v.RemoteStorageName)
					}
					continue
				}

				// check collection against regex pattern
				if !collectionMatcher.Matches(v.Collection) {
					wrongCollection++
					if verbose {
						fmt.Printf("skip volume %d on %s: collection doesn't match pattern (pattern: %s, actual: %s)\n",
							v.Id, dn.Id, collectionMatcher.String(), v.Collection)
					}
					continue
				}

				// track matched collection
				collectionSet[v.Collection] = true

				// check disk type
				if sourceDiskType != nil && types.ToDiskType(v.DiskType) != *sourceDiskType {
					wrongDiskType++
					if verbose {
						fmt.Printf("skip volume %d on %s: wrong disk type (expected: %s, actual: %s)\n",
							v.Id, dn.Id, sourceDiskType.ReadableString(), types.ToDiskType(v.DiskType).ReadableString())
					}
					continue
				}

				// check quiet period
				if v.ModifiedAtSecond+quietSeconds >= nowUnixSeconds {
					tooRecent++
					if verbose {
						fmt.Printf("skip volume %d on %s: too recently modified (last modified: %d seconds ago, required: %d seconds)\n",
							v.Id, dn.Id, nowUnixSeconds-v.ModifiedAtSecond, quietSeconds)
					}
					continue
				}

				// check size
				sizeThreshold := fullPercentage / 100 * float64(volumeSizeLimitMb) * 1024 * 1024
				if float64(v.Size) <= sizeThreshold {
					tooSmall++
					if verbose {
						fmt.Printf("skip volume %d on %s: too small (size: %.1f MB, threshold: %.1f MB, %.1f%% full)\n",
							v.Id, dn.Id, float64(v.Size)/(1024*1024), sizeThreshold/(1024*1024),
							float64(v.Size)*100/(float64(volumeSizeLimitMb)*1024*1024))
					}
					continue
				}

				// check free disk space
				if diskInfo.FreeVolumeCount < 2 {
					glog.V(0).Infof("replica %s %d on %s has no free disk", v.Collection, v.Id, dn.Id)
					if verbose {
						fmt.Printf("skip replica of volume %d on %s: insufficient free disk space (free volumes: %d, required: 2)\n",
							v.Id, dn.Id, diskInfo.FreeVolumeCount)
					}
					if _, found := vidMap[v.Id]; !found {
						vidMap[v.Id] = false
					}
				} else {
					if verbose {
						fmt.Printf("selected volume %d on %s: size %.1f MB (%.1f%% full), last modified %d seconds ago, free volumes: %d\n",
							v.Id, dn.Id, float64(v.Size)/(1024*1024),
							float64(v.Size)*100/(float64(volumeSizeLimitMb)*1024*1024),
							nowUnixSeconds-v.ModifiedAtSecond, diskInfo.FreeVolumeCount)
					}
					vidMap[v.Id] = true
				}
			}
		}
	})

	for vid, good := range vidMap {
		if good {
			vids = append(vids, needle.VolumeId(vid))
		} else {
			noFreeDisk++
		}
	}

	// Convert collection set to slice
	for collection := range collectionSet {
		matchedCollections = append(matchedCollections, collection)
	}
	sort.Strings(matchedCollections)

	// Print summary statistics in verbose mode or when no volumes selected
	if verbose || len(vids) == 0 {
		fmt.Printf("\nVolume selection summary:\n")
		fmt.Printf("  Total volumes examined: %d\n", totalVolumes)
		fmt.Printf("  Selected for encoding: %d\n", len(vids))
		fmt.Printf("  Collections matched: %v\n", matchedCollections)

		if totalVolumes > 0 {
			fmt.Printf("\nReasons for exclusion:\n")
			if remoteVolumes > 0 {
				fmt.Printf("  Remote volumes: %d\n", remoteVolumes)
			}
			if wrongCollection > 0 {
				fmt.Printf("  Collection doesn't match pattern: %d\n", wrongCollection)
			}
			if wrongDiskType > 0 {
				fmt.Printf("  Wrong disk type: %d\n", wrongDiskType)
			}
			if tooRecent > 0 {
				fmt.Printf("  Too recently modified: %d\n", tooRecent)
			}
			if tooSmall > 0 {
				fmt.Printf("  Too small (< %.1f%% full): %d\n", fullPercentage, tooSmall)
			}
			if noFreeDisk > 0 {
				fmt.Printf("  Insufficient free disk space: %d\n", noFreeDisk)
			}
		}
		fmt.Println()
	}

	return
}
