package ec

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/operation/volume_move"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func DoEcDecode(env *Env, topoInfo *master_pb.TopologyInfo, collection string, vid needle.VolumeId, diskType types.DiskType, checkMinFreeSpace bool, diskUsageState *DecodeDiskUsageState) (err error) {

	if !env.isLocked() {
		return fmt.Errorf("lock is lost")
	}

	if collection == "" {
		if c, found := FindEcVolumeCollection(topoInfo, vid); found {
			collection = c
		}
	}

	// find volume location
	nodeToEcShardsInfo, dataShards := collectEcNodeShardsInfo(topoInfo, vid)

	fmt.Printf("ec volume %d shard locations: %+v\n", vid, nodeToEcShardsInfo)

	if len(nodeToEcShardsInfo) == 0 {
		return fmt.Errorf("no EC shards found for volume %d", vid)
	}

	// A decode interrupted while deleting the shards leaves the regenerated
	// volume in place with the set half gone, so a re-run finds both and fails
	// re-collecting the first shard the interrupted run removed.
	//
	// Finding a volume beside the shards is not enough to act on: an encode
	// interrupted before it deleted the original leaves the same shape, as does
	// a decode killed while generating, whose volume may be half written. Both
	// of those leave the shard set COMPLETE. Only the deletion phase can remove
	// a data shard, so require one to be gone -- that is also exactly the state
	// no decode can recover from, which makes finishing the cleanup the only
	// move left rather than a choice between two.
	if _, found := missingDataShard(nodeToEcShardsInfo, dataShards); found {
		holder, hasVolume := regularVolumeHolder(topoInfo, vid)
		if !hasVolume {
			return fmt.Errorf("volume %d cannot be decoded: data shards are missing and no decoded volume exists to finish", vid)
		}
		if err := verifyDecodedVolumeBeforeDelete(env.GrpcDialOption, holder, vid); err != nil {
			return fmt.Errorf("volume %d is already decoded on %s but did not verify, keeping its ec shards: %v", vid, holder, err)
		}
		fmt.Printf("volume %d is already decoded on %s; deleting the ec shards the interrupted run left behind\n", vid, holder)
		return deleteDecodedEcShards(env.GrpcDialOption, collection, nodeToEcShardsInfo, vid, holder)
	}

	var originalShardCounts map[pb.ServerAddress]int
	if diskUsageState != nil {
		originalShardCounts = make(map[pb.ServerAddress]int, len(nodeToEcShardsInfo))
		for location, si := range nodeToEcShardsInfo {
			originalShardCounts[location] = si.Count()
		}
	}

	var eligibleTargets map[pb.ServerAddress]struct{}
	if checkMinFreeSpace {
		if diskUsageState == nil {
			return fmt.Errorf("min free space checking requires disk usage state")
		}
		eligibleTargets = make(map[pb.ServerAddress]struct{})
		for location := range nodeToEcShardsInfo {
			if freeCount, found := diskUsageState.freeVolumeCount(location); found && freeCount > 0 {
				eligibleTargets[location] = struct{}{}
			}
		}
		if len(eligibleTargets) == 0 {
			return fmt.Errorf("no eligible target datanodes with free volume slots for volume %d (diskType %s); use -checkMinFreeSpace=false to override", vid, diskType.ReadableString())
		}
	}

	// The target decodes against its own .ecx, and an empty one reads as "no
	// live entries", which purges every shard below.
	eligibleTargets = excludeEcIndexStubs(topoInfo, nodeToEcShardsInfo, vid, eligibleTargets)

	// collect ec shards to the server with most space
	targetNodeLocation, err := collectEcShards(env, nodeToEcShardsInfo, collection, vid, eligibleTargets, dataShards)
	if err != nil {
		return fmt.Errorf("collectEcShards for volume %d: %v", vid, err)
	}

	// generate a normal volume
	err = generateNormalVolume(env.GrpcDialOption, vid, collection, targetNodeLocation)
	if err != nil {
		// Special case: if the EC index has no live entries, decoding is a no-op.
		// Just purge EC shards and return success without generating/mounting an empty volume.
		if isEcDecodeEmptyVolumeErr(err) {
			if err := unmountAndDeleteEcShards(env.GrpcDialOption, collection, nodeToEcShardsInfo, vid); err != nil {
				return err
			}
			if diskUsageState != nil {
				diskUsageState.applyDecode(targetNodeLocation, originalShardCounts, false)
			}
			return nil
		}
		return fmt.Errorf("generate normal volume %d on %s: %v", vid, targetNodeLocation, err)
	}

	// mount the decoded volume after server-side offline compaction succeeded
	err = mountVolume(env.GrpcDialOption, targetNodeLocation, vid)
	if err != nil {
		return fmt.Errorf("mount decoded volume %d on %s: %v", vid, targetNodeLocation, err)
	}

	// Confirm the regenerated .dat is present and non-empty before destroying
	// the shards. Without this gate, a silent failure in generate/mount could
	// leave the cluster with neither shards nor volume.
	if err := verifyDecodedVolumeBeforeDelete(env.GrpcDialOption, targetNodeLocation, vid); err != nil {
		return fmt.Errorf("verify decoded volume %d on %s before deleting shards: %w", vid, targetNodeLocation, err)
	}

	// A delete taken since the journals were collected is in a journal only,
	// which goes with the shards.
	if err := finishDeletesOfDecodedVolume(env.GrpcDialOption, targetNodeLocation, nodeToEcShardsInfo, collection, vid); err != nil {
		return fmt.Errorf("volume %d: the decoded volume may lack deletes, its ec shards are kept: %w", vid, err)
	}

	// delete the previous ec shards
	err = deleteDecodedEcShards(env.GrpcDialOption, collection, nodeToEcShardsInfo, vid, targetNodeLocation)
	if err != nil {
		return fmt.Errorf("delete ec shards for volume %d: %w", vid, err)
	}
	if diskUsageState != nil {
		diskUsageState.applyDecode(targetNodeLocation, originalShardCounts, true)
	}

	return nil
}

// deleteDecodedEcShards deletes the shards and lets the decoded volume take
// writes. Not before: the mark rewrites the .vif that shards on its server share.
func deleteDecodedEcShards(grpcDialOption grpc.DialOption, collection string, nodeToShardsInfo map[pb.ServerAddress]*erasure_coding.ShardsInfo, vid needle.VolumeId, decoded pb.ServerAddress) error {
	err := unmountAndDeleteEcShardsWithPrefix("deleteDecodedEcShards", grpcDialOption, collection, nodeToShardsInfo, vid)
	if markErr := volume_move.NewMover(grpcDialOption).MarkVolumeWritable(context.Background(), vid, decoded, true, false); markErr != nil {
		err = errors.Join(err, fmt.Errorf("mark the decoded volume on %s writable: %w", decoded, markErr))
	}
	return err
}

// finishDeletesOfDecodedVolume unmounts the shards, so that no delete can be
// added to their journals, and repeats all journaled deletes in the decoded
// volume; most are done there already. If that fails, it mounts the shards again
// and deletes the decoded volume, so that the decode can be repeated. The
// decoded volume takes no writes from here on, as they would go with it.
func finishDeletesOfDecodedVolume(grpcDialOption grpc.DialOption, target pb.ServerAddress, nodeToShardsInfo map[pb.ServerAddress]*erasure_coding.ShardsInfo, collection string, vid needle.VolumeId) (err error) {
	var unmounted []pb.ServerAddress
	defer func() {
		if err == nil {
			return
		}
		var notMounted []error
		for location, si := range nodeToShardsInfo {
			// A server whose unmount failed may have unmounted some. Without an
			// answer it still has them, or loads them when it starts.
			if mountErr := MountEcShards(grpcDialOption, collection, vid, location, si.Ids()); mountErr != nil && slices.Contains(unmounted, location) {
				notMounted = append(notMounted, fmt.Errorf("ec shards %v on %s: %w", si.Ids(), location, mountErr))
			}
		}
		if len(notMounted) > 0 {
			err = fmt.Errorf("%w; the decoded volume on %s is kept, as these were not mounted again: %w", err, target, errors.Join(notMounted...))
			return
		}
		if deleteErr := volume_move.NewMover(grpcDialOption).DeleteVolume(context.Background(), vid, target, false, false, true); deleteErr != nil {
			err = fmt.Errorf("%w; delete the decoded volume on %s before the next ec.decode: %v", err, target, deleteErr)
			return
		}
		err = fmt.Errorf("%w; the ec shards are mounted again, repeat ec.decode", err)
	}()

	if err := operation.WithVolumeServerClient(false, target, grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		_, err := client.VolumeMarkReadonly(context.Background(), &volume_server_pb.VolumeMarkReadonlyRequest{
			VolumeId:  uint32(vid),
			CanDelete: true,
		})
		return err
	}); err != nil {
		return fmt.Errorf("stop writes to the decoded volume on %s: %w", target, err)
	}
	for location, si := range nodeToShardsInfo {
		if err := UnmountEcShards(grpcDialOption, vid, location, si.Ids()); err != nil {
			return fmt.Errorf("unmount ec shards %v on %s: %w", si.Ids(), location, err)
		}
		unmounted = append(unmounted, location)
	}
	deleted := make(map[types.NeedleId]struct{})
	for _, location := range unmounted {
		ids, err := readEcDeletionJournal(grpcDialOption, location, collection, vid)
		if err != nil {
			return fmt.Errorf("read the deletes journaled on %s: %w", location, err)
		}
		maps.Copy(deleted, ids)
	}
	return deleteJournaledNeedles(grpcDialOption, target, vid, deleted, 0)
}

// ecJournalIdleTimeout ends a read of a journal that no longer makes progress,
// so that a server with a hung disk does not keep volumes readonly.
var ecJournalIdleTimeout = 2 * time.Minute

// readEcDeletionJournal returns the needles in the .ecj of an ec shard holder.
func readEcDeletionJournal(grpcDialOption grpc.DialOption, holder pb.ServerAddress, collection string, vid needle.VolumeId) (map[types.NeedleId]struct{}, error) {
	decoder := erasure_coding.NewEcjIdDecoder()
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	idle := time.AfterFunc(ecJournalIdleTimeout, func() {
		cancel(fmt.Errorf("no answer for %v", ecJournalIdleTimeout))
	})
	defer idle.Stop()
	err := operation.WithVolumeServerClient(true, holder, grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		stream, err := client.CopyFile(ctx, &volume_server_pb.CopyFileRequest{
			VolumeId:                 uint32(vid),
			Ext:                      ".ecj",
			CompactionRevision:       math.MaxUint32,
			StopOffset:               math.MaxInt64,
			Collection:               collection,
			IsEcVolume:               true,
			IgnoreSourceFileNotFound: true, // nothing was deleted there
		})
		if err != nil {
			return err
		}
		for {
			resp, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
			idle.Reset(ecJournalIdleTimeout)
			decoder.Write(resp.FileContent)
		}
	})
	if err != nil && ctx.Err() != nil {
		err = context.Cause(ctx)
	}
	return decoder.Ids(), err
}

// deleteJournaledNeedles deletes needles in a normal volume. Those it does not
// have, or has deleted, are no error. It keeps those appended after
// appendedByNs, unless that is zero.
func deleteJournaledNeedles(grpcDialOption grpc.DialOption, server pb.ServerAddress, vid needle.VolumeId, deleted map[types.NeedleId]struct{}, appendedByNs uint64) error {
	fileIds := make([]string, 0, len(deleted))
	for id := range deleted {
		fileIds = append(fileIds, needle.NewFileId(vid, uint64(id), 0).String())
	}
	deleteBatch := func(batch []string, fsync bool) error {
		if err := operation.WithVolumeServerClient(false, server, grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
			resp, err := client.BatchDelete(context.Background(), &volume_server_pb.BatchDeleteRequest{
				FileIds:          batch,
				SkipCookieCheck:  true, // a journal has no cookies
				SkipReplicaCheck: true, // the caller sees to every copy
				Fsync:            fsync,
				AppendedByNs:     appendedByNs,
			})
			if err != nil {
				return err
			}
			for _, result := range resp.Results {
				if result.Error != "" {
					return fmt.Errorf("%s: %s", result.FileId, result.Error)
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("repeat %d journaled deletes on %s: %w", len(fileIds), server, err)
		}
		return nil
	}
	for batch := range slices.Chunk(fileIds, 1000) {
		if err := deleteBatch(batch, false); err != nil {
			return err
		}
	}
	if len(fileIds) == 0 {
		return nil
	}
	// The journals are deleted next. A synced delete syncs the whole volume, also
	// for a needle that is deleted already; syncing each would take far longer.
	return deleteBatch(fileIds[:1], true)
}

func isEcDecodeEmptyVolumeErr(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	if st.Code() != codes.FailedPrecondition {
		return false
	}
	// Keep this robust against wording tweaks while still being specific.
	return strings.Contains(st.Message(), erasure_coding.EcNoLiveEntriesSubstring)
}

func unmountAndDeleteEcShards(grpcDialOption grpc.DialOption, collection string, nodeToShardsInfo map[pb.ServerAddress]*erasure_coding.ShardsInfo, vid needle.VolumeId) error {
	return unmountAndDeleteEcShardsWithPrefix("unmountAndDeleteEcShards", grpcDialOption, collection, nodeToShardsInfo, vid)
}

func unmountAndDeleteEcShardsWithPrefix(prefix string, grpcDialOption grpc.DialOption, collection string, nodeToShardsInfo map[pb.ServerAddress]*erasure_coding.ShardsInfo, vid needle.VolumeId) error {
	ewg := util.NewErrorWaitGroup(len(nodeToShardsInfo))

	// unmount and delete ec shards in parallel (one goroutine per location)
	for location, si := range nodeToShardsInfo {
		location, si := location, si // capture loop variables for goroutine
		ewg.Add(func() error {
			fmt.Printf("unmount ec volume %d on %s has shards: %+v\n", vid, location, si.Ids())
			if err := UnmountEcShards(grpcDialOption, vid, location, si.Ids()); err != nil {
				return fmt.Errorf("%s unmount ec volume %d on %s: %w", prefix, vid, location, err)
			}

			fmt.Printf("delete ec volume %d on %s has shards: %+v\n", vid, location, si.Ids())
			if err := SourceServerDeleteEcShards(grpcDialOption, collection, vid, location, si.Ids()); err != nil {
				return fmt.Errorf("%s delete ec volume %d on %s: %w", prefix, vid, location, err)
			}
			return nil
		})
	}
	return ewg.Wait()
}

// missingDataShard reports the first data shard absent from every holder.
// Parity shards are not enough to answer this: the decode rebuilds the volume
// from the data shards, so one of those going missing is what makes a re-run
// impossible.
func missingDataShard(nodeToShardsInfo map[pb.ServerAddress]*erasure_coding.ShardsInfo, dataShards int) (erasure_coding.ShardId, bool) {
	var present erasure_coding.ShardBits
	for _, si := range nodeToShardsInfo {
		for _, id := range si.Ids() {
			present = present.Set(id)
		}
	}
	for id := 0; id < dataShards; id++ {
		if !present.Has(erasure_coding.ShardId(id)) {
			return erasure_coding.ShardId(id), true
		}
	}
	return 0, false
}

// regularVolumeHolder returns a server already serving vid as a regular
// volume. A decode only finds one when an earlier run was interrupted between
// regenerating the volume and deleting the shards it came from.
func regularVolumeHolder(topoInfo *master_pb.TopologyInfo, vid needle.VolumeId) (pb.ServerAddress, bool) {
	var holder pb.ServerAddress
	found := false
	EachDataNode(topoInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		if found {
			return
		}
		for _, diskInfo := range dn.DiskInfos {
			for _, vi := range diskInfo.VolumeInfos {
				if needle.VolumeId(vi.Id) == vid {
					holder = pb.NewServerAddressFromDataNode(dn)
					found = true
					return
				}
			}
		}
	})
	return holder, found
}

func verifyDecodedVolumeBeforeDelete(grpcDialOption grpc.DialOption, target pb.ServerAddress, vid needle.VolumeId) error {
	var resp *volume_server_pb.ReadVolumeFileStatusResponse
	if err := operation.WithVolumeServerClient(false, target, grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		r, e := client.ReadVolumeFileStatus(context.Background(), &volume_server_pb.ReadVolumeFileStatusRequest{
			VolumeId: uint32(vid),
		})
		if e != nil {
			return e
		}
		resp = r
		return nil
	}); err != nil {
		return fmt.Errorf("read volume file status: %w", err)
	}
	if resp.DatFileSize == 0 {
		return fmt.Errorf("decoded .dat is 0 bytes")
	}
	if resp.IdxFileSize == 0 {
		return fmt.Errorf("decoded .idx is 0 bytes")
	}
	glog.V(0).Infof("ec decode verification ok for volume %d on %s: dat=%d idx=%d", vid, target, resp.DatFileSize, resp.IdxFileSize)
	return nil
}

func mountVolume(grpcDialOption grpc.DialOption, targetNodeLocation pb.ServerAddress, vid needle.VolumeId) error {
	return operation.WithVolumeServerClient(false, targetNodeLocation, grpcDialOption, func(volumeServerClient volume_server_pb.VolumeServerClient) error {
		_, mountErr := volumeServerClient.VolumeMount(context.Background(), &volume_server_pb.VolumeMountRequest{
			VolumeId: uint32(vid),
		})
		return mountErr
	})
}

func generateNormalVolume(grpcDialOption grpc.DialOption, vid needle.VolumeId, collection string, sourceVolumeServer pb.ServerAddress) error {
	fmt.Printf("generateNormalVolume from ec volume %d on %s\n", vid, sourceVolumeServer)

	err := operation.WithVolumeServerClient(false, sourceVolumeServer, grpcDialOption, func(volumeServerClient volume_server_pb.VolumeServerClient) error {
		_, genErr := volumeServerClient.VolumeEcShardsToVolume(context.Background(), &volume_server_pb.VolumeEcShardsToVolumeRequest{
			VolumeId:   uint32(vid),
			Collection: collection,
		})
		return genErr
	})

	return err

}

func collectEcShards(env *Env, nodeToShardsInfo map[pb.ServerAddress]*erasure_coding.ShardsInfo, collection string, vid needle.VolumeId, eligibleTargets map[pb.ServerAddress]struct{}, dataShards int) (targetNodeLocation pb.ServerAddress, err error) {

	maxShardCount := -1
	existingShardsInfo := erasure_coding.NewShardsInfo()
	for loc, si := range nodeToShardsInfo {
		if eligibleTargets != nil {
			if _, ok := eligibleTargets[loc]; !ok {
				continue
			}
		}
		toBeCopiedShardCount := si.MinusParityShards(dataShards).Count()
		if toBeCopiedShardCount > maxShardCount {
			maxShardCount = toBeCopiedShardCount
			targetNodeLocation = loc
			existingShardsInfo = si
		}
	}
	if targetNodeLocation == "" {
		return "", fmt.Errorf("no eligible target datanodes available to decode volume %d", vid)
	}

	// Trust only shards the target can actually serve: an interrupted earlier
	// decode or balance can leave the master believing the target holds a
	// shard whose file never landed. A phantom entry here would exclude the
	// shard from the copy set and the decode would then fail with "missing
	// shard"; probing the target's live inventory makes the re-run re-copy it.
	if present, probeErr := erasure_coding.CollectShardsOnServer(context.Background(), collection, uint32(vid), string(targetNodeLocation), env.GrpcDialOption); probeErr == nil {
		confirmed := erasure_coding.NewShardsInfo()
		for _, sid := range existingShardsInfo.Ids() {
			if present.Has(sid) {
				confirmed.Set(erasure_coding.NewShardInfo(sid, 0))
			}
		}
		existingShardsInfo = confirmed
	} else {
		fmt.Printf("collectEcShards: probe %s inventory for volume %d: %v (keeping the topology's view)\n", targetNodeLocation, vid, probeErr)
	}

	fmt.Printf("collectEcShards: ec volume %d collect shards to %s from: %+v\n", vid, targetNodeLocation, nodeToShardsInfo)

	copiedShardsInfo := erasure_coding.NewShardsInfo()
	for loc, si := range nodeToShardsInfo {
		if loc == targetNodeLocation {
			continue
		}

		needToCopyShardsInfo := si.Minus(existingShardsInfo).MinusParityShards(dataShards)

		err = operation.WithVolumeServerClient(false, targetNodeLocation, env.GrpcDialOption, func(volumeServerClient volume_server_pb.VolumeServerClient) error {

			// Always collect .ecj from every shard location. Each server's .ecj
			// only contains deletions for needles whose data resides in shards
			// held by that server. Without merging all .ecj files, deletions
			// recorded on other servers would be lost during decode.
			if needToCopyShardsInfo.Count() > 0 {
				fmt.Printf("copy %d.%v %s => %s\n", vid, needToCopyShardsInfo.Ids(), loc, targetNodeLocation)
			} else {
				fmt.Printf("collect ecj %d %s => %s\n", vid, loc, targetNodeLocation)
			}

			_, copyErr := volumeServerClient.VolumeEcShardsCopy(context.Background(), &volume_server_pb.VolumeEcShardsCopyRequest{
				VolumeId:       uint32(vid),
				Collection:     collection,
				ShardIds:       needToCopyShardsInfo.IdsUint32(),
				CopyEcxFile:    false,
				CopyEcjFile:    true,
				CopyVifFile:    needToCopyShardsInfo.Count() > 0,
				SourceDataNode: string(loc),
			})
			if copyErr != nil {
				return fmt.Errorf("copy %d.%v %s => %s: %v", vid, needToCopyShardsInfo.Ids(), loc, targetNodeLocation, copyErr)
			}

			if needToCopyShardsInfo.Count() > 0 {
				fmt.Printf("mount %d.%v on %s\n", vid, needToCopyShardsInfo.Ids(), targetNodeLocation)
				_, mountErr := volumeServerClient.VolumeEcShardsMount(context.Background(), &volume_server_pb.VolumeEcShardsMountRequest{
					VolumeId:   uint32(vid),
					Collection: collection,
					ShardIds:   needToCopyShardsInfo.IdsUint32(),
				})
				if mountErr != nil {
					return fmt.Errorf("mount %d.%v on %s: %v", vid, needToCopyShardsInfo.Ids(), targetNodeLocation, mountErr)
				}
			}

			return nil
		})

		if err != nil {
			break
		}

		copiedShardsInfo.Add(needToCopyShardsInfo)
	}

	nodeToShardsInfo[targetNodeLocation] = existingShardsInfo.Plus(copiedShardsInfo)

	return targetNodeLocation, err
}
func CollectEcShardIds(topoInfo *master_pb.TopologyInfo, collectionMatcher *wildcard.CollectionMatcher, diskType types.DiskType) (vids []needle.VolumeId) {
	vidMap := make(map[uint32]bool)
	EachDataNode(topoInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		if diskInfo, found := dn.DiskInfos[string(diskType)]; found {
			for _, v := range diskInfo.EcShardInfos {
				if collectionMatcher.Matches(v.Collection) {
					vidMap[v.Id] = true
				}
			}
		}
	})

	for vid := range vidMap {
		vids = append(vids, needle.VolumeId(vid))
	}

	return
}

// FindEcVolumeCollection returns the collection of the ec volume's shards.
func FindEcVolumeCollection(topoInfo *master_pb.TopologyInfo, vid needle.VolumeId) (string, bool) {
	if topoInfo == nil {
		return "", false
	}
	var collection string
	var found bool
	EachDataNode(topoInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		if found {
			return
		}
		for _, diskInfo := range dn.DiskInfos {
			if diskInfo == nil {
				continue
			}
			for _, v := range diskInfo.EcShardInfos {
				if v.Id == uint32(vid) {
					collection = v.Collection
					found = true
					return
				}
			}
		}
	})
	return collection, found
}

func collectEcNodeShardsInfo(topoInfo *master_pb.TopologyInfo, vid needle.VolumeId) (map[pb.ServerAddress]*erasure_coding.ShardsInfo, int) {
	res := make(map[pb.ServerAddress]*erasure_coding.ShardsInfo)
	EachDataNode(topoInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		// Union across ALL disk-type buckets and, within a node, across its
		// physical disks. Shards sit wherever encode generation and balance
		// left them — a cross-tier encode leaves them in the source bucket, a
		// partial migration straddles buckets — and a decode that only looks
		// at one bucket reports a decodable volume as having no shards at all.
		// (Same rationale as the encode's shard verification.)
		for _, diskInfo := range dn.DiskInfos {
			if diskInfo == nil {
				continue
			}
			for _, v := range diskInfo.EcShardInfos {
				if v.Id == uint32(vid) {
					addr := pb.NewServerAddressFromDataNode(dn)
					si := erasure_coding.ShardsInfoFromVolumeEcShardInformationMessage(v)
					if existing, ok := res[addr]; ok {
						existing.Add(si)
					} else {
						res[addr] = si
					}
				}
			}
		}
	})

	// OSS is always 10+4; the per-volume ratio override lives in the enterprise build.
	return res, erasure_coding.DataShardsCount
}

type DecodeDiskUsageState struct {
	byNode map[pb.ServerAddress]*decodeDiskUsageCounts
}

type decodeDiskUsageCounts struct {
	maxVolumeCount    int64
	volumeCount       int64
	remoteVolumeCount int64
	ecShardCount      int64
}

func NewDecodeDiskUsageState(topoInfo *master_pb.TopologyInfo, diskType types.DiskType) *DecodeDiskUsageState {
	state := &DecodeDiskUsageState{byNode: make(map[pb.ServerAddress]*decodeDiskUsageCounts)}
	EachDataNode(topoInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		if diskInfo, found := dn.DiskInfos[string(diskType)]; found {
			state.byNode[pb.NewServerAddressFromDataNode(dn)] = &decodeDiskUsageCounts{
				maxVolumeCount:    diskInfo.MaxVolumeCount,
				volumeCount:       diskInfo.VolumeCount,
				remoteVolumeCount: diskInfo.RemoteVolumeCount,
				ecShardCount:      int64(CountShards(diskInfo.EcShardInfos)),
			}
		}
	})
	return state
}

func (state *DecodeDiskUsageState) freeVolumeCount(location pb.ServerAddress) (int64, bool) {
	if state == nil {
		return 0, false
	}
	usage, found := state.byNode[location]
	if !found {
		return 0, false
	}
	free := usage.maxVolumeCount - (usage.volumeCount - usage.remoteVolumeCount)
	free -= (usage.ecShardCount + int64(erasure_coding.DataShardsCount) - 1) / int64(erasure_coding.DataShardsCount)
	return free, true
}

func (state *DecodeDiskUsageState) applyDecode(targetNodeLocation pb.ServerAddress, shardCounts map[pb.ServerAddress]int, createdVolume bool) {
	if state == nil {
		return
	}
	for location, shardCount := range shardCounts {
		if usage, found := state.byNode[location]; found {
			usage.ecShardCount -= int64(shardCount)
		}
	}
	if createdVolume {
		if usage, found := state.byNode[targetNodeLocation]; found {
			usage.volumeCount++
		}
	}
}
