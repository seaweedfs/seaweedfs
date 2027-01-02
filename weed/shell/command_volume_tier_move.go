package shell

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/placement"

	"github.com/seaweedfs/seaweedfs/weed/operation/volume_move"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_replica"
	"google.golang.org/grpc"
)

func init() {
	Commands = append(Commands, &commandVolumeTierMove{})
}

type volumeTierMoveJob struct {
	src        pb.ServerAddress
	vid        needle.VolumeId
	collection string
	// replica already on target: skip the copy, just fulfill replication and clean up
	alreadyPlaced bool
	// servers (urls) of the replicas reconciled into src when the move was queued;
	// the move deletes every replica it does not keep, so it runs only while the
	// volume's replicas are exactly these
	reconciled []string
}

// tierMoveQueueLength is how many moves a destination's queue holds ahead of
// its worker.
const tierMoveQueueLength = 64

type commandVolumeTierMove struct {
	activeServers sync.Map
	queues        map[pb.ServerAddress]chan volumeTierMoveJob
	//activeServers     map[pb.ServerAddress]struct{}
	//activeServersLock sync.Mutex
	//activeServersCond *sync.Cond

	// copies streaming right now, by destination data node id
	copyingLock sync.Mutex
	copyingInto map[string]int
}

func (c *commandVolumeTierMove) Name() string {
	return "volume.tier.move"
}

func (c *commandVolumeTierMove) Help() string {
	return `change a volume from one disk type or data center to another

	volume.tier.move -fromDiskType=hdd -toDiskType=ssd [-collectionPattern=""] [-fullPercent=95] [-quietFor=1h] [-readQuietFor=720h] [-parallelLimit=4] [-toReplication=XYZ]
	volume.tier.move -fromDataCenter=dc1 -toDataCenter=dc2 [-collectionPattern=""] [-fullPercent=95] [-quietFor=1h]

	-fromDataCenter limits the volumes to move to those with a replica in that data center.
	-toDataCenter places the moved volumes in that data center.
	When fromDiskType and toDiskType are the same, both data center flags are required,
	and volumes are moved between data centers on the same disk type.

	-quietFor looks at writes only. -readQuietFor also keeps a volume in place while any
	of its replicas was read by a client within that period. Volume servers count reads in
	memory from when they opened the volume, so after a restart a volume qualifies again
	only once its servers have held it that long, and a volume server that does not count
	reads keeps its volumes in place.

	The command ensures the target replication is fully achieved on the destination tier
	before deleting old replicas. This prevents data loss if a destination disk fails
	before replication repair completes. A volume with fewer replicas than its
	replication asks for is not moved; run volume.fix.replication first.

	One replica is copied. If there are others, its data is read before that, and the
	volume is not moved if a needle is damaged on it that another replica has intact;
	run volume.scrub -repair first.

	When -toReplication is specified, the moved volume is reconfigured with the new
	replication setting. Otherwise, the volume's existing replication is preserved.

	Note:
		-collectionPattern is a comma-separated list of collection names, with "*" and "?"
		wildcards, and regex patterns. Use "` + CollectionDefault + `" to match only the default collection
		(volumes with no collection name). An empty pattern matches all collections.

`
}

func (c *commandVolumeTierMove) HasTag(CommandTag) bool {
	return false
}

type volumeTierMoveFlags struct {
	collectionPattern *string
	fullPercentage    *float64
	quietPeriod       *time.Duration
	readQuietPeriod   *time.Duration
	source            *string
	target            *string
	fromDataCenter    *string
	toDataCenter      *string
	parallelLimit     *int
	apply             *bool
	force             *bool
	ioBytePerSecond   *int64
	toReplication     *string
}

func newVolumeTierMoveFlagSet(name string) (*flag.FlagSet, *volumeTierMoveFlags) {
	tierCommand := flag.NewFlagSet(name, flag.ContinueOnError)
	return tierCommand, &volumeTierMoveFlags{
		collectionPattern: tierCommand.String("collectionPattern", "", "comma-separated collection names, with '*' and '?' wildcards; empty matches all"),
		fullPercentage:    tierCommand.Float64("fullPercent", 95, "the volume reaches the percentage of max volume size"),
		quietPeriod:       tierCommand.Duration("quietFor", 24*time.Hour, "select volumes without no writes for this period"),
		readQuietPeriod:   tierCommand.Duration("readQuietFor", 0, "also require no client reads of any replica for this period; 0 skips the check"),
		source:            tierCommand.String("fromDiskType", "", "the source disk type"),
		target:            tierCommand.String("toDiskType", "", "the target disk type"),
		fromDataCenter:    tierCommand.String("fromDataCenter", "", "only move volumes with a replica in this data center"),
		toDataCenter:      tierCommand.String("toDataCenter", "", "the target data center"),
		parallelLimit:     tierCommand.Int("parallelLimit", 0, "limit the number of parallel copying jobs"),
		apply:             tierCommand.Bool("apply", false, "actually apply the changes"),
		// TODO: remove this alias
		force:           tierCommand.Bool("force", false, "actually apply the changes (alias for -apply)"),
		ioBytePerSecond: tierCommand.Int64("ioBytePerSecond", 0, "limit the speed of move"),
		toReplication:   tierCommand.String("toReplication", "", "the new target replication setting"),
	}
}

// argsApply reports whether a script running volume.tier.move with args moves
// volumes, which the volume_tier_move plugin job also does.
func (c *commandVolumeTierMove) argsApply(args []string) bool {
	tierCommand, f := newVolumeTierMoveFlagSet(c.Name())
	tierCommand.SetOutput(io.Discard)
	if tierCommand.Parse(args) != nil {
		return false
	}
	handleDeprecatedForceFlag(io.Discard, tierCommand, f.force, f.apply)
	return *f.apply
}

func (c *commandVolumeTierMove) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	tierCommand, f := newVolumeTierMoveFlagSet(c.Name())

	if err = tierCommand.Parse(args); err != nil {
		return err
	}

	handleDeprecatedForceFlag(writer, tierCommand, f.force, f.apply)
	infoAboutSimulationMode(writer, *f.apply, "-apply")

	if err = commandEnv.confirmIsLocked(args); err != nil {
		return
	}
	fromDiskType := types.ToDiskType(*f.source)
	toDiskType := types.ToDiskType(*f.target)

	if fromDiskType == toDiskType {
		if *f.fromDataCenter == "" || *f.toDataCenter == "" {
			return fmt.Errorf("source tier %s is the same as target tier %s; specify -fromDataCenter and -toDataCenter to move volumes between data centers", fromDiskType, toDiskType)
		}
		if *f.fromDataCenter == *f.toDataCenter {
			return fmt.Errorf("source data center %s is the same as target data center %s", *f.fromDataCenter, *f.toDataCenter)
		}
	}

	// collect topology information
	topologyInfo, volumeSizeLimitMb, err := collectTopologyInfo(commandEnv, 0)
	if err != nil {
		return err
	}

	// collect all volumes that should change
	volumeIds, err := SelectVolumesForTierMove(context.Background(), writer, topologyInfo, volumeSizeLimitMb, commandEnv.option.GrpcDialOption, TierMoveSelection{
		FromDiskType:      fromDiskType,
		FromDataCenter:    *f.fromDataCenter,
		CollectionPattern: *f.collectionPattern,
		FullPercent:       *f.fullPercentage,
		QuietFor:          *f.quietPeriod,
		ReadQuietFor:      *f.readQuietPeriod,
	})
	if err != nil {
		return err
	}
	fmt.Printf("tier move volumes: %v\n", volumeIds)

	_, err = c.moveVolumes(context.Background(), commandEnv, writer, topologyInfo, volumeIds, TierMoveOptions{
		ToDiskType:      toDiskType,
		ToDataCenter:    *f.toDataCenter,
		ToReplication:   *f.toReplication,
		ParallelLimit:   *f.parallelLimit,
		IoBytePerSecond: *f.ioBytePerSecond,
		Apply:           *f.apply,
	})
	return err
}

// TierMoveSelection picks the volumes to move, as volume.tier.move's flags do.
type TierMoveSelection struct {
	FromDiskType      types.DiskType
	FromDataCenter    string            // "" for any data center
	CollectionPattern string            // as -collectionPattern; "" matches all
	FullPercent       float64           // the volume is past this percent of the size limit
	QuietFor          time.Duration     // and has had no write for this long
	ReadQuietFor      time.Duration     // and no client read of any replica for this long; 0 skips the check
	VolumeIds         []needle.VolumeId // only these volumes; none for all
}

// SelectVolumesForTierMove returns the volumes in topologyInfo that sel picks.
// For sel.ReadQuietFor it asks the volume servers for their read counts until
// ctx is done, and says why each volume the check keeps out stays.
func SelectVolumesForTierMove(ctx context.Context, writer io.Writer, topologyInfo *master_pb.TopologyInfo, volumeSizeLimitMb uint64, grpcDialOption grpc.DialOption, sel TierMoveSelection) ([]needle.VolumeId, error) {
	volumeIds, err := collectVolumeIdsForTierChange(topologyInfo, volumeSizeLimitMb, sel.FromDiskType, sel.FromDataCenter, sel.CollectionPattern, sel.FullPercent, sel.QuietFor)
	if err != nil {
		return nil, err
	}
	if len(sel.VolumeIds) > 0 {
		volumeIds = slices.DeleteFunc(volumeIds, func(vid needle.VolumeId) bool {
			return !slices.Contains(sel.VolumeIds, vid)
		})
	}
	if sel.ReadQuietFor <= 0 {
		return volumeIds, nil
	}
	volumeReplicas, _ := collectVolumeReplicaLocations(topologyInfo)
	return keepReadQuietVolumes(writer, volumeIds, volumeReplicas, sel.ReadQuietFor, time.Now(), func(server pb.ServerAddress, vid needle.VolumeId) (*volume_server_pb.VolumeStatusResponse, error) {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		return readVolumeStatus(ctx, grpcDialOption, server, vid)
	}), nil
}

// TierMoveOptions says where the moves put the volumes, and how fast.
type TierMoveOptions struct {
	ToDiskType      types.DiskType
	ToDataCenter    string // "" places the volumes in any data center
	ToReplication   string // "" keeps each volume's replication
	ParallelLimit   int    // copies at once, 0 for no limit
	IoBytePerSecond int64  // per copy, 0 for no limit
	Apply           bool   // false only says what would move
}

// MoveVolumesToTier moves the volumes as volume.tier.move does and returns the
// ones it moved. topologyInfo is the topology the volumes were picked from.
// Canceling ctx stops the copies; a move that stops cleans up as a failed one
// does, and the volumes not started stay where they are.
func MoveVolumesToTier(ctx context.Context, commandEnv *CommandEnv, writer io.Writer, topologyInfo *master_pb.TopologyInfo, volumeIds []needle.VolumeId, opts TierMoveOptions) ([]needle.VolumeId, error) {
	return (&commandVolumeTierMove{}).moveVolumes(ctx, commandEnv, writer, topologyInfo, volumeIds, opts)
}

// moveVolumes moves the volumes to opts.ToDiskType: it reconciles each volume's
// replicas and queues the move on a destination of that disk type, whose
// worker moves it. It returns the volumes moved.
func (c *commandVolumeTierMove) moveVolumes(ctx context.Context, commandEnv *CommandEnv, writer io.Writer, topologyInfo *master_pb.TopologyInfo, volumeIds []needle.VolumeId, opts TierMoveOptions) (moved []needle.VolumeId, err error) {
	// Collect volume ID to collection name mapping for the sync operation
	volumeIdToCollection := collectVolumeIdToCollection(topologyInfo, volumeIds)

	volumeReplicas, allLocations := collectVolumeReplicaLocations(topologyInfo)
	allLocations = filterLocationsByDiskType(allLocations, opts.ToDiskType)
	if opts.ToDataCenter != "" {
		allLocations = filterLocationsByDataCenter(allLocations, opts.ToDataCenter)
	}
	keepDataNodesSorted(allLocations, opts.ToDiskType)
	reportMaintenanceServers(writer, topologyInfo)
	if len(allLocations) == 0 {
		return nil, fmt.Errorf("no volume server found with disk type %s%s", opts.ToDiskType.ReadableString(), dataCenterSuffix(opts.ToDataCenter))
	}
	if len(volumeIds) > 0 && !slices.ContainsFunc(allLocations, func(l location) bool { return !l.dataNode.Maintenance }) {
		return nil, fmt.Errorf("every volume server with disk type %s%s is in maintenance mode", opts.ToDiskType.ReadableString(), dataCenterSuffix(opts.ToDataCenter))
	}

	var movedLock sync.Mutex
	var notMoved []error // guarded by movedLock
	fail := func(format string, a ...any) {
		err := fmt.Errorf(format, a...)
		fmt.Fprintln(writer, err)
		movedLock.Lock()
		defer movedLock.Unlock()
		notMoved = append(notMoved, err)
	}

	c.queues = make(map[pb.ServerAddress]chan volumeTierMoveJob)
	for _, dst := range allLocations {
		c.queues[pb.NewServerAddressFromDataNode(dst.dataNode)] = make(chan volumeTierMoveJob, tierMoveQueueLength)
	}
	wait := startTierMoveWorkers(allLocations, c.queues, opts.ParallelLimit, c.Lock, func(dst location, job volumeTierMoveJob) {
		locations, found := commandEnv.MasterClient.GetLocationsClone(uint32(job.vid))
		if !found {
			fail("volume %d not found", job.vid)
			return
		}
		// a replica that came or went while the move waited in the queue was not
		// reconciled, and the move would delete it or move without it
		if now := locationUrls(locations); !slices.Equal(now, job.reconciled) {
			fail("volume %d not moved, its replicas changed while it waited: reconciled %v, now %v", job.vid, job.reconciled, now)
			return
		}

		if job.alreadyPlaced {
			fmt.Fprintf(writer, "completing move of volume %d already on %s ...\n", job.vid, dst.dataNode.Id)
		} else {
			fmt.Fprintf(writer, "moving volume %d from %s to %s with disk type %s ...\n", job.vid, job.src, dst.dataNode.Id, opts.ToDiskType.ReadableString())
		}

		if opts.Apply {
			if ctx.Err() != nil {
				fail("volume %d not moved: %w", job.vid, ctx.Err())
				return
			}
			if err := c.doMoveOneVolume(ctx, commandEnv, writer, job.vid, job.collection, opts.ToDiskType, opts.ToDataCenter, locations, job.src, dst, opts.IoBytePerSecond, &opts.ToReplication, job.alreadyPlaced); err != nil {
				fail("move volume %d %s => %s: %w", job.vid, job.src, dst.dataNode.Id, err)
			} else {
				movedLock.Lock()
				moved = append(moved, job.vid)
				movedLock.Unlock()
			}
		}
	})

	for _, vid := range volumeIds {
		if ctx.Err() != nil {
			break
		}
		collection := volumeIdToCollection[vid]
		if err = c.doVolumeTierMove(commandEnv, writer, vid, collection, opts.ToDiskType, opts.ToDataCenter, allLocations, volumeReplicas[uint32(vid)], opts.ToReplication, opts.Apply); err != nil {
			fail("tier move volume %d: %w", vid, err)
		}
		allLocations = rotateDataNodes(allLocations)
	}
	for key, _ := range c.queues {
		close(c.queues[key])
	}

	wait()

	if !opts.Apply {
		return moved, nil
	}
	return moved, errors.Join(append(notMoved, ctx.Err())...)
}

// startTierMoveWorkers starts one worker per destination. Each move takes its
// source's lock before one of parallelLimit slots, so a move waiting for a busy
// source never holds a slot.
func startTierMoveWorkers(destinations []location, queues map[pb.ServerAddress]chan volumeTierMoveJob, parallelLimit int, lockSource func(pb.ServerAddress) func(), process func(dst location, job volumeTierMoveJob)) (wait func()) {
	var slots chan struct{}
	if parallelLimit > 0 {
		slots = make(chan struct{}, parallelLimit)
	}
	var wg sync.WaitGroup
	for _, dst := range destinations {
		jobs := queues[pb.NewServerAddressFromDataNode(dst.dataNode)]
		wg.Add(1)
		go func(dst location, jobs <-chan volumeTierMoveJob) {
			defer wg.Done()
			for job := range jobs {
				func() {
					unlock := lockSource(job.src)
					defer unlock()
					if slots != nil {
						slots <- struct{}{}
						defer func() { <-slots }()
					}
					process(dst, job)
				}()
			}
		}(dst, jobs)
	}
	return wg.Wait
}

func (c *commandVolumeTierMove) Lock(key pb.ServerAddress) func() {
	value, _ := c.activeServers.LoadOrStore(key, &sync.Mutex{})
	mtx := value.(*sync.Mutex)
	mtx.Lock()

	return func() { mtx.Unlock() }
}

func filterLocationsByDiskType(dataNodes []location, diskType types.DiskType) (ret []location) {
	for _, loc := range dataNodes {
		_, found := loc.dataNode.DiskInfos[string(diskType)]
		if found {
			ret = append(ret, loc)
		}
	}
	return
}

func filterLocationsByDataCenter(dataNodes []location, dataCenter string) (ret []location) {
	for _, loc := range dataNodes {
		if loc.dc == dataCenter {
			ret = append(ret, loc)
		}
	}
	return
}

func dataCenterSuffix(dataCenter string) string {
	if dataCenter == "" {
		return ""
	}
	return " in data center " + dataCenter
}

func rotateDataNodes(dataNodes []location) []location {
	if len(dataNodes) > 0 {
		return append(dataNodes[1:], dataNodes[0])
	} else {
		return dataNodes
	}
}

func isOneOf(server string, locations []wdclient.Location) bool {
	for _, loc := range locations {
		if server == loc.Url {
			return true
		}
	}
	return false
}

// dataNodeUrl is the address the master client lists a data node's replicas
// under (wdclient.Location.Url). The data node's id is that address only when
// its volume server runs without -id.
func dataNodeUrl(dn *master_pb.DataNodeInfo) string {
	return pb.NewServerAddressFromDataNode(dn).ToHttpAddress()
}

// locationUrls returns the servers of the locations, sorted.
func locationUrls(locations []wdclient.Location) (urls []string) {
	for _, loc := range locations {
		urls = append(urls, loc.Url)
	}
	sort.Strings(urls)
	return
}

// checkReplicaSet fails unless the master client locates a volume's replicas on
// exactly the servers the topology, read when the command started, lists them on.
func checkReplicaSet(locations []wdclient.Location, replicas []*VolumeReplica) error {
	var listed []string
	for _, r := range replicas {
		listed = append(listed, dataNodeUrl(r.location.dataNode))
	}
	sort.Strings(listed)
	if located := locationUrls(locations); !slices.Equal(located, listed) {
		return fmt.Errorf("the topology read at the start lists its replicas on %v, the master client now locates them on %v", listed, located)
	}
	return nil
}

// checkReplicaCount fails when a volume has fewer replicas than its replication
// asks for.
func checkReplicaCount(replicas []*VolumeReplica) error {
	want, err := copiesAskedFor("", replicas)
	if err != nil {
		return err
	}
	if len(replicas) < want {
		return fmt.Errorf("only %d of the %d replicas its replication asks for are registered; volume.fix.replication restores a lost one", len(replicas), want)
	}
	return nil
}

// copiesAskedFor is the copy count of -toReplication when given, otherwise the
// largest one the replicas' replication asks for.
func copiesAskedFor(replicationString string, replicas []*VolumeReplica) (want int, err error) {
	if replicationString != "" {
		replicaPlacement, err := super_block.NewReplicaPlacementFromString(replicationString)
		if err != nil {
			return 0, fmt.Errorf("parse replication %s: %w", replicationString, err)
		}
		return replicaPlacement.GetCopyCount(), nil
	}
	for _, r := range replicas {
		replicaPlacement, err := super_block.NewReplicaPlacementFromByte(byte(r.info.ReplicaPlacement))
		if err != nil {
			return 0, fmt.Errorf("replication of its replica on %s: %w", dataNodeUrl(r.location.dataNode), err)
		}
		want = max(want, replicaPlacement.GetCopyCount())
	}
	return want, nil
}

// keptOnCompletion returns the target-tier replicas completing a move keeps:
// ensureReplicationFulfilled keeps only the anchor when one copy is asked for.
// A kept replica on a server in maintenance mode would stay read-only while the
// others are deleted, so the move is not completed.
func keptOnCompletion(anchor *VolumeReplica, onTarget, replicas []*VolumeReplica, replicationString string) ([]*VolumeReplica, error) {
	copies, err := copiesAskedFor(replicationString, replicas)
	if err != nil {
		return nil, err
	}
	kept := onTarget
	if copies <= 1 {
		kept = []*VolumeReplica{anchor}
	}
	for _, r := range kept {
		if r.location.dataNode.Maintenance {
			return nil, fmt.Errorf("its replica on %s is on a server in maintenance mode", r.location.dataNode.Id)
		}
	}
	return kept, nil
}

func (c *commandVolumeTierMove) doVolumeTierMove(commandEnv *CommandEnv, writer io.Writer, vid needle.VolumeId, collection string, toDiskType types.DiskType, toDataCenter string, allLocations []location, replicas []*VolumeReplica, replicationString string, applyChanges bool) (err error) {
	// find volume location
	locations, found := commandEnv.MasterClient.GetLocationsClone(uint32(vid))
	if !found {
		return fmt.Errorf("volume %d not found", vid)
	}
	// The move deletes every replica it does not keep, so it reconciles them all
	// into the ones it keeps, and needs the master client to locate them on the
	// servers the topology it chose the volume from lists them on.
	if err = checkReplicaSet(locations, replicas); err != nil {
		return fmt.Errorf("not moved, %w", err)
	}

	// a replica already on the target tier (e.g. left by an interrupted earlier run)
	// anchors the move: skip the copy, only fulfill replication and clean up old replicas.
	// The anchor must match both the target disk type AND (when set) the target data
	// center, so a bare presence elsewhere never short-circuits a cross-DC move.
	// The target-tier replicas it keeps stay and the others are deleted, so each
	// kept one first receives what the others hold: on a local target tier a copy
	// may lack needles they hold.
	onTarget, _ := replicasOnTargetTier(replicas, toDiskType, toDataCenter)
	for _, anchor := range onTarget {
		anchorAddress := pb.NewServerAddressFromDataNode(anchor.location.dataNode)
		queue, found := c.queues[anchorAddress]
		if !found {
			continue
		}
		kept, keptErr := keptOnCompletion(anchor, onTarget, replicas, replicationString)
		if keptErr != nil {
			return fmt.Errorf("not completed, %w", keptErr)
		}
		for _, r := range kept {
			if _, syncErr := volume_replica.SyncAndSelectBestReplica(
				commandEnv.option.GrpcDialOption, vid, collection, locations, "", dataNodeUrl(r.location.dataNode), applyChanges, writer); syncErr != nil {
				return fmt.Errorf("not completed, its replicas could not be reconciled into the one on %s: %w", r.location.dataNode.Id, syncErr)
			}
		}
		fmt.Fprintf(writer, "volume %d is already on %s, will complete replication and cleanup\n", vid, anchor.location.dataNode.Id)
		queue <- volumeTierMoveJob{src: anchorAddress, vid: vid, collection: collection, alreadyPlaced: true, reconciled: locationUrls(locations)}
		return nil
	}

	// A move copies one replica and deletes the others, so it waits until it sees
	// as many as the replication asks for: one on a server that is restarting is
	// missing from the topology and the master client alike, and would come back
	// after the move unreconciled.
	if err = checkReplicaCount(replicas); err != nil {
		return fmt.Errorf("not moved, %w", err)
	}

	// find one server with the most empty volume slots with target disk type
	hasFoundTarget := false
	fn := capacityByFreeVolumeCount(toDiskType)
	for _, dst := range allLocations {
		if fn(dst.dataNode) > 0 && !hasFoundTarget {
			// ask the volume server to replicate the volume
			if isOneOf(dataNodeUrl(dst.dataNode), locations) {
				continue
			}

			// Sync replicas and select the best one (with highest file count) for multi-replica volumes
			// This addresses data inconsistency risk in multi-replica volumes (issue #7797)
			// by syncing missing entries between replicas before moving
			sourceLoc, selectErr := volume_replica.SyncAndSelectBestReplica(
				commandEnv.option.GrpcDialOption, vid, collection, locations, dataNodeUrl(dst.dataNode), "", applyChanges, writer)
			if selectErr != nil {
				// The sync does not depend on dst, so another destination would fail the
				// same way. Moving a replica without the needles only the others hold
				// would lose them when the others are deleted.
				return fmt.Errorf("not moved, its replicas could not be reconciled: %w", selectErr)
			}
			sourceVolumeServer := sourceLoc.ServerAddress()

			if sourceVolumeServer == "" {
				continue
			}
			hasFoundTarget = true

			// adjust volume count
			addVolumeCount(dst.dataNode.DiskInfos[string(toDiskType)], 1)

			destServerAddress := pb.NewServerAddressFromDataNode(dst.dataNode)
			c.queues[destServerAddress] <- volumeTierMoveJob{src: sourceVolumeServer, vid: vid, collection: collection, reconciled: locationUrls(locations)}
		}
	}

	if !hasFoundTarget {
		return fmt.Errorf("can not find disk type %s%s", toDiskType.ReadableString(), dataCenterSuffix(toDataCenter))
	}

	return nil
}

func (c *commandVolumeTierMove) doMoveOneVolume(ctx context.Context, commandEnv *CommandEnv, writer io.Writer, vid needle.VolumeId, collection string, toDiskType types.DiskType, toDataCenter string, locations []wdclient.Location, sourceVolumeServer pb.ServerAddress, dst location, ioBytePerSecond int64, replicationString *string, alreadyPlaced bool) (err error) {

	if !commandEnv.isLocked() {
		return fmt.Errorf("lock is lost")
	}

	// The freeze below is never saved, so a mark a server has saved is an operator's
	// and outlasts the move, however it ends.
	saved := make(map[string]*volume_server_pb.VolumeInfo)
	for _, loc := range locations {
		if saved[loc.Url], err = savedVolumeInfo(commandEnv, vid, loc.ServerAddress()); err != nil {
			return fmt.Errorf("read the status of volume %d on %s: %w", vid, loc.Url, err)
		}
	}

	// mark all replicas as read only
	if marked, markErr := markVolumeReplicasWritable(context.Background(), commandEnv.option.GrpcDialOption, vid, locations, false, false); markErr != nil {
		// the failed replica may be half-marked
		restoreErr := restoreSurvivingReplicasWritable(commandEnv, vid, locations[:len(marked)+1], saved, "")
		return errors.Join(fmt.Errorf("mark volume %d as readonly on %s: %v", vid, locations[len(marked)].Url, markErr), restoreErr)
	}
	if checkErr := requireIntactMoveSource(ctx, commandEnv, writer, vid, collection, sourceVolumeServer, locations, saved); checkErr != nil {
		restoreErr := restoreSurvivingReplicasWritable(commandEnv, vid, locations, saved, "")
		return errors.Join(fmt.Errorf("not moved: %w", checkErr), restoreErr)
	}
	newAddress := pb.NewServerAddressFromDataNode(dst.dataNode)

	// when already placed nothing is deleted yet, so failure paths restore every replica
	deletedSource := sourceVolumeServer
	if alreadyPlaced {
		deletedSource = ""
	} else if moveErr := c.copyInto(dst.dataNode.Id, func() error {
		return LiveMoveVolume(ctx, commandEnv.option.GrpcDialOption, writer, vid, sourceVolumeServer, newAddress, 5*time.Second, toDiskType.ReadableString(), ioBytePerSecond)
	}); moveErr != nil {
		// A move that deliberately kept the source readonly (its delete may
		// have happened, leaving the target authoritative) must not be thawed
		// — reopening the replicas beside that copy would fork the volume.
		var restoreErr error
		if !errors.Is(moveErr, volume_move.ErrSourceKeptReadonly) {
			// mark all replicas as writable
			restoreErr = restoreSurvivingReplicasWritable(commandEnv, vid, locations, saved, "")
		}

		return errors.Join(fmt.Errorf("move volume %d %s => %s : %v", vid, locations[0].Url, dst.dataNode.Id, moveErr), restoreErr)
	}

	// If move is successful and replication is not empty, alter moved volume's replication setting
	if *replicationString != "" {
		if err = configureVolumeReplication(context.Background(), commandEnv.option.GrpcDialOption, vid, newAddress, *replicationString); err != nil {
			// LiveMoveVolume already deleted sourceVolumeServer; mark surviving
			// old replicas writable before aborting so the volume stays accessible.
			restoreErr := restoreSurvivingReplicasWritable(commandEnv, vid, locations, saved, deletedSource)
			return errors.Join(fmt.Errorf("configure replication %s on volume %d at %s: %v", *replicationString, vid, newAddress, err), restoreErr)
		}
	}

	// Ensure the required number of replicas exist on the target tier BEFORE
	// deleting old replicas to avoid data-loss risk.
	// Use the explicit -toReplication if given, otherwise preserve the volume's
	// existing replication from the source tier.
	preserveServers, replicateErr := c.ensureReplicationFulfilled(ctx, commandEnv, writer, vid, toDiskType, toDataCenter, dst, *replicationString, ioBytePerSecond)
	if replicateErr != nil {
		// Replication not fully achieved — do NOT delete old replicas.
		restoreErr := restoreSurvivingReplicasWritable(commandEnv, vid, locations, saved, deletedSource)
		return errors.Join(fmt.Errorf("volume %d moved to %s but failed to fulfill replication, old replicas preserved: %v", vid, dst.dataNode.Id, replicateErr), restoreErr)
	}

	kept, stale := sortOldReplicas(locations, dst.dataNode, sourceVolumeServer, preserveServers)

	// Mark preserved pre-existing target-tier replicas as writable.
	// They were marked read-only at the start of the move and would otherwise
	// stay read-only since we're keeping rather than deleting them.
	restoreErr := restoreSurvivingReplicasWritable(commandEnv, vid, kept, saved, "")

	// Remove old replicas that are NOT needed by the fulfilled replication.
	for _, loc := range stale {
		// keepRemoteData=true: remote-tiered replicas share one cloud object, so
		// deleting a replica must not delete the object the survivors still point at.
		if err = deleteVolume(context.Background(), commandEnv.option.GrpcDialOption, vid, loc.ServerAddress(), false, false, true); err != nil {
			fmt.Fprintf(writer, "failed to delete volume %d on %s: %v\n", vid, loc.Url, err)
			restoreErr = errors.Join(restoreErr, fmt.Errorf("moved, but the old replica on %s is not deleted: %w", loc.Url, err))
		}
	}
	return restoreErr
}

// requireIntactMoveSource fails if the source has a needle damaged that another replica
// has intact: the move deletes the others and keeps copies of the source.
func requireIntactMoveSource(ctx context.Context, commandEnv *CommandEnv, writer io.Writer, vid needle.VolumeId, collection string, source pb.ServerAddress, locations []wdclient.Location, saved map[string]*volume_server_pb.VolumeInfo) error {
	at := slices.IndexFunc(locations, func(loc wdclient.Location) bool { return loc.ServerAddress() == source })
	// Remote-tiered replicas share one cloud object: there is no other data to give up.
	local := slices.ContainsFunc(locations, func(loc wdclient.Location) bool { return len(saved[loc.Url].GetFiles()) == 0 })
	if len(locations) < 2 || !local {
		return nil
	}
	if at < 0 {
		return fmt.Errorf("volume %d has no replica on %s", vid, source)
	}
	others := slices.Delete(slices.Clone(locations), at, at+1)
	return volume_replica.RequireIntactSource(ctx, commandEnv.option.GrpcDialOption, vid, collection, locations[at], others, writer)
}

// sortOldReplicas splits the replicas a finished move started from. Those on
// servers in keep (server urls, see ensureReplicationFulfilled) stay and go back
// to writable; every other one is deleted, except the move destination and the
// source the move already deleted.
func sortOldReplicas(locations []wdclient.Location, dst *master_pb.DataNodeInfo, source pb.ServerAddress, keep map[string]bool) (kept, stale []wdclient.Location) {
	dstUrl := dataNodeUrl(dst)
	for _, loc := range locations {
		if keep[loc.Url] {
			kept = append(kept, loc)
			continue
		}
		if loc.Url == dstUrl || loc.ServerAddress() == source {
			continue
		}
		stale = append(stale, loc)
	}
	return
}

// copyInto runs a copy into the server, counting it as streaming there until
// it returns.
func (c *commandVolumeTierMove) copyInto(id string, run func() error) error {
	c.copyingLock.Lock()
	c.beginCopyLocked(id)
	c.copyingLock.Unlock()
	defer c.endCopy(id)
	return run()
}

// placeReplica picks the server for one more replica and runs the copy into
// it. Each worker places from its own topology snapshot, blind to the others'
// copies in flight, so servers being copied into are passed as busy; the pick
// and its count share one lock. It returns nil when no server qualifies.
func (c *commandVolumeTierMove) placeReplica(topo *master_pb.TopologyInfo, pref placement.PlacementPreference, run func(dst *master_pb.DataNodeInfo) error) (*master_pb.DataNodeInfo, error) {
	c.copyingLock.Lock()
	pref.Busy = make(map[string]bool, len(c.copyingInto))
	for id := range c.copyingInto {
		pref.Busy[id] = true
	}
	dst := placement.PickTarget(topo, pref)
	if dst == nil {
		c.copyingLock.Unlock()
		return nil, nil
	}
	c.beginCopyLocked(dst.Id)
	c.copyingLock.Unlock()
	defer c.endCopy(dst.Id)
	return dst, run(dst)
}

// beginCopyLocked counts one more copy streaming into the server. The caller
// holds copyingLock.
func (c *commandVolumeTierMove) beginCopyLocked(id string) {
	if c.copyingInto == nil {
		c.copyingInto = make(map[string]int)
	}
	c.copyingInto[id]++
}

func (c *commandVolumeTierMove) endCopy(id string) {
	c.copyingLock.Lock()
	defer c.copyingLock.Unlock()
	if c.copyingInto[id]--; c.copyingInto[id] <= 0 {
		delete(c.copyingInto, id)
	}
}

// restoreSurvivingReplicasWritable marks old replicas writable after a failure,
// skipping the source that was already deleted by LiveMoveVolume. A replica with a
// saved read-only mark goes back to that instead. It returns the replicas it could
// not mark.
func restoreSurvivingReplicasWritable(commandEnv *CommandEnv, vid needle.VolumeId, locations []wdclient.Location, saved map[string]*volume_server_pb.VolumeInfo, deletedSource pb.ServerAddress) error {
	var leftReadonly []error
	for _, loc := range locations {
		if loc.ServerAddress() == deletedSource {
			continue
		}
		readOnly, canDelete := saved[loc.Url].GetReadOnly(), saved[loc.Url].GetReadOnlyCanDelete()
		if readOnly && !canDelete {
			continue // which is how the freeze left it
		}
		if markErr := markVolumeState(context.Background(), commandEnv.option.GrpcDialOption, vid, loc.ServerAddress(), !readOnly, canDelete, readOnly); markErr != nil {
			leftReadonly = append(leftReadonly, fmt.Errorf("volume %d stays read-only on %s: %w", vid, loc.Url, markErr))
		}
	}
	return errors.Join(leftReadonly...)
}

// ensureReplicationFulfilled creates additional replicas of the volume on the target tier
// to satisfy the requested replication placement. It re-collects topology after the initial
// move so it can see the newly placed volume and find suitable destinations for additional copies.
// It returns a set of server URLs (from the original locations) that host target-tier replicas
// counted toward fulfillment, so the caller can avoid deleting them during cleanup.
func (c *commandVolumeTierMove) ensureReplicationFulfilled(ctx context.Context, commandEnv *CommandEnv, writer io.Writer, vid needle.VolumeId, toDiskType types.DiskType, toDataCenter string, movedDst location, replicationString string, ioBytePerSecond int64) (preserveServers map[string]bool, err error) {
	preserveServers = make(map[string]bool)
	// keeps an anchored pre-existing replica writable on the early-return paths
	preserveServers[dataNodeUrl(movedDst.dataNode)] = true
	sourceAddress := pb.NewServerAddressFromDataNode(movedDst.dataNode)

	// Wait briefly for the master to receive heartbeats reflecting the move,
	// then re-collect topology to get the current state.
	topologyInfo, _, err := collectTopologyInfo(commandEnv, 5*time.Second)
	if err != nil {
		return nil, fmt.Errorf("collect topology: %v", err)
	}

	volumeReplicas, allLocations := collectVolumeReplicaLocations(topologyInfo)
	allLocations = filterLocationsByDiskType(allLocations, toDiskType)
	if toDataCenter != "" {
		allLocations = filterLocationsByDataCenter(allLocations, toDataCenter)
	}
	keepDataNodesSorted(allLocations, toDiskType)

	existingReplicas := volumeReplicas[uint32(vid)]
	if len(existingReplicas) == 0 {
		return nil, fmt.Errorf("volume %d not found in topology after move", vid)
	}

	// Build a set of all data nodes that already host this volume (any disk type)
	// so we don't try to VolumeCopy to a server that already has it.
	nodesWithVolume := make(map[string]bool)
	for _, r := range existingReplicas {
		nodesWithVolume[r.location.dataNode.Id] = true
	}

	// Determine the target replication: use explicit -toReplication if given,
	// otherwise read the volume's existing replication setting.
	var replicaPlacement *super_block.ReplicaPlacement
	if replicationString != "" {
		replicaPlacement, err = super_block.NewReplicaPlacementFromString(replicationString)
		if err != nil {
			return nil, fmt.Errorf("parse replication %s: %v", replicationString, err)
		}
	} else {
		replicaPlacement, err = super_block.NewReplicaPlacementFromByte(byte(existingReplicas[0].info.ReplicaPlacement))
		if err != nil {
			return nil, fmt.Errorf("parse existing replication for volume %d: %v", vid, err)
		}
	}

	requiredCopies := replicaPlacement.GetCopyCount()
	if requiredCopies <= 1 {
		// No additional replicas needed (e.g., replication "000")
		return preserveServers, nil
	}

	// Filter to only replicas on the target disk type and data center (the newly moved one).
	// Track pre-existing target-tier replicas so the caller won't delete them.
	targetTierReplicas, targetTierUrls := replicasOnTargetTier(existingReplicas, toDiskType, toDataCenter)
	for url := range targetTierUrls {
		preserveServers[url] = true
	}
	if len(targetTierReplicas) == 0 {
		return nil, fmt.Errorf("volume %d not found on target tier %s%s in topology after move", vid, toDiskType, dataCenterSuffix(toDataCenter))
	}

	// Ensure all existing target-tier replicas have the correct replication metadata.
	// The primary moved replica is already configured in doMoveOneVolume, but there may
	// be pre-existing replicas on the target tier that need updating.
	if replicationString != "" {
		for _, r := range targetTierReplicas {
			addr := pb.NewServerAddressFromDataNode(r.location.dataNode)
			if configErr := configureVolumeReplication(context.Background(), commandEnv.option.GrpcDialOption, vid, addr, replicationString); configErr != nil {
				return nil, fmt.Errorf("volume %d: failed to configure replication on existing replica %s: %v", vid, r.location.dataNode.Id, configErr)
			}
		}
	}

	additionalCopiesNeeded := requiredCopies - len(targetTierReplicas)
	if additionalCopiesNeeded <= 0 {
		return preserveServers, nil
	}

	fmt.Fprintf(writer, "volume %d: creating %d additional replica(s) for replication %s\n", vid, additionalCopiesNeeded, replicaPlacement)

	// One picker decides where copies go, so this command spreads and stays near
	// the source the same way every other mover does. Constraints it cannot model
	// -- replica placement, and a node already holding the volume -- stay here.
	topo := topologyFromLocations(allLocations)
	// The picker answers with a node; replica placement is judged on where that
	// node sits, so keep the mapping back to its rack and data center.
	placeOf := make(map[string]location, len(allLocations))
	for _, l := range allLocations {
		placeOf[l.dataNode.Id] = l
	}
	taken := make(map[string]bool)
	copiesMade := 0
	for copiesMade < additionalCopiesNeeded {
		rest := additionalCopiesNeeded - copiesMade - 1
		var spare []location
		for _, l := range allLocations {
			d := l.dataNode.DiskInfos[string(toDiskType)]
			if d != nil && d.VolumeCount < d.MaxVolumeCount && !l.dataNode.Maintenance && !nodesWithVolume[l.dataNode.Id] && !taken[l.dataNode.Id] {
				spare = append(spare, l)
			}
		}
		dst, copyErr := c.placeReplica(topo, placement.PlacementPreference{
			Source:   movedDst.dataNode.Id,
			DiskType: toDiskType,
			Exclude:  taken,
			Accept: func(dn *master_pb.DataNodeInfo, dc, rack string) bool {
				if nodesWithVolume[dn.Id] {
					return false
				}
				return leavesRoomForRest(replicaPlacement, targetTierReplicas, newLocation(dc, rack, dn), spare, rest)
			},
		}, func(dst *master_pb.DataNodeInfo) error {
			return replicateVolumeToServer(ctx, commandEnv.option.GrpcDialOption, writer, vid, sourceAddress, pb.NewServerAddressFromDataNode(dst), toDiskType.ReadableString(), ioBytePerSecond)
		})
		if dst == nil {
			break
		}
		taken[dst.Id] = true
		candidateDst := placeOf[dst.Id]
		candidateAddress := pb.NewServerAddressFromDataNode(dst)

		if copyErr != nil {
			return nil, fmt.Errorf("replicate volume %d to %s: %v", vid, candidateDst.dataNode.Id, copyErr)
		}

		// Configure replication on the new replica if an explicit -toReplication was given.
		// Without it, VolumeCopy already preserves the source's replication from the super block.
		if replicationString != "" {
			if configErr := configureVolumeReplication(context.Background(), commandEnv.option.GrpcDialOption, vid, candidateAddress, replicationString); configErr != nil {
				return nil, fmt.Errorf("volume %d: failed to configure replication on %s: %v", vid, candidateDst.dataNode.Id, configErr)
			}
		}

		// Track the new replica for placement decisions
		targetTierReplicas = append(targetTierReplicas, &VolumeReplica{
			location: &candidateDst,
			info:     targetTierReplicas[0].info,
		})
		// PickTarget already spent the slot in topo, which shares these DataNodeInfo
		// pointers with allLocations, so counting it again here would double it.
		copiesMade++
	}

	if copiesMade < additionalCopiesNeeded {
		return nil, fmt.Errorf("could only create %d of %d additional replicas for volume %d (replication %s): not enough eligible destinations", copiesMade, additionalCopiesNeeded, vid, replicaPlacement)
	}

	fmt.Fprintf(writer, "volume %d: replication %s fulfilled with %d total copies\n", vid, replicaPlacement, requiredCopies)
	return preserveServers, nil
}

// leavesRoomForRest reports whether a replica at loc satisfies the placement and
// still leaves room on spare for rest more. A pick that only satisfies it can
// strand the last copy: with 111, a second copy in the moved replica's data
// center can leave no data center able to take the others.
func leavesRoomForRest(rp *super_block.ReplicaPlacement, replicas []*VolumeReplica, loc location, spare []location, rest int) bool {
	if !satisfyReplicaPlacement(rp, replicas, loc) {
		return false
	}
	placed := append(replicas[:len(replicas):len(replicas)], &VolumeReplica{location: &loc})
	return rest == 0 || roomForReplicas(rp, placed, spare) >= rest
}

// roomForReplicas counts the copies satisfyReplicaPlacement admits one at a time
// on spare nodes not already holding one. Only a top data center takes a second
// copy, and it then stays the only top, so at most one data center grows past
// one new copy; within it, the same holds for one rack. The count is the best
// such data center and rack plus one copy per other rack and data center the
// placement still has room for.
func roomForReplicas(rp *super_block.ReplicaPlacement, placed []*VolumeReplica, spare []location) int {
	held := make(map[string]bool)
	dcCopies := make(map[string]int)
	rackCopies := make(map[string]map[string]int)
	for _, r := range placed {
		held[r.location.dataNode.Id] = true
		dcCopies[r.location.dc]++
		if rackCopies[r.location.dc] == nil {
			rackCopies[r.location.dc] = make(map[string]int)
		}
		rackCopies[r.location.dc][r.location.rack]++
	}
	free := make(map[string]map[string]int)
	for _, l := range spare {
		if held[l.dataNode.Id] {
			continue
		}
		held[l.dataNode.Id] = true
		if free[l.dc] == nil {
			free[l.dc] = make(map[string]int)
		}
		free[l.dc][l.rack]++
	}
	var newDCs []string
	for dc := range free {
		if dcCopies[dc] == 0 {
			newDCs = append(newDCs, dc)
		}
	}
	return roomAround(rp.DiffDataCenterCount, dcCopies, newDCs, func(dc string) int {
		return roomInDataCenter(rp, rackCopies[dc], free[dc])
	})
}

// roomInDataCenter is roomForReplicas within one data center that may take
// copies: racks holds its copies per rack, free its spare nodes per rack.
func roomInDataCenter(rp *super_block.ReplicaPlacement, racks, free map[string]int) int {
	var newRacks []string
	for rack := range free {
		if racks[rack] == 0 {
			newRacks = append(newRacks, rack)
		}
	}
	return roomAround(rp.DiffRackCount, racks, newRacks, func(rack string) int {
		return max(0, min(rp.SameRackCount+1-racks[rack], free[rack]))
	})
}

// roomAround is one level of roomForReplicas: copies holds the copies per
// group, fresh the groups without one that have a spare node, and grow how many
// copies a group takes once it is the one that grows. diff+1 groups may hold
// copies; a group with fewer copies than the top never takes another.
func roomAround(diff int, copies map[string]int, fresh []string, grow func(string) int) int {
	top := 0
	for _, c := range copies {
		top = max(top, c)
	}
	slots := max(0, diff+1-len(copies))
	best := min(slots, len(fresh))
	for g, c := range copies {
		if c == top {
			best = max(best, grow(g)+min(slots, len(fresh)))
		}
	}
	if top <= 1 && slots > 0 {
		for _, g := range fresh {
			best = max(best, grow(g)+min(slots-1, len(fresh)-1))
		}
	}
	return best
}

// replicasOnTargetTier returns the replicas on the target disk type, and in the
// target data center when one is set, with the urls of their servers.
func replicasOnTargetTier(replicas []*VolumeReplica, toDiskType types.DiskType, toDataCenter string) (onTarget []*VolumeReplica, urls map[string]bool) {
	urls = make(map[string]bool)
	for _, r := range replicas {
		if types.ToDiskType(r.info.DiskType) == toDiskType && (toDataCenter == "" || r.location.dc == toDataCenter) {
			onTarget = append(onTarget, r)
			urls[dataNodeUrl(r.location.dataNode)] = true
		}
	}
	return
}

func collectVolumeIdsForTierChange(topologyInfo *master_pb.TopologyInfo, volumeSizeLimitMb uint64, sourceTier types.DiskType, sourceDataCenter string, collectionPattern string, fullPercentage float64, quietPeriod time.Duration) (vids []needle.VolumeId, err error) {

	collectionMatcher, err := wildcard.CompileCollectionMatcher(collectionPattern)
	if err != nil {
		return nil, err
	}

	quietSeconds := int64(quietPeriod / time.Second)
	nowUnixSeconds := time.Now().Unix()

	fmt.Printf("collect %s volumes quiet for: %d seconds\n", sourceTier, quietSeconds)

	// A volume is quiet only when none of its replicas was written within the period.
	lastWrite := make(map[uint32]int64)
	eachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		for _, diskInfo := range dn.DiskInfos {
			for _, v := range diskInfo.VolumeInfos {
				lastWrite[v.Id] = max(lastWrite[v.Id], v.ModifiedAtSecond)
			}
		}
	})

	vidMap := make(map[uint32]bool)
	eachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		if sourceDataCenter != "" && string(dc) != sourceDataCenter {
			return
		}
		for _, diskInfo := range dn.DiskInfos {
			for _, v := range diskInfo.VolumeInfos {
				if !collectionMatcher.Matches(v.Collection) {
					continue
				}

				if lastWrite[v.Id]+quietSeconds < nowUnixSeconds && types.ToDiskType(v.DiskType) == sourceTier {
					if float64(v.Size) > fullPercentage/100*float64(volumeSizeLimitMb)*1024*1024 {
						vidMap[v.Id] = true
					}
				}
			}
		}
	})

	// Check if an error occurred during iteration and return early
	if err != nil {
		return
	}

	for vid := range vidMap {
		vids = append(vids, needle.VolumeId(vid))
	}

	return
}

// readStatusConcurrency is how many VolumeStatus calls -readQuietFor keeps in
// flight.
const readStatusConcurrency = 16

// volumeStatusFunc asks a volume server for the status of one of its volumes.
type volumeStatusFunc func(server pb.ServerAddress, vid needle.VolumeId) (*volume_server_pb.VolumeStatusResponse, error)

// keepReadQuietVolumes keeps the volumes no client read on any replica for
// quietPeriod, and says why each other one stays.
func keepReadQuietVolumes(writer io.Writer, vids []needle.VolumeId, replicas map[uint32][]*VolumeReplica, quietPeriod time.Duration, now time.Time, volumeStatus volumeStatusFunc) []needle.VolumeId {
	reasons := make([]string, len(vids))
	slots := make(chan struct{}, readStatusConcurrency)
	var wg sync.WaitGroup
	for i, vid := range vids {
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer func() {
				<-slots
				wg.Done()
			}()
			reasons[i] = readActivity(vid, replicas[uint32(vid)], quietPeriod, now, volumeStatus)
		}()
	}
	wg.Wait()

	var quiet []needle.VolumeId
	for i, vid := range vids {
		if reasons[i] != "" {
			fmt.Fprintf(writer, "volume %d stays: %s\n", vid, reasons[i])
			continue
		}
		quiet = append(quiet, vid)
	}
	fmt.Fprintf(writer, "%d of %d volumes had no client reads for %v\n", len(quiet), len(vids), quietPeriod)
	return quiet
}

// readActivity returns why a volume may have been read within quietPeriod, or
// "" when no replica was. A server counts reads in memory from when it opened
// the volume, so one that opened it within quietPeriod, does not count reads,
// or cannot be asked, cannot rule a read out. Both times are whole seconds, so
// the cutoff second itself counts as within the period.
func readActivity(vid needle.VolumeId, replicas []*VolumeReplica, quietPeriod time.Duration, now time.Time, volumeStatus volumeStatusFunc) string {
	if len(replicas) == 0 {
		return "no replica found"
	}
	quietSince := now.Add(-quietPeriod).Unix()
	for _, replica := range replicas {
		server := pb.NewServerAddressFromDataNode(replica.location.dataNode)
		status, err := volumeStatus(server, vid)
		if err != nil {
			return fmt.Sprintf("read status from %s: %v", server, err)
		}
		lastRead, countedSince := status.GetLastReadAtSecond(), status.GetReadsCountedSinceSecond()
		switch {
		case countedSince == 0:
			return fmt.Sprintf("%s does not count reads", server)
		case lastRead >= quietSince:
			return fmt.Sprintf("read on %s at %s", server, time.Unix(lastRead, 0).UTC().Format(time.RFC3339))
		case countedSince >= quietSince:
			return fmt.Sprintf("%s has counted reads only since %s", server, time.Unix(countedSince, 0).UTC().Format(time.RFC3339))
		}
	}
	return ""
}

// topologyFromLocations rebuilds a topology snapshot from the locations a
// command already collected, so placement sees exactly the candidate set the
// command would have iterated.
func topologyFromLocations(locations []location) *master_pb.TopologyInfo {
	dcs := make(map[string]map[string][]*master_pb.DataNodeInfo)
	var dcOrder []string
	rackOrder := make(map[string][]string)
	for _, l := range locations {
		if _, ok := dcs[l.dc]; !ok {
			dcs[l.dc] = make(map[string][]*master_pb.DataNodeInfo)
			dcOrder = append(dcOrder, l.dc)
		}
		if _, ok := dcs[l.dc][l.rack]; !ok {
			rackOrder[l.dc] = append(rackOrder[l.dc], l.rack)
		}
		dcs[l.dc][l.rack] = append(dcs[l.dc][l.rack], l.dataNode)
	}
	topo := &master_pb.TopologyInfo{}
	for _, dc := range dcOrder {
		dcInfo := &master_pb.DataCenterInfo{Id: dc}
		for _, rack := range rackOrder[dc] {
			dcInfo.RackInfos = append(dcInfo.RackInfos, &master_pb.RackInfo{Id: rack, DataNodeInfos: dcs[dc][rack]})
		}
		topo.DataCenterInfos = append(topo.DataCenterInfos, dcInfo)
	}
	return topo
}
