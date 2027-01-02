package erasure_coding

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/ec"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/worker_pb"
	pluginworker "github.com/seaweedfs/seaweedfs/weed/plugin/worker"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/idx"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	storagetypes "github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_replica"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/seaweedfs/seaweedfs/weed/worker/types"
	"github.com/seaweedfs/seaweedfs/weed/worker/types/base"
	"google.golang.org/grpc"
)

// ErasureCodingTask implements the Task interface
type ErasureCodingTask struct {
	*base.BaseTask
	server         string
	volumeID       uint32
	collection     string
	workDir        string
	progress       float64
	grpcDialOption grpc.DialOption
	// workerAddress is weed worker -address (host:port). Not a volume URL;
	// late-bind matches replica hostnames against HostKey(workerAddress).
	workerAddress string

	masterAddresses []string

	// EC parameters
	dataShards       int32
	parityShards     int32
	sourceDiskType   string                  // source volume's disk type, forwarded to Mount RPC (#9423)
	encodeTsNs       int64                   // admin-issued encode generation; stamps the .vif and fences the stale-shard cleanup. 0 => unfenced (legacy/shell)
	targets          []*worker_pb.TaskTarget // Unified targets for EC shards
	sources          []*worker_pb.TaskSource // Unified sources for cleanup
	shardAssignment  map[string][]string     // destination -> assigned shard types
	readonlyReplicas []pb.ServerAddress      // replicas marked readonly, for rollback

	// readonlySinceNs is when the last replica became readonly: what a replica has
	// from a later time is not in the shards.
	readonlySinceNs int64

	// replicaFiles is what each replica held once it was readonly.
	replicaFiles map[pb.ServerAddress]*volume_server_pb.ReadVolumeFileStatusResponse

	// Replica servers whose original volume was an empty stub, deleted in the
	// pre-distribute sweep. deleteOriginalVolume skips these so it does not
	// re-delete and remove the now-EC .vif those servers share.
	emptyReplicasDeleted map[string]bool

	// expireAtSec is the source volume's TTL expiry read with the file copy;
	// it goes into the .vif so the EC volume honors the collection's TTL.
	expireAtSec uint64

	// encodedBlockSize is the shard block layout WriteEcFiles actually encoded
	// with, read back off the EC context. Every holder must report serving the
	// same one before the source volume may be deleted.
	encodedBlockSize int64

	// encodedDataShards/encodedParityShards are the ratio WriteEcFiles actually
	// encoded with, read back off the EC context. 0 until shards are generated.
	encodedDataShards   int
	encodedParityShards int

	// shardGenTsNs is the generation this attempt stamped into the .vif of the
	// shards it encoded (encodeTsNs, or the local fallback timestamp on the
	// legacy path). rollbackDistribute fences its teardown on it so a stale
	// attempt never wipes a newer encode's shards. 0 until shards are generated.
	shardGenTsNs int64

	// maxShardTransfers is the optional global cap for shard fan-out.
	// nil = no cap (one in-flight per dest disk/node); 0 = sequential; N>0 = cap.
	maxShardTransfers *int
}

// NewErasureCodingTask creates a new unified EC task instance
func NewErasureCodingTask(id string, server string, volumeID uint32, collection string, grpcDialOption grpc.DialOption) *ErasureCodingTask {
	return &ErasureCodingTask{
		BaseTask:       base.NewBaseTask(id, types.TaskTypeErasureCoding),
		server:         server,
		volumeID:       volumeID,
		collection:     collection,
		dataShards:     erasure_coding.DataShardsCount,   // Default values
		parityShards:   erasure_coding.ParityShardsCount, // Default values
		grpcDialOption: grpcDialOption,
	}
}

// Execute implements the UnifiedTask interface
func (t *ErasureCodingTask) Execute(ctx context.Context, params *worker_pb.TaskParams) error {
	if params == nil {
		return fmt.Errorf("task parameters are required")
	}

	ecParams := params.GetErasureCodingParams()
	if ecParams == nil {
		return fmt.Errorf("erasure coding parameters are required")
	}

	t.dataShards = ecParams.DataShards
	t.parityShards = ecParams.ParityShards
	t.sourceDiskType = ecParams.SourceDiskType
	t.encodeTsNs = ecParams.EncodeTsNs
	if master := strings.TrimSpace(ecParams.MasterClient); len(t.masterAddresses) == 0 && master != "" {
		t.masterAddresses = []string{master}
	}
	t.workDir = ecParams.WorkingDir
	t.targets = params.Targets // Get unified targets
	t.sources = params.Sources // Get unified sources

	// Log detailed task information
	t.GetLogger().WithFields(map[string]interface{}{
		"volume_id":     t.volumeID,
		"server":        t.server,
		"collection":    t.collection,
		"data_shards":   t.dataShards,
		"parity_shards": t.parityShards,
		"total_shards":  t.dataShards + t.parityShards,
		"targets":       len(t.targets),
		"sources":       len(t.sources),
	}).Info("Starting erasure coding task")

	// Log detailed target server assignments
	for i, target := range t.targets {
		t.GetLogger().WithFields(map[string]interface{}{
			"target_index": i,
			"server":       target.Node,
			"shard_ids":    target.ShardIds,
			"shard_count":  len(target.ShardIds),
		}).Info("Target server shard assignment")
	}

	// Log source information
	for i, source := range t.sources {
		t.GetLogger().WithFields(map[string]interface{}{
			"source_index": i,
			"server":       source.Node,
			"volume_id":    source.VolumeId,
			"disk_id":      source.DiskId,
			"rack":         source.Rack,
			"data_center":  source.DataCenter,
		}).Info("Source server information")
	}

	// Use the working directory from task parameters, or fall back to a default
	baseWorkDir := ecParams.WorkingDir
	if baseWorkDir == "" {
		baseWorkDir = t.GetWorkingDir()
	}
	baseWorkDir = filepath.Clean(baseWorkDir)
	if err := os.MkdirAll(baseWorkDir, 0755); err != nil {
		return fmt.Errorf("failed to create working directory %s: %w", baseWorkDir, err)
	}
	// Another job of this volume in the same worker must not get the same
	// directory: the two would overwrite each other's files, and the shards sent
	// out would not hold the volume's data.
	taskWorkDir, err := os.MkdirTemp(baseWorkDir, fmt.Sprintf("vol_%d_", t.volumeID))
	if err != nil {
		return fmt.Errorf("failed to create task working directory in %s: %w", baseWorkDir, err)
	}
	glog.V(1).Infof("Created working directory: %s", taskWorkDir)

	// Update the task's working directory to the specific instance directory
	t.workDir = taskWorkDir
	glog.V(1).Infof("Task working directory configured: %s (logs will be written here)", taskWorkDir)

	// Ensure cleanup of working directory
	defer func() {
		// Clean up volume files and EC shards
		patterns := []string{"*.dat", "*.idx", "*.ec*", "*.vif"}
		for _, pattern := range patterns {
			matches, err := filepath.Glob(filepath.Join(taskWorkDir, pattern))
			if err != nil {
				continue
			}
			for _, match := range matches {
				if err := os.Remove(match); err != nil {
					glog.V(2).Infof("Could not remove %s: %v", match, err)
				}
			}
		}
		// Remove the entire working directory
		if err := os.RemoveAll(taskWorkDir); err != nil {
			glog.V(2).Infof("Could not remove working directory %s: %v", taskWorkDir, err)
		} else {
			glog.V(1).Infof("Cleaned up working directory: %s", taskWorkDir)
		}
	}()

	// Step 0: Establish start-of-task invariants before any destructive step.
	// Verify the plan is complete and clear EC shards left by a prior
	// interrupted encode of this volume, so the encode begins from a clean
	// slate. Failing here returns before the source is marked readonly or
	// copied — nothing to roll back.
	t.ReportProgressWithStage(5.0, "Verifying preconditions and clearing stale EC state")
	t.GetLogger().Info("Verifying preconditions and clearing stale EC state")
	if err := t.ensureCleanEcStart(ctx); err != nil {
		return fmt.Errorf("EC preflight failed for volume %d: %w", t.volumeID, err)
	}

	// Step 1: Mark all replicas readonly, then compare live .idx NeedleId
	// sets. A mismatch or idx read error aborts encode and does not build a union.
	// The encode source is late-bound only when the sets match.
	t.ReportProgressWithStage(10.0, "Marking volume readonly")
	t.GetLogger().Info("Marking volume readonly")
	if err := t.markReplicasReadonly(ctx); err != nil {
		// Marking can fail partway; restore the replicas already marked readonly.
		t.rollbackReadonly(ctx)
		return fmt.Errorf("failed to mark volume readonly: %w", err)
	}
	if err := t.syncAndSelectSourceReplica(ctx); err != nil {
		t.rollbackReadonly(ctx)
		return fmt.Errorf("failed to sync and select source replica: %w", err)
	}

	// Step 2: Copy volume files to worker
	// The .idx and .dat are copied as separate network transfers, with .idx
	// copied first. If a write lands on the source after the .idx copy, the
	// .dat will include extra data not referenced by .idx (harmless).
	// verifyDatIdxConsistency() in generateEcShardsLocally catches the reverse
	// case where .idx references data past .dat.
	t.ReportProgressWithStage(25.0, "Copying volume files to worker")
	t.GetLogger().Info("Copying volume files to worker")
	localFiles, err := t.copyVolumeFilesToWorker(ctx, taskWorkDir)
	if err != nil {
		t.rollbackReadonly(ctx)
		return fmt.Errorf("failed to copy volume files: %w", err)
	}

	// Step 3: Generate EC shards locally
	t.ReportProgressWithStage(40.0, "Generating EC shards locally")
	t.GetLogger().Info("Generating EC shards locally")
	shardFiles, err := t.generateEcShardsLocally(ctx, localFiles, taskWorkDir)
	if err != nil {
		t.rollbackReadonly(ctx)
		return fmt.Errorf("failed to generate EC shards: %w", err)
	}

	// Stale EC shards from a prior interrupted encode were already cleared in
	// the Step 0 preflight, before the source was marked readonly. The admin
	// normally runs one encode per volume, but its dedupe key
	// (erasure_coding:<vid>:<collection>) does not guarantee that. If another
	// encode mounted its shards meanwhile, distributeEcShards is refused and
	// rollbackDistribute keeps them.

	// Delete 0-byte stub replicas left by an interrupted encode before the new
	// EC files land. A stub shares the <collection>_<vid>.vif path the EC
	// volume will use; deleting it after distribute (in deleteOriginalVolume)
	// would remove that .vif and damage the freshly written shards. OnlyEmpty
	// keeps data-bearing replicas, which are deleted later after verify.
	t.ReportProgressWithStage(57.0, "Removing empty stub replicas")
	t.GetLogger().Info("Removing empty stub replicas before distribute")
	if err := t.sweepEmptyReplicas(ctx); err != nil {
		t.rollbackReadonly(ctx)
		return fmt.Errorf("failed to remove empty stub replicas: %w", err)
	}

	// Step 4: Distribute shards to destinations.
	// From here on a failure has written shards to destinations. Until verify
	// passes we are not committed to the EC copy, so a failure must roll the
	// attempt back — tear down the shards it distributed and restore the
	// sources to writable — otherwise a terminally-failed encode (a
	// single-attempt job, or the last of a retry series, which has no successor
	// to clean up at its Step 0 preflight) strands orphan shards and a source
	// fenced readonly.
	t.ReportProgressWithStage(60.0, "Distributing EC shards to destinations")
	t.GetLogger().Info("Distributing EC shards to destinations")
	if err := t.distributeEcShards(ctx, shardFiles); err != nil {
		t.rollbackDistribute(ctx)
		return fmt.Errorf("failed to distribute EC shards: %w", err)
	}

	// Step 5: Mount EC shards
	t.ReportProgressWithStage(80.0, "Mounting EC shards")
	t.GetLogger().Info("Mounting EC shards")
	if err := t.mountEcShards(ctx); err != nil {
		t.rollbackDistribute(ctx)
		return fmt.Errorf("failed to mount EC shards: %w", err)
	}

	// Without this gate, a partial distribute/mount lets the next step
	// zero the only intact .dat while the cluster is missing shards.
	t.ReportProgressWithStage(85.0, "Verifying EC shards across destinations")
	t.GetLogger().Info("Verifying EC shards across destinations")
	if err := t.verifyEcShardsBeforeDelete(ctx); err != nil {
		t.rollbackDistribute(ctx)
		return fmt.Errorf("EC shard verification failed; refusing to delete source volume %d: %w", t.volumeID, err)
	}
	if err := t.checkReplicasUnchanged(ctx); err != nil {
		t.rollbackDistribute(ctx)
		return fmt.Errorf("refusing to delete source volume %d: %w", t.volumeID, err)
	}
	// Past verify the EC copy is recoverable; a Step 7 failure must NOT tear the
	// shards down — the remaining source replicas are cleaned by the next
	// detection's cleanupOrphanSourceReplicas instead.

	// Step 7: Delete original volume
	t.ReportProgressWithStage(90.0, "Deleting original volume")
	t.GetLogger().Info("Deleting original volume")
	if err := t.deleteOriginalVolume(ctx); err != nil {
		return fmt.Errorf("failed to delete original volume: %w", err)
	}

	t.ReportProgressWithStage(100.0, "EC processing complete")
	glog.Infof("EC task completed successfully: volume %d from %s with %d shards distributed",
		t.volumeID, t.server, len(shardFiles))

	return nil
}

// Validate implements the UnifiedTask interface
func (t *ErasureCodingTask) Validate(params *worker_pb.TaskParams) error {
	if params == nil {
		return fmt.Errorf("task parameters are required")
	}

	ecParams := params.GetErasureCodingParams()
	if ecParams == nil {
		return fmt.Errorf("erasure coding parameters are required")
	}

	if params.VolumeId != t.volumeID {
		return fmt.Errorf("volume ID mismatch: expected %d, got %d", t.volumeID, params.VolumeId)
	}

	// Validate that at least one source matches our server
	found := false
	for _, source := range params.Sources {
		if source.Node == t.server {
			found = true
			break
		}
	}
	if !found {
		return fmt.Errorf("no source matches expected server %s", t.server)
	}

	if ecParams.DataShards < 1 {
		return fmt.Errorf("invalid data shards: %d (must be >= 1)", ecParams.DataShards)
	}

	if ecParams.ParityShards < 1 {
		return fmt.Errorf("invalid parity shards: %d (must be >= 1)", ecParams.ParityShards)
	}

	// Count distinct shard ids across targets, not target rows: Place packs several
	// shards onto one (node,disk) target when there are fewer disks than shards, so
	// a valid plan can have fewer target rows than total shards.
	distinctShards := make(map[uint32]struct{})
	for _, target := range params.Targets {
		for _, sid := range target.ShardIds {
			distinctShards[sid] = struct{}{}
		}
	}
	if total := int(ecParams.DataShards + ecParams.ParityShards); len(distinctShards) < total {
		return fmt.Errorf("insufficient shard targets: got %d distinct shards across %d targets, need %d", len(distinctShards), len(params.Targets), total)
	}

	return nil
}

// EstimateTime implements the UnifiedTask interface
func (t *ErasureCodingTask) EstimateTime(params *worker_pb.TaskParams) time.Duration {
	// Basic estimate based on simulated steps
	return 20 * time.Second // Sum of all step durations
}

// GetProgress returns current progress
func (t *ErasureCodingTask) GetProgress() float64 {
	return t.progress
}

// Helper methods for actual EC operations

// replicaLocations returns the regular (non-EC) volume replica locations from the
// task sources. EC-shard sources carry shard ids; regular replicas do not. Falls
// back to the assigned source server when no replica sources are present.
func (t *ErasureCodingTask) replicaLocations() []wdclient.Location {
	var locs []wdclient.Location
	for _, s := range t.sources {
		if s == nil || len(s.ShardIds) > 0 || s.Node == "" {
			continue
		}
		locs = append(locs, wdclient.Location{Url: s.Node, DataCenter: s.DataCenter})
	}
	if len(locs) == 0 {
		locs = append(locs, wdclient.Location{Url: t.server})
	}
	return locs
}

// markReplicasReadonly marks every regular replica readonly so no writes land
// during encoding, recording them so rollbackReadonly can restore them all.
func (t *ErasureCodingTask) markReplicasReadonly(ctx context.Context) error {
	t.readonlyReplicas = t.readonlyReplicas[:0]
	t.replicaFiles = make(map[pb.ServerAddress]*volume_server_pb.ReadVolumeFileStatusResponse)
	for _, loc := range t.replicaLocations() {
		addr := loc.ServerAddress()
		err := operation.WithVolumeServerClient(false, addr, t.grpcDialOption,
			func(client volume_server_pb.VolumeServerClient) error {
				// Persist the readonly mark so a source-server restart during or
				// after encoding cannot silently reopen the volume to writes that
				// the EC shards would not contain. rollbackReadonly clears it.
				_, e := client.VolumeMarkReadonly(ctx, &volume_server_pb.VolumeMarkReadonlyRequest{VolumeId: t.volumeID, Persist: true})
				return e
			})
		if err != nil {
			return fmt.Errorf("mark volume %d readonly on %s: %w", t.volumeID, addr, err)
		}
		t.readonlyReplicas = append(t.readonlyReplicas, addr)
		if t.replicaFiles[addr], err = t.readVolumeFileStatus(ctx, addr); err != nil {
			return fmt.Errorf("read file sizes of volume %d on %s: %w", t.volumeID, addr, err)
		}
	}
	t.readonlySinceNs = time.Now().UnixNano()
	return nil
}

// checkReplicasUnchanged returns an error if a replica took a write or a delete
// since markReplicasReadonly, or still can: the shards lack it. Another job of
// the volume that fails makes the replicas writable again. A vacuum that was
// running at the mark can still commit. The sizes tell nothing then, so its
// needles are looked up in the shards' index, which finds writes but no deletes.
func (t *ErasureCodingTask) checkReplicasUnchanged(ctx context.Context) error {
	ecx := t.newEcxReader()
	for addr, before := range t.replicaFiles {
		if t.emptyReplicasDeleted[string(addr)] {
			continue
		}
		now, err := t.readVolumeFileStatus(ctx, addr)
		if err != nil {
			return fmt.Errorf("read file sizes of volume %d on %s: %w", t.volumeID, addr, err)
		}
		vacuumed := now.GetCompactionRevision() != before.GetCompactionRevision()
		if !vacuumed && (now.GetDatFileSize() != before.GetDatFileSize() || now.GetIdxFileSize() != before.GetIdxFileSize()) {
			return fmt.Errorf("volume %d on %s changed during the encode: .dat %d to %d bytes, .idx %d to %d bytes", t.volumeID, addr,
				before.GetDatFileSize(), now.GetDatFileSize(), before.GetIdxFileSize(), now.GetIdxFileSize())
		}
		err = operation.WithVolumeServerClient(false, addr, t.grpcDialOption,
			func(client volume_server_pb.VolumeServerClient) error {
				if vacuumed {
					missing, err := ec.NeedlesMissingFromEc(ctx, client, t.volumeID, t.collection, ecx)
					if err != nil {
						return err
					}
					if missing > 0 {
						return fmt.Errorf("vacuumed during the encode and holds %d needles the EC volume lacks", missing)
					}
				}
				status, err := client.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: t.volumeID})
				if err != nil {
					return err
				}
				if !status.GetIsReadOnly() {
					return fmt.Errorf("became writable during the encode")
				}
				return nil
			})
		if err != nil {
			return fmt.Errorf("check volume %d on %s: %w", t.volumeID, addr, err)
		}
	}
	return nil
}

// syncAndSelectSourceReplica compares live .idx sets after every replica is
// readonly. Matching sets late-bind the encode source, to a replica that has
// the needles intact; a mismatch or idx RPC error aborts without unioning
// replicas.
func (t *ErasureCodingTask) syncAndSelectSourceReplica(ctx context.Context) error {
	locs := t.replicaLocations()
	workerAddr := strings.TrimSpace(t.workerAddress)
	if workerAddr == "" {
		workerAddr, _ = os.Hostname()
	}
	prefer := lateBindSourceToWorkerHost(t.server, workerAddr, locs)
	var buf bytes.Buffer
	best, err := volume_replica.SelectSourceIfIndexesMatch(ctx, t.grpcDialOption, needle.VolumeId(t.volumeID), t.collection, locs, prefer, true, &buf)
	if out := strings.TrimSpace(buf.String()); out != "" {
		glog.Infof("EC encode replica idx compare for volume %d:\n%s", t.volumeID, out)
	}
	if err != nil {
		return err
	}
	if best.Url != "" && best.Url != t.server {
		glog.Infof("EC encode: late-binding source %s for volume %d (was %s)", best.Url, t.volumeID, t.server)
		t.server = best.Url
	}
	return nil
}

// lateBindSourceToWorkerHost returns the replica on the worker -address host
// (any port), keeping current when no replica shares that host. Worker address
// is not a volume URL. Safe to prefer: the idx gate only honors it for a
// replica that holds the agreed live set.
func lateBindSourceToWorkerHost(current, workerAddress string, locs []wdclient.Location) string {
	workerHost := util.HostKey(workerAddress)
	if workerHost == "" {
		return current
	}
	for _, l := range locs {
		if util.HostKey(l.Url) == workerHost {
			return l.Url
		}
	}
	return current
}

// rollbackReadonly is a best-effort restore of every replica markReplicasReadonly
// touched, used when the EC task fails before the originals are deleted. Logs but
// does not return errors; uses a fresh context for the RPCs.
//
// taskCtx is the attempt's own context. Once it is done (the admin cancelled
// the job at its deadline, or the worker is stopping), the attempt no longer
// owns the volume: the admin may already have dispatched a newer encode that
// marked the source readonly and is copying it. Marking the source writable
// then would accept writes that the newer encode's shards do not contain, and
// the newer encode deletes the source after verifying those shards.
// So a cancelled attempt leaves the source readonly. That loses no data: new
// writes go to other volumes, and the next encode (or an operator) settles it.
func (t *ErasureCodingTask) rollbackReadonly(taskCtx context.Context) {
	if taskCtx != nil && taskCtx.Err() != nil {
		glog.Warningf("EC task for volume %d was cancelled (%v); leaving the source readonly for the next encode", t.volumeID, taskCtx.Err())
		return
	}
	// The preflight cleared the EC shards, and rollbackDistribute those of this
	// attempt, so shards that are mounted are of another job, which may be about
	// to delete the source. A target that does not answer must not use up the
	// time to restore the source.
	var targets []string
	for _, target := range t.targets {
		targets = append(targets, target.GetNode())
	}
	lookCtx, cancelLook := context.WithTimeout(context.Background(), 10*time.Second)
	shards, _ := erasure_coding.VerifyShardsAcrossServers(lookCtx, t.volumeID, targets, t.grpcDialOption)
	cancelLook()
	if shards.Count() > 0 {
		glog.Warningf("EC task for volume %d failed while another encode has %d shards mounted; leaving the source readonly", t.volumeID, shards.Count())
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	servers := t.readonlyReplicas
	if len(servers) == 0 {
		servers = []pb.ServerAddress{pb.ServerAddress(t.server)}
	}
	for _, addr := range servers {
		err := operation.WithVolumeServerClient(false, addr, t.grpcDialOption,
			func(client volume_server_pb.VolumeServerClient) error {
				_, e := client.VolumeMarkWritable(ctx, &volume_server_pb.VolumeMarkWritableRequest{VolumeId: t.volumeID})
				return e
			})
		if err != nil {
			glog.Warningf("failed to restore volume %d to writable on %s after EC task failure: %v", t.volumeID, addr, err)
		} else {
			glog.V(0).Infof("restored volume %d to writable on %s after EC task failure", t.volumeID, addr)
		}
	}
}

// ecCopyAttempts bounds how often the pinned file pair copy restarts after a
// concurrent compaction bumps the source's CompactionRevision mid-copy.
const ecCopyAttempts = 3

// copyVolumeFilesToWorker copies .idx and .dat files from source server to local worker.
// The .idx is copied first, then .dat. Both copies are capped to the sizes reported by
// ReadVolumeFileStatus and pinned to its CompactionRevision so they come from the same
// volume generation. A concurrent vacuum bumps that revision mid-copy, so a compaction
// failure restarts the pair under a freshly read revision.
func (t *ErasureCodingTask) copyVolumeFilesToWorker(ctx context.Context, workDir string) (map[string]string, error) {
	localFiles := make(map[string]string)

	var copyErr error
	for attempt := 0; attempt < ecCopyAttempts; attempt++ {
		fileStatus, err := t.readSourceVolumeFileStatus(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to read source volume file status: %w", err)
		}
		t.expireAtSec = fileStatus.GetExpireAtSec()
		if t.expireAtSec == 0 {
			// Volume servers that predate the top-level field still carry the
			// expiry in the nested .vif once SaveVolumeInfo has stamped it.
			t.expireAtSec = fileStatus.GetVolumeInfo().GetExpireAtSec()
		}

		t.GetLogger().WithFields(map[string]interface{}{
			"volume_id":           t.volumeID,
			"source":              t.server,
			"working_dir":         workDir,
			"compaction_revision": fileStatus.GetCompactionRevision(),
			"dat_file_size_bytes": fileStatus.GetDatFileSize(),
			"idx_file_size_bytes": fileStatus.GetIdxFileSize(),
		}).Info("Starting volume file copy from source server")

		if copyErr = t.copyVolumeFilePair(ctx, workDir, fileStatus, localFiles); copyErr == nil {
			return localFiles, nil
		}
		if !isVolumeCompactedError(copyErr) || ctx.Err() != nil {
			return nil, copyErr
		}
		glog.Warningf("volume %d on %s compacted during EC file copy, restarting with fresh file status: %v", t.volumeID, t.server, copyErr)
	}
	return nil, copyErr
}

// copyVolumeFilePair copies .idx first, then .dat, pinned to the compaction
// revision in fileStatus. If a write lands after .idx is copied, .dat may
// include extra data not referenced by .idx (harmless). The reverse (idx
// referencing data past .dat) is caught by verifyDatIdxConsistency in
// generateEcShardsLocally.
func (t *ErasureCodingTask) copyVolumeFilePair(ctx context.Context, workDir string, fileStatus *volume_server_pb.ReadVolumeFileStatusResponse, localFiles map[string]string) error {
	idxFile := filepath.Join(workDir, fmt.Sprintf("%d.idx", t.volumeID))
	if err := t.copyFileFromSource(ctx, ".idx", idxFile, fileStatus.GetCompactionRevision(), fileStatus.GetIdxFileSize()); err != nil {
		return fmt.Errorf("failed to copy .idx file: %w", err)
	}
	localFiles["idx"] = idxFile

	if info, err := os.Stat(idxFile); err == nil {
		t.GetLogger().WithFields(map[string]interface{}{
			"file_type":  ".idx",
			"file_path":  idxFile,
			"size_bytes": info.Size(),
			"size_mb":    float64(info.Size()) / (1024 * 1024),
		}).Info("Volume index file copied successfully")
	}

	// Copy .dat file SECOND — guaranteed to have at least as much data as .idx references.
	datFile := filepath.Join(workDir, fmt.Sprintf("%d.dat", t.volumeID))
	if err := t.copyFileFromSource(ctx, ".dat", datFile, fileStatus.GetCompactionRevision(), fileStatus.GetDatFileSize()); err != nil {
		return fmt.Errorf("failed to copy .dat file: %w", err)
	}
	localFiles["dat"] = datFile

	if info, err := os.Stat(datFile); err == nil {
		t.GetLogger().WithFields(map[string]interface{}{
			"file_type":  ".dat",
			"file_path":  datFile,
			"size_bytes": info.Size(),
			"size_mb":    float64(info.Size()) / (1024 * 1024),
		}).Info("Volume data file copied successfully")
	}

	return nil
}

// isVolumeCompactedError matches the failure CopyFile returns when the source
// volume's CompactionRevision moved past the pinned one mid-copy.
func isVolumeCompactedError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "is compacted")
}

func (t *ErasureCodingTask) readVolumeFileStatus(ctx context.Context, server pb.ServerAddress) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	var statusResp *volume_server_pb.ReadVolumeFileStatusResponse
	err := operation.WithVolumeServerClient(false, server, t.grpcDialOption,
		func(client volume_server_pb.VolumeServerClient) error {
			var readErr error
			statusResp, readErr = client.ReadVolumeFileStatus(ctx, &volume_server_pb.ReadVolumeFileStatusRequest{
				VolumeId: t.volumeID,
			})
			return readErr
		})
	return statusResp, err
}

func (t *ErasureCodingTask) readSourceVolumeFileStatus(ctx context.Context) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	statusResp, err := t.readVolumeFileStatus(ctx, pb.ServerAddress(t.server))
	if err != nil {
		return nil, err
	}
	if statusResp.GetDatFileSize() == 0 {
		return nil, fmt.Errorf("volume %d on %s reports zero dat file size", t.volumeID, t.server)
	}
	if statusResp.GetIdxFileSize() == 0 {
		return nil, fmt.Errorf("volume %d on %s reports zero idx file size with non-empty dat", t.volumeID, t.server)
	}
	return statusResp, nil
}

// copyFileFromSource copies a file from source server to local path using gRPC streaming
func (t *ErasureCodingTask) copyFileFromSource(ctx context.Context, ext, localPath string, compactionRevision uint32, stopOffset uint64) error {
	return operation.WithVolumeServerClient(false, pb.ServerAddress(t.server), t.grpcDialOption,
		func(client volume_server_pb.VolumeServerClient) error {
			stream, err := client.CopyFile(ctx, &volume_server_pb.CopyFileRequest{
				VolumeId:           t.volumeID,
				Collection:         t.collection,
				Ext:                ext,
				CompactionRevision: compactionRevision,
				StopOffset:         stopOffset,
			})
			if err != nil {
				return fmt.Errorf("failed to initiate file copy: %w", err)
			}

			// Create local file
			localFile, err := os.Create(localPath)
			if err != nil {
				return fmt.Errorf("failed to create local file %s: %w", localPath, err)
			}
			defer localFile.Close()

			// Stream data and write to local file
			totalBytes := int64(0)
			for {
				resp, err := stream.Recv()
				if err == io.EOF {
					break
				}
				if err != nil {
					return fmt.Errorf("failed to receive file data: %w", err)
				}

				if len(resp.FileContent) > 0 {
					written, writeErr := localFile.Write(resp.FileContent)
					if writeErr != nil {
						return fmt.Errorf("failed to write to local file: %w", writeErr)
					}
					totalBytes += int64(written)
				}
			}

			if totalBytes != int64(stopOffset) {
				return fmt.Errorf("short copy of %s: got %d bytes, expected %d", ext, totalBytes, stopOffset)
			}
			glog.V(1).Infof("Successfully copied %s (%d bytes) from %s to %s", ext, totalBytes, t.server, localPath)
			return nil
		})
}

// generateEcShardsLocally generates EC shards from local volume files. The
// encoding of the shards stops once ctx is done.
func (t *ErasureCodingTask) generateEcShardsLocally(ctx context.Context, localFiles map[string]string, workDir string) (map[string]string, error) {
	datFile := localFiles["dat"]
	idxFile := localFiles["idx"]

	if datFile == "" || idxFile == "" {
		return nil, fmt.Errorf("missing required volume files: dat=%s, idx=%s", datFile, idxFile)
	}

	// Get base name without extension for EC operations
	baseName := strings.TrimSuffix(datFile, ".dat")
	shardFiles := make(map[string]string)

	glog.V(1).Infof("Generating EC shards from local files: dat=%s, idx=%s", datFile, idxFile)

	// Verify .dat and .idx are consistent before EC encoding.
	// Since they were copied as separate network transfers, the .idx may have
	// entries pointing past the end of .dat if a write landed between the copies.
	if err := verifyDatIdxConsistency(datFile, idxFile); err != nil {
		return nil, fmt.Errorf("dat/idx consistency check failed: %w", err)
	}

	// Generate .ecx file from .idx BEFORE EC shards to prevent inconsistency.
	if err := erasure_coding.WriteSortedFileFromIdx(baseName, ".ecx"); err != nil {
		return nil, fmt.Errorf("failed to generate .ecx file: %w", err)
	}

	// Generate EC shard files (.ec00 ~ .ec13)
	ecCtx := erasure_coding.BackgroundECContext()
	ecBitrot, err := erasure_coding.WriteEcFilesContext(ctx, baseName, ecCtx)
	if err != nil {
		return nil, fmt.Errorf("failed to generate EC shard files: %w", err)
	}
	// The layout the shards were actually written in, for the checks that gate
	// deleting the source: holder agreement and recoverability.
	t.encodedBlockSize = ecCtx.BlockSize
	t.encodedDataShards, t.encodedParityShards = ecCtx.DataShards, ecCtx.ParityShards
	// Persist the bitrot checksum sidecar (generation 0) alongside the shards so
	// it travels with them during distribution. Protection was asked for, and
	// this write is orders of magnitude smaller than the shards that just
	// landed: if it fails the disk is in trouble, and continuing would delete
	// the source replicas in exchange for a generation that is both unprotected
	// and missing the geometry record the .vif fallback reads.
	if erasure_coding.BitrotProtectionEnabled && ecBitrot != nil {
		if serr := erasure_coding.SaveBitrotSidecar(erasure_coding.BitrotSidecarPath(baseName, 0), ecBitrot); serr != nil {
			return nil, fmt.Errorf("write EC bitrot sidecar for %s: %w", baseName, serr)
		}
	}

	// Collect generated shard file paths and log details
	var generatedShards []string
	var totalShardSize int64

	// Check up to MaxShardCount (32) to support custom EC ratios
	for i := 0; i < erasure_coding.MaxShardCount; i++ {
		shardFile := fmt.Sprintf("%s.ec%02d", baseName, i)
		if info, err := os.Stat(shardFile); err == nil {
			shardKey := fmt.Sprintf("ec%02d", i)
			shardFiles[shardKey] = shardFile
			generatedShards = append(generatedShards, shardKey)
			totalShardSize += info.Size()

			// Log individual shard details
			t.GetLogger().WithFields(map[string]interface{}{
				"shard_id":   i,
				"shard_type": shardKey,
				"file_path":  shardFile,
				"size_bytes": info.Size(),
				"size_kb":    float64(info.Size()) / 1024,
			}).Info("EC shard generated")
		}
	}

	// Add metadata files
	ecxFile := baseName + ".ecx"
	if info, err := os.Stat(ecxFile); err == nil {
		shardFiles["ecx"] = ecxFile
		t.GetLogger().WithFields(map[string]interface{}{
			"file_type":  "ecx",
			"file_path":  ecxFile,
			"size_bytes": info.Size(),
		}).Info("EC index file generated")
	}

	ecjFile := baseName + ".ecj"
	if info, err := os.Stat(ecjFile); err == nil {
		shardFiles["ecj"] = ecjFile
		t.GetLogger().WithFields(map[string]interface{}{
			"file_type":  "ecj",
			"file_path":  ecjFile,
			"size_bytes": info.Size(),
		}).Info("EC journal file generated")
	}

	// Always stamp the encode identity into the .vif so the read guard stays on.
	// The ratio is the resolved one from the encoder's protection, defaulting to
	// the context this path encodes with (not t.dataShards, which this path does
	// not pass to the encoder).
	vifFile := baseName + ".vif"
	defaultCtx := erasure_coding.NewDefaultECContext("", 0)
	// Use the admin-issued generation when present so the distributed .vif carries
	// the same generation the stale-shard cleanup fences on; fall back to a local
	// timestamp only for the unfenced legacy/shell path (keeps the read guard on).
	encodeTsNs := t.encodeTsNs
	if encodeTsNs == 0 {
		encodeTsNs = time.Now().UnixNano()
	}
	t.shardGenTsNs = encodeTsNs
	ecShardConfig := &volume_server_pb.EcShardConfig{
		DataShards:   uint32(defaultCtx.DataShards),
		ParityShards: uint32(defaultCtx.ParityShards),
		EncodeTsNs:   encodeTsNs,
	}
	if ecBitrot != nil && ecBitrot.EcShardConfig != nil {
		ecShardConfig.DataShards = ecBitrot.EcShardConfig.DataShards
		ecShardConfig.ParityShards = ecBitrot.EcShardConfig.ParityShards
		ecShardConfig.BlockSize = ecBitrot.EcShardConfig.BlockSize
	}
	volumeInfo := &volume_server_pb.VolumeInfo{
		Version:       uint32(needle.GetCurrentVersion()),
		EcShardConfig: ecShardConfig,
		ExpireAtSec:   t.expireAtSec,
	}
	// The decoder resolves the shard block layout from the encode-time .dat
	// size; without it, decoding falls back to inferring the layout from the
	// shard size, which is ambiguous when that is a large-block multiple.
	if info, err := os.Stat(datFile); err == nil {
		volumeInfo.DatFileSize = info.Size()
	} else {
		glog.Warningf("stat %s for .vif dat file size: %v", datFile, err)
	}
	// The .vif carries the shard block layout the holders will read through, so
	// neither the write nor the inclusion below is optional: an encode that
	// distributed shards without it would leave every reader falling back to
	// the legacy layout, and the task deletes the source replicas afterwards.
	if err := volume_info.SaveVolumeInfo(vifFile, volumeInfo); err != nil {
		return nil, fmt.Errorf("write %s: %w", vifFile, err)
	}
	vifInfo, err := os.Stat(vifFile)
	if err != nil {
		return nil, fmt.Errorf("stat %s for distribution: %w", vifFile, err)
	}
	shardFiles["vif"] = vifFile
	t.GetLogger().WithFields(map[string]interface{}{
		"file_type":  "vif",
		"file_path":  vifFile,
		"size_bytes": vifInfo.Size(),
	}).Info("Volume info file generated")

	// Add the generation-0 bitrot checksum sidecar so it is distributed with
	// the shards (DistributeEcShards only ships files present in shardFiles).
	// Strict when protection is enabled and the encoder produced a manifest —
	// the write above already failed the encode otherwise — so the holders
	// cannot end up with shards whose checksums stayed behind on the worker.
	ecsumFile := erasure_coding.BitrotSidecarPath(baseName, 0)
	ecsumInfo, ecsumErr := os.Stat(ecsumFile)
	if ecsumErr != nil && erasure_coding.BitrotProtectionEnabled && ecBitrot != nil {
		return nil, fmt.Errorf("stat %s for distribution: %w", ecsumFile, ecsumErr)
	}
	if ecsumErr == nil {
		shardFiles["ecsum"] = ecsumFile
		t.GetLogger().WithFields(map[string]interface{}{
			"file_type":  "ecsum",
			"file_path":  ecsumFile,
			"size_bytes": ecsumInfo.Size(),
		}).Info("EC bitrot checksum sidecar generated")
	}

	// Log summary of generation
	t.GetLogger().WithFields(map[string]interface{}{
		"total_files":         len(shardFiles),
		"ec_shards":           len(generatedShards),
		"generated_shards":    generatedShards,
		"total_shard_size_mb": float64(totalShardSize) / (1024 * 1024),
	}).Info("EC shard generation completed")
	return shardFiles, nil
}

// distributeEcShards distributes locally generated EC shards to destination servers
// using pre-assigned shard IDs from planning phase
//
// Transfers are bounded by ctx: an attempt the admin has cancelled (its
// deadline passed) must stop instead of writing shards while a newer attempt
// for the same volume may already be running.
func (t *ErasureCodingTask) distributeEcShards(ctx context.Context, shardFiles map[string]string) error {
	assignment, err := erasure_coding.DistributeEcShards(t.volumeID, t.collection, t.targets, shardFiles, t.grpcDialOption, t.GetLogger(), &erasure_coding.ShardDistributionOptions{
		MaxShardTransfers: t.maxShardTransfers,
		Context:           ctx,
	})
	if err != nil {
		return err
	}
	t.shardAssignment = assignment
	return nil
}

// mountEcShards mounts EC shards on destination servers
func (t *ErasureCodingTask) mountEcShards(ctx context.Context) error {
	return erasure_coding.MountEcShardsContext(ctx, t.volumeID, t.collection, t.shardAssignment, t.sourceDiskType, t.grpcDialOption, t.GetLogger())
}

func (t *ErasureCodingTask) verifyEcShardsBeforeDelete(ctx context.Context) error {
	servers := make([]string, 0, len(t.shardAssignment))
	for node := range t.shardAssignment {
		servers = append(servers, node)
	}
	if len(servers) == 0 {
		return fmt.Errorf("no destinations to verify; shardAssignment is empty")
	}

	// Recoverability is a property of the encode, not of the request: this path
	// encodes with the EC context's ratio even when the job asked for another,
	// and a rebuild needs that many distinct shards of that layout.
	totalShards := t.encodedDataShards + t.encodedParityShards
	union, perServer := erasure_coding.VerifyShardsAcrossServers(ctx, t.volumeID, servers, t.grpcDialOption)

	summary := erasure_coding.SummarizeShardInventory(perServer)
	t.GetLogger().WithFields(map[string]interface{}{
		"volume_id":     t.volumeID,
		"shards_seen":   union.Count(),
		"shards_needed": totalShards,
		"per_server":    summary,
	}).Info("EC shard inventory before source deletion")

	degraded, err := erasure_coding.RequireRecoverableShardSet(t.volumeID, union, t.encodedDataShards, totalShards)
	if err != nil {
		t.GetLogger().WithFields(map[string]interface{}{
			"volume_id":  t.volumeID,
			"per_server": summary,
			"error":      err.Error(),
		}).Error("EC shard verification failed — source volume will be kept")
		return err
	}
	if degraded {
		// Enough shards to reconstruct; the missing ones can be rebuilt from
		// the survivors, while keeping the source next to live shards is the
		// more dangerous mixed state.
		t.GetLogger().WithFields(map[string]interface{}{
			"volume_id":    t.volumeID,
			"shards_seen":  union.Count(),
			"shards_total": totalShards,
			"per_server":   summary,
		}).Warning("EC shard set incomplete but recoverable; proceeding with source deletion")
	}

	// Before anything irreversible: every holder that answered must report
	// serving the layout these shards were encoded in. A holder too old to
	// know the uniform layout mounts them as legacy and returns wrong bytes,
	// and the source volume is the only remaining correct copy.
	if err := erasure_coding.RequireAgreedBlockLayout(t.volumeID, t.encodedBlockSize, perServer); err != nil {
		t.GetLogger().WithFields(map[string]interface{}{
			"volume_id":  t.volumeID,
			"per_server": summary,
			"error":      err.Error(),
		}).Error("EC holders disagree on the shard block layout — source volume will be kept")
		return err
	}
	if err := erasure_coding.RequireAgreedEncodeRun(t.volumeID, perServer); err != nil {
		t.GetLogger().WithFields(map[string]interface{}{
			"volume_id":  t.volumeID,
			"per_server": summary,
			"error":      err.Error(),
		}).Error("EC holders serve shards of different encode runs — source volume will be kept")
		return err
	}
	// Another job can have written its shards over this attempt's before they were
	// mounted. It may still roll them back, so only that job may delete the source.
	for node, inventory := range perServer {
		if run := inventory.EncodeTsNs; run != 0 && t.shardGenTsNs != 0 && run != t.shardGenTsNs {
			return fmt.Errorf("%s serves EC shards of volume %d from encode %d, not from %d", node, t.volumeID, run, t.shardGenTsNs)
		}
	}

	return nil
}

// deleteOriginalVolume deletes the original volume from the replicas detection
// planned and from any other server the master lists with a regular copy now:
// one that was down at detection, or a copy repaired in since. It then waits
// for the master to list no regular copy. Without master addresses only the
// planned replicas are known.
func (t *ErasureCodingTask) deleteOriginalVolume(ctx context.Context) error {
	// Get replicas from task parameters (set during detection)
	planned := t.getReplicas()

	if len(planned) == 0 {
		glog.Warningf("No replicas found for volume %d, falling back to source server only", t.volumeID)
		planned = []string{t.server}
	}

	var unplanned []string
	if len(t.masterAddresses) > 0 {
		current, err := pluginworker.LookupRegularVolumeLocations(ctx, t.masterAddresses, t.grpcDialOption, t.volumeID)
		if err != nil {
			return fmt.Errorf("look up current copies of volume %d: %w", t.volumeID, err)
		}
		unplanned = unplannedReplicas(planned, current)
	} else {
		glog.Warningf("EC volume %d: no master addresses, deleting only the replicas detection planned", t.volumeID)
	}

	// Empty stub replicas were already removed before distribute; skip them so
	// VolumeDelete does not run on a server that now holds only EC shards.
	replicas := append(replicasPendingDelete(planned, t.emptyReplicasDeleted), unplanned...)
	ecx := t.newEcxReader()
	if len(replicas) == 0 {
		glog.V(0).Infof("EC volume %d: all original replicas were empty stubs removed before distribute", t.volumeID)
		return t.confirmNoRegularCopies(ctx, slices.Concat(planned, unplanned), ecx)
	}

	t.GetLogger().WithFields(map[string]interface{}{
		"volume_id":       t.volumeID,
		"replica_count":   len(replicas),
		"replica_servers": replicas,
	}).Info("Starting original volume deletion from replica servers")

	// Delete volume from all replica locations
	var deleteErrors []string
	successCount := 0

	for i, replicaServer := range replicas {
		t.GetLogger().WithFields(map[string]interface{}{
			"replica_index":  i + 1,
			"total_replicas": len(replicas),
			"server":         replicaServer,
			"volume_id":      t.volumeID,
		}).Info("Deleting volume from replica server")

		var err error
		if slices.Contains(unplanned, replicaServer) {
			err = t.deleteUnplannedReplica(ctx, replicaServer, ecx)
		} else {
			err = operation.WithVolumeServerClient(false, pb.ServerAddress(replicaServer), t.grpcDialOption,
				func(client volume_server_pb.VolumeServerClient) error {
					_, err := client.VolumeDelete(ctx, &volume_server_pb.VolumeDeleteRequest{
						VolumeId:  t.volumeID,
						OnlyEmpty: false, // Force delete since we've created EC shards
					})
					return err
				})
		}

		if err != nil {
			deleteErrors = append(deleteErrors, fmt.Sprintf("failed to delete volume %d from %s: %v", t.volumeID, replicaServer, err))
			t.GetLogger().WithFields(map[string]interface{}{
				"server":    replicaServer,
				"volume_id": t.volumeID,
				"error":     err.Error(),
			}).Error("Failed to delete volume from replica server")
		} else {
			successCount++
			t.GetLogger().WithFields(map[string]interface{}{
				"server":    replicaServer,
				"volume_id": t.volumeID,
			}).Info("Successfully deleted volume from replica server")
		}
	}

	if len(deleteErrors) > 0 {
		t.GetLogger().WithFields(map[string]interface{}{
			"volume_id":      t.volumeID,
			"successful":     successCount,
			"failed":         len(deleteErrors),
			"total_replicas": len(replicas),
			"success_rate":   float64(successCount) / float64(len(replicas)) * 100,
			"errors":         deleteErrors,
		}).Error("Failed to delete some original volume replicas after EC encoding")
		// A surviving source replica lets a later detection scan re-propose
		// EC on the same volume, which retries over mounted shards.
		return fmt.Errorf("failed to delete %d of %d original volume replicas for volume %d: %s",
			len(deleteErrors), len(replicas), t.volumeID, strings.Join(deleteErrors, "; "))
	}

	t.GetLogger().WithFields(map[string]interface{}{
		"volume_id":       t.volumeID,
		"replica_count":   len(replicas),
		"replica_servers": replicas,
	}).Info("Successfully deleted volume from all replica servers")

	return t.confirmNoRegularCopies(ctx, slices.Concat(planned, unplanned), ecx)
}

var (
	regularCopyUnregisterAttempts = 10
	regularCopyUnregisterInterval = 2 * time.Second
)

// confirmNoRegularCopies polls the master until it lists no regular copy of
// the volume; a deleted copy unregisters with its server's next heartbeat. A
// server first listed now is deleted like any copy outside the plan, and a
// copy still listed after the wait fails the task.
func (t *ErasureCodingTask) confirmNoRegularCopies(ctx context.Context, deleted []string, ecx *ec.EcxReader) error {
	if len(t.masterAddresses) == 0 {
		return nil
	}
	var remaining []pb.ServerAddress
	var lookupErr error
	for attempt := 0; attempt < regularCopyUnregisterAttempts; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(regularCopyUnregisterInterval):
			}
		}
		remaining, lookupErr = pluginworker.LookupRegularVolumeLocations(ctx, t.masterAddresses, t.grpcDialOption, t.volumeID)
		if lookupErr != nil {
			continue
		}
		if len(remaining) == 0 {
			return nil
		}
		for _, server := range unplannedReplicas(deleted, remaining) {
			glog.Warningf("EC volume %d: regular copy on %s appeared during the delete", t.volumeID, server)
			if err := t.deleteUnplannedReplica(ctx, server, ecx); err != nil {
				return fmt.Errorf("failed to delete volume %d from %s: %w", t.volumeID, server, err)
			}
			deleted = append(deleted, server)
		}
	}
	if lookupErr != nil {
		return fmt.Errorf("confirm no regular copy of volume %d remains: %w", t.volumeID, lookupErr)
	}
	return fmt.Errorf("volume %d still has a regular copy on %v after deleting it", t.volumeID, remaining)
}

// getReplicas extracts regular .dat replica servers from unified sources.
// Sources with ShardIds set are EC-shard cleanup targets and must be skipped.
// Per-disk source rows are deduped to one server entry — VolumeDelete is a
// server-wide call.
func (t *ErasureCodingTask) getReplicas() []string {
	var replicas []string
	seen := make(map[string]struct{})
	for _, source := range t.sources {
		if source.VolumeId == 0 || len(source.ShardIds) > 0 {
			continue
		}
		if _, ok := seen[source.Node]; ok {
			continue
		}
		seen[source.Node] = struct{}{}
		replicas = append(replicas, source.Node)
	}
	return replicas
}

// unplannedReplicas returns the current regular copies on servers the
// planned replicas do not name.
func unplannedReplicas(planned []string, current []pb.ServerAddress) []string {
	var unplanned []string
	for _, server := range current {
		if slices.ContainsFunc(planned, func(p string) bool { return server.Equals(pb.ServerAddress(p)) }) ||
			slices.ContainsFunc(unplanned, func(u string) bool { return server.Equals(pb.ServerAddress(u)) }) {
			continue
		}
		unplanned = append(unplanned, string(server))
	}
	return unplanned
}

// deleteUnplannedReplica deletes a regular copy this task never marked
// readonly, so it may have taken writes during the encode. It is marked
// readonly first and kept, failing the task, while it holds needles the EC
// volume lacks. The mark is not persisted on a shard holder: persisting
// rewrites <base>.vif, which a disk holding shards shares with the EC volume.
func (t *ErasureCodingTask) deleteUnplannedReplica(ctx context.Context, server string, ecx *ec.EcxReader) error {
	persist := !slices.ContainsFunc(ecx.Holders, pb.ServerAddress(server).Equals)
	return operation.WithVolumeServerClient(false, pb.ServerAddress(server), t.grpcDialOption,
		func(client volume_server_pb.VolumeServerClient) error {
			if _, err := client.VolumeMarkReadonly(ctx, &volume_server_pb.VolumeMarkReadonlyRequest{VolumeId: t.volumeID, Persist: persist}); err != nil {
				return err
			}
			missing, err := ec.NeedlesMissingFromEc(ctx, client, t.volumeID, t.collection, ecx)
			if err != nil {
				return err
			}
			if missing > 0 {
				return fmt.Errorf("copy holds %d needles the EC volume lacks; kept readonly", missing)
			}
			// A restart since the mark reopens an unpersisted copy to writes.
			status, err := client.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: t.volumeID})
			if err != nil {
				return err
			}
			if !status.GetIsReadOnly() {
				return fmt.Errorf("copy became writable after its needles were checked; kept")
			}
			_, err = client.VolumeDelete(ctx, &volume_server_pb.VolumeDeleteRequest{VolumeId: t.volumeID})
			return err
		})
}

// newEcxReader reads the .ecx this task distributed from its shard targets.
func (t *ErasureCodingTask) newEcxReader() *ec.EcxReader {
	var holders []pb.ServerAddress
	for _, target := range t.targets {
		if target != nil && target.Node != "" && !slices.Contains(holders, pb.ServerAddress(target.Node)) {
			holders = append(holders, pb.ServerAddress(target.Node))
		}
	}
	return &ec.EcxReader{Holders: holders, VolumeId: t.volumeID, Collection: t.collection, DialOption: t.grpcDialOption}
}

// sweepEmptyReplicas deletes any original replica that is an empty 0-byte stub
// (OnlyEmpty so a data-bearing replica is refused and kept for the post-verify
// delete). Run before distribute: a stub shares the <collection>_<vid>.vif the
// EC volume reuses, so removing it afterwards would strip that .vif. Servers
// whose stub was deleted are recorded so deleteOriginalVolume skips them.
//
// A refusal (volume not empty) or an already-gone volume is expected and left
// for the later delete. Any other error means the node's state is unknown; we
// fail rather than proceed to distribute and a force-delete that could strip a
// shared .vif.
func (t *ErasureCodingTask) sweepEmptyReplicas(ctx context.Context) error {
	for _, node := range t.getReplicas() {
		err := operation.WithVolumeServerClient(false, pb.ServerAddress(node), t.grpcDialOption,
			func(client volume_server_pb.VolumeServerClient) error {
				_, e := client.VolumeDelete(ctx, &volume_server_pb.VolumeDeleteRequest{
					VolumeId:  t.volumeID,
					OnlyEmpty: true,
				})
				return e
			})
		switch {
		case err == nil:
			if t.emptyReplicasDeleted == nil {
				t.emptyReplicasDeleted = make(map[string]bool)
			}
			t.emptyReplicasDeleted[node] = true
			glog.V(0).Infof("EC volume %d: removed empty stub replica on %s before distribute", t.volumeID, node)
		case isExpectedSweepSkip(err):
			glog.V(1).Infof("EC volume %d: empty-replica sweep left %s in place: %v", t.volumeID, node, err)
		default:
			return fmt.Errorf("empty-replica sweep on %s: %w", node, err)
		}
	}
	return nil
}

// isExpectedSweepSkip reports whether a VolumeDelete(OnlyEmpty) error is the
// expected leave-in-place case: the replica still holds data (refused) or no
// longer exists. Other errors (e.g. an unreachable node) leave its state
// unknown and must not be swallowed.
func isExpectedSweepSkip(err error) bool {
	s := err.Error()
	return strings.Contains(s, "volume not empty") || strings.Contains(s, "not found")
}

// replicasPendingDelete returns replicas not already removed by the
// pre-distribute empty-stub sweep.
func replicasPendingDelete(replicas []string, alreadyDeleted map[string]bool) []string {
	if len(alreadyDeleted) == 0 {
		return replicas
	}
	pending := make([]string, 0, len(replicas))
	for _, r := range replicas {
		if alreadyDeleted[r] {
			continue
		}
		pending = append(pending, r)
	}
	return pending
}

// ensureCleanEcStart runs first, before any destructive step, to establish
// the invariants a fresh encode depends on:
//   - a target set exists: an empty or malformed plan must fail here, not
//     after the source has been marked readonly and copied;
//   - a source replica exists to encode from;
//   - no EC shards from a prior interrupted encode of this volume survive on
//     the nodes this task will touch. Leftover partial shards trip the
//     mounted-volume guard in distributeEcShards' ReceiveFile, are loaded as
//     orphans on the next volume-server restart, and make detection refuse the
//     volume ("Manual intervention required"). cleanupStaleEcShards blanket-
//     wipes this volume's EC state on every touched node regardless of shard
//     generation (a retried attempt's shards share this job's encodeTsNs, and
//     an interrupted distribute often leaves shards with an unreadable
//     generation — a fenced teardown would strand both).
//
// Cleaning at the start (rather than just before distribute) means the encode
// begins from a clean slate and a preflight failure leaves the source
// untouched — there is nothing to roll back. It is safe to delete stale shards
// this early: the source's regular replica still holds the data until the
// post-verify delete in Step 7.
func (t *ErasureCodingTask) ensureCleanEcStart(ctx context.Context) error {
	if len(t.targets) == 0 {
		return fmt.Errorf("no EC shard targets for volume %d; refusing to mark source readonly", t.volumeID)
	}
	// A non-empty slice is not enough: a target with an empty Node (or no
	// assigned shards) is silently skipped by cleanupStaleEcShards and by
	// distributeEcShards, so a plan of only such entries would pass the length
	// check and mark the source readonly before failing. Reject any malformed
	// target here, before the first destructive step.
	for i, target := range t.targets {
		if target == nil || target.Node == "" || len(target.ShardIds) == 0 {
			return fmt.Errorf("malformed EC shard target %d for volume %d; refusing to mark source readonly", i, t.volumeID)
		}
	}
	if t.server == "" && len(t.getReplicas()) == 0 {
		return fmt.Errorf("no source replica for volume %d", t.volumeID)
	}
	if err := t.checkReplicasPresent(ctx); err != nil {
		return err
	}
	return t.cleanupStaleEcShards(ctx)
}

// checkReplicasPresent refuses a plan whose regular replica is gone, as in a
// replayed job whose earlier run already committed the EC copy and deleted
// the source: wiping the shards then would destroy the only copy.
func (t *ErasureCodingTask) checkReplicasPresent(ctx context.Context) error {
	for _, loc := range t.replicaLocations() {
		addr := loc.ServerAddress()
		if t.emptyReplicasDeleted[string(addr)] {
			continue
		}
		err := operation.WithVolumeServerClient(false, addr, t.grpcDialOption,
			func(client volume_server_pb.VolumeServerClient) error {
				_, e := client.ReadVolumeFileStatus(ctx, &volume_server_pb.ReadVolumeFileStatusRequest{VolumeId: t.volumeID})
				return e
			})
		if err != nil {
			return fmt.Errorf("regular replica of volume %d on %s: %w; refusing to clear EC shards", t.volumeID, addr, err)
		}
	}
	return nil
}

// rollbackDistribute undoes a failed attempt that had already begun writing EC
// shards to destinations but had not yet committed to the EC copy (verify not
// passed, so the sources are intact). It tears down the shards this attempt
// distributed and restores the sources to writable, so a terminally-failed
// encode — a single-attempt job, or the last of a retry series — leaves no
// orphan shards and no source stuck readonly. On a retry the next attempt's
// Step 0 preflight would also clear the shards, but the final attempt has no
// successor; this makes every post-distribute failure self-cleaning.
// The teardown is fenced on this attempt's generation (see the body), so it
// never removes a newer encode's shards. Best-effort and uses a fresh context
// since the caller's may already be cancelled (the very failure that brought
// us here).
func (t *ErasureCodingTask) rollbackDistribute(taskCtx context.Context) {
	if err := t.repeatDeletesOfShards(); err != nil {
		glog.Warningf("rollback: volume %d stays readonly and keeps its EC shards, which have the only record of files deleted during the encode: %v", t.volumeID, err)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// A rollback can run long after this attempt was cancelled: a worker whose
	// job passed its deadline keeps running steps that ignore the context, and
	// meanwhile a later job may re-encode the volume, commit, and delete the
	// source. A blanket teardown from this stale attempt would then wipe the
	// only remaining copy. Fence the teardown on this attempt's own
	// generation: wipe same-or-older shards (this attempt's, and a prior
	// attempt of the same job, which shares the generation), preserve strictly
	// newer ones. Shards with an unreadable .vif are preserved too, unless
	// nothing is mounted (see below). An older encode can have committed too,
	// which is why this attempt could not distribute its shards, so a node that
	// serves another encode's shards is not torn down at all.
	gen := t.rollbackGeneration()
	if gen == 0 {
		// Generation unknown (nothing encoded with a known stamp): keep the
		// legacy blanket teardown.
		if err := t.cleanupStaleEcShards(ctx); err != nil {
			glog.Warningf("rollback: EC shard teardown incomplete for volume %d; leaving source readonly for reconciliation: %v", t.volumeID, err)
			return
		}
		t.rollbackReadonly(taskCtx)
		return
	}

	nodes, err := t.cleanupEcShards(ctx, gen+1)
	if err != nil {
		// The teardown could not fully clear this volume's EC shards (e.g. an
		// unreachable destination, or a shard that failed to unmount). Leave the
		// source readonly rather than expose it for writes while stale shards
		// linger: a writable source beside mounted stale shards would let reads
		// and writes diverge, and orphan cleanup will not remove a writable
		// source. The next encode's Step 0 preflight (or an operator) reconciles
		// the state once the shards are reachable.
		glog.Warningf("rollback: EC shard teardown incomplete for volume %d; leaving source readonly for reconciliation: %v", t.volumeID, err)
		return
	}
	// Shards that survive the fenced teardown are another encode's, or have an
	// unknown generation (0, or an unreadable .vif: for example a destination
	// that restarted mid-transfer and mounted what it had received). The other
	// encode built its EC copy from the source as it was when it marked the
	// source readonly, and unknown shards may be this attempt's own. Either way
	// a writable source would accept writes those shards do not have, so leave
	// it readonly while any touched node still serves shards of this volume,
	// or when that cannot be confirmed.
	holder, err := t.remainingEcShardHolder(ctx, nodes)
	if err != nil {
		glog.Warningf("rollback: cannot confirm that volume %d has no EC shards left; leaving source readonly for reconciliation: %v", t.volumeID, err)
		return
	}
	if holder != "" {
		glog.Warningf("rollback: %s still serves EC shards of volume %d after the fenced teardown (another encode's, or of unknown generation); leaving them and the source readonly", holder, t.volumeID)
		return
	}
	if taskCtx != nil && taskCtx.Err() != nil {
		t.rollbackReadonly(taskCtx)
		return
	}
	// Nothing is mounted, so what the fenced teardown kept is unmounted files
	// with an unreadable .vif, such as this attempt's shards whose .vif never
	// arrived. A restart would mount them beside the writable source, so clear
	// them before restoring it. The teardown is unfenced, so it runs only while
	// this attempt is live: once cancelled, a replacement may install newer
	// shards.
	liveCtx := ctx
	if taskCtx != nil {
		var cancelLive context.CancelFunc
		liveCtx, cancelLive = context.WithTimeout(taskCtx, 60*time.Second)
		defer cancelLive()
	}
	if err := t.cleanupStaleEcShards(liveCtx); err != nil {
		glog.Warningf("rollback: EC shard teardown incomplete for volume %d; leaving source readonly for reconciliation: %v", t.volumeID, err)
		return
	}
	t.rollbackReadonly(taskCtx)
}

// repeatDeletesOfShards unmounts this attempt's shards and repeats in the source
// replicas what was deleted from them: only the journals beside the shards record
// it, and the teardown removes those. A cancelled attempt does so too, as the next
// encode starts from these replicas. On an error the shards are mounted again.
// Shards on a node that does not answer stay mounted, and cleanupEcShards keeps
// them.
func (t *ErasureCodingTask) repeatDeletesOfShards() (err error) {
	gen := t.rollbackGeneration()
	if gen == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	nodes, lookupErr := t.ecShardNodes(ctx)
	if lookupErr != nil {
		glog.Warningf("rollback: volume %d may have EC shards on other servers than %v: %v", t.volumeID, nodes, lookupErr)
	}
	mounted := make(map[pb.ServerAddress][]uint32)
	for node, inventory := range t.askEcShards(ctx, nodes) {
		if err := inventory.QueryError; err != nil && !t.hasNoEcShards(err) {
			glog.Warningf("rollback: cannot read which files of volume %d were deleted on %s: %v", t.volumeID, node, err)
		}
		if inventory.EncodeTsNs != gen {
			continue
		}
		for id := range inventory.Bits.All() {
			mounted[pb.ServerAddress(node)] = append(mounted[pb.ServerAddress(node)], uint32(id))
		}
	}
	if len(mounted) == 0 {
		return nil
	}

	if err := t.checkReplicasPresent(ctx); err != nil {
		return err
	}
	unmounted := make(map[string][]string)
	defer func() {
		if err == nil || len(unmounted) == 0 {
			return
		}
		mountCtx, cancelMount := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancelMount()
		if mountErr := erasure_coding.MountEcShardsContext(mountCtx, t.volumeID, t.collection, unmounted, t.sourceDiskType, t.grpcDialOption, t.GetLogger()); mountErr != nil {
			err = fmt.Errorf("%w; mount the EC shards again: %w", err, mountErr)
		}
	}()
	for holder, shardIds := range mounted {
		for _, id := range shardIds {
			unmounted[string(holder)] = append(unmounted[string(holder)], fmt.Sprintf("ec%02d", id))
		}
		if err := operation.WithVolumeServerClient(false, holder, t.grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
			_, err := client.VolumeEcShardsUnmount(ctx, &volume_server_pb.VolumeEcShardsUnmountRequest{
				VolumeId: t.volumeID, ShardIds: shardIds, EncodeTsNs: gen + 1,
			})
			return err
		}); err != nil {
			return fmt.Errorf("unmount EC shards %v on %s: %w", shardIds, holder, err)
		}
	}

	holders := slices.Collect(maps.Keys(mounted))
	deleted, err := ec.ReadJournaledDeletes(t.grpcDialOption, holders, t.collection, needle.VolumeId(t.volumeID))
	if err != nil || len(deleted) == 0 {
		return err
	}
	var replicas []pb.ServerAddress
	for _, loc := range t.replicaLocations() {
		if addr := loc.ServerAddress(); !t.emptyReplicasDeleted[string(addr)] && !slices.Contains(replicas, addr) {
			replicas = append(replicas, addr)
		}
	}
	deleteCtx, cancelDelete := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancelDelete()
	for _, replica := range replicas {
		// A server in maintenance mode refuses this as it would any delete.
		if err := operation.WithVolumeServerClient(false, replica, t.grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
			_, err := client.BatchDelete(deleteCtx, &volume_server_pb.BatchDeleteRequest{})
			return err
		}); err != nil {
			return fmt.Errorf("%s takes no deletes: %w", replica, err)
		}
	}
	isHolder := func(replica pb.ServerAddress) bool { return slices.ContainsFunc(holders, replica.Equals) }
	// Those that keep their shards for now go first, in case one fails.
	slices.SortStableFunc(replicas, func(a, b pb.ServerAddress) int {
		switch {
		case isHolder(a) == isHolder(b):
			return 0
		case isHolder(b):
			return -1
		}
		return 1
	})
	for _, replica := range replicas {
		if isHolder(replica) {
			// The read-only mark that allows the deletes rewrites the .vif that shards
			// on the same disk share, and the fenced teardown keeps shards without
			// their generation.
			if err := t.removeOwnShards(replica); err != nil {
				return fmt.Errorf("remove the EC shards on %s: %w", replica, err)
			}
			maps.DeleteFunc(unmounted, func(node string, _ []string) bool { return replica.Equals(pb.ServerAddress(node)) })
		}
		if err := t.repeatDeletesInReplica(replica, deleted); err != nil {
			return fmt.Errorf("%d files deleted during the encode may be back: %w", len(deleted), err)
		}
	}
	glog.V(0).Infof("rollback: repeated %d deletes of the EC shards of volume %d on %v", len(deleted), t.volumeID, replicas)
	return nil
}

const ecShardQueryAttempts = 3

// askEcShards returns the EC shards that each node serves. It asks all at once, so
// that a hung node takes no time from the others, and repeats a failed query.
func (t *ErasureCodingTask) askEcShards(ctx context.Context, nodes []string) map[string]erasure_coding.ServerShardInventory {
	var mu sync.Mutex
	var wg sync.WaitGroup
	answers := make(map[string]erasure_coding.ServerShardInventory, len(nodes))
	for _, node := range nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var inventory erasure_coding.ServerShardInventory
			for attempt := 0; attempt < ecShardQueryAttempts; attempt++ {
				if attempt > 0 {
					time.Sleep(time.Second)
				}
				nodeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				_, perServer := erasure_coding.VerifyShardsAcrossServers(nodeCtx, t.volumeID, []string{node}, t.grpcDialOption)
				cancel()
				inventory = perServer[node]
				if inventory.QueryError == nil || t.hasNoEcShards(inventory.QueryError) {
					break
				}
			}
			mu.Lock()
			defer mu.Unlock()
			answers[node] = inventory
		}()
	}
	wg.Wait()
	return answers
}

// removeOwnShards deletes this attempt's shards on a server.
func (t *ErasureCodingTask) removeOwnShards(server pb.ServerAddress) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	return erasure_coding.UnmountAndDeleteEcShards(ctx, t.grpcDialOption, server, t.collection, t.volumeID,
		fullShardIdRange(t.dataShards, t.parityShards), t.rollbackGeneration()+1)
}

// repeatDeletesInReplica deletes needles in a source replica. It refuses while the
// server serves EC shards, which would take the deletes instead.
func (t *ErasureCodingTask) repeatDeletesInReplica(replica pb.ServerAddress, deleted map[storagetypes.NeedleId]struct{}) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	serving, generation, err := t.servedEcShards(ctx, string(replica))
	if err != nil {
		return err
	}
	if serving {
		return fmt.Errorf("%s serves EC shards of volume %d from encode %d", replica, t.volumeID, generation)
	}
	// The admin can issue the generation before the last upload.
	return ec.RepeatDeletesInVolume(t.grpcDialOption, replica, needle.VolumeId(t.volumeID), deleted, uint64(max(t.rollbackGeneration(), t.readonlySinceNs)))
}

// rollbackGeneration is the generation this attempt's shards carry, or 0 if
// it is unknown.
func (t *ErasureCodingTask) rollbackGeneration() int64 {
	if t.shardGenTsNs != 0 {
		return t.shardGenTsNs
	}
	return t.encodeTsNs
}

// remainingEcShardHolder returns a node among nodes that still serves EC
// shards of this volume, or "" if none does.
func (t *ErasureCodingTask) remainingEcShardHolder(ctx context.Context, nodes []string) (string, error) {
	for _, node := range nodes {
		serving, _, err := t.servedEcShards(ctx, node)
		if err != nil {
			return "", err
		}
		if serving {
			return node, nil
		}
	}
	return "", nil
}

// servedEcShards reports whether node serves EC shards of this volume, and
// their generation. A node confirms that it serves none by reporting no shards
// or that it has no EC volume of this id. Any other failure, such as an
// unreachable node or an index that cannot be read, leaves the answer unknown
// and is returned.
func (t *ErasureCodingTask) servedEcShards(ctx context.Context, node string) (serving bool, generation int64, err error) {
	err = operation.WithVolumeServerClient(false, pb.ServerAddress(node), t.grpcDialOption,
		func(client volume_server_pb.VolumeServerClient) error {
			resp, err := client.VolumeEcShardsInfo(ctx, &volume_server_pb.VolumeEcShardsInfoRequest{VolumeId: t.volumeID})
			if err != nil {
				if t.hasNoEcShards(err) {
					return nil
				}
				return err
			}
			serving = len(resp.GetEcShardInfos()) > 0
			generation = resp.GetEcShardConfig().GetEncodeTsNs()
			return nil
		})
	if err != nil {
		return false, 0, fmt.Errorf("query EC shards of volume %d on %s: %w", t.volumeID, node, err)
	}
	return serving, generation, nil
}

// hasNoEcShards reports whether err is a volume server's answer for a volume it has no
// EC shards of. The Go server writes "EC volume", the Rust one "ec volume".
func (t *ErasureCodingTask) hasNoEcShards(err error) bool {
	return strings.Contains(strings.ToLower(err.Error()), fmt.Sprintf("ec volume %d not found", t.volumeID))
}

// checkSafeToClear returns an error if clearing the EC shards on nodes could
// remove the only copy of the volume: another job may be about to delete the
// source, which it does once it sees enough shards to rebuild the volume. So
// nothing is cleared while the volume can be rebuilt from the shards of one
// encode. They may also be what a dead job left. This job cannot tell, and
// detection could not either, so they stay until an operator replaces them with
// ec.encode in weed shell.
//
// Nothing is cleared either while lookupErr leaves other holders unknown, or a node
// does not say which shards it has, because it does not answer, cannot read their
// index, or has those of several encodes and reports the ratio of only one.
//
// It returns what each node serves, for the caller to see what changed since.
func (t *ErasureCodingTask) checkSafeToClear(ctx context.Context, nodes []string, lookupErr error) (map[string]erasure_coding.ServerShardInventory, error) {
	union, perServer := erasure_coding.VerifyShardsAcrossServers(ctx, t.volumeID, nodes, t.grpcDialOption)
	gap := lookupErr
	// Shards of different encodes do not add up to a copy, and each encode has its
	// own ratio, which can differ from the one this job was asked for.
	type encode struct {
		shards      erasure_coding.ShardBits
		data, total int
	}
	merge := func(a, b encode) encode {
		a.shards |= b.shards
		if a.data == 0 || b.data > 0 && b.data < a.data {
			a.data, a.total = b.data, b.total
		}
		return a
	}
	encodes := make(map[int64]encode) // under 0 what a node does not report the encode of
	hint := fmt.Sprintf(`. If no other EC job of the volume is running, "ec.encode -volumeId=%d" in weed shell replaces them`, t.volumeID)
	for node, inventory := range perServer {
		if inventory.EncodeTsNs == erasure_coding.MixedEncodeRuns {
			return nil, fmt.Errorf("%s has EC shards of volume %d from more than one encode; refusing to clear them%s", node, t.volumeID, hint)
		}
		id := inventory.EncodeTsNs
		encodes[id] = merge(encodes[id], encode{inventory.Bits, inventory.DataShards, inventory.TotalShards})
		if err := inventory.QueryError; err != nil && !t.hasNoEcShards(err) {
			gap = fmt.Errorf("%s: %w", node, err)
		}
	}
	if gap != nil {
		return nil, fmt.Errorf("volume %d has %d EC shards mounted, maybe more; refusing to clear them: %w", t.volumeID, union.Count(), gap)
	}
	for _, e := range encodes {
		e = merge(e, encodes[0]) // those may belong to any encode
		if e.data == 0 {
			e.data, e.total = erasure_coding.DataShardsCount, erasure_coding.TotalShardsCount
			if t.dataShards > 0 {
				e.data, e.total = int(t.dataShards), int(t.dataShards+t.parityShards)
			}
		}
		count := e.shards.Count()
		if count < e.data {
			continue
		}
		if count >= e.total {
			hint = ""
		}
		return nil, fmt.Errorf("%d of %d EC shards of volume %d are already mounted (%s); refusing to clear them%s",
			count, e.total, t.volumeID, erasure_coding.SummarizeShardInventory(perServer), hint)
	}
	return perServer, nil
}

// cleanupStaleEcShards unmounts and deletes any EC shards for this volume on
// destinations from a previous failed encode. Targets every node we plan to
// write to (t.targets), every node detection saw EC shards on (t.sources
// with ShardIds set) and every holder the master lists now, and issues the
// cleanup over the full shard range so a stale topology snapshot — or shards
// landed by a prior attempt that haven't heartbeated yet — cannot leave the
// mounted-volume guard tripped during distributeEcShards. A holder outside
// the plan must be cleared too, or its leftover shards end up beside the new
// encode. Called from the Step 0 preflight (ensureCleanEcStart), and from
// rollbackDistribute only when the attempt's generation is unknown (otherwise
// rollbackDistribute uses the generation-fenced cleanupEcShards).
//
// Teardown is UNFENCED (encodeTsNs=0 -> the server's blanket teardown), which
// wipes every EC artifact for this volume on every disk regardless of
// generation. A generation fence is wrong here for two reasons: (1) a retried
// encode's prior attempt shares this job's encodeTsNs, and the server's fence
// preserves same-or-newer, so a fenced teardown would strand it; (2) shards
// left by an interrupted distribute often have an UNREADABLE .vif generation
// (the sidecar never landed), which the fence also preserves. This is a
// pre-encode / rollback wipe of a volume we are (re)encoding or abandoning.
// The server removes mounted shards as well, whoever wrote them, so
// checkSafeToClear has to pass first.
// This mirrors the shell ec.encode pre-encode cleanup. Per-destination errors
// are aggregated, not short-circuited.
func (t *ErasureCodingTask) cleanupStaleEcShards(ctx context.Context) error {
	_, err := t.cleanupEcShards(ctx, 0)
	return err
}

// ecShardNodes returns every node that may have EC shards of this volume, see
// cleanupStaleEcShards. With an error, the holders that the master lists are
// missing.
func (t *ErasureCodingTask) ecShardNodes(ctx context.Context) (touched []string, lookupErr error) {
	nodes := make(map[string]struct{})
	for _, source := range t.sources {
		if source == nil || source.Node == "" || len(source.ShardIds) == 0 {
			continue
		}
		nodes[source.Node] = struct{}{}
	}
	for _, target := range t.targets {
		if target == nil || target.Node == "" {
			continue
		}
		nodes[target.Node] = struct{}{}
	}
	if len(t.masterAddresses) > 0 {
		holders, err := pluginworker.LookupEcVolumeLocations(ctx, t.masterAddresses, t.grpcDialOption, t.volumeID)
		if err != nil {
			lookupErr = fmt.Errorf("masters %v: lookup EC shard holders: %w", t.masterAddresses, err)
		}
		for _, holder := range holders {
			if !containsServerAddress(nodes, holder) {
				nodes[string(holder)] = struct{}{}
			}
		}
	}
	return slices.Collect(maps.Keys(nodes)), lookupErr
}

// cleanupEcShards tears down this volume's EC shards on every node
// cleanupStaleEcShards describes and returns those nodes. fenceTsNs 0 selects
// the blanket teardown; a non-zero value removes only shards whose generation
// is strictly older than fenceTsNs (see erasure_coding.UnmountAndDeleteEcShards),
// and only on nodes that serve no shards. Either way it stops
// once a source replica is gone: the shards may be the only copy then.
func (t *ErasureCodingTask) cleanupEcShards(ctx context.Context, fenceTsNs int64) ([]string, error) {
	touched, lookupErr := t.ecShardNodes(ctx)
	var cleanupErrors []string
	if lookupErr != nil {
		cleanupErrors = append(cleanupErrors, lookupErr.Error())
	}
	var checked map[string]erasure_coding.ServerShardInventory
	if fenceTsNs == 0 {
		var err error
		if checked, err = t.checkSafeToClear(ctx, touched, lookupErr); err != nil {
			return touched, err
		}
	}

	allShards := fullShardIdRange(t.dataShards, t.parityShards)

	for _, node := range touched {
		// Clearing the nodes before this one took time, in which another job can
		// have mounted its shards here or elsewhere, or deleted the source.
		if fenceTsNs != 0 {
			serving, generation, err := t.servedEcShards(ctx, node)
			if err != nil {
				cleanupErrors = append(cleanupErrors, err.Error())
				continue
			}
			if serving && generation != t.rollbackGeneration() {
				glog.Warningf("EC shard cleanup: %s serves shards of volume %d from encode %d, not from %d; keeping them",
					node, t.volumeID, generation, t.rollbackGeneration())
				continue
			}
			if serving {
				// repeatDeletesOfShards unmounted all the shards that it read the
				// journals of.
				cleanupErrors = append(cleanupErrors, fmt.Sprintf("%s: keeping the EC shards, as the deletes that they took are not repeated", node))
				continue
			}
		} else {
			current, err := t.checkSafeToClear(ctx, touched, lookupErr)
			if err != nil {
				return touched, err
			}
			if was, now := checked[node], current[node]; now.Bits != was.Bits || now.EncodeTsNs != was.EncodeTsNs {
				return touched, fmt.Errorf("EC shards of volume %d on %s changed during the clean-up; refusing to clear them", t.volumeID, node)
			}
		}
		if err := t.checkReplicasPresent(ctx); err != nil {
			return touched, err
		}
		t.GetLogger().WithFields(map[string]interface{}{
			"volume_id":   t.volumeID,
			"destination": node,
			"shard_ids":   allShards,
		}).Info("Clearing stale EC shards on destination before re-distribute")

		// fenceTsNs=0 selects the server's blanket (generation-independent)
		// teardown; see erasure_coding.UnmountAndDeleteEcShards for why the
		// pre-encode cleanup does not fence.
		if err := erasure_coding.UnmountAndDeleteEcShards(ctx, t.grpcDialOption, pb.ServerAddress(node), t.collection, t.volumeID, allShards, fenceTsNs); err != nil {
			cleanupErrors = append(cleanupErrors, fmt.Sprintf("%s: %v", node, err))
			t.GetLogger().WithFields(map[string]interface{}{
				"volume_id":   t.volumeID,
				"destination": node,
				"error":       err.Error(),
			}).Error("Failed to clear stale EC shards on destination")
		}
	}

	if len(cleanupErrors) > 0 {
		return touched, fmt.Errorf("stale EC shard cleanup failed on %d destination(s): %s",
			len(cleanupErrors), strings.Join(cleanupErrors, "; "))
	}
	return touched, nil
}

func containsServerAddress(nodes map[string]struct{}, address pb.ServerAddress) bool {
	for node := range nodes {
		if address.Equals(pb.ServerAddress(node)) {
			return true
		}
	}
	return false
}

// fullShardIdRange builds [0..total-1] for unmount/delete RPCs. Falls back
// to erasure_coding.TotalShardsCount when the task's ratio is unset (early
// callers, tests); the helper never returns an empty slice.
func fullShardIdRange(dataShards, parityShards int32) []uint32 {
	total := int(dataShards + parityShards)
	if total <= 0 {
		total = erasure_coding.TotalShardsCount
	}
	if total > erasure_coding.MaxShardCount {
		total = erasure_coding.MaxShardCount
	}
	ids := make([]uint32, total)
	for i := range ids {
		ids[i] = uint32(i)
	}
	return ids
}

// verifyDatIdxConsistency checks that all .idx entries reference data within the
// .dat file. Since .dat and .idx are copied as separate network transfers, the
// .idx may have entries from writes that landed after the .dat was copied.
func verifyDatIdxConsistency(datFile, idxFile string) error {
	datInfo, err := os.Stat(datFile)
	if err != nil {
		return fmt.Errorf("stat dat file: %w", err)
	}
	datSize := datInfo.Size()

	// Read volume version from superblock to compute actual needle sizes
	df, err := os.Open(datFile)
	if err != nil {
		return fmt.Errorf("open dat file: %w", err)
	}
	defer df.Close()

	versionBytes := make([]byte, 1)
	if _, err := df.ReadAt(versionBytes, 0); err != nil {
		return fmt.Errorf("read version byte: %w", err)
	}
	version := needle.Version(versionBytes[0])

	idxF, err := os.Open(idxFile)
	if err != nil {
		return fmt.Errorf("open idx file: %w", err)
	}
	defer idxF.Close()

	var maxEnd int64
	var maxEndNeedleId storagetypes.NeedleId
	var entryCount int64
	err = idx.WalkIndexFile(idxF, 0, func(key storagetypes.NeedleId, offset storagetypes.Offset, size storagetypes.Size) error {
		entryCount++
		if size.IsDeleted() {
			return nil
		}
		end := offset.ToActualOffset() + needle.GetActualSize(size, version)
		if end > maxEnd {
			maxEnd = end
			maxEndNeedleId = key
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("walk idx file: %w", err)
	}

	if maxEnd > datSize {
		return fmt.Errorf(
			"idx references data beyond dat file: needle %d ends at offset %d but dat file is only %d bytes (%d entries total)",
			maxEndNeedleId, maxEnd, datSize, entryCount,
		)
	}

	glog.V(1).Infof("dat/idx consistency check passed: %d entries, max offset %d, dat size %d", entryCount, maxEnd, datSize)
	return nil
}
