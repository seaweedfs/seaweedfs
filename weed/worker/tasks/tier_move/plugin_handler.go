package tier_move

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	pluginworker "github.com/seaweedfs/seaweedfs/weed/plugin/worker"
	"github.com/seaweedfs/seaweedfs/weed/shell"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"google.golang.org/grpc"
)

const (
	jobType                        = "volume_tier_move"
	DefaultMaxExecutionConcurrency = int32(2)

	defaultFullnessRatio   = 0.95
	defaultQuietForSeconds = int64(24 * 60 * 60)

	// locationsWait bounds how long a job waits for its master client to
	// learn where the volume's replicas are before giving up on the move.
	locationsWait = 30 * time.Second

	// maxSeconds is the longest period a seconds field can hold as a Duration.
	maxSeconds = int64(math.MaxInt64 / int64(time.Second))

	// estimatedCopyRate sizes a job's runtime when io_byte_per_second is unset.
	estimatedCopyRate = int64(20 << 20)
)

func init() {
	pluginworker.RegisterHandler(pluginworker.HandlerFactory{
		JobType:  jobType,
		Category: pluginworker.CategoryDefault,
		Aliases:  []string{"tier_move", "volume.tier.move", "volume-tier-move"},
		Build: func(opts pluginworker.HandlerBuildOptions) (pluginworker.JobHandler, error) {
			return NewTierMoveHandler(opts.GrpcDialOption, int32(opts.MaxExecute)), nil
		},
	})
}

// TierMoveHandler moves full, quiet volumes from one disk type to another, one
// volume per job, with the same selection and moves as volume.tier.move.
type TierMoveHandler struct {
	grpcDialOption          grpc.DialOption
	maxExecutionConcurrency int32
}

// NewTierMoveHandler creates a TierMoveHandler. When maxExecutionConcurrency is
// zero or negative, DefaultMaxExecutionConcurrency is used.
func NewTierMoveHandler(grpcDialOption grpc.DialOption, maxExecutionConcurrency int32) *TierMoveHandler {
	return &TierMoveHandler{grpcDialOption: grpcDialOption, maxExecutionConcurrency: maxExecutionConcurrency}
}

func (h *TierMoveHandler) Capability() *plugin_pb.JobTypeCapability {
	maxExec := h.maxExecutionConcurrency
	if maxExec <= 0 {
		maxExec = DefaultMaxExecutionConcurrency
	}
	return &plugin_pb.JobTypeCapability{
		JobType:                 jobType,
		CanDetect:               true,
		CanExecute:              true,
		MaxDetectionConcurrency: 1,
		MaxExecutionConcurrency: maxExec,
		DisplayName:             "Volume Tier Move",
		Description:             "Moves full, quiet volumes to another disk type",
		Weight:                  50,
	}
}

func (h *TierMoveHandler) Descriptor() *plugin_pb.JobTypeDescriptor {
	return &plugin_pb.JobTypeDescriptor{
		JobType:           jobType,
		DisplayName:       "Volume Tier Move",
		Description:       "Move volumes that are full and no longer written, and optionally no longer read, from one disk type to another, as volume.tier.move does",
		Icon:              "fas fa-layer-group",
		DescriptorVersion: 1,
		AdminConfigForm: &plugin_pb.ConfigForm{
			FormId:      "volume-tier-move-admin",
			Title:       "Tier Move Admin Config",
			Description: "Which volumes move, and to which disk type.",
			Sections: []*plugin_pb.ConfigSection{
				{
					SectionId:   "tiers",
					Title:       "Tiers",
					Description: "Nothing is detected until both disk types are set.",
					Fields: []*plugin_pb.ConfigField{
						{
							Name:        "source_disk_type",
							Label:       "Source Disk Type",
							Description: "Disk type the volumes move from, such as hdd or ssd.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_STRING,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TEXT,
						},
						{
							Name:        "target_disk_type",
							Label:       "Target Disk Type",
							Description: "Disk type the volumes move to.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_STRING,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TEXT,
						},
						{
							Name:        "collection_filter",
							Label:       "Collection Filter",
							Description: "Comma-separated collection names, with wildcards or regex patterns, as volume.tier.move -collectionPattern. Leave empty for all.",
							Placeholder: "all collections",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_STRING,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TEXT,
						},
					},
				},
			},
			DefaultValues: map[string]*plugin_pb.ConfigValue{
				"source_disk_type":  {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: ""}},
				"target_disk_type":  {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: ""}},
				"collection_filter": {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: ""}},
			},
		},
		WorkerConfigForm: &plugin_pb.ConfigForm{
			FormId:      "volume-tier-move-worker",
			Title:       "Tier Move Worker Config",
			Description: "When a volume counts as cold, and how it moves.",
			Sections: []*plugin_pb.ConfigSection{
				{
					SectionId:   "thresholds",
					Title:       "Thresholds",
					Description: "A volume moves only when all of these hold.",
					Fields: []*plugin_pb.ConfigField{
						{
							Name:        "fullness_ratio",
							Label:       "Fullness Ratio",
							Description: "Minimum volume fullness, as volume.tier.move -fullPercent divided by 100.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_DOUBLE,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_DoubleValue{DoubleValue: 0}},
							MaxValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_DoubleValue{DoubleValue: 1}},
						},
						{
							Name:        "quiet_for_seconds",
							Label:       "No Write For (s)",
							Description: "Seconds since any replica of the volume was last written, as -quietFor.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
							MaxValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: maxSeconds}},
						},
						{
							Name:        "read_quiet_for_seconds",
							Label:       "No Client Read For (s)",
							Description: "Seconds with no client read of any replica, as -readQuietFor. Volume servers count reads in memory from when they open a volume. 0 skips the check.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
							MaxValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: maxSeconds}},
						},
					},
				},
				{
					SectionId:   "move",
					Title:       "Move",
					Description: "How a volume moves.",
					Fields: []*plugin_pb.ConfigField{
						{
							Name:        "to_replication",
							Label:       "Target Replication",
							Description: "Replication for the moved volume, as -toReplication. Leave empty to keep the volume's replication.",
							Placeholder: "keep",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_STRING,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TEXT,
						},
						{
							Name:        "io_byte_per_second",
							Label:       "Copy Rate Limit (bytes/s)",
							Description: "Per copy, as -ioBytePerSecond. 0 for no limit.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
						},
					},
				},
			},
			DefaultValues: workerDefaultValues(),
		},
		AdminRuntimeDefaults: &plugin_pb.AdminRuntimeDefaults{
			Enabled:                       false,
			DetectionIntervalMinutes:      60,
			DetectionTimeoutSeconds:       300,
			MaxJobsPerDetection:           50,
			GlobalExecutionConcurrency:    2,
			PerWorkerExecutionConcurrency: 1,
			RetryLimit:                    1,
			RetryBackoffSeconds:           60,
			JobTypeMaxRuntimeSeconds:      3600,
			ExecutionTimeoutSeconds:       3600,
		},
		WorkerDefaultValues: workerDefaultValues(),
	}
}

func workerDefaultValues() map[string]*plugin_pb.ConfigValue {
	return map[string]*plugin_pb.ConfigValue{
		"fullness_ratio":         {Kind: &plugin_pb.ConfigValue_DoubleValue{DoubleValue: defaultFullnessRatio}},
		"quiet_for_seconds":      {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultQuietForSeconds}},
		"read_quiet_for_seconds": {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
		"to_replication":         {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: ""}},
		"io_byte_per_second":     {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
	}
}

// tierMoveConfig is what volume.tier.move's flags would say for this job.
type tierMoveConfig struct {
	selection shell.TierMoveSelection
	options   shell.TierMoveOptions
}

func deriveConfig(adminValues, workerValues map[string]*plugin_pb.ConfigValue) (tierMoveConfig, error) {
	source := strings.TrimSpace(pluginworker.ReadStringConfig(adminValues, "source_disk_type", ""))
	target := strings.TrimSpace(pluginworker.ReadStringConfig(adminValues, "target_disk_type", ""))
	if source == "" || target == "" {
		return tierMoveConfig{}, fmt.Errorf("source_disk_type and target_disk_type are not both set")
	}
	from, to := types.ToDiskType(source), types.ToDiskType(target)
	if from == to {
		return tierMoveConfig{}, fmt.Errorf("source and target disk types are both %s", from.ReadableString())
	}
	replication := strings.TrimSpace(pluginworker.ReadStringConfig(workerValues, "to_replication", ""))
	if replication != "" {
		if _, err := super_block.NewReplicaPlacementFromString(replication); err != nil {
			return tierMoveConfig{}, fmt.Errorf("to_replication %q: %w", replication, err)
		}
	}
	fullness := pluginworker.ReadDoubleConfig(workerValues, "fullness_ratio", defaultFullnessRatio)
	if fullness < 0 || fullness > 1 {
		return tierMoveConfig{}, fmt.Errorf("fullness_ratio %v is outside 0..1", fullness)
	}
	quietFor, err := readSeconds(workerValues, "quiet_for_seconds", defaultQuietForSeconds)
	if err != nil {
		return tierMoveConfig{}, err
	}
	readQuietFor, err := readSeconds(workerValues, "read_quiet_for_seconds", 0)
	if err != nil {
		return tierMoveConfig{}, err
	}
	ioBytePerSecond := pluginworker.ReadInt64Config(workerValues, "io_byte_per_second", 0)
	if ioBytePerSecond < 0 {
		return tierMoveConfig{}, fmt.Errorf("io_byte_per_second %d is negative", ioBytePerSecond)
	}
	return tierMoveConfig{
		selection: shell.TierMoveSelection{
			FromDiskType:      from,
			CollectionPattern: strings.TrimSpace(pluginworker.ReadStringConfig(adminValues, "collection_filter", "")),
			FullPercent:       fullness * 100,
			QuietFor:          quietFor,
			ReadQuietFor:      readQuietFor,
		},
		options: shell.TierMoveOptions{
			ToDiskType:      to,
			ToReplication:   replication,
			IoBytePerSecond: ioBytePerSecond,
			Apply:           true,
		},
	}, nil
}

// readSeconds reads a seconds field as a Duration, refusing values a Duration
// cannot hold rather than letting them wrap.
func readSeconds(values map[string]*plugin_pb.ConfigValue, field string, fallback int64) (time.Duration, error) {
	seconds := pluginworker.ReadInt64Config(values, field, fallback)
	if seconds < 0 || seconds > maxSeconds {
		return 0, fmt.Errorf("%s %d is outside 0..%d", field, seconds, maxSeconds)
	}
	return time.Duration(seconds) * time.Second, nil
}

func (h *TierMoveHandler) Detect(ctx context.Context, request *plugin_pb.RunDetectionRequest, sender pluginworker.DetectionSender) error {
	if request == nil {
		return fmt.Errorf("run detection request is nil")
	}
	if sender == nil {
		return fmt.Errorf("detection sender is nil")
	}
	if request.JobType != "" && request.JobType != jobType {
		return fmt.Errorf("job type %q is not handled by volume tier move worker", request.JobType)
	}

	cfg, err := deriveConfig(request.GetAdminConfigValues(), request.GetWorkerConfigValues())
	if err != nil {
		if activityErr := sender.SendActivity(pluginworker.BuildDetectorActivity("config", fmt.Sprintf("TIER MOVE: nothing to detect: %v", err), nil)); activityErr != nil {
			return activityErr
		}
		return sender.SendComplete(&plugin_pb.DetectionComplete{JobType: jobType, Success: true})
	}

	volumeList, err := fetchVolumeList(ctx, request.GetClusterContext(), h.grpcDialOption)
	if err != nil {
		return err
	}
	var out bytes.Buffer
	vids, err := shell.SelectVolumesForTierMove(ctx, &out, volumeList.TopologyInfo, volumeList.VolumeSizeLimitMb, h.grpcDialOption, cfg.selection)
	if err != nil {
		return err
	}
	if out.Len() > 0 {
		glog.V(1).Infof("volume tier move detection: %s", out.String())
	}
	slices.Sort(vids)

	hasMore := false
	if maxResults := int(request.MaxResults); maxResults > 0 && len(vids) > maxResults {
		hasMore = true
		vids = vids[:maxResults]
	}

	facts := volumeFacts(volumeList.TopologyInfo)
	proposals := make([]*plugin_pb.JobProposal, 0, len(vids))
	for _, vid := range vids {
		proposals = append(proposals, buildProposal(vid, facts[uint32(vid)], cfg))
	}

	summary := fmt.Sprintf("TIER MOVE: %d volume(s) to move from %s to %s", len(proposals), cfg.selection.FromDiskType.ReadableString(), cfg.options.ToDiskType.ReadableString())
	if readCheck := lastLineWith(out.String(), "had no client reads"); readCheck != "" {
		summary += "; " + readCheck
	}
	if err := sender.SendActivity(pluginworker.BuildDetectorActivity("decision_summary", summary, map[string]*plugin_pb.ConfigValue{
		"selected_volumes": {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: int64(len(proposals))}},
	})); err != nil {
		return err
	}

	if err := sender.SendProposals(&plugin_pb.DetectionProposals{
		JobType:   jobType,
		Proposals: proposals,
		HasMore:   hasMore,
	}); err != nil {
		return err
	}
	return sender.SendComplete(&plugin_pb.DetectionComplete{
		JobType:        jobType,
		Success:        true,
		TotalProposals: int32(len(proposals)),
	})
}

func (h *TierMoveHandler) Execute(ctx context.Context, request *plugin_pb.ExecuteJobRequest, sender pluginworker.ExecutionSender) error {
	if request == nil || request.Job == nil {
		return fmt.Errorf("execute request/job is nil")
	}
	if sender == nil {
		return fmt.Errorf("execution sender is nil")
	}
	if request.Job.JobType != "" && request.Job.JobType != jobType {
		return fmt.Errorf("job type %q is not handled by volume tier move worker", request.Job.JobType)
	}
	vid := needle.VolumeId(pluginworker.ReadUint32Config(request.Job.Parameters, "volume_id", 0))
	if vid == 0 {
		return fmt.Errorf("missing volume_id in job parameters")
	}
	cfg, err := deriveConfig(request.GetAdminConfigValues(), request.GetWorkerConfigValues())
	if err != nil {
		return err
	}
	progress := func(state plugin_pb.JobState, percent float64, stage, message string) error {
		return sender.SendProgress(&plugin_pb.JobProgressUpdate{
			JobId:           request.Job.JobId,
			JobType:         request.Job.JobType,
			State:           state,
			ProgressPercent: percent,
			Stage:           stage,
			Message:         message,
			Activities:      []*plugin_pb.ActivityEvent{pluginworker.BuildExecutorActivity(stage, message)},
		})
	}
	fail := func(err error) error {
		_ = progress(plugin_pb.JobState_JOB_STATE_FAILED, 100, "failed", err.Error())
		return err
	}
	if err := progress(plugin_pb.JobState_JOB_STATE_ASSIGNED, 0, "assigned", "tier move job accepted"); err != nil {
		return err
	}

	// The volume may have changed since detection: picked again, it still
	// qualifies, read check included, and the moves start from this topology.
	volumeList, err := fetchVolumeList(ctx, request.GetClusterContext(), h.grpcDialOption)
	if err != nil {
		return fail(err)
	}
	var out bytes.Buffer
	selection := cfg.selection
	selection.VolumeIds = []needle.VolumeId{vid}
	picked, err := shell.SelectVolumesForTierMove(ctx, &out, volumeList.TopologyInfo, volumeList.VolumeSizeLimitMb, h.grpcDialOption, selection)
	if err != nil {
		return fail(err)
	}
	from, to := cfg.selection.FromDiskType.ReadableString(), cfg.options.ToDiskType.ReadableString()
	if !slices.Contains(picked, vid) {
		if err := unfinishedMove(volumeList.TopologyInfo, vid, cfg); err != nil {
			return fail(err)
		}
		summary := fmt.Sprintf("volume %d no longer qualifies to move from %s to %s; left in place", vid, from, to)
		if reason := lastLineWith(out.String(), "stays:"); reason != "" {
			summary += ": " + reason
		}
		return completed(request, sender, vid, summary)
	}

	commandEnv, cancel, err := pluginworker.NewShellCommandEnv(ctx, request.GetClusterContext(), h.grpcDialOption)
	if err != nil {
		return fail(err)
	}
	defer cancel()
	if err := waitForLocations(ctx, commandEnv, vid, volumeFacts(volumeList.TopologyInfo)[uint32(vid)].replicas); err != nil {
		return fail(err)
	}
	if err := progress(plugin_pb.JobState_JOB_STATE_RUNNING, 10, "moving", fmt.Sprintf("moving volume %d from %s to %s", vid, from, to)); err != nil {
		return err
	}
	moved, err := shell.MoveVolumesToTier(ctx, commandEnv, &out, volumeList.TopologyInfo, picked, cfg.options)
	if err == nil && !slices.Contains(moved, vid) {
		err = fmt.Errorf("volume %d was not moved: %s", vid, strings.TrimSpace(lastLines(out.String(), 5)))
	}
	if err != nil {
		return fail(err)
	}
	return completed(request, sender, vid, fmt.Sprintf("moved volume %d from %s to %s", vid, from, to))
}

func completed(request *plugin_pb.ExecuteJobRequest, sender pluginworker.ExecutionSender, vid needle.VolumeId, summary string) error {
	return sender.SendCompleted(&plugin_pb.JobCompleted{
		JobId:   request.Job.JobId,
		JobType: request.Job.JobType,
		Success: true,
		Result: &plugin_pb.JobResult{
			Summary: summary,
			OutputValues: map[string]*plugin_pb.ConfigValue{
				"volume_id": {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: int64(vid)}},
			},
		},
		Activities: []*plugin_pb.ActivityEvent{pluginworker.BuildExecutorActivity("completed", summary)},
	})
}

// waitForLocations waits for the master client to list all the volume's
// replicas: volume.tier.move moves a volume only while the master client lists
// the replicas the topology does, and a new master client learns them one
// volume server at a time.
func waitForLocations(ctx context.Context, commandEnv *shell.CommandEnv, vid needle.VolumeId, replicas int) error {
	ctx, cancel := context.WithTimeout(ctx, locationsWait)
	defer cancel()
	commandEnv.MasterClient.WaitUntilConnected(ctx)
	for {
		if locations, found := commandEnv.MasterClient.GetLocationsClone(uint32(vid)); found && len(locations) >= replicas {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("master client did not list the %d replicas of volume %d within %v", replicas, vid, locationsWait)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func fetchVolumeList(ctx context.Context, clusterContext *plugin_pb.ClusterContext, grpcDialOption grpc.DialOption) (*master_pb.VolumeListResponse, error) {
	if clusterContext == nil || len(clusterContext.MasterGrpcAddresses) == 0 {
		return nil, fmt.Errorf("no master addresses in the cluster context")
	}
	var lastErr error
	for _, master := range clusterContext.MasterGrpcAddresses {
		response, err := pluginworker.FetchVolumeList(ctx, master, grpcDialOption)
		if err == nil && response.GetTopologyInfo() == nil {
			err = fmt.Errorf("volume list from %s has no topology", master)
		}
		if err == nil {
			return response, nil
		}
		lastErr = err
	}
	return nil, fmt.Errorf("read the volume list from the masters: %w", lastErr)
}

// volumeFact is what a job needs to know about a volume from the topology.
type volumeFact struct {
	collection string
	size       uint64 // of the largest replica
	replicas   int    // volume servers holding it
	copies     int    // copies its replication asks for
}

func volumeFacts(topologyInfo *master_pb.TopologyInfo) map[uint32]volumeFact {
	facts := make(map[uint32]volumeFact)
	for _, dc := range topologyInfo.GetDataCenterInfos() {
		for _, rack := range dc.GetRackInfos() {
			for _, node := range rack.GetDataNodeInfos() {
				for _, disk := range node.GetDiskInfos() {
					for _, volume := range disk.GetVolumeInfos() {
						fact := facts[volume.Id]
						fact.collection = volume.Collection
						fact.size = max(fact.size, volume.Size)
						fact.replicas++
						fact.copies = max(fact.copies, copyCount(volume.ReplicaPlacement))
						facts[volume.Id] = fact
					}
				}
			}
		}
	}
	return facts
}

// copyCount returns how many copies a replica placement byte asks for.
func copyCount(replicaPlacement uint32) int {
	rp, err := super_block.NewReplicaPlacementFromByte(byte(replicaPlacement))
	if err != nil {
		return 1
	}
	return rp.GetCopyCount()
}

// targetCopies returns how many copies the moved volume ends up with: what
// to_replication asks for, or what the volume's replication does.
func targetCopies(fact volumeFact, toReplication string) int {
	if toReplication != "" {
		if rp, err := super_block.NewReplicaPlacementFromString(toReplication); err == nil {
			return rp.GetCopyCount()
		}
	}
	return max(fact.copies, 1)
}

// estimatedRuntimeSeconds sizes a job's execution timeout: every copy the
// move makes, at the configured rate or at estimatedCopyRate, a read of every
// replica before that, which has no configured rate, and a few minutes for the
// rest of the move.
func estimatedRuntimeSeconds(fact volumeFact, options shell.TierMoveOptions) int64 {
	rate := options.IoBytePerSecond
	if rate <= 0 {
		rate = estimatedCopyRate
	}
	copies := max(fact.replicas, targetCopies(fact, options.ToReplication), 1)
	seconds := int64(fact.size)/rate*int64(copies) + 300
	if fact.replicas > 1 {
		seconds += int64(fact.size) / estimatedCopyRate * int64(fact.replicas)
	}
	return seconds
}

// unfinishedMove reports a volume that an earlier attempt moved to the target
// tier without all the copies it should have there: it has left the source
// tier, so picking it again cannot finish the move.
func unfinishedMove(topologyInfo *master_pb.TopologyInfo, vid needle.VolumeId, cfg tierMoveConfig) error {
	onSource, onTarget := 0, 0
	for _, dc := range topologyInfo.GetDataCenterInfos() {
		for _, rack := range dc.GetRackInfos() {
			for _, node := range rack.GetDataNodeInfos() {
				for _, disk := range node.GetDiskInfos() {
					for _, volume := range disk.GetVolumeInfos() {
						if volume.Id != uint32(vid) {
							continue
						}
						switch types.ToDiskType(volume.DiskType) {
						case cfg.selection.FromDiskType:
							onSource++
						case cfg.options.ToDiskType:
							onTarget++
						}
					}
				}
			}
		}
	}
	if onSource > 0 || onTarget == 0 {
		return nil
	}
	want := targetCopies(volumeFacts(topologyInfo)[uint32(vid)], cfg.options.ToReplication)
	if onTarget >= want {
		return nil
	}
	fix := "volume.fix.replication -apply adds the missing copies"
	if cfg.options.ToReplication != "" {
		// The copy left may still carry its old replication, which
		// volume.fix.replication would take as complete.
		fix = fmt.Sprintf("volume.configure.replication -volumeId=%d -replication=%s, then volume.fix.replication -apply, adds the missing copies", vid, cfg.options.ToReplication)
	}
	return fmt.Errorf("volume %d is on %s with %d of its %d copies: an earlier move did not finish its replication; %s",
		vid, cfg.options.ToDiskType.ReadableString(), onTarget, want, fix)
}

func buildProposal(vid needle.VolumeId, fact volumeFact, cfg tierMoveConfig) *plugin_pb.JobProposal {
	collection := fact.collection
	return &plugin_pb.JobProposal{
		ProposalId: fmt.Sprintf("%s-%d-%d", jobType, vid, time.Now().UnixNano()),
		DedupeKey:  fmt.Sprintf("%s:%d", jobType, vid),
		JobType:    jobType,
		Priority:   plugin_pb.JobPriority_JOB_PRIORITY_NORMAL,
		Summary:    fmt.Sprintf("Move volume %d from %s to %s", vid, cfg.selection.FromDiskType.ReadableString(), cfg.options.ToDiskType.ReadableString()),
		Parameters: map[string]*plugin_pb.ConfigValue{
			"volume_id":                 {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: int64(vid)}},
			"collection":                {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: collection}},
			"estimated_runtime_seconds": {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: estimatedRuntimeSeconds(fact, cfg.options)}},
		},
		Labels: map[string]string{
			"task_type":  jobType,
			"volume_id":  fmt.Sprintf("%d", vid),
			"collection": collection,
		},
	}
}

func lastLineWith(output, substring string) string {
	lines := strings.Split(strings.TrimSpace(output), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.Contains(lines[i], substring) {
			return strings.TrimSpace(lines[i])
		}
	}
	return ""
}

func lastLines(output string, n int) string {
	lines := strings.Split(strings.TrimSpace(output), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}
