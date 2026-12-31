package tier_move

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/seaweedfs/seaweedfs/weed/shell"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func stringValue(s string) *plugin_pb.ConfigValue {
	return &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_StringValue{StringValue: s}}
}

func int64Value(v int64) *plugin_pb.ConfigValue {
	return &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: v}}
}

func TestDeriveConfigNeedsTwoDifferentDiskTypes(t *testing.T) {
	for name, admin := range map[string]map[string]*plugin_pb.ConfigValue{
		"neither":        {},
		"no target":      {"source_disk_type": stringValue("hdd")},
		"same disk type": {"source_disk_type": stringValue("HDD"), "target_disk_type": stringValue("hdd")},
	} {
		if _, err := deriveConfig(admin, nil); err == nil {
			t.Errorf("%s: deriveConfig accepted %v", name, admin)
		}
	}
	admin := map[string]*plugin_pb.ConfigValue{"source_disk_type": stringValue("hdd"), "target_disk_type": stringValue("cold")}
	if _, err := deriveConfig(admin, map[string]*plugin_pb.ConfigValue{"to_replication": stringValue("01x")}); err == nil {
		t.Errorf("deriveConfig accepted to_replication 01x")
	}
}

func TestDeriveConfigRefusesValuesOutOfRange(t *testing.T) {
	admin := map[string]*plugin_pb.ConfigValue{"source_disk_type": stringValue("hdd"), "target_disk_type": stringValue("cold")}
	for name, worker := range map[string]map[string]*plugin_pb.ConfigValue{
		"read quiet past a Duration": {"read_quiet_for_seconds": int64Value(10000000000)},
		"quiet negative":             {"quiet_for_seconds": int64Value(-1)},
		"fullness above 1":           {"fullness_ratio": {Kind: &plugin_pb.ConfigValue_DoubleValue{DoubleValue: 1.5}}},
		"rate negative":              {"io_byte_per_second": int64Value(-1)},
	} {
		if _, err := deriveConfig(admin, worker); err == nil {
			t.Errorf("%s: deriveConfig accepted %v", name, worker)
		}
	}
	cfg, err := deriveConfig(admin, map[string]*plugin_pb.ConfigValue{"read_quiet_for_seconds": int64Value(maxSeconds)})
	if err != nil || cfg.selection.ReadQuietFor <= 0 {
		t.Errorf("read_quiet_for_seconds at the limit: err %v, ReadQuietFor %v", err, cfg.selection.ReadQuietFor)
	}
}

func TestDeriveConfigMapsTheCommandFlags(t *testing.T) {
	cfg, err := deriveConfig(map[string]*plugin_pb.ConfigValue{
		"source_disk_type":  stringValue("hdd"),
		"target_disk_type":  stringValue("cold"),
		"collection_filter": stringValue("logs-*"),
	}, map[string]*plugin_pb.ConfigValue{
		"fullness_ratio":         {Kind: &plugin_pb.ConfigValue_DoubleValue{DoubleValue: 0.9}},
		"read_quiet_for_seconds": int64Value(30 * 24 * 3600),
		"to_replication":         stringValue("010"),
		"io_byte_per_second":     int64Value(100 << 20),
	})
	if err != nil {
		t.Fatalf("deriveConfig: %v", err)
	}
	sel, opts := cfg.selection, cfg.options
	if sel.FromDiskType != types.HardDriveType || sel.CollectionPattern != "logs-*" || sel.FullPercent != 90 ||
		sel.QuietFor != 24*time.Hour || sel.ReadQuietFor != 720*time.Hour {
		t.Errorf("selection = %+v", sel)
	}
	if opts.ToDiskType != types.ToDiskType("cold") || opts.ToReplication != "010" || opts.IoBytePerSecond != 100<<20 || !opts.Apply {
		t.Errorf("options = %+v", opts)
	}
}

type recordingDetectionSender struct {
	proposals  []*plugin_pb.DetectionProposals
	complete   *plugin_pb.DetectionComplete
	activities []*plugin_pb.ActivityEvent
}

func (s *recordingDetectionSender) SendProposals(p *plugin_pb.DetectionProposals) error {
	s.proposals = append(s.proposals, p)
	return nil
}

func (s *recordingDetectionSender) SendComplete(c *plugin_pb.DetectionComplete) error {
	s.complete = c
	return nil
}

func (s *recordingDetectionSender) SendActivity(a *plugin_pb.ActivityEvent) error {
	s.activities = append(s.activities, a)
	return nil
}

func TestDetectWithoutDiskTypesProposesNothing(t *testing.T) {
	sender := &recordingDetectionSender{}
	err := NewTierMoveHandler(nil, 0).Detect(context.Background(), &plugin_pb.RunDetectionRequest{
		JobType:        jobType,
		ClusterContext: &plugin_pb.ClusterContext{MasterGrpcAddresses: []string{"127.0.0.1:1"}},
	}, sender)
	if err != nil {
		t.Fatalf("Detect: %v", err)
	}
	if len(sender.proposals) != 0 {
		t.Errorf("proposals sent without disk types: %v", sender.proposals)
	}
	if sender.complete == nil || !sender.complete.Success || sender.complete.TotalProposals != 0 {
		t.Errorf("detection complete = %v, want success with no proposals", sender.complete)
	}
	if len(sender.activities) != 1 || !strings.Contains(sender.activities[0].GetMessage(), "not both set") {
		t.Errorf("activities = %v, want one saying the disk types are not set", sender.activities)
	}
}

func TestBuildProposalNamesTheVolume(t *testing.T) {
	cfg, err := deriveConfig(map[string]*plugin_pb.ConfigValue{"source_disk_type": stringValue("ssd"), "target_disk_type": stringValue("hdd")}, nil)
	if err != nil {
		t.Fatalf("deriveConfig: %v", err)
	}
	proposal := buildProposal(7, volumeFact{collection: "logs", size: 300 << 20, replicas: 2}, cfg)
	if proposal.DedupeKey != "volume_tier_move:7" || proposal.JobType != jobType {
		t.Errorf("proposal = %+v", proposal)
	}
	if proposal.Parameters["volume_id"].GetInt64Value() != 7 || proposal.Parameters["collection"].GetStringValue() != "logs" {
		t.Errorf("parameters = %v", proposal.Parameters)
	}
	// two reads and two copies of 300 MiB at the default 20 MiB/s, and five minutes more
	if got := proposal.Parameters["estimated_runtime_seconds"].GetInt64Value(); got != 360 {
		t.Errorf("estimated_runtime_seconds = %d, want 360", got)
	}
	if proposal.Summary != "Move volume 7 from ssd to hdd" {
		t.Errorf("summary = %q", proposal.Summary)
	}
}

type discardExecutionSender struct{}

func (discardExecutionSender) SendProgress(*plugin_pb.JobProgressUpdate) error { return nil }
func (discardExecutionSender) SendCompleted(*plugin_pb.JobCompleted) error     { return nil }

func TestExecuteNeedsAVolume(t *testing.T) {
	err := NewTierMoveHandler(nil, 0).Execute(context.Background(), &plugin_pb.ExecuteJobRequest{
		Job: &plugin_pb.JobSpec{JobId: "j1", JobType: jobType},
	}, discardExecutionSender{})
	if err == nil || !strings.Contains(err.Error(), "volume_id") {
		t.Fatalf("Execute without a volume_id: err = %v, want one naming volume_id", err)
	}
}

func TestVolumeFactsCountReplicasAndKeepTheLargest(t *testing.T) {
	node := func(volumes ...*master_pb.VolumeInformationMessage) *master_pb.DataNodeInfo {
		return &master_pb.DataNodeInfo{DiskInfos: map[string]*master_pb.DiskInfo{"hdd": {VolumeInfos: volumes}}}
	}
	volume := func(id uint32, size uint64) *master_pb.VolumeInformationMessage {
		return &master_pb.VolumeInformationMessage{Id: id, Collection: "logs", Size: size, ReplicaPlacement: 10} // 010
	}
	topology := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		RackInfos: []*master_pb.RackInfo{
			{DataNodeInfos: []*master_pb.DataNodeInfo{node(volume(7, 100), volume(8, 5)), node(volume(7, 120))}},
			{DataNodeInfos: []*master_pb.DataNodeInfo{node(volume(7, 110))}},
		},
	}}}
	facts := volumeFacts(topology)
	if got, want := facts[7], (volumeFact{collection: "logs", size: 120, replicas: 3, copies: 2}); got != want {
		t.Errorf("facts[7] = %+v, want %+v", got, want)
	}
	if got := facts[9]; got.replicas != 0 {
		t.Errorf("facts[9] = %+v, want no replicas", got)
	}
}

func TestEstimatedRuntimeCountsTheCopiesTheMoveMakes(t *testing.T) {
	const gib, mib = int64(1) << 30, int64(1) << 20
	single := volumeFact{size: uint64(30 * gib), replicas: 1, copies: 1}
	for name, tc := range map[string]struct {
		fact    volumeFact
		options shell.TierMoveOptions
		want    int64
	}{
		"to_replication 002 adds two copies": {single, shell.TierMoveOptions{IoBytePerSecond: 10 * mib, ToReplication: "002"}, 3*3072 + 300},
		"same replication":                   {single, shell.TierMoveOptions{IoBytePerSecond: 10 * mib}, 3072 + 300},
		"two replicas at the default rate":   {volumeFact{size: uint64(30 * gib), replicas: 2, copies: 2}, shell.TierMoveOptions{}, 2*1536 + 2*1536 + 300},
		"the reads have no configured rate":  {volumeFact{size: uint64(30 * gib), replicas: 2, copies: 2}, shell.TierMoveOptions{IoBytePerSecond: 10 * mib}, 2*1536 + 2*3072 + 300},
	} {
		if got := estimatedRuntimeSeconds(tc.fact, tc.options); got != tc.want {
			t.Errorf("%s: estimatedRuntimeSeconds = %d, want %d", name, got, tc.want)
		}
	}
}

func TestUnfinishedMoveFailsAVolumeShortOfCopiesOnTheTarget(t *testing.T) {
	replica := func(id uint32, diskType string, placement uint32) *master_pb.DataNodeInfo {
		return &master_pb.DataNodeInfo{DiskInfos: map[string]*master_pb.DiskInfo{diskType: {VolumeInfos: []*master_pb.VolumeInformationMessage{
			{Id: id, DiskType: diskType, ReplicaPlacement: placement},
		}}}}
	}
	topology := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{RackInfos: []*master_pb.RackInfo{{DataNodeInfos: []*master_pb.DataNodeInfo{
		replica(1, "ssd", 10),                        // moved, one of two copies
		replica(2, "ssd", 10), replica(2, "ssd", 10), // moved, both copies
		replica(3, "hdd", 10), replica(3, "ssd", 10), // half moved: picking it again completes it
		replica(4, "ssd", 0), // moved, its one copy
	}}}}}}
	cfg, err := deriveConfig(map[string]*plugin_pb.ConfigValue{"source_disk_type": stringValue("hdd"), "target_disk_type": stringValue("ssd")}, nil)
	if err != nil {
		t.Fatalf("deriveConfig: %v", err)
	}
	for vid, unfinished := range map[needle.VolumeId]bool{1: true, 2: false, 3: false, 4: false} {
		if err := unfinishedMove(topology, vid, cfg); (err != nil) != unfinished {
			t.Errorf("volume %d: unfinishedMove = %v, want unfinished %v", vid, err, unfinished)
		}
	}
	if err := unfinishedMove(topology, 1, cfg); err == nil || !strings.Contains(err.Error(), "volume.fix.replication -apply adds") {
		t.Errorf("volume 1: unfinishedMove = %v, want it to point at volume.fix.replication", err)
	}
	cfg.options.ToReplication = "010"
	err = unfinishedMove(topology, 4, cfg)
	if err == nil {
		t.Fatalf("volume 4 with to_replication 010: unfinishedMove found nothing missing")
	}
	// the copy left may still carry replication 000, which volume.fix.replication takes as complete
	if !strings.Contains(err.Error(), "volume.configure.replication -volumeId=4 -replication=010, then volume.fix.replication -apply,") {
		t.Errorf("volume 4: unfinishedMove = %v, want it to configure the replication first", err)
	}
}
