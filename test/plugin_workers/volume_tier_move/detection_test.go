package volume_tier_move_test

import (
	"context"
	"slices"
	"testing"
	"time"

	pluginworkers "github.com/seaweedfs/seaweedfs/test/plugin_workers"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	pluginworker "github.com/seaweedfs/seaweedfs/weed/plugin/worker"
	"github.com/seaweedfs/seaweedfs/weed/worker/tasks/tier_move"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	fullAndQuiet    = uint32(101) // never read
	readYesterday   = uint32(102) // full and quiet, but read a day ago
	halfFull        = uint32(103)
	writtenRecently = uint32(104)
	onTargetTier    = uint32(105)
)

func TestTierMoveDetectionPicksFullQuietUnreadVolumes(t *testing.T) {
	for _, tc := range []struct {
		name         string
		readQuietFor time.Duration
		want         []uint32
	}{
		{"without the read check", 0, []uint32{fullAndQuiet, readYesterday}},
		{"with a 30 day read check", 30 * 24 * time.Hour, []uint32{fullAndQuiet}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			server := pluginworkers.NewVolumeServer(t, "")
			server.SetReadStats(fullAndQuiet, 0, now.Add(-40*24*time.Hour).Unix())
			server.SetReadStats(readYesterday, now.Add(-24*time.Hour).Unix(), now.Add(-40*24*time.Hour).Unix())
			master := pluginworkers.NewMasterServer(t, buildTierMoveVolumeListResponse(server.Address(), now))

			dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
			harness := pluginworkers.NewHarness(t, pluginworkers.HarnessConfig{
				WorkerOptions: pluginworker.WorkerOptions{GrpcDialOption: dialOption},
				Handlers:      []pluginworker.JobHandler{tier_move.NewTierMoveHandler(dialOption, 1)},
			})
			harness.WaitForJobType("volume_tier_move")
			require.NoError(t, harness.Plugin().SaveJobTypeConfig(&plugin_pb.PersistedJobTypeConfig{
				JobType: "volume_tier_move",
				AdminConfigValues: map[string]*plugin_pb.ConfigValue{
					"source_disk_type": {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: "hdd"}},
					"target_disk_type": {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: "cold"}},
				},
				WorkerConfigValues: map[string]*plugin_pb.ConfigValue{
					"read_quiet_for_seconds": {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: int64(tc.readQuietFor / time.Second)}},
				},
			}))

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			proposals, err := harness.Plugin().RunDetection(ctx, "volume_tier_move", &plugin_pb.ClusterContext{
				MasterGrpcAddresses: []string{master.Address()},
			}, 10)
			require.NoError(t, err)

			var got []uint32
			for _, proposal := range proposals {
				require.Equal(t, "volume_tier_move", proposal.JobType)
				got = append(got, uint32(proposal.Parameters["volume_id"].GetInt64Value()))
			}
			slices.Sort(got)
			require.Equal(t, tc.want, got)
		})
	}
}

func buildTierMoveVolumeListResponse(serverAddress string, now time.Time) *master_pb.VolumeListResponse {
	const volumeSizeLimitMB = 100
	full, half := uint64(97)<<20, uint64(50)<<20
	twoDaysAgo, anHourAgo := now.Add(-48*time.Hour).Unix(), now.Add(-time.Hour).Unix()
	volume := func(id uint32, size uint64, modifiedAt int64, diskType string) *master_pb.VolumeInformationMessage {
		return &master_pb.VolumeInformationMessage{Id: id, Collection: "logs", Size: size, ModifiedAtSecond: modifiedAt, DiskType: diskType}
	}
	node := &master_pb.DataNodeInfo{
		Id:      serverAddress,
		Address: serverAddress,
		DiskInfos: map[string]*master_pb.DiskInfo{
			"hdd": {MaxVolumeCount: 100, VolumeInfos: []*master_pb.VolumeInformationMessage{
				volume(fullAndQuiet, full, twoDaysAgo, "hdd"),
				volume(readYesterday, full, twoDaysAgo, "hdd"),
				volume(halfFull, half, twoDaysAgo, "hdd"),
				volume(writtenRecently, full, anHourAgo, "hdd"),
			}},
			"cold": {MaxVolumeCount: 100, VolumeInfos: []*master_pb.VolumeInformationMessage{
				volume(onTargetTier, full, twoDaysAgo, "cold"),
			}},
		},
	}
	return &master_pb.VolumeListResponse{
		VolumeSizeLimitMb: volumeSizeLimitMB,
		TopologyInfo: &master_pb.TopologyInfo{
			DataCenterInfos: []*master_pb.DataCenterInfo{{
				Id:        "dc-1",
				RackInfos: []*master_pb.RackInfo{{Id: "rack-1", DataNodeInfos: []*master_pb.DataNodeInfo{node}}},
			}},
		},
	}
}
