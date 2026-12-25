package shell

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

type volumeMoveTestMaster struct {
	fakeDiscoveryServer
	nodes []*master_pb.DataNodeInfo
}

func (m *volumeMoveTestMaster) VolumeList(context.Context, *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	return &master_pb.VolumeListResponse{TopologyInfo: &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		RackInfos: []*master_pb.RackInfo{{DataNodeInfos: m.nodes}},
	}}}}, nil
}

func TestVolumeMoveRefusesATargetThatHoldsTheVolume(t *testing.T) {
	// nothing listens on these ports, so a move that starts fails to dial
	holding := func(id string) *master_pb.DataNodeInfo {
		return &master_pb.DataNodeInfo{Id: id, DiskInfos: map[string]*master_pb.DiskInfo{
			"": {VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: 7}}},
		}}
	}
	master := startFakeDiscoveryMaster(t, &volumeMoveTestMaster{nodes: []*master_pb.DataNodeInfo{holding("127.0.0.1:1"), holding("127.0.0.1:2")}})
	commandEnv, cancel := discoveryEnv(master, 10*time.Second)
	defer cancel()
	commandEnv.noLock = true

	move := func(target, volumeId string) error {
		return (&commandVolumeMove{}).Do([]string{"-source", "127.0.0.1:1", "-target", target, "-volumeId", volumeId, "-timeout", "5s"}, commandEnv, io.Discard)
	}
	for _, target := range []string{"127.0.0.1:2", "127.0.0.1:2.10002"} {
		if err := move(target, "7"); err == nil || !strings.Contains(err.Error(), "already has a copy on "+target) {
			t.Errorf("move onto %s: %v, want a refusal", target, err)
		}
	}
	if err := move("127.0.0.1:2", "8"); err == nil || strings.Contains(err.Error(), "already has a copy") {
		t.Errorf("move of a volume the target lacks: %v, want it to start", err)
	}
}
