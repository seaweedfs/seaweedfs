package weed_server

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/topology"
	"github.com/stretchr/testify/require"
)

func TestHeartbeatWithAStalledDiskSendsAssignsElsewhere(t *testing.T) {
	ms := newLeaderMaster()
	ctx, cancel := context.WithCancel(context.Background())
	heartbeats := make(chan *master_pb.Heartbeat, 1)
	done := make(chan error, 1)
	go func() { done <- ms.SendHeartbeat(&silentHeartbeatStream{ctx: ctx, heartbeats: heartbeats}) }()
	defer func() { cancel(); <-done }()
	heartbeats <- &master_pb.Heartbeat{
		Ip: "10.0.0.1", Port: 8080, DataCenter: "dc", Rack: "rack", LocationUuids: []string{"a", "b"},
		MaxVolumeCounts: map[string]uint32{"": 10},
		Volumes:         []*master_pb.VolumeInformationMessage{{Id: 1, Version: 3, DiskId: 0}, {Id: 2, Version: 3, DiskId: 1}},
		DiskTags:        []*master_pb.DiskTag{{DiskId: 0, WriteStalled: true}, {DiskId: 1}},
	}
	rp, err := super_block.NewReplicaPlacementFromString("000")
	require.NoError(t, err)
	vl := ms.Topo.GetVolumeLayout("", rp, needle.EMPTY_TTL, types.HardDriveType)
	require.Eventually(t, func() bool { writable, _ := vl.GetWritableVolumeCount(); return writable == 2 }, 5*time.Second, time.Millisecond)
	for range 50 {
		vid, _, _, _, err := vl.PickForWrite(1, &topology.VolumeGrowOption{})
		require.NoError(t, err)
		require.EqualValues(t, 2, vid)
	}
}
