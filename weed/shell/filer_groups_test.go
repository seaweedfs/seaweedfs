package shell

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

type filerGroupMaster struct {
	fakeDiscoveryServer
	topology *master_pb.TopologyInfo
	filers   map[string]string // by group
}

func (m *filerGroupMaster) VolumeList(context.Context, *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	return &master_pb.VolumeListResponse{TopologyInfo: m.topology}, nil
}

func (m *filerGroupMaster) ListClusterNodes(_ context.Context, req *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	resp := &master_pb.ListClusterNodesResponse{}
	if req.ClientType != cluster.FilerType {
		return resp, nil
	}
	for filerGroup, address := range m.filers {
		if req.AllFilerGroups || req.FilerGroup == filerGroup {
			resp.ClusterNodes = append(resp.ClusterNodes, &master_pb.ListClusterNodesResponse_ClusterNode{Address: address, FilerGroup: filerGroup})
		}
	}
	return resp, nil
}

func TestClusterPsListsEveryFilerGroup(t *testing.T) {
	filerOf := func() string {
		return string(startStubFiler(t, &stubFilerServer{entries: map[string]*filer_pb.Entry{}}).option.FilerAddress)
	}
	master := &filerGroupMaster{topology: &master_pb.TopologyInfo{}, filers: map[string]string{"g1": filerOf(), "g2": filerOf()}}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 3*time.Second)
	defer cancel()

	for filerGroup, want := range map[string]int{"": 2, "g1": 1} {
		*env.option.FilerGroup = filerGroup
		nodes, err := env.listClusterNodes(t.Context(), cluster.FilerType)
		if err != nil {
			t.Fatal(err)
		}
		if len(nodes) != want {
			t.Errorf("a shell of group %q lists %d filers, want %d", filerGroup, len(nodes), want)
		}
	}
	if hint := filerGroupsHint([]*master_pb.ListClusterNodesResponse_ClusterNode{{FilerGroup: "g2"}, {FilerGroup: "g1"}, {FilerGroup: "g1"}}); !strings.Contains(hint, "one of g1, g2") {
		t.Errorf("hint %q", hint)
	}
}
