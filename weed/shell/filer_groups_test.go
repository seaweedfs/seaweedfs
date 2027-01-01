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

// lateFilerMaster has a filer in the group g2, and one in the default group from late on.
type lateFilerMaster struct {
	fakeDiscoveryServer
	late          time.Time
	allGroupsHang bool
}

func (m *lateFilerMaster) ListClusterNodes(ctx context.Context, req *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	resp := &master_pb.ListClusterNodesResponse{}
	if req.AllFilerGroups {
		if m.allGroupsHang {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		resp.ClusterNodes = append(resp.ClusterNodes, &master_pb.ListClusterNodesResponse_ClusterNode{Address: "127.0.0.1:8802", FilerGroup: "g2"})
	}
	if time.Now().After(m.late) {
		resp.ClusterNodes = append(resp.ClusterNodes, &master_pb.ListClusterNodesResponse_ClusterNode{Address: "127.0.0.1:8801"})
	}
	return resp, nil
}

func TestFilerDiscoveryWaitsWhileOtherGroupsHaveFilers(t *testing.T) {
	wait := otherFilerGroupsWait
	otherFilerGroupsWait = 0
	t.Cleanup(func() { otherFilerGroupsWait = wait })
	master := &lateFilerMaster{late: time.Now().Add(2 * time.Second)}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 20*time.Second)
	defer cancel()
	if got := env.FilerAddress(); got != "127.0.0.1:8801" {
		t.Fatalf("discovered %q, want the filer that the shell's group gets later", got)
	}
}

func TestFilerDiscoveryGoesOnWhenTheOtherGroupsCannotBeListed(t *testing.T) {
	master := &lateFilerMaster{late: time.Now().Add(500 * time.Millisecond), allGroupsHang: true}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 20*time.Second)
	defer cancel()
	start := time.Now()
	if got := env.FilerAddress(); got != "127.0.0.1:8801" || time.Since(start) > 10*time.Second {
		t.Fatalf("discovered %q after %s, want the filer that registered during the wait", got, time.Since(start))
	}
}

func TestFilerGroupsHint(t *testing.T) {
	for _, tc := range []struct {
		groups []string
		want   string
	}{
		{[]string{"g1"}, "; start the shell with -filerGroup to use one of g1"},
		{[]string{"g1", ""}, "; start the shell with -filerGroup to use one of g1, or without it to use the default group"},
		{[]string{""}, "; start the shell without -filerGroup to use the default group"},
		{nil, ""},
	} {
		var nodes []*master_pb.ListClusterNodesResponse_ClusterNode
		for _, filerGroup := range tc.groups {
			nodes = append(nodes, &master_pb.ListClusterNodesResponse_ClusterNode{FilerGroup: filerGroup})
		}
		if hint := filerGroupsHint(nodes); hint != tc.want {
			t.Errorf("filers in %q: hint %q, want %q", tc.groups, hint, tc.want)
		}
	}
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
