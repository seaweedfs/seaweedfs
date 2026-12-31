package shell

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func TestMissingFilerGroup(t *testing.T) {
	type answer struct {
		filerGroup string
		missing    bool
	}
	for _, tc := range []struct {
		running map[string]bool
		want    map[string]answer
	}{
		{map[string]bool{"": true, "team_a": true}, map[string]answer{
			"": {}, "_meta": {}, "photos": {}, "team_a_photos": {"team_a", false}, "team_b_photos": {"team_b", true}, "gone_photos": {"gone", true},
			"team_a__meta": {"team_a", false}, "team_b__meta": {"team_b", true},
		}},
		{map[string]bool{"team_a": true}, map[string]answer{
			"": {}, "_meta": {"", true}, "_other": {}, "photos": {"", true}, "team_a_photos": {"team_a", false},
		}},
	} {
		for collection, want := range tc.want {
			if filerGroup, missing := missingFilerGroup(collection, tc.running); (answer{filerGroup, missing}) != want {
				t.Errorf("collection %q with %v: got %q %v, want %v", collection, tc.running, filerGroup, missing, want)
			}
		}
	}
}

// A shell given a filer by its address works on the group of that filer, which
// must not pass for the default group.
func TestFilerGroupEnvsAskTheFilerForItsGroup(t *testing.T) {
	g1 := string(startStubFiler(t, &stubFilerServer{filerGroup: "g1", entries: map[string]*filer_pb.Entry{}}).option.FilerAddress)
	master := &filerGroupMaster{topology: &master_pb.TopologyInfo{}, filers: map[string]string{"g1": g1}}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 3*time.Second)
	defer cancel()
	env.option.FilerAddress = pb.ServerAddress(g1)

	envs, err := env.filerGroupEnvs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(envs) != 1 || envs[0].FilerGroup() != "g1" {
		t.Errorf("want one environment, of g1, got %d, the first of %q", len(envs), envs[0].FilerGroup())
	}
}

// An older master lists the filers of one group alone, without its name. The
// files of the others would pass for orphans.
func TestVolumeFsckRefusesAnOlderMaster(t *testing.T) {
	filerOf := func(filerGroup string) string {
		return string(startStubFiler(t, &stubFilerServer{filerGroup: filerGroup, entries: map[string]*filer_pb.Entry{}}).option.FilerAddress)
	}
	master := &filerGroupMaster{topology: &master_pb.TopologyInfo{}, filers: map[string]string{"": filerOf(""), "g1": filerOf("g1")}, old: true}
	master.leader = startFakeDiscoveryMaster(t, master)
	for filerGroup, address := range master.filers {
		for _, filerAddress := range []string{"", address} {
			env, cancel := discoveryEnv(master.leader, 3*time.Second)
			defer cancel()
			env.SetNoLock(true)
			*env.option.FilerGroup = filerGroup
			env.option.FilerAddress = pb.ServerAddress(filerAddress)

			var output bytes.Buffer
			err := (&commandVolumeFsck{}).Do([]string{"-reallyDeleteFromVolume"}, env, &output)
			if err == nil || !strings.Contains(err.Error(), "older version") {
				t.Errorf("shell of group %q with filer %q: %v\n%s", filerGroup, filerAddress, err, output.String())
			}
		}
	}
}

type filerGroupMaster struct {
	fakeDiscoveryServer
	topology *master_pb.TopologyInfo
	filers   map[string]string // by group
	old      bool              // does not know all_filer_groups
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
		if m.old {
			if req.FilerGroup == filerGroup {
				resp.ClusterNodes = append(resp.ClusterNodes, &master_pb.ListClusterNodesResponse_ClusterNode{Address: address})
			}
			continue
		}
		if req.AllFilerGroups || req.FilerGroup == filerGroup {
			resp.ClusterNodes = append(resp.ClusterNodes, &master_pb.ListClusterNodesResponse_ClusterNode{Address: address, FilerGroup: filerGroup})
		}
	}
	return resp, nil
}

// The volumes are shared: a chunk that a file of another filer group refers to
// is no orphan, whichever group the shell was started for.
func TestVolumeFsckReadsEveryFilerGroup(t *testing.T) {
	var ecx []byte
	for _, key := range []types.NeedleId{1, 2, 3} {
		ecx = append(ecx, needle_map.ToBytes(key, types.ToOffset(int64(key)*8), 10)...)
	}
	fileWithChunk := func(filerGroup string, fileKey uint64) string {
		return string(startStubFiler(t, &stubFilerServer{filerGroup: filerGroup, entries: map[string]*filer_pb.Entry{
			"/file": {Attributes: &filer_pb.FuseAttributes{}, Chunks: []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: fileKey}, Size: 10}}},
		}}).option.FilerAddress)
	}
	node := startConfigureReplicationTestVolumeServer(t, &fsckEcTestVolumeServer{ecx: ecx})
	node.DiskInfos[""].EcShardInfos = []*master_pb.VolumeEcShardInformationMessage{{Id: 7}}
	_, topology := configureReplicationTestEnv(node)
	master := &filerGroupMaster{topology: topology, filers: map[string]string{"g1": fileWithChunk("g1", 1), "g2": fileWithChunk("g2", 2)}}
	master.leader = startFakeDiscoveryMaster(t, master)

	for _, filerGroup := range []string{"g1", "g2"} {
		env, cancel := discoveryEnv(master.leader, 3*time.Second)
		defer cancel()
		env.SetNoLock(true)
		*env.option.FilerGroup = filerGroup

		var output bytes.Buffer
		if err := (&commandVolumeFsck{}).Do(nil, env, &output); err != nil {
			t.Fatalf("shell of %s: %v\n%s", filerGroup, err, output.String())
		}
		if got := output.String(); !strings.Contains(got, "entries:3\torphan:1\t") {
			t.Errorf("shell of %s: want needle 3 alone as orphan:\n%s", filerGroup, got)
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
