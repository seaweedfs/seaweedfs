package shell

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func TestRunsPerFilerGroup(t *testing.T) {
	for line, want := range map[string]bool{
		"s3.clean.uploads -timeAgo=24h":                                         true,
		"s3.bucket.quota.enforce -apply":                                        true,
		"fs.log.purge":                                                          true,
		"mq.balance":                                                            true,
		"volume.balance -force":                                                 false,
		"ec.encode -fullPercent=95":                                             false,
		"volume.fsck -reallyDeleteFromVolume":                                   false,
		"volume.fsck -findMissingChunksInFiler":                                 true,
		"volume.fsck --findMissingChunksInFiler=true":                           true,
		"volume.fsck -findMissingChunksInFiler=false":                           false,
		"volume.fsck -findMissingChunksInFiler=0":                               false,
		"volume.fsck -findMissingChunksInFiler=false -findMissingChunksInFiler": true,
		"s3.bucket.names":                                                       false,
		"s3.bucket.trim -name=b -keepNewestMB=10":                               true,
		"fs.group.rename -to=g2 -apply":                                         false,
		"cluster.ps":                                                            false,
	} {
		words := strings.Fields(line)
		if got := RunsPerFilerGroup(words[0], words[1:]); got != want {
			t.Errorf("%s: %v, want %v", line, got, want)
		}
	}
}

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
	second   map[string]string // another filer of the group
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
	for filerGroup, address := range m.second {
		if !m.old && (req.AllFilerGroups || req.FilerGroup == filerGroup) {
			resp.ClusterNodes = append(resp.ClusterNodes, &master_pb.ListClusterNodesResponse_ClusterNode{Address: address, FilerGroup: filerGroup})
		}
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

// topologyOfVolumeWithThreeNeedles has volume 7 with the needles 1, 2 and 3.
func topologyOfVolumeWithThreeNeedles(t *testing.T) *master_pb.TopologyInfo {
	var ecx []byte
	for _, key := range []types.NeedleId{1, 2, 3} {
		ecx = append(ecx, needle_map.ToBytes(key, types.ToOffset(int64(key)*8), 10)...)
	}
	node := startConfigureReplicationTestVolumeServer(t, &fsckEcTestVolumeServer{ecx: ecx})
	node.DiskInfos[""].EcShardInfos = []*master_pb.VolumeEcShardInformationMessage{{Id: 7}}
	_, topology := configureReplicationTestEnv(node)
	return topology
}

// Filers of a group with a store each keep metadata logs of their own. Those
// with the same signature share the default store, but not always that of the logs.
func TestVolumeFsckReadsTheLogsOfEveryFiler(t *testing.T) {
	topology := topologyOfVolumeWithThreeNeedles(t)
	fileWithChunk := func(fileKey uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}, Chunks: []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: fileKey}, Size: 10}}}
	}
	for _, tc := range []struct {
		signature int32
		firstLog  uint64
		want      string
	}{
		{2, 3, "entries:3\torphan:0\t"},
		{1, 3, "entries:3\torphan:0\t"},
		{1, 2, "entries:3\torphan:1\t"}, // the same logs, counted once
	} {
		first := string(startStubFiler(t, &stubFilerServer{signature: 1, entries: map[string]*filer_pb.Entry{
			"/topics":                   {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			"/topics/.system":           {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			filer.SystemLogDir:          {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			"/file":                     fileWithChunk(1),
			filer.SystemLogDir + "/log": fileWithChunk(tc.firstLog),
		}}).option.FilerAddress)
		second := string(startStubFiler(t, &stubFilerServer{signature: tc.signature, entries: map[string]*filer_pb.Entry{
			filer.SystemLogDir + "/log": fileWithChunk(2),
		}}).option.FilerAddress)
		master := &filerGroupMaster{topology: topology, filers: map[string]string{"": first}, second: map[string]string{"": second}}
		master.leader = startFakeDiscoveryMaster(t, master)
		env, cancel := discoveryEnv(master.leader, 3*time.Second)
		defer cancel()
		env.SetNoLock(true)
		env.option.FilerAddress = pb.ServerAddress(first)

		var output bytes.Buffer
		if err := (&commandVolumeFsck{}).Do(nil, env, &output); err != nil {
			t.Fatalf("signature %d: %v\n%s", tc.signature, err, output.String())
		}
		if got := output.String(); !strings.Contains(got, tc.want) {
			t.Errorf("signature %d: want %q in\n%s", tc.signature, tc.want, got)
		}
	}
}

// The volumes are shared: a chunk that a file of another filer group refers to
// is no orphan, whichever group the shell was started for.
func TestVolumeFsckReadsEveryFilerGroup(t *testing.T) {
	fileWithChunk := func(filerGroup string, fileKey uint64) string {
		return string(startStubFiler(t, &stubFilerServer{filerGroup: filerGroup, entries: map[string]*filer_pb.Entry{
			"/file": {Attributes: &filer_pb.FuseAttributes{}, Chunks: []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: fileKey}, Size: 10}}},
		}}).option.FilerAddress)
	}
	master := &filerGroupMaster{topology: topologyOfVolumeWithThreeNeedles(t), filers: map[string]string{"g1": fileWithChunk("g1", 1), "g2": fileWithChunk("g2", 2)}}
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

func TestOutputFileOfFilerGroups(t *testing.T) {
	dir := t.TempDir()
	name := filepath.Join(dir, "backup.meta.gz")
	group := "west"
	shell := &CommandEnv{option: &ShellOptions{FilerGroup: &group}}
	for got, want := range map[string]string{
		shell.outputFile(name):                                 name,
		shell.ForFilerGroup("", "").outputFile(name):           name,
		shell.ForFilerGroup("east", "").outputFile(name):       filepath.Join(dir, "east_backup.meta.gz"),
		shell.ForFilerGroup("a/b", "").outputFile(name):        filepath.Join(dir, "a%2Fb_backup.meta.gz"),
		shell.ForFilerGroup("east", "").outputFile(""):         "",
		shell.ForFilerGroup("east", "").outputFile(os.DevNull): os.DevNull,
	} {
		if got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
}
