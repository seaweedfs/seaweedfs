package weed_server

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/shell"
)

func TestAdminScriptEnvsWithoutADefaultFilerGroup(t *testing.T) {
	ms := &MasterServer{Cluster: cluster.NewCluster()}
	masters, filerGroup := "localhost:9333", ""
	options := shell.ShellOptions{Masters: &masters, FilerGroup: &filerGroup}
	commandEnv := shell.NewCommandEnv(&options)

	check := func(clusterFiler pb.ServerAddress, groups ...string) {
		t.Helper()
		envs := ms.adminScriptGroupEnvs(commandEnv, &options)
		if len(envs) != len(groups) {
			t.Fatalf("%d environments for groups %q", len(envs), groups)
		}
		for i, env := range envs {
			if env.FilerGroup() != groups[i] {
				t.Errorf("environment %d is of group %q, want %q", i, env.FilerGroup(), groups[i])
			}
		}
		// A named group here would hide the others from cluster.ps and cluster.check.
		if group := commandEnv.FilerGroup(); group != "" {
			t.Errorf("commands for the whole cluster run in group %q", group)
		}
		if options.FilerAddress != clusterFiler {
			t.Errorf("commands for the whole cluster use filer %q, want %q", options.FilerAddress, clusterFiler)
		}
	}

	ms.Cluster.AddClusterNode("g2", cluster.FilerType, "", "", "f2:8888", "")
	ms.Cluster.AddClusterNode("g1", cluster.FilerType, "", "", "f1:8888", "")
	check("f1:8888", "g1", "g2")
	ms.Cluster.AddClusterNode("", cluster.FilerType, "", "", "f0:8888", "")
	check("f0:8888", "", "g1", "g2")
}
