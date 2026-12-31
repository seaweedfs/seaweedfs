package pluginworker

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/seaweedfs/seaweedfs/weed/shell"
)

func TestShellOptionsKeepTheFilerGroup(t *testing.T) {
	options, err := buildShellOptions(&plugin_pb.ClusterContext{
		MasterGrpcAddresses: []string{"master:19333"},
		FilerAddresses:      []string{"filer:8888"},
		FilerGroup:          "g1",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if *options.FilerGroup != "g1" {
		t.Fatalf("filer group %q, want g1: bucket commands would look for the collections of another group", *options.FilerGroup)
	}
}

func TestClusterCommandsAreNotOfOneFilerGroup(t *testing.T) {
	clusterContext := &plugin_pb.ClusterContext{
		MasterGrpcAddresses: []string{"master:19333"},
		FilerAddresses:      []string{"f1:8888"},
		FilerGroup:          "g1",
	}
	envsOf := func() (*shell.CommandEnv, []*shell.CommandEnv) {
		options, err := buildShellOptions(clusterContext, nil)
		if err != nil {
			t.Fatal(err)
		}
		return filerGroupEnvs(shell.NewCommandEnv(&options), clusterContext)
	}

	if clusterEnv, groupEnvs := envsOf(); clusterEnv.FilerGroup() != "g1" || len(groupEnvs) != 0 {
		t.Errorf("an admin of one group: group %q and %d more", clusterEnv.FilerGroup(), len(groupEnvs))
	}

	clusterContext.FilerGroups = []*plugin_pb.FilerGroupNodes{
		{FilerGroup: "g1", FilerAddresses: []string{"f1:8888"}},
		{FilerGroup: "g2", FilerAddresses: []string{"f2:8888"}},
	}
	clusterEnv, groupEnvs := envsOf()
	if clusterEnv.FilerGroup() != "" || clusterEnv.FilerAddress() != "f1:8888" {
		t.Errorf("cluster commands run in group %q on filer %q", clusterEnv.FilerGroup(), clusterEnv.FilerAddress())
	}
	if len(groupEnvs) != 2 || groupEnvs[0].FilerGroup() != "g1" || groupEnvs[1].FilerGroup() != "g2" {
		t.Errorf("%d group environments, want those of g1 and g2", len(groupEnvs))
	}
}
