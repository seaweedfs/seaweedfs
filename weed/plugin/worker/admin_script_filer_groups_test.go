package pluginworker

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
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
