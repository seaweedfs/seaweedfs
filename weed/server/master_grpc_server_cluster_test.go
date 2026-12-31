package weed_server

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

func TestListClusterNodesOfAllFilerGroups(t *testing.T) {
	ms := &MasterServer{Cluster: cluster.NewCluster()}
	ms.Cluster.AddClusterNode("g1", cluster.FilerType, "", "", "f1:8888", "v")
	ms.Cluster.AddClusterNode("g2", cluster.FilerType, "", "", "f2:8888", "v")

	list := func(req *master_pb.ListClusterNodesRequest) map[string]string {
		t.Helper()
		req.ClientType = cluster.FilerType
		resp, err := ms.ListClusterNodes(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		groups := make(map[string]string)
		for _, node := range resp.ClusterNodes {
			groups[node.Address] = node.FilerGroup
		}
		return groups
	}
	if all := list(&master_pb.ListClusterNodesRequest{AllFilerGroups: true}); len(all) != 2 || all["f1:8888"] != "g1" || all["f2:8888"] != "g2" {
		t.Errorf("all groups: %v", all)
	}
	if one := list(&master_pb.ListClusterNodesRequest{FilerGroup: "g2"}); len(one) != 1 || one["f2:8888"] != "g2" {
		t.Errorf("group g2: %v", one)
	}
	if none := list(&master_pb.ListClusterNodesRequest{}); len(none) != 0 {
		t.Errorf("default group: %v", none)
	}
	if filer := ms.GetOneFiler(""); filer != "" {
		t.Errorf("a filer %q for a group without one", filer)
	}

	ms.Cluster.AddClusterNode("g1", cluster.FilerType, "", "", "f3:8888", "v")
	ms.Cluster.AddClusterNode("g1", cluster.FilerType, "", "", "f4:8888", "v")
	for range 20 {
		if two := list(&master_pb.ListClusterNodesRequest{FilerGroup: "g1", Limit: 2}); len(two) != 2 {
			t.Fatalf("limit 2 of 3 filers: %v", two)
		}
		if each := list(&master_pb.ListClusterNodesRequest{AllFilerGroups: true, Limit: 1}); len(each) != 2 || each["f2:8888"] != "g2" {
			t.Fatalf("limit 1 of each group: %v", each)
		}
	}
}
