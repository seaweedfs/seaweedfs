package cluster

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
)

func TestSetLancePort(t *testing.T) {
	c := NewCluster()
	gateway := pb.ServerAddress("10.0.0.30:18333")
	// Registered directly, so the test does not depend on AddClusterNode's arguments.
	c.s3Groups.getGroupMembers("group", true).members[gateway] = &ClusterNode{Address: gateway}

	c.SetLancePort("group", gateway, 9101, true)
	c.SetS3Endpoint("group", gateway, "https://s3.example.com")
	c.SetS3Port("group", gateway, 8443, true)
	// A gateway of another group, or one that never registered, records nothing.
	c.SetLancePort("", gateway, 9200, false)
	c.SetLancePort("group", pb.ServerAddress("10.0.0.31:18333"), 9300, false)
	c.SetS3Endpoint("", gateway, "http://other:8333")
	c.SetS3Port("", gateway, 8333, false)

	nodes := c.ListClusterNode("group", S3Type)
	if len(nodes) != 1 || nodes[0].GetLance() != (LanceEndpoint{Port: 9101, TLS: true}) || nodes[0].GetS3Endpoint() != "https://s3.example.com" {
		t.Fatalf("want the gateway listed with TLS port 9101 and its S3 endpoint, got %d nodes", len(nodes))
	}
	if port := nodes[0].GetS3Port(); port != (S3Port{Port: 8443, TLS: true}) {
		t.Fatalf("want TLS port 8443 of the gateway, got %+v", port)
	}
	if nodes := c.ListClusterNode("", S3Type); len(nodes) != 0 {
		t.Fatalf("SetLancePort must not register a node, got %d", len(nodes))
	}
}
