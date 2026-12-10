package shell

import (
	"maps"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

func TestFindShadowedVolumes(t *testing.T) {
	node := func(address string, disks ...*master_pb.DiskInfo) *master_pb.DataNodeInfo {
		n := &master_pb.DataNodeInfo{Id: address, Address: address, GrpcPort: 18080, DiskInfos: make(map[string]*master_pb.DiskInfo)}
		for i, disk := range disks {
			n.DiskInfos[string(rune('a'+i))] = disk
		}
		return n
	}
	regular := func(collection string, vids ...uint32) *master_pb.DiskInfo {
		disk := &master_pb.DiskInfo{}
		for _, vid := range vids {
			disk.VolumeInfos = append(disk.VolumeInfos, &master_pb.VolumeInformationMessage{Id: vid, Collection: collection})
		}
		return disk
	}
	ec := func(vids ...uint32) *master_pb.DiskInfo {
		disk := &master_pb.DiskInfo{}
		for _, vid := range vids {
			disk.EcShardInfos = append(disk.EcShardInfos, &master_pb.VolumeEcShardInformationMessage{Id: vid, EcIndexBits: 0b11})
		}
		return disk
	}
	topologyInfo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc1",
		RackInfos: []*master_pb.RackInfo{
			{Id: "r1", DataNodeInfos: []*master_pb.DataNodeInfo{
				node("node1:8080", regular("pics", 7, 8), ec(9)),
				node("node2:8080", ec(7, 9), ec(7)),
			}},
			{Id: "r2", DataNodeInfos: []*master_pb.DataNodeInfo{
				node("node3:8080", regular("pics", 7), ec(7)),
				node("node4:8080", regular("", 10)),
			}},
		},
	}}}

	shadowed := findShadowedVolumes(topologyInfo)
	if len(shadowed) != 1 || shadowed[7] == nil {
		t.Fatalf("shadowed volumes %v, want only volume 7", slices.Sorted(maps.Keys(shadowed)))
	}
	addr := func(host string) pb.ServerAddress {
		return pb.NewServerAddressWithGrpcPort(host, 18080)
	}
	v := shadowed[7]
	if v.collection != "pics" {
		t.Errorf("collection %q, want pics", v.collection)
	}
	if want := []pb.ServerAddress{addr("node1:8080"), addr("node3:8080")}; !slices.Equal(v.regular, want) {
		t.Errorf("regular copies %v, want %v", v.regular, want)
	}
	// a holder with shards on two disks is listed once
	if want := []pb.ServerAddress{addr("node2:8080"), addr("node3:8080")}; !slices.Equal(v.ecHolders, want) {
		t.Errorf("EC holders %v, want %v", v.ecHolders, want)
	}
}
