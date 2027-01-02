package weed_server

import (
	"context"
	"math/rand/v2"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

func (ms *MasterServer) ListClusterNodes(ctx context.Context, req *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	resp := &master_pb.ListClusterNodesResponse{}
	filerGroups := []cluster.FilerGroupName{cluster.FilerGroupName(req.FilerGroup)}
	if req.AllFilerGroups {
		filerGroups = ms.Cluster.ListFilerGroups(req.ClientType)
	}

	// The limit is for each group.
	for _, filerGroup := range filerGroups {
		for _, node := range limitTo(ms.Cluster.ListClusterNode(filerGroup, req.ClientType), req.Limit) {
			lance, s3Port := node.GetLance(), node.GetS3Port()
			resp.ClusterNodes = append(resp.ClusterNodes, &master_pb.ListClusterNodesResponse_ClusterNode{
				Address:     string(node.Address),
				Version:     node.Version,
				LancePort:   lance.Port,
				LanceTls:    lance.TLS,
				S3Endpoint:  node.GetS3Endpoint(),
				CreatedAtNs: node.CreatedTs.UnixNano(),
				DataCenter:  string(node.DataCenter),
				Rack:        string(node.Rack),
				FilerGroup:  string(filerGroup),
				S3Port:      s3Port.Port,
				S3Tls:       s3Port.TLS,
			})
		}
	}
	return resp, nil
}

// GetOneFiler returns a filer of the group, or "" if none is connected.
func (ms *MasterServer) GetOneFiler(filerGroup cluster.FilerGroupName) pb.ServerAddress {

	filers := ms.Cluster.ListClusterNode(filerGroup, cluster.FilerType)

	if len(filers) > 0 {
		return filers[rand.IntN(len(filers))].Address
	}
	return ""
}

func limitTo(nodes []*cluster.ClusterNode, limit int32) (selected []*cluster.ClusterNode) {
	if limit <= 0 || len(nodes) < int(limit) {
		return nodes
	}
	for _, x := range rand.Perm(len(nodes))[:limit] {
		selected = append(selected, nodes[x])
	}
	return
}
