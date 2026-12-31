package dash

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
)

// ServesAllFilerGroups tells whether this server manages every filer group. One
// started with -filerGroup manages that group alone.
func (s *AdminServer) ServesAllFilerGroups() bool {
	return s.filerGroup == ""
}

// clusterNodesRequest asks for the nodes of every filer group this server
// manages, where listClusterNodesRequest asks for those of its own group.
func (s *AdminServer) clusterNodesRequest(clientType string) *master_pb.ListClusterNodesRequest {
	request := s.listClusterNodesRequest(clientType)
	request.AllFilerGroups = s.ServesAllFilerGroups()
	return request
}

// filerGroupNodes returns the filer groups this server manages that have a
// filer running, sorted by name. It keeps the last answer if the master does
// not give a new one.
func (s *AdminServer) filerGroupNodes() []*plugin_pb.FilerGroupNodes {
	s.filerGroupsMu.Lock()
	defer s.filerGroupsMu.Unlock()
	if len(s.filerGroups) > 0 && time.Since(s.lastFilerGroupsUpdate) < s.filerCacheExpiration {
		return s.filerGroups
	}
	if time.Now().Before(s.filerGroupsRetryAt) {
		return s.filerGroups
	}

	ctx, cancel := context.WithTimeout(context.Background(), masterWait)
	defer cancel()
	var filers, s3Servers []*master_pb.ListClusterNodesResponse_ClusterNode
	err := s.masterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
		resp, err := client.ListClusterNodes(ctx, s.clusterNodesRequest(cluster.FilerType))
		if err != nil {
			return err
		}
		filers = resp.ClusterNodes
		if resp, err = client.ListClusterNodes(ctx, s.clusterNodesRequest(cluster.S3Type)); err != nil {
			return err
		}
		s3Servers = resp.ClusterNodes
		return nil
	})
	if err != nil {
		glog.Warningf("Failed to list filer groups: %v", err)
		s.filerGroupsRetryAt = time.Now().Add(masterRetryDelay)
		return s.filerGroups
	}
	s.filerGroups = groupClusterNodes(filers, s3Servers)
	s.lastFilerGroupsUpdate = time.Now()
	return s.filerGroups
}

func groupClusterNodes(filers, s3Servers []*master_pb.ListClusterNodesResponse_ClusterNode) (groups []*plugin_pb.FilerGroupNodes) {
	byName := make(map[string]*plugin_pb.FilerGroupNodes)
	for _, node := range filers {
		address := strings.TrimSpace(node.Address)
		if address == "" {
			continue
		}
		group := byName[node.FilerGroup]
		if group == nil {
			group = &plugin_pb.FilerGroupNodes{FilerGroup: node.FilerGroup}
			byName[node.FilerGroup] = group
			groups = append(groups, group)
		}
		if !slices.Contains(group.FilerAddresses, address) {
			group.FilerAddresses = append(group.FilerAddresses, address)
		}
	}
	for _, node := range s3Servers {
		address := strings.TrimSpace(node.Address)
		group := byName[node.FilerGroup]
		if group == nil || address == "" || slices.Contains(group.S3GrpcAddresses, address) {
			continue
		}
		group.S3GrpcAddresses = append(group.S3GrpcAddresses, address)
		if url := lanceNamespaceURL(address, node.LancePort, node.LanceTls); url != "" {
			group.LanceNamespaceUrls = append(group.LanceNamespaceUrls, url)
		}
	}
	slices.SortFunc(groups, func(a, b *plugin_pb.FilerGroupNodes) int { return cmp.Compare(a.FilerGroup, b.FilerGroup) })
	return groups
}

// HasFilerGroup tells whether a filer of the group is running.
func (s *AdminServer) HasFilerGroup(filerGroup string) bool {
	return slices.ContainsFunc(s.filerGroupNodes(), func(group *plugin_pb.FilerGroupNodes) bool {
		return group.FilerGroup == filerGroup
	})
}
