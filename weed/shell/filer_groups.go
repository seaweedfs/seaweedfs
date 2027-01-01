package shell

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

// FilerGroup returns the filer group the commands work on.
func (ce *CommandEnv) FilerGroup() string {
	if ce.option.FilerGroup == nil {
		return ""
	}
	return *ce.option.FilerGroup
}

// listClusterNodes returns the nodes of the shell's filer group, or those of
// every group if the shell was started without one.
func (ce *CommandEnv) listClusterNodes(ctx context.Context, clientType string) (nodes []*master_pb.ListClusterNodesResponse_ClusterNode, err error) {
	return ce.listClusterNodesOf(ctx, clientType, ce.FilerGroup() == "")
}

func (ce *CommandEnv) listClusterNodesOf(ctx context.Context, clientType string, allFilerGroups bool) (nodes []*master_pb.ListClusterNodesResponse_ClusterNode, err error) {
	err = ce.MasterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
		resp, err := client.ListClusterNodes(ctx, &master_pb.ListClusterNodesRequest{
			ClientType:     clientType,
			FilerGroup:     ce.FilerGroup(),
			AllFilerGroups: allFilerGroups,
		})
		if err != nil {
			return err
		}
		nodes = resp.ClusterNodes
		return nil
	})
	return
}

// filerGroupsHint names the filer groups to choose from, for a shell whose own
// group has no filer.
func filerGroupsHint(nodes []*master_pb.ListClusterNodesResponse_ClusterNode) string {
	const most = 10
	var names []string
	for _, node := range nodes {
		names = append(names, node.FilerGroup)
	}
	slices.Sort(names)
	names = slices.Compact(names)
	if len(names) == 0 {
		return ""
	}
	defaultGroup := names[0] == ""
	if defaultGroup {
		names = names[1:]
	}
	if len(names) == 0 {
		return "; start the shell without -filerGroup to use the default group"
	}
	more := ""
	if len(names) > most {
		names, more = names[:most], fmt.Sprintf(" and %d more", len(names)-most)
	}
	hint := fmt.Sprintf("; start the shell with -filerGroup to use one of %s%s", strings.Join(names, ", "), more)
	if defaultGroup {
		hint += ", or without it to use the default group"
	}
	return hint
}
