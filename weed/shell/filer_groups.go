package shell

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

// RunsPerFilerGroup tells whether a command works on the files, buckets or
// topics of one filer group, so that a script for the whole cluster has to run
// it once in each. Every other command works on the volumes or servers that all
// groups share.
func RunsPerFilerGroup(name string, args []string) bool {
	if name == "volume.fsck" {
		// Orphans are looked for in all groups at once, missing chunks in one.
		return slices.ContainsFunc(args, func(arg string) bool {
			flag, value, _ := strings.Cut(strings.TrimLeft(arg, "-"), "=")
			return strings.HasPrefix(arg, "-") && flag == "findMissingChunksInFiler" && value != "false"
		})
	}
	for _, prefix := range []string{"fs.", "s3.", "s3tables.", "mq.", "remote."} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

// FilerGroup returns the filer group the commands work on.
func (ce *CommandEnv) FilerGroup() string {
	if ce.option.FilerGroup == nil {
		return ""
	}
	return *ce.option.FilerGroup
}

// ForFilerGroup returns an environment for another filer group. It shares the
// master connection and the lock with ce.
func (ce *CommandEnv) ForFilerGroup(filerGroup string, filer pb.ServerAddress) *CommandEnv {
	option := *ce.option
	option.FilerGroup, option.FilerAddress, option.Directory = &filerGroup, filer, "/"
	return &CommandEnv{
		env:          make(map[string]string),
		MasterClient: ce.MasterClient,
		option:       &option,
		locker:       ce.locker,
		noLock:       ce.noLock,
		forceNoLock:  ce.forceNoLock,
		verbose:      ce.verbose,
	}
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

// filerGroupEnvs returns one environment for each filer group that has a filer
// running, in the order of their names.
func (ce *CommandEnv) filerGroupEnvs(ctx context.Context) ([]*CommandEnv, error) {
	nodes, err := ce.listClusterNodesOf(ctx, cluster.FilerType, true)
	if err != nil {
		return nil, fmt.Errorf("list filer groups: %w", err)
	}
	seen := make(map[string]bool)
	var envs []*CommandEnv
	for _, node := range nodes {
		if node.FilerGroup == ce.FilerGroup() || seen[node.FilerGroup] {
			continue
		}
		seen[node.FilerGroup] = true
		envs = append(envs, ce.ForFilerGroup(node.FilerGroup, pb.ServerAddress(node.Address)))
	}
	// The shell's own filer may be given by its address and not be registered.
	// Without one, do not wait for a filer to appear.
	ce.filerMu.Lock()
	connected := ce.option.FilerAddress != ""
	ce.filerMu.Unlock()
	if connected || slices.ContainsFunc(nodes, func(node *master_pb.ListClusterNodesResponse_ClusterNode) bool {
		return node.FilerGroup == ce.FilerGroup()
	}) {
		envs = append(envs, ce)
	}
	slices.SortFunc(envs, func(a, b *CommandEnv) int { return strings.Compare(a.FilerGroup(), b.FilerGroup()) })
	return envs, nil
}

// filerGroupsHint names the filer groups to choose from, for a shell whose own
// group has no filer.
func filerGroupsHint(nodes []*master_pb.ListClusterNodesResponse_ClusterNode) string {
	const most = 10
	var names []string
	for _, node := range nodes {
		if node.FilerGroup != "" {
			names = append(names, node.FilerGroup)
		}
	}
	slices.Sort(names)
	names = slices.Compact(names)
	if len(names) == 0 {
		return ""
	}
	more := ""
	if len(names) > most {
		names, more = names[:most], fmt.Sprintf(" and %d more", len(names)-most)
	}
	return fmt.Sprintf("; start the shell with -filerGroup to use one of %s%s", strings.Join(names, ", "), more)
}

// missingFilerGroup returns the filer group that a collection is named after if
// it is not one of filerGroups. The collection of a bucket in a filer group is
// <filerGroup>_<bucket>, and a bucket name has no underscore.
func missingFilerGroup(collection string, filerGroups map[string]bool) string {
	i := strings.LastIndexByte(collection, '_')
	if i <= 0 || filerGroups[collection[:i]] {
		return ""
	}
	return collection[:i]
}
