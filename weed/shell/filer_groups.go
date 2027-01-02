package shell

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// RunsPerFilerGroup tells whether a command works on the files, buckets or
// topics of one filer group, so that a script for the whole cluster has to run
// it once in each. Every other command works on the volumes or servers that all
// groups share.
func RunsPerFilerGroup(name string, args []string) bool {
	if name == "volume.fsck" {
		// Orphans are looked for in all groups at once, missing chunks in one.
		findMissing := false
		for _, arg := range args {
			flag, value, hasValue := strings.Cut(strings.TrimLeft(arg, "-"), "=")
			if strings.HasPrefix(arg, "-") && flag == "findMissingChunksInFiler" {
				findMissing = !hasValue
				if hasValue {
					findMissing, _ = strconv.ParseBool(value)
				}
			}
		}
		return findMissing
	}
	if name == "s3.bucket.names" {
		return false // it covers all groups
	}
	if name == "fs.group.rename" {
		return false // it would give all groups the same name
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
		perGroup:     true,
	}
}

// outputFile resolves the path of a file to write. A command that runs once in
// each filer group writes <filerGroup>_<name> for a named group, so that the
// groups do not overwrite one another.
func (ce *CommandEnv) outputFile(name string) string {
	name = util.ResolvePath(name)
	if name == "" || !ce.perGroup || ce.FilerGroup() == "" {
		return name
	}
	if info, err := os.Stat(name); err == nil && !info.Mode().IsRegular() {
		return name
	}
	return filepath.Join(filepath.Dir(name), url.PathEscape(ce.FilerGroup())+"_"+filepath.Base(name))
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

// noFilerGroup cannot be given as -filerGroup.
const noFilerGroup = "\x00"

// listAllFilers returns the filers of every filer group, or an error if it
// cannot know them all: a master before all_filer_groups lists only the group it
// is asked for, and does not tell.
func (ce *CommandEnv) listAllFilers(ctx context.Context) ([]*master_pb.ListClusterNodesResponse_ClusterNode, error) {
	nodes, err := ce.ForFilerGroup(noFilerGroup, "").listClusterNodesOf(ctx, cluster.FilerType, true)
	if err != nil {
		return nil, fmt.Errorf("list filers: %w", err)
	}
	if len(nodes) == 0 {
		return nil, fmt.Errorf("the master lists no filers: either none is running, or the masters are of an older version that cannot list all filer groups")
	}
	return nodes, nil
}

// filerGroupEnvs returns one environment for each filer group that has a filer
// running, in the order of their names.
func (ce *CommandEnv) filerGroupEnvs(ctx context.Context) ([]*CommandEnv, error) {
	nodes, err := ce.listAllFilers(ctx)
	if err != nil {
		return nil, err
	}
	// The shell's own filer may be given by its address: it need not be registered,
	// and it may be of another group than the shell was started with.
	// Without one, do not wait for a filer to appear.
	own := ce
	ce.filerMu.Lock()
	connected := ce.option.FilerAddress != ""
	ce.filerMu.Unlock()
	if connected {
		err := ce.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			resp, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
			if err == nil && resp.FilerGroup != ce.FilerGroup() {
				own = ce.ForFilerGroup(resp.FilerGroup, ce.FilerAddress())
			}
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("filer %s: %w", ce.FilerAddress(), err)
		}
	}
	seen := make(map[string]bool)
	var envs []*CommandEnv
	for _, node := range nodes {
		if node.FilerGroup == own.FilerGroup() || seen[node.FilerGroup] {
			continue
		}
		seen[node.FilerGroup] = true
		envs = append(envs, ce.ForFilerGroup(node.FilerGroup, pb.ServerAddress(node.Address)))
	}
	if connected || slices.ContainsFunc(nodes, func(node *master_pb.ListClusterNodesResponse_ClusterNode) bool {
		return node.FilerGroup == own.FilerGroup()
	}) {
		envs = append(envs, own)
	}
	slices.SortFunc(envs, func(a, b *CommandEnv) int { return strings.Compare(a.FilerGroup(), b.FilerGroup()) })
	return envs, nil
}

// otherFilerEnvs returns an environment for every filer that is not in envs, which
// has one of each filer group. The filers of a group have the same entries, except
// for their own metadata logs if they do not share the store of these. The
// collections that the filers are set to keep those logs in are returned too.
func (ce *CommandEnv) otherFilerEnvs(ctx context.Context, envs []*CommandEnv) (others []*CommandEnv, logCollections map[string]bool, err error) {
	nodes, err := ce.listAllFilers(ctx)
	if err != nil {
		return nil, nil, err
	}
	groupEnvs := make(map[string]*CommandEnv)
	for _, env := range envs {
		groupEnvs[env.FilerGroup()] = env
	}
	for _, node := range nodes {
		groupEnv, found := groupEnvs[node.FilerGroup]
		if found && pb.ServerAddress(node.Address) != groupEnv.FilerAddress() {
			others = append(others, ce.ForFilerGroup(node.FilerGroup, pb.ServerAddress(node.Address)))
		}
	}
	logCollections = make(map[string]bool)
	for _, env := range slices.Concat(envs, others) {
		err := env.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			resp, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
			if err != nil {
				return err
			}
			if resp.FilerGroup != env.FilerGroup() {
				return fmt.Errorf("it is of filer group %q", resp.FilerGroup)
			}
			if resp.MetaLogCollection != "" {
				logCollections[resp.MetaLogCollection] = true
			}
			return nil
		})
		if err != nil {
			return nil, nil, fmt.Errorf("filer %s of filer group %q: %w", env.FilerAddress(), env.FilerGroup(), err)
		}
	}
	return others, logCollections, nil
}

// formerFilerGroups returns the names that the filer groups of envs had before
// fs.group.rename, as the filers of envs know them.
func formerFilerGroups(ctx context.Context, envs []*CommandEnv) (former []filer.FormerFilerGroup, err error) {
	for _, env := range envs {
		err := env.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			names, err := readFilerGroupNames(ctx, client)
			former = append(former, names.Former...)
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("filer %s of filer group %q: %w", env.FilerAddress(), env.FilerGroup(), err)
		}
	}
	return former, nil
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

// missingFilerGroup tells whether a collection is named after a filer group that
// is not one of filerGroups, and which. The collection of a bucket is
// <filerGroup>_<bucket>, or <bucket> in the default group, and a bucket name has
// no underscore. The one of the metadata logs is named likewise.
func missingFilerGroup(collection string, filerGroups map[string]bool) (filerGroup string, missing bool) {
	if collection == "" {
		return "", false
	}
	filerGroup, isMetaLog := filer.MetaLogCollectionGroup(collection)
	if !isMetaLog {
		i := strings.LastIndexByte(collection, '_')
		if i == 0 {
			return "", false
		}
		filerGroup = collection[:max(i, 0)]
	}
	return filerGroup, !filerGroups[filerGroup]
}
