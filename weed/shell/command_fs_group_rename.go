package shell

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func init() {
	Commands = append(Commands, &commandFsGroupRename{})
}

type commandFsGroupRename struct {
}

func (c *commandFsGroupRename) Name() string {
	return "fs.group.rename"
}

func (c *commandFsGroupRename) Help() string {
	return `let the filers of the shell's filer group start with another -filerGroup

	fs.group.rename -to=<filer group> [-join] [-apply]

	A filer store belongs to one filer group, and a filer of another group does
	not start on it. This changes the group in the stores of all running filers
	of the group that the shell was started with. Then stop all of them, and start
	them with the new -filerGroup. The group is checked only when a filer starts:
	one of the old name that still runs beside one of the new name changes the same
	files without the locks and events of the other. To undo it before the restart,
	use -to with the current name.

	The names of the buckets stay with the old name of the group, and S3 gateways of
	other groups look for the buckets there. After the restart, pass them on with
	s3.bucket.names -claimFrom=<the old name> -apply, in a shell of the new one.

	Path-specific stores have no group. They are neither checked nor changed.

	Existing volumes keep their collections, while the group's new writes go to
	<filer group>_<bucket>. So the size of a bucket leaves out its old volumes,
	and they stay when the bucket is deleted. The stores keep the old name, so
	that volume.fsck can purge what no file refers to in the old volumes, if it
	was written before the rename.

	-to="" is the default group. -join is needed if the other group has running
	filers: the files of both become one tree.
`
}

func (c *commandFsGroupRename) HasTag(CommandTag) bool {
	return false
}

func (c *commandFsGroupRename) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	renameCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	to := renameCommand.String("to", "", "the new name of the filer group")
	join := renameCommand.Bool("join", false, "join a filer group that has running filers")
	apply := renameCommand.Bool("apply", false, "apply the change")
	if err = renameCommand.Parse(args); err != nil {
		return err
	}
	named := false
	renameCommand.Visit(func(f *flag.Flag) { named = named || f.Name == "to" })
	if !named {
		return fmt.Errorf("need the new name of the filer group by -to=<filer group>")
	}
	infoAboutSimulationMode(writer, *apply, "-apply")
	if err = commandEnv.confirmIsLocked(args); err != nil && *apply {
		return err
	}

	ctx := context.Background()
	from := commandEnv.FilerGroup()
	nodes, err := commandEnv.listClusterNodesOf(ctx, cluster.FilerType, true)
	if err != nil {
		return fmt.Errorf("list filers: %w", err)
	}
	var filers []pb.ServerAddress
	for _, node := range nodes {
		if node.FilerGroup == from {
			filers = append(filers, pb.ServerAddress(node.Address))
		} else if node.FilerGroup == *to && !*join {
			return fmt.Errorf("filer group %q has a running filer, %s: use -join to make the files of both groups one tree", *to, node.Address)
		}
	}
	if len(filers) == 0 {
		return fmt.Errorf("filer group %q has no running filer%s", from, filerGroupsHint(nodes))
	}

	var errs []error
	now := time.Now().UnixNano()
	for _, address := range filers {
		if *apply {
			if err := setFilerStoreGroup(ctx, commandEnv, address, from, *to, now); err != nil {
				errs = append(errs, fmt.Errorf("filer %s: %w", address, err))
				continue
			}
		}
		fmt.Fprintf(writer, "filer %s: filer group %q => %q\n", address, from, *to)
	}
	return errors.Join(errs...)
}

func setFilerStoreGroup(ctx context.Context, commandEnv *CommandEnv, address pb.ServerAddress, from, to string, atNs int64) error {
	return commandEnv.WithFilerClientAt(address, false, func(client filer_pb.SeaweedFilerClient) error {
		put := func(key string, value []byte) error {
			resp, err := client.KvPut(ctx, &filer_pb.KvPutRequest{Key: []byte(key), Value: value})
			if err != nil {
				return err
			}
			if resp.Error != "" {
				return errors.New(resp.Error)
			}
			return nil
		}
		if from != to {
			names, err := readFilerGroupNames(ctx, client)
			if err != nil {
				return err
			}
			names.Rename(from, atNs)
			value, err := json.Marshal(names)
			if err != nil {
				return err
			}
			if err = put(filer.FilerStoreGroupNames, value); err != nil {
				return err
			}
		}
		return put(filer.FilerStoreGroup, filer.FilerStoreGroupValue(to))
	})
}

func readFilerGroupNames(ctx context.Context, client filer_pb.SeaweedFilerClient) (names filer.FilerGroupNames, err error) {
	resp, err := client.KvGet(ctx, &filer_pb.KvGetRequest{Key: []byte(filer.FilerStoreGroupNames)})
	if err != nil {
		return names, err
	}
	if resp.Error != "" {
		return names, errors.New(resp.Error)
	}
	return filer.ParseFilerGroupNames(resp.Value)
}
