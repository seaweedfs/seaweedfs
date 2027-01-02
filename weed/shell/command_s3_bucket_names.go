package shell

import (
	"context"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

func init() {
	Commands = append(Commands, &commandS3BucketNames{})
}

type commandS3BucketNames struct {
}

func (c *commandS3BucketNames) Name() string {
	return "s3.bucket.names"
}

func (c *commandS3BucketNames) Help() string {
	return `show which filer group has the name of each bucket

	s3.bucket.names                                 # list the names, and what is wrong with them
	s3.bucket.names -claim=<bucket> [-apply]        # give the name to the shell's filer group, which has the bucket too
	s3.bucket.names -claimFrom=<filer group> [-apply]
	s3.bucket.names -release=<bucket> [-apply]

	No two filer groups can make a bucket of the same name: a filer claims the name
	at the master before it makes one, and the name is free again after the bucket
	is deleted. Filers also claim the names of the buckets they have from before. If
	several groups have one of the same name, the first to claim it gets the name.
	The other buckets stay as they are and are listed here.

	-claimFrom is for a filer group that got another name. It gives the shell's
	filer group the names of its buckets that the former group has. The filers of
	the former group must not run any more. Use -claimFrom="" for the filers that
	had no group.
`
}

func (c *commandS3BucketNames) HasTag(CommandTag) bool {
	return false
}

func (c *commandS3BucketNames) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {
	namesCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	claim := namesCommand.String("claim", "", "the bucket whose name goes to the shell's filer group")
	claimFrom := namesCommand.String("claimFrom", "", "the former name of the shell's filer group")
	release := namesCommand.String("release", "", "the bucket whose name becomes free")
	apply := namesCommand.Bool("apply", false, "apply the change")
	if err = namesCommand.Parse(args); err != nil {
		return err
	}
	var actions []string
	namesCommand.Visit(func(f *flag.Flag) {
		if f.Name != "apply" {
			actions = append(actions, f.Name)
		}
	})
	ctx := context.Background()
	if len(actions) == 0 {
		return c.list(ctx, commandEnv, writer)
	}
	if len(actions) > 1 {
		return fmt.Errorf("only one of -%s", strings.Join(actions, ", -"))
	}
	infoAboutSimulationMode(writer, *apply, "-apply")
	if err = commandEnv.confirmIsLocked(args); err != nil && *apply {
		return err
	}
	switch actions[0] {
	case "claim":
		return c.claim(ctx, commandEnv, writer, *claim, *apply)
	case "claimFrom":
		return c.claimFrom(ctx, commandEnv, writer, *claimFrom, *apply)
	}
	return c.release(ctx, commandEnv, writer, *release, *apply)
}

func (c *commandS3BucketNames) list(ctx context.Context, commandEnv *CommandEnv, writer io.Writer) error {
	envs, err := commandEnv.filerGroupEnvs(ctx)
	if err != nil {
		return err
	}
	names, err := listBucketNames(ctx, commandEnv)
	if err != nil {
		return err
	}
	groups := make(map[string][]string)
	for _, env := range envs {
		if groups[env.FilerGroup()], err = listBuckets(ctx, env); err != nil {
			return err
		}
	}
	for _, name := range names {
		fmt.Fprintf(writer, "%s\tfiler group %q\n", name.Bucket, name.FilerGroup)
	}
	for _, problem := range compareBucketNames(names, groups) {
		fmt.Fprintln(writer, problem)
	}
	return nil
}

func (c *commandS3BucketNames) claim(ctx context.Context, commandEnv *CommandEnv, writer io.Writer, bucket string, apply bool) error {
	buckets, err := listBuckets(ctx, commandEnv)
	if err != nil {
		return err
	}
	if bucket == "" || !slices.Contains(buckets, bucket) {
		return fmt.Errorf("filer group %q has no bucket %q", commandEnv.FilerGroup(), bucket)
	}
	held, err := listBucketNames(ctx, commandEnv, bucket)
	if err != nil {
		return err
	}
	if len(held) == 0 {
		held = []*master_pb.BucketName{{Bucket: bucket}} // there is nothing to release
	}
	return c.passOn(ctx, commandEnv, writer, held, apply)
}

func (c *commandS3BucketNames) claimFrom(ctx context.Context, commandEnv *CommandEnv, writer io.Writer, former string, apply bool) error {
	if former == commandEnv.FilerGroup() {
		return fmt.Errorf("filer group %q is the one of the shell", former)
	}
	nodes, err := commandEnv.listAllFilers(ctx)
	if err != nil {
		return err
	}
	for _, node := range nodes {
		if node.FilerGroup == former {
			return fmt.Errorf("filer %s of filer group %q runs, so its buckets may be other ones", node.Address, former)
		}
	}
	buckets, err := listBuckets(ctx, commandEnv)
	if err != nil {
		return err
	}
	names, err := listBucketNames(ctx, commandEnv)
	if err != nil {
		return err
	}
	return c.passOn(ctx, commandEnv, writer, slices.DeleteFunc(names, func(name *master_pb.BucketName) bool {
		return name.FilerGroup != former || !slices.Contains(buckets, name.Bucket)
	}), apply)
}

// passOn gives names to the shell's filer group.
func (c *commandS3BucketNames) passOn(ctx context.Context, commandEnv *CommandEnv, writer io.Writer, held []*master_pb.BucketName, apply bool) error {
	const batch = 1000
	for names := range slices.Chunk(held, batch) {
		request := &master_pb.UpdateBucketNamesRequest{Releases: names}
		for _, name := range names {
			fmt.Fprintf(writer, "%s: filer group %q => %q\n", name.Bucket, name.FilerGroup, commandEnv.FilerGroup())
			request.Claims = append(request.Claims, &master_pb.BucketName{Bucket: name.Bucket, FilerGroup: commandEnv.FilerGroup()})
		}
		if !apply {
			continue
		}
		now, err := updateBucketNames(ctx, commandEnv, request)
		if err != nil {
			return err
		}
		if len(now) == 0 {
			return fmt.Errorf("the masters keep no bucket names before all of them are upgraded and run")
		}
		for _, name := range now {
			if name.FilerGroup != commandEnv.FilerGroup() {
				return fmt.Errorf("the name of bucket %s has just changed, try again", name.Bucket)
			}
		}
	}
	return nil
}

func (c *commandS3BucketNames) release(ctx context.Context, commandEnv *CommandEnv, writer io.Writer, bucket string, apply bool) error {
	if bucket == "" {
		return fmt.Errorf("-release needs a bucket")
	}
	held, err := listBucketNames(ctx, commandEnv, bucket)
	if err != nil {
		return err
	}
	if len(held) == 0 {
		return fmt.Errorf("the name of bucket %s is free", bucket)
	}
	fmt.Fprintf(writer, "%s: filer group %q => free\n", bucket, held[0].FilerGroup)
	if !apply {
		return nil
	}
	if _, err = updateBucketNames(ctx, commandEnv, &master_pb.UpdateBucketNamesRequest{Releases: held}); err != nil {
		return err
	}
	if held, err = listBucketNames(ctx, commandEnv, bucket); err == nil && len(held) > 0 {
		err = fmt.Errorf("the name of bucket %s was claimed again by filer group %q", bucket, held[0].FilerGroup)
	}
	return err
}

func listBucketNames(ctx context.Context, commandEnv *CommandEnv, buckets ...string) (names []*master_pb.BucketName, err error) {
	err = commandEnv.MasterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
		resp, err := client.ListBucketNames(ctx, &master_pb.ListBucketNamesRequest{Buckets: buckets})
		names = resp.GetNames()
		return err
	})
	if err != nil {
		err = fmt.Errorf("list bucket names: %w", err)
	}
	return
}

func updateBucketNames(ctx context.Context, commandEnv *CommandEnv, request *master_pb.UpdateBucketNamesRequest) (names []*master_pb.BucketName, err error) {
	err = commandEnv.MasterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
		resp, err := client.UpdateBucketNames(ctx, request)
		names = resp.GetNames()
		return err
	})
	if err != nil {
		err = fmt.Errorf("update bucket names: %w", err)
	}
	return
}

func listBuckets(ctx context.Context, commandEnv *CommandEnv) (buckets []string, err error) {
	bucketsPath := ""
	err = commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
		if err == nil && resp.FilerGroup != commandEnv.FilerGroup() {
			err = fmt.Errorf("filer %s is in filer group %q: start the shell with its -filerGroup", commandEnv.FilerAddress(), resp.FilerGroup)
		}
		bucketsPath = resp.GetDirBuckets()
		return err
	})
	if err == nil {
		err = filer_pb.List(ctx, commandEnv, bucketsPath, "", func(entry *filer_pb.Entry, _ bool) error {
			if entry.IsDirectory && !strings.HasPrefix(entry.Name, ".") {
				buckets = append(buckets, entry.Name)
			}
			return nil
		}, "", false, math.MaxUint32)
	}
	if err != nil {
		return nil, fmt.Errorf("list the buckets of filer group %q: %w", commandEnv.FilerGroup(), err)
	}
	return buckets, nil
}

// compareBucketNames returns what does not fit together. groups has the buckets
// of the filer groups that run.
func compareBucketNames(names []*master_pb.BucketName, groups map[string][]string) (problems []string) {
	owners, exists := make(map[string]string), make(map[string]bool)
	for _, name := range names {
		owners[name.Bucket] = name.FilerGroup
	}
	for _, filerGroup := range slices.Sorted(maps.Keys(groups)) {
		for _, bucket := range groups[filerGroup] {
			owner, claimed := owners[bucket]
			_, runs := groups[owner]
			switch {
			case !claimed:
				problems = append(problems, fmt.Sprintf("bucket %s of filer group %q has no name yet: its filers claim it within a minute, once all masters and they are upgraded", bucket, filerGroup))
			case owner == filerGroup:
				exists[bucket] = true
			case runs:
				problems = append(problems, fmt.Sprintf("bucket %s is in filer group %q too, but filer group %q has its name", bucket, filerGroup, owner))
			default:
				problems = append(problems, fmt.Sprintf("bucket %s is in filer group %q, but filer group %q has its name, which does not run: -claimFrom=%q if it is the former name", bucket, filerGroup, owner, owner))
			}
		}
	}
	for _, name := range names {
		if _, runs := groups[name.FilerGroup]; runs && !exists[name.Bucket] {
			problems = append(problems, fmt.Sprintf("bucket %s does not exist in filer group %q, which has its name: -release=%s makes it free", name.Bucket, name.FilerGroup, name.Bucket))
		}
	}
	return problems
}
