package shell

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

func init() {
	Commands = append(Commands, &commandS3BucketFiler{})
}

type commandS3BucketFiler struct {
}

func (c *commandS3BucketFiler) Name() string {
	return "s3.bucket.filer"
}

func (c *commandS3BucketFiler) Help() string {
	return `show or change which filer owns the metadata of a bucket

	s3.bucket.filer                                          # list the buckets that have an owner
	s3.bucket.filer -bucket=<bucket_name>
	s3.bucket.filer -bucket=<bucket_name> -filer=<host:port> # make the filer the owner, or move the bucket to it

	Filers with leveldb3 each keep a store of their own. Without an owner every
	filer serves the bucket, and changes reach the other ones a moment later. An
	owner serves it alone, and two other filers have copies to take over. If a
	filer with copies is gone for 15 minutes, the master gives them to another one.

	s3.bucket.filer -assign=auto                             # the master chooses owners, by default it does not
	s3.bucket.filer -bucket=<bucket_name> -assign=auto|never|default

	With auto, a bucket gets the least loaded filer as its owner a minute after it
	was first used. It takes three or more filers, all with leveldb3. A bucket with
	more requests than one filer should serve, or with much metadata, is left
	without an owner. The master never takes an owner away, but moves buckets off
	a filer that stays busy. A bucket that is given to a filer here is set to never.

	A bucket moves while it is in use. The new owner first copies what it does not
	have. The move goes on if this command is stopped.
`
}

func (c *commandS3BucketFiler) HasTag(CommandTag) bool {
	return false
}

func (c *commandS3BucketFiler) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {
	bucketCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	bucket := bucketCommand.String("bucket", "", "bucket name")
	filer := bucketCommand.String("filer", "", "the filer that should own the bucket")
	assign := bucketCommand.String("assign", "", "auto, never or default: whether the master chooses the owner, of all buckets if none is given")
	if err = bucketCommand.Parse(args); err != nil {
		return err
	}
	if *assign != "" {
		if *filer != "" {
			return fmt.Errorf("either -filer or -assign")
		}
		if *assign == "default" {
			*assign = ""
		}
		return c.setAssignment(commandEnv, *bucket, *assign)
	}
	if *bucket == "" && *filer != "" {
		return fmt.Errorf("-filer needs a -bucket")
	}

	shards, assignments, err := c.lookup(commandEnv, *bucket)
	if err != nil {
		return err
	}
	if *filer == "" {
		for _, name := range slices.Sorted(maps.Keys(assignments)) {
			fmt.Fprintf(writer, "assign %s: %s\n", cmp.Or(name, "by default"), assignments[name])
		}
		for _, shard := range shards {
			printBucketShard(writer, shard)
		}
		if len(shards) == 0 && *bucket != "" {
			fmt.Fprintf(writer, "%s has no owner\n", *bucket)
		}
		return nil
	}

	if cmp.Or(assignments[*bucket], assignments[""]) == "auto" {
		if err = c.setAssignment(commandEnv, *bucket, "never"); err != nil {
			return err
		}
	}
	to := pb.ServerAddress(*filer)
	if len(shards) == 0 {
		if err = commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			resp, err := client.GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{})
			if err != nil {
				return fmt.Errorf("get filer configuration: %w", err)
			}
			_, err = filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{Directory: resp.DirBuckets, Name: *bucket})
			return err
		}); err != nil {
			return fmt.Errorf("find bucket %s: %w", *bucket, err)
		}
		if err = c.update(commandEnv, &master_pb.BucketShard{Bucket: *bucket, Owner: *filer}); err != nil {
			return err
		}
		return c.await(commandEnv, writer, *bucket, to)
	}

	shard := shards[0]
	if shard.Starting {
		return fmt.Errorf("%s just gets its first owner, try again later", *bucket)
	}
	if to.Equals(pb.ServerAddress(shard.Owner)) {
		printBucketShard(writer, shard)
		return nil
	}
	copies := len(shard.Copies)
	isTarget := func(f string) bool { return to.Equals(pb.ServerAddress(f)) }
	if i := slices.IndexFunc(shard.Copies, isTarget); i >= 0 {
		shard.Home = shard.Copies[i]
	} else {
		shard.Home = *filer
		shard.Copies = append(shard.Copies, *filer)
	}
	if err = c.update(commandEnv, shard); err != nil {
		return err
	}
	if err = c.await(commandEnv, writer, *bucket, to); err != nil {
		return err
	}
	return c.dropCopies(commandEnv, writer, *bucket, shard.Owner, max(copies, 1))
}

func printBucketShard(writer io.Writer, shard *master_pb.BucketShard) {
	fmt.Fprintf(writer, "%s owner:%s", shard.Bucket, shard.Owner)
	for _, copied := range shard.Copies {
		state := "behind"
		if slices.Contains(shard.UpToDate, copied) {
			state = "up to date"
		}
		fmt.Fprintf(writer, " copy:%s (%s)", copied, state)
	}
	if shard.Home != "" {
		fmt.Fprintf(writer, " moves to:%s", shard.Home)
	}
	if shard.Starting {
		fmt.Fprint(writer, " starting")
	}
	fmt.Fprintln(writer)
}

func (c *commandS3BucketFiler) setAssignment(commandEnv *CommandEnv, bucket, assignment string) error {
	return commandEnv.MasterClient.WithClient(context.Background(), false, func(client master_pb.SeaweedClient) error {
		_, err := client.SetBucketAssignment(context.Background(), &master_pb.SetBucketAssignmentRequest{FilerGroup: *commandEnv.option.FilerGroup, Bucket: bucket, Assignment: assignment})
		return err
	})
}

func (c *commandS3BucketFiler) lookup(commandEnv *CommandEnv, bucket string) (shards []*master_pb.BucketShard, assignments map[string]string, err error) {
	request := &master_pb.LookupBucketShardRequest{FilerGroup: *commandEnv.option.FilerGroup}
	if bucket != "" {
		request.Buckets = []string{bucket}
	}
	err = commandEnv.MasterClient.WithClient(context.Background(), false, func(client master_pb.SeaweedClient) error {
		resp, err := client.LookupBucketShard(context.Background(), request)
		shards, assignments = resp.GetShards(), resp.GetAssignments()
		return err
	})
	return shards, assignments, err
}

func (c *commandS3BucketFiler) update(commandEnv *CommandEnv, shard *master_pb.BucketShard) error {
	return commandEnv.MasterClient.WithClient(context.Background(), false, func(client master_pb.SeaweedClient) error {
		resp, err := client.UpdateBucketShard(context.Background(), &master_pb.UpdateBucketShardRequest{FilerGroup: *commandEnv.option.FilerGroup, Shard: shard})
		if err == nil && resp.Conflict {
			err = fmt.Errorf("the owner or the copies of %s have just changed, try again", shard.Bucket)
		}
		return err
	})
}

// await returns once to serves the bucket.
func (c *commandS3BucketFiler) await(commandEnv *CommandEnv, writer io.Writer, bucket string, to pb.ServerAddress) error {
	for reported := time.Now(); ; time.Sleep(200 * time.Millisecond) {
		shards, _, err := c.lookup(commandEnv, bucket)
		if err != nil {
			return err
		}
		if len(shards) == 0 {
			return fmt.Errorf("%s still has no owner: a filer went on serving it, runs an older version, or does not answer. Try again later", bucket)
		}
		shard := shards[0]
		isOwner := to.Equals(pb.ServerAddress(shard.Owner))
		if isOwner && !shard.Starting {
			printBucketShard(writer, shard)
			return nil
		}
		if !isOwner && !to.Equals(pb.ServerAddress(shard.Home)) {
			return fmt.Errorf("%s does not move to %s any more, its owner is %s", bucket, to, shard.Owner)
		}
		if time.Since(reported) > 10*time.Second {
			reported = time.Now()
			printBucketShard(writer, shard)
		}
	}
}

// dropCopies leaves the bucket with as many copies as before it moved. The
// former owner has all of it and stays one.
func (c *commandS3BucketFiler) dropCopies(commandEnv *CommandEnv, writer io.Writer, bucket, former string, count int) error {
	for range 5 {
		shards, _, err := c.lookup(commandEnv, bucket)
		if err != nil || len(shards) == 0 || len(shards[0].Copies) <= count {
			return err
		}
		shard := shards[0]
		slices.SortStableFunc(shard.Copies, func(a, b string) int {
			rank := func(f string) int {
				switch {
				case f == former:
					return 0
				case slices.Contains(shard.UpToDate, f):
					return 1
				}
				return 2
			}
			return rank(a) - rank(b)
		})
		dropped := shard.Copies[count:]
		shard.Copies = shard.Copies[:count]
		shard.UpToDate = slices.DeleteFunc(shard.UpToDate, func(f string) bool { return !slices.Contains(shard.Copies, f) })
		if err = c.update(commandEnv, shard); err == nil {
			fmt.Fprintf(writer, "dropped the copy of %s\n", strings.Join(dropped, ", "))
			return nil
		}
		time.Sleep(time.Second) // the owner is naming its copies
	}
	return fmt.Errorf("%s has moved, but still has one copy more than before", bucket)
}
