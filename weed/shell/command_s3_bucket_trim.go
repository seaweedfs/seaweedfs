package shell

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_lifecycle_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/bootstrap"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/dailyrun"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/scheduler"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func init() {
	Commands = append(Commands, &commandS3BucketTrim{})
}

type commandS3BucketTrim struct {
}

func (c *commandS3BucketTrim) Name() string {
	return "s3.bucket.trim"
}

func (c *commandS3BucketTrim) Help() string {
	return `delete the objects of a bucket that were modified longest ago, and keep the newest

	A lifecycle rule deletes objects after a number of days. This deletes them
	when they take too much space, for data that is worth keeping only while
	there is room, such as caches or intermediate results. Run it regularly, for
	example in the admin_script plugin job.

	Example:
		# show what would be deleted to keep 100 GiB
		s3.bucket.trim -name=<bucket_name> -keepNewestMB=102400

		# delete it
		s3.bucket.trim -name=<bucket_name> -keepNewestMB=102400 -apply

		# keep 10 GiB below tmp/, or all of the last 3 days if that is more
		s3.bucket.trim -name=<bucket_name> -prefix=tmp/ -keepNewestMB=10240 -minAge=72h -apply

	Objects modified within -minAge, 24 hours by default, always stay. The age is
	the time since the last modification, to the minute.

	The size is what the objects add up to. A bucket quota goes by what the
	volumes hold, which can be more: unfinished uploads count there, and so do
	deleted objects on erasure coded volumes.

	An S3 server deletes the objects as it does for a lifecycle rule. It looks at
	each one again, and leaves it if it has changed since it was listed.

	Buckets with versioning are refused, since a deleted object stays there as a
	noncurrent version, and so are buckets with a remote mount, since the delete
	would reach the remote storage. Table buckets are refused too, since the
	oldest files there can still be part of a table.
`
}

func (c *commandS3BucketTrim) HasTag(CommandTag) bool {
	return false
}

func (c *commandS3BucketTrim) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	trimCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	bucketName := trimCommand.String("name", "", "bucket name")
	prefix := trimCommand.String("prefix", "", "look only at objects whose key starts with this")
	keepNewestMB := trimCommand.Int64("keepNewestMB", 0, "how much to keep, in MiB; the objects modified longest ago go first")
	minAge := trimCommand.Duration("minAge", 24*time.Hour, "keep objects modified within this time, even if they take more than -keepNewestMB")
	deletesPerSecond := trimCommand.Float64("deletesPerSecond", 0, "limit the number of deletes per second, 0 for no limit")
	apply := trimCommand.Bool("apply", false, "actually delete the objects")
	if err = trimCommand.Parse(args); err != nil {
		return err
	}

	if *bucketName == "" {
		return fmt.Errorf("empty bucket name")
	}
	if *keepNewestMB <= 0 || *keepNewestMB > math.MaxInt64>>20 {
		return fmt.Errorf("-keepNewestMB must say how much to keep, got %d", *keepNewestMB)
	}
	if *minAge < 0 || *deletesPerSecond < 0 {
		return fmt.Errorf("-minAge and -deletesPerSecond can not be negative")
	}
	infoAboutSimulationMode(writer, *apply, "-apply")

	bucketsPath, err := readFilerBucketsPath(commandEnv)
	if err != nil {
		return fmt.Errorf("read buckets: %w", err)
	}
	bucket, _, _, err := filer_pb.GetEntry(context.Background(), commandEnv, util.NewFullPath(bucketsPath, *bucketName))
	if err != nil {
		return fmt.Errorf("lookup bucket %s: %w", *bucketName, err)
	}
	mappings, err := filer.ReadMountMappings(commandEnv.option.GrpcDialOption, commandEnv.FilerAddress(), commandEnv.option.FilerTokenSource)
	if err != nil {
		return fmt.Errorf("read remote mounts: %w", err)
	}
	if err = checkTrimmable(bucket, bucketsPath, slices.Collect(maps.Keys(mappings.GetMappings()))); err != nil {
		return err
	}

	return commandEnv.WithFilerClient(true, func(filerClient filer_pb.SeaweedFilerClient) error {
		t := &bucketTrim{
			filerClient: filerClient,
			bucketsPath: bucketsPath,
			bucket:      *bucketName,
			prefix:      *prefix,
			keep:        *keepNewestMB << 20,
			tooNew:      time.Now().Add(-*minAge).Unix() / 60,
		}
		ctx := context.Background()
		plan, err := t.plan(ctx)
		if err != nil {
			return fmt.Errorf("list bucket %s: %w", t.bucket, err)
		}
		fmt.Fprintf(writer, "%s/%s has %d objects of %s, %s may stay\n", t.bucket, t.prefix, plan.objects,
			util.BytesToHumanReadable(uint64(plan.total)), util.BytesToHumanReadable(uint64(t.keep)))
		if plan.total <= t.keep {
			return nil
		}
		if plan.oldEnough < plan.total-t.keep {
			fmt.Fprintf(writer, "only %s are older than %v\n", util.BytesToHumanReadable(uint64(plan.oldEnough)), *minAge)
		}

		remove, verb := func(*bootstrap.Entry) (bool, error) { return true, nil }, "would delete"
		if *apply {
			conf, err := filerClient.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
			if err != nil {
				return fmt.Errorf("get filer configuration: %w", err)
			}
			client, closeConn, err := connectS3Lifecycle(ctx, commandEnv, conf.FilerGroup)
			if err != nil {
				return err
			}
			defer closeConn()
			var limiter *rate.Limiter
			if *deletesPerSecond > 0 {
				limiter = rate.NewLimiter(rate.Limit(*deletesPerSecond), 1)
			}
			remove, verb = t.remover(ctx, client, limiter), "deleted"
		}
		result, err := t.trim(ctx, plan, remove)
		fmt.Fprintf(writer, "%s %d objects of %s", verb, result.objects, util.BytesToHumanReadable(uint64(result.bytes)))
		if result.objects > 0 {
			fmt.Fprintf(writer, ", last modified until %s", result.until.UTC().Format(time.RFC3339))
		}
		fmt.Fprintln(writer)
		return err
	})
}

// checkTrimmable refuses a bucket where a delete does not free the space, or
// deletes more than the object here.
func checkTrimmable(bucket *filer_pb.Entry, bucketsPath string, remoteMounts []string) error {
	if status := string(bucket.Extended[s3_constants.ExtVersioningKey]); status != "" {
		return fmt.Errorf("bucket %s has versioning %s: a deleted object would stay as a noncurrent version", bucket.Name, status)
	}
	if s3tables.IsTableBucketEntry(bucket) {
		return fmt.Errorf("bucket %s is a table bucket: its oldest files can still be part of a table", bucket.Name)
	}
	dir := bucketsPath + "/" + bucket.Name + "/"
	for _, mount := range remoteMounts {
		mountDir := strings.TrimSuffix(mount, "/") + "/"
		if strings.HasPrefix(mountDir, dir) || strings.HasPrefix(dir, mountDir) {
			return fmt.Errorf("bucket %s has a remote mount at %s: the deletes would reach the remote storage", bucket.Name, mount)
		}
	}
	return nil
}

// bucketTrim deletes the oldest objects of a bucket. It keeps no list of them:
// one listing adds up their sizes by the minute they were last modified, which
// tells up to which minute to delete, and a second one deletes.
//
// It counts what stays, not what goes, and goes by the listed objects alone.
// An object that something else deletes meanwhile, such as a second run, is not
// made up for by another one. Neither is one whose delete does not lower the
// used bytes of the volumes, as on erasure coded volumes.
type bucketTrim struct {
	filerClient filer_pb.SeaweedFilerClient
	bucketsPath string
	bucket      string
	prefix      string
	keep        int64 // bytes to leave
	tooNew      int64 // objects modified in this minute or later stay
}

type trimPlan struct {
	objects   int64
	total     int64 // bytes of all objects with the prefix
	oldEnough int64 // bytes of those that may be deleted
	until     int64 // the last minute to delete from
	stay      int64 // how many bytes of that minute stay
}

type trimResult struct {
	objects int64
	bytes   int64
	until   time.Time
}

func (t *bucketTrim) plan(ctx context.Context) (p trimPlan, err error) {
	byMinute := make(map[int64]int64)
	if err = t.list(ctx, func(entry *bootstrap.Entry) error {
		p.objects++
		p.total += entry.Size
		if minute := unixMinute(entry); minute < t.tooNew {
			p.oldEnough += entry.Size
			byMinute[minute] += entry.Size
		}
		return nil
	}); err != nil {
		return p, err
	}

	p.until = math.MinInt64
	if p.total <= t.keep {
		return p, nil
	}
	// what is too new stays, then the next newest minutes as long as they fit
	p.stay = t.keep - (p.total - p.oldEnough)
	for _, minute := range slices.Backward(slices.Sorted(maps.Keys(byMinute))) {
		if byMinute[minute] > p.stay {
			p.until = minute
			break
		}
		p.stay -= byMinute[minute]
	}
	return p, nil
}

// maxTrimFailures is how many objects may fail before a run gives up. A single
// one that can not be deleted must not keep all the others.
const maxTrimFailures = 10

// trim calls remove for the objects of the plan, which tells whether it deleted
// the object.
func (t *bucketTrim) trim(ctx context.Context, p trimPlan, remove func(*bootstrap.Entry) (bool, error)) (r trimResult, err error) {
	failures := 0
	var lastFailure error
	err = t.list(ctx, func(entry *bootstrap.Entry) error {
		minute := unixMinute(entry)
		if minute >= t.tooNew || minute > p.until {
			return nil
		}
		if minute == p.until && entry.Size <= p.stay {
			p.stay -= entry.Size
			return nil
		}
		deleted, err := remove(entry)
		if err != nil {
			failures, lastFailure = failures+1, err
			if failures == maxTrimFailures {
				return errors.New("giving up")
			}
			return nil
		}
		if !deleted {
			return nil
		}
		r.objects++
		r.bytes += entry.Size
		if entry.ModTime.After(r.until) {
			r.until = entry.ModTime
		}
		return nil
	})
	if lastFailure != nil {
		err = errors.Join(err, fmt.Errorf("%d objects could not be deleted, the last one: %w", failures, lastFailure))
	}
	return r, err
}

func unixMinute(entry *bootstrap.Entry) int64 {
	return entry.ModTime.Unix() / 60
}

// list walks the objects as a lifecycle rule with this prefix would, without
// folder objects, which take no space, and unfinished uploads.
func (t *bucketTrim) list(ctx context.Context, fn func(*bootstrap.Entry) error) error {
	inputs := []engine.CompileInput{{Bucket: t.bucket, Rules: []*s3lifecycle.Rule{{
		ID: "trim", Status: s3lifecycle.StatusEnabled, Prefix: t.prefix, ExpirationDays: 1,
	}}}}
	rules := engine.New()
	rules.Compile(inputs, engine.CompileOptions{PriorStates: scheduler.AllActivePriorStates(inputs)})
	return dailyrun.FilerListFunc(t.filerClient, t.bucketsPath, rules.Snapshot())(ctx, t.bucket, "", func(entry *bootstrap.Entry) error {
		if !strings.HasPrefix(entry.Path, t.prefix) || strings.HasSuffix(entry.Path, "/") || strings.HasPrefix(entry.Path, s3_constants.MultipartUploadsFolder+"/") {
			return nil
		}
		return fn(entry)
	})
}

// remover deletes through the S3 server, which compares the object with the
// listed one first.
func (t *bucketTrim) remover(ctx context.Context, client dailyrun.LifecycleClient, limiter *rate.Limiter) func(*bootstrap.Entry) (bool, error) {
	recorder := &deleteRecorder{LifecycleClient: client}
	dispatcher := &dailyrun.WalkerDispatcher{Client: recorder, Limiter: limiter}
	action := &engine.CompiledAction{
		Bucket: t.bucket,
		Key:    s3lifecycle.ActionKey{Bucket: t.bucket, ActionKind: s3lifecycle.ActionKindExpirationDays},
	}
	return func(entry *bootstrap.Entry) (bool, error) {
		err := dispatcher.Delete(ctx, action, entry)
		return err == nil && recorder.deleted, err
	}
}

// deleteRecorder keeps what the dispatcher does not tell: whether the server
// deleted the object, or found it changed or gone.
type deleteRecorder struct {
	dailyrun.LifecycleClient
	deleted bool
}

func (r *deleteRecorder) LifecycleDelete(ctx context.Context, req *s3_lifecycle_pb.LifecycleDeleteRequest) (*s3_lifecycle_pb.LifecycleDeleteResponse, error) {
	resp, err := r.LifecycleClient.LifecycleDelete(ctx, req)
	r.deleted = resp.GetOutcome() == s3_lifecycle_pb.LifecycleDeleteOutcome_DONE
	return resp, err
}

// connectS3Lifecycle connects to the first S3 server of the filer group that
// takes lifecycle deletes from this shell.
func connectS3Lifecycle(ctx context.Context, commandEnv *CommandEnv, filerGroup string) (dailyrun.LifecycleClient, func(), error) {
	var endpoints []string
	if err := commandEnv.MasterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
		resp, err := client.ListClusterNodes(ctx, &master_pb.ListClusterNodesRequest{
			ClientType: cluster.S3Type,
			FilerGroup: filerGroup,
		})
		for _, node := range resp.GetClusterNodes() {
			endpoints = append(endpoints, node.Address) // S3 servers register their gRPC address
		}
		return err
	}); err != nil {
		return nil, nil, fmt.Errorf("list s3 servers: %w", err)
	}
	if len(endpoints) == 0 {
		return nil, nil, fmt.Errorf("no s3 server in filer group %q to delete the objects", filerGroup)
	}

	var errs []error
	for _, endpoint := range endpoints {
		conn, err := dialS3Lifecycle(ctx, endpoint, commandEnv.option.GrpcDialOption)
		if err == nil {
			return &lifecycleClientCallable{c: s3_lifecycle_pb.NewSeaweedS3LifecycleInternalClient(conn)}, func() { conn.Close() }, nil
		}
		errs = append(errs, fmt.Errorf("s3 server %s: %w", endpoint, err))
	}
	return nil, nil, errors.Join(errs...)
}

func dialS3Lifecycle(ctx context.Context, endpoint string, option grpc.DialOption) (*grpc.ClientConn, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, err := pb.GrpcDial(ctx, endpoint, false, option)
	if err != nil {
		return nil, err
	}
	authCtx, _ := credential.WithS3InternalAdminAuth(ctx)
	if _, err = s3_lifecycle_pb.NewSeaweedS3LifecycleInternalClient(conn).LifecycleReady(authCtx, &s3_lifecycle_pb.LifecycleReadyRequest{}); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}
