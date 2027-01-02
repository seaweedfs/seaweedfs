package shell

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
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
	return `delete the objects of a bucket that were written longest ago, and keep the newest

	A lifecycle rule deletes objects after a number of days. This deletes them
	when they take too much space, for data that is worth keeping only while
	there is room, such as caches or intermediate results. The s3_bucket_trim
	plugin job runs it regularly, for the buckets and directories it is given.

	Example:
		# show what would be deleted to keep 100 GiB
		s3.bucket.trim -name=<bucket_name> -keepNewestMB=102400

		# delete it
		s3.bucket.trim -name=<bucket_name> -keepNewestMB=102400 -apply

		# keep 10 GiB below tmp/, or all of the last 3 days if that is more
		s3.bucket.trim -name=<bucket_name> -prefix=tmp/ -keepNewestMB=10240 -minAge=72h -apply

		# when the bucket takes more than 80% of its quota, delete that much below tmp/
		s3.bucket.trim -name=<bucket_name> -prefix=tmp/ -quotaPercent=80 -apply

		# the same, but objects of today may go too, except for those of the last hour
		s3.bucket.trim -name=<bucket_name> -prefix=tmp/ -quotaPercent=80 -minAge=1h -apply

	Objects written within -minAge, 24 hours by default, always stay. So a bucket
	that fills within a day can stay over its limit, and a lower -minAge changes
	that. The age is the time since an object was created or last modified,
	whichever was later, to the minute. A copy can have the modification time of
	what it was copied from. The filer hears of the writes to a file that is open
	on a mount every two minutes, unless the mount has another
	-metadataFlushSeconds: with less than -minAge=5m, such a file can go while it
	is still being written.

	With -keepNewestMB the size is what the objects add up to. A bucket quota
	goes by what the volumes hold, which can be more: unfinished uploads count
	there, and so do deleted objects on erasure coded volumes.

	With -quotaPercent nothing is listed while the volumes hold no more than
	that. Otherwise it deletes as many bytes as they hold too much, but stops
	once all objects of the bucket add up to no more than the percentage:
	unfinished uploads count in the volumes too, and so do deleted objects for
	some seconds. Compressed objects and files with holes free less than their
	size, so it can take several runs, a minute apart. It fails if the objects
	below -prefix, or those older than -minAge, are not enough. Buckets with
	erasure coded volumes are refused, since what is deleted there still counts.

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

	options, err := ParseBucketTrimOptions(args, os.Stderr)
	if err != nil {
		return err
	}
	infoAboutSimulationMode(writer, options.Apply, "-apply")

	return TrimBucket(context.Background(), commandEnv, writer, options)
}

// BucketTrimOptions are the options of s3.bucket.trim.
type BucketTrimOptions struct {
	Bucket           string
	Prefix           string
	KeepNewestMB     int64
	QuotaPercent     float64 // instead of KeepNewestMB
	MinAge           time.Duration
	DeletesPerSecond float64
	Apply            bool
	// Progress is told now and then what a long run has done so far.
	Progress func(message string)
}

// ParseBucketTrimOptions reads the arguments of s3.bucket.trim. It prints the
// usage when it is asked for, or when a flag is wrong.
func ParseBucketTrimOptions(args []string, usage io.Writer) (options BucketTrimOptions, err error) {
	trimCommand := flag.NewFlagSet("s3.bucket.trim", flag.ContinueOnError)
	trimCommand.SetOutput(usage)
	trimCommand.StringVar(&options.Bucket, "name", "", "bucket name")
	trimCommand.StringVar(&options.Prefix, "prefix", "", "look only at objects whose key starts with this")
	trimCommand.Int64Var(&options.KeepNewestMB, "keepNewestMB", 0, "how much to keep, in MiB; the objects written longest ago go first")
	trimCommand.Float64Var(&options.QuotaPercent, "quotaPercent", 0, "instead of -keepNewestMB, keep what lets the whole bucket take this percentage of its quota")
	trimCommand.DurationVar(&options.MinAge, "minAge", 24*time.Hour, "keep objects written within this time, even if that is more")
	trimCommand.Float64Var(&options.DeletesPerSecond, "deletesPerSecond", 0, "limit the number of deletes per second, 0 for no limit")
	trimCommand.BoolVar(&options.Apply, "apply", false, "actually delete the objects")
	if err = trimCommand.Parse(args); err != nil {
		return options, err
	}

	if trimCommand.NArg() > 0 {
		// the flags after it are not read, and one of them may be -prefix
		return options, fmt.Errorf("unexpected argument %q", trimCommand.Arg(0))
	}
	if options.Bucket == "" {
		return options, fmt.Errorf("empty bucket name")
	}
	if !s3_constants.IsValidBucketName(options.Bucket) {
		return options, fmt.Errorf("%q is not a bucket name, a directory in a bucket goes into -prefix", options.Bucket)
	}
	if (options.KeepNewestMB == 0) == (options.QuotaPercent == 0) {
		return options, fmt.Errorf("either -keepNewestMB or -quotaPercent must say how much to keep")
	}
	if options.KeepNewestMB < 0 || options.KeepNewestMB > math.MaxInt64>>20 {
		return options, fmt.Errorf("-keepNewestMB can not be %d", options.KeepNewestMB)
	}
	if !(options.QuotaPercent >= 0 && options.QuotaPercent <= 100) {
		return options, fmt.Errorf("-quotaPercent can not be %v", options.QuotaPercent)
	}
	if options.MinAge < 0 || options.DeletesPerSecond < 0 {
		return options, fmt.Errorf("-minAge and -deletesPerSecond can not be negative")
	}
	return options, nil
}

// ErrStaysOverQuotaPercent is for a bucket that takes more than QuotaPercent of
// its quota also without all that could be deleted.
var ErrStaysOverQuotaPercent = errors.New("the bucket stays over the percentage of its quota")

// TrimBucket does what s3.bucket.trim does with these options, and writes to
// writer what it found and deleted.
func TrimBucket(ctx context.Context, commandEnv *CommandEnv, writer io.Writer, options BucketTrimOptions) error {
	return commandEnv.WithFilerClient(true, func(filerClient filer_pb.SeaweedFilerClient) error {
		conf, err := filerClient.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
		if err != nil {
			return fmt.Errorf("get filer configuration: %w", err)
		}
		bucketsPath := conf.DirBuckets
		lookup := &filer_pb.LookupDirectoryEntryRequest{Directory: bucketsPath, Name: options.Bucket}
		found, err := filer_pb.LookupEntry(ctx, filerClient, lookup)
		if err != nil {
			return fmt.Errorf("lookup bucket %s: %w", options.Bucket, err)
		}
		mounts, err := filer.ReadInsideFiler(ctx, filerClient, filer.DirectoryEtcRemote, filer.REMOTE_STORAGE_MOUNT_FILE)
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			return fmt.Errorf("read remote mounts: %w", err)
		}
		mappings, err := filer.UnmarshalRemoteStorageMappings(mounts)
		if err != nil {
			return fmt.Errorf("read remote mounts: %w", err)
		}
		if err = checkTrimmable(found.Entry, bucketsPath, slices.Collect(maps.Keys(mappings.GetMappings()))); err != nil {
			return err
		}

		t := &bucketTrim{
			filerClient: filerClient,
			bucketsPath: bucketsPath,
			bucket:      options.Bucket,
			prefix:      options.Prefix,
			counted:     options.Prefix,
			keep:        options.KeepNewestMB << 20,
			tooNew:      time.Now().Add(-options.MinAge).Unix() / 60,
			progress:    options.Progress,
			reported:    time.Now(),
		}
		var quota, used, limit int64 // with QuotaPercent
		if options.QuotaPercent > 0 {
			readUsage := func() error {
				found, err := filer_pb.LookupEntry(ctx, filerClient, lookup)
				if err != nil {
					return fmt.Errorf("lookup bucket %s: %w", t.bucket, err)
				}
				if quota = found.Entry.Quota; quota <= 0 {
					return fmt.Errorf("bucket %s has no quota", t.bucket)
				}
				limit = int64(float64(quota) * options.QuotaPercent / 100)
				used, err = bucketUsage(ctx, commandEnv, conf.FilerGroup, t.bucket)
				return err
			}
			if err = readUsage(); err != nil {
				return err
			}
			fmt.Fprintf(writer, "bucket %s takes %s of its quota of %s, %s may stay\n", t.bucket,
				util.BytesToHumanReadable(uint64(used)), util.BytesToHumanReadable(uint64(quota)), util.BytesToHumanReadable(uint64(limit)))
			if used <= limit {
				return nil
			}
			t.counted = ""
			t.keepOf = func(total int64) (int64, error) {
				// both can have changed while the bucket was listed
				err := readUsage()
				return total - max(min(used, total)-limit, 0), err
			}
		}
		plan, err := t.plan(ctx)
		if err != nil {
			return fmt.Errorf("list bucket %s: %w", t.bucket, err)
		}
		fmt.Fprintf(writer, "%s/%s has %d objects of %s, %s may stay\n", t.bucket, t.counted, plan.objects,
			util.BytesToHumanReadable(uint64(plan.total)), util.BytesToHumanReadable(uint64(t.keep)))
		if plan.total <= t.keep {
			if used > limit {
				fmt.Fprintf(writer, "the volumes hold %s more, such as deleted objects that still count and unfinished uploads\n", util.BytesToHumanReadable(uint64(used-plan.total)))
			}
			return nil
		}
		short := plan.mayGo < plan.total-t.keep
		if short {
			which := ""
			if t.prefix != t.counted {
				which = "below " + t.prefix + " and "
			}
			fmt.Fprintf(writer, "only %s are %solder than %v\n", util.BytesToHumanReadable(uint64(plan.mayGo)), which, max(options.MinAge, time.Minute))
		}

		remove := func(*bootstrap.Entry) (bool, error) { return true, nil }
		t.verb = "would delete"
		if options.Apply {
			client, closeConn, err := connectS3Lifecycle(ctx, commandEnv, conf.FilerGroup)
			if err != nil {
				return err
			}
			defer closeConn()
			var limiter *rate.Limiter
			if options.DeletesPerSecond > 0 {
				limiter = rate.NewLimiter(rate.Limit(options.DeletesPerSecond), 1)
			}
			remove, t.verb = t.remover(ctx, client, limiter), "deleted"
		}
		result, err := t.trim(ctx, plan, remove)
		fmt.Fprintf(writer, "%s %d objects of %s", t.verb, result.objects, util.BytesToHumanReadable(uint64(result.bytes)))
		if result.objects > 0 {
			fmt.Fprintf(writer, ", written until %s", result.until.UTC().Format(time.RFC3339))
		}
		fmt.Fprintln(writer)
		if err == nil && short && options.Apply && options.QuotaPercent > 0 {
			err = ErrStaysOverQuotaPercent
		}
		return err
	})
}

// bucketUsage is what the volumes of a bucket hold, as its quota counts it: one
// copy, without what is deleted but not vacuumed yet. It refuses erasure coded
// volumes, which only tell how many files are deleted, not how many bytes.
func bucketUsage(ctx context.Context, commandEnv *CommandEnv, filerGroup, bucket string) (used int64, err error) {
	collection := bucket
	if filerGroup != "" {
		collection = filerGroup + "_" + bucket
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	erasureCoded := false
	if err = commandEnv.MasterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
		list, err := client.CollectionList(ctx, &master_pb.CollectionListRequest{IncludeEcVolumes: true})
		if err != nil {
			return err
		}
		for _, c := range list.Collections {
			erasureCoded = erasureCoded || c.Name == collection
		}
		resp, err := client.CollectionStatistics(ctx, &master_pb.CollectionStatisticsRequest{})
		for _, c := range resp.GetCollections() {
			if c.Collection == collection {
				used = int64(c.Size - min(c.DeletedByteCount, c.Size))
			}
		}
		return err
	}); err != nil {
		return 0, fmt.Errorf("usage of bucket %s: %w", bucket, err)
	}
	if erasureCoded {
		return 0, fmt.Errorf("bucket %s has erasure coded volumes: what is deleted there still counts for its quota", bucket)
	}
	return used, nil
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
// one listing adds up their sizes by the minute they were written, which tells
// up to which minute to delete, and a second one deletes.
//
// It counts what stays, not what goes. An object that something else deletes
// meanwhile, such as a second run, is not made up for by another one. This is
// also why it does not go by what the volumes hold alone: an object that was
// deleted just before still counts there.
type bucketTrim struct {
	filerClient filer_pb.SeaweedFilerClient
	bucketsPath string
	bucket      string
	prefix      string // of the objects that may be deleted
	counted     string // prefix of those that count, which can be more
	keep        int64  // bytes to leave
	tooNew      int64  // objects written in this minute or later stay
	// keepOf, if set, tells keep once the objects that count are added up
	keepOf   func(total int64) (keep int64, err error)
	verb     string
	progress func(message string)
	reported time.Time // when progress was last called
}

// trimProgressInterval is how often a run reports what it has done so far. The
// admin server gives a job up after a day without a report.
var trimProgressInterval = 5 * time.Minute

func (t *bucketTrim) report(verb string, objects, bytes int64) {
	if t.progress == nil || time.Since(t.reported) < trimProgressInterval {
		return
	}
	t.reported = time.Now()
	t.progress(fmt.Sprintf("%s %d objects of %s", verb, objects, util.BytesToHumanReadable(uint64(bytes))))
}

type trimPlan struct {
	objects int64
	total   int64 // bytes of all objects that count
	mayGo   int64 // bytes of those that may be deleted
	until   int64 // the last minute to delete from
	stay    int64 // how many bytes of that minute stay
}

type trimResult struct {
	objects int64
	bytes   int64
	until   time.Time
}

func (t *bucketTrim) plan(ctx context.Context) (p trimPlan, err error) {
	byMinute := make(map[int64]int64)
	if err = t.list(ctx, t.counted, func(entry *bootstrap.Entry) error {
		p.objects++
		p.total += entry.Size
		if minute := writtenAt(entry).Unix() / 60; minute < t.tooNew && strings.HasPrefix(entry.Path, t.prefix) {
			p.mayGo += entry.Size
			byMinute[minute] += entry.Size
		}
		t.report("listed", p.objects, p.total)
		return nil
	}); err != nil {
		return p, err
	}
	if t.keepOf != nil {
		if t.keep, err = t.keepOf(p.total); err != nil {
			return p, err
		}
	}

	p.until = math.MinInt64
	if p.total <= t.keep {
		return p, nil
	}
	// what may not go stays, then the newest minutes of the others as long as they fit
	p.stay = t.keep - (p.total - p.mayGo)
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
	err = t.list(ctx, t.prefix, func(entry *bootstrap.Entry) error {
		t.report(t.verb, r.objects, r.bytes)
		minute := writtenAt(entry).Unix() / 60
		if minute >= t.tooNew || minute > p.until {
			return nil
		}
		if minute == p.until && entry.Size <= p.stay {
			p.stay -= entry.Size
			return nil
		}
		deleted, err := remove(entry)
		if err != nil && ctx.Err() != nil {
			return ctx.Err()
		}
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
		if written := writtenAt(entry); written.After(r.until) {
			r.until = written
		}
		return nil
	})
	if lastFailure != nil {
		err = errors.Join(err, fmt.Errorf("%d objects could not be deleted, the last one: %w", failures, lastFailure))
	}
	return r, err
}

// writtenAt is when the data of an object came here. Its modification time alone
// does not tell: cp -p, tar and rsync set it to that of the source.
func writtenAt(entry *bootstrap.Entry) time.Time {
	if entry.CreateTime.After(entry.ModTime) {
		return entry.CreateTime
	}
	return entry.ModTime
}

// list walks the objects as a lifecycle rule with this prefix would, without
// folder objects, which take no space, and unfinished uploads.
func (t *bucketTrim) list(ctx context.Context, prefix string, fn func(*bootstrap.Entry) error) error {
	inputs := []engine.CompileInput{{Bucket: t.bucket, Rules: []*s3lifecycle.Rule{{
		ID: "trim", Status: s3lifecycle.StatusEnabled, Prefix: prefix, ExpirationDays: 1,
	}}}}
	rules := engine.New()
	rules.Compile(inputs, engine.CompileOptions{PriorStates: scheduler.AllActivePriorStates(inputs)})
	return dailyrun.FilerListFunc(t.filerClient, t.bucketsPath, rules.Snapshot())(ctx, t.bucket, "", func(entry *bootstrap.Entry) error {
		if !strings.HasPrefix(entry.Path, prefix) || strings.HasSuffix(entry.Path, "/") || strings.HasPrefix(entry.Path, s3_constants.MultipartUploadsFolder+"/") {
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
	listCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := commandEnv.MasterClient.WithClient(listCtx, false, func(client master_pb.SeaweedClient) error {
		resp, err := client.ListClusterNodes(listCtx, &master_pb.ListClusterNodesRequest{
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
			return &listedS3LifecycleClient{c: s3_lifecycle_pb.NewSeaweedS3LifecycleInternalClient(conn)}, func() { conn.Close() }, nil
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
	authCtx, _ := credential.WithListedS3AdminAuth(ctx)
	if _, err = s3_lifecycle_pb.NewSeaweedS3LifecycleInternalClient(conn).LifecycleReady(authCtx, &s3_lifecycle_pb.LifecycleReadyRequest{}); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

// listedS3LifecycleClient is lifecycleClientCallable for an S3 server that the master listed.
type listedS3LifecycleClient struct {
	c s3_lifecycle_pb.SeaweedS3LifecycleInternalClient
}

func (l *listedS3LifecycleClient) LifecycleDelete(ctx context.Context, req *s3_lifecycle_pb.LifecycleDeleteRequest) (*s3_lifecycle_pb.LifecycleDeleteResponse, error) {
	ctx, _ = credential.WithListedS3AdminAuth(ctx)
	return l.c.LifecycleDelete(ctx, req)
}
