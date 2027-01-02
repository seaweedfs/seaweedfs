package s3_bucket_trim

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	pluginworker "github.com/seaweedfs/seaweedfs/weed/plugin/worker"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/shell"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
)

const (
	jobType = "s3_bucket_trim"

	trimsField  = "trims"  // in the configuration: a trim per line
	bucketParam = "bucket" // in a job: whose trims it runs

	defaultDetectionMinutes = 24 * 60
	lookupTimeout           = 10 * time.Second
)

func init() {
	pluginworker.RegisterHandler(pluginworker.HandlerFactory{
		JobType:  jobType,
		Category: pluginworker.CategoryDefault,
		Aliases:  []string{"s3-bucket-trim", "s3.bucket.trim"},
		Build: func(opts pluginworker.HandlerBuildOptions) (pluginworker.JobHandler, error) {
			return NewHandler(opts.GrpcDialOption), nil
		},
	})
}

// Handler keeps buckets, or directories in them, within a size. A job per
// bucket runs s3.bucket.trim for each line that its configuration has for the
// bucket, which deletes the objects that were written longest ago and keeps the
// newest that fit.
type Handler struct {
	grpcDialOption grpc.DialOption
}

func NewHandler(grpcDialOption grpc.DialOption) *Handler {
	return &Handler{grpcDialOption: grpcDialOption}
}

func (h *Handler) Capability() *plugin_pb.JobTypeCapability {
	return &plugin_pb.JobTypeCapability{
		JobType:                 jobType,
		CanDetect:               true,
		CanExecute:              true,
		MaxDetectionConcurrency: 1,
		MaxExecutionConcurrency: 1,
		DisplayName:             "S3 Bucket Trim",
		Description:             "Keep buckets and directories within a size: the objects written longest ago go first.",
		Weight:                  20,
	}
}

func (h *Handler) Descriptor() *plugin_pb.JobTypeDescriptor {
	return &plugin_pb.JobTypeDescriptor{
		JobType:           jobType,
		DisplayName:       "S3 Bucket Trim",
		Description:       "Keep buckets and directories within a size: delete the objects written longest ago, as s3.bucket.trim does.",
		Icon:              "bi bi-scissors",
		DescriptorVersion: 1,
		AdminConfigForm: &plugin_pb.ConfigForm{
			FormId:      "s3-bucket-trim-admin",
			Title:       "S3 Bucket Trim",
			Description: "Which buckets and directories to keep within which size.",
			Sections: []*plugin_pb.ConfigSection{
				{
					SectionId:   "trims",
					Title:       "Trims",
					Description: "A job per bucket runs the lines for it, the longest prefix first. If one of them is wrong, none of them runs.",
					Fields: []*plugin_pb.ConfigField{
						{
							Name:        trimsField,
							Label:       "Trims",
							Description: "One bucket or directory per line, with the options of s3.bucket.trim. Without -apply a job only tells what it would delete. End the -prefix of a directory with a slash. Objects written within 24 hours stay, also in a bucket that is over its limit, unless the line has a lower -minAge. One line of a bucket can have -quotaPercent: choose a detection interval in which the bucket does not fill up.",
							Placeholder: "-name=cache -keepNewestMB=102400 -apply\n-name=main -prefix=tmp/ -quotaPercent=80 -apply",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_STRING,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TEXTAREA,
						},
					},
				},
			},
			DefaultValues: map[string]*plugin_pb.ConfigValue{
				trimsField: {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: ""}},
			},
		},
		AdminRuntimeDefaults: &plugin_pb.AdminRuntimeDefaults{
			Enabled:                  false,
			DetectionIntervalMinutes: defaultDetectionMinutes,
			DetectionTimeoutSeconds:  60,
			RetryLimit:               1,
			RetryBackoffSeconds:      60,
			// a run lists all objects below its prefix, however long that takes
			ExecutionTimeoutSeconds:  math.MaxInt32,
			JobTypeMaxRuntimeSeconds: math.MaxInt32,
		},
		WorkerDefaultValues: map[string]*plugin_pb.ConfigValue{},
	}
}

// trim is a line of the configuration.
type trim struct {
	line    string
	target  string // bucket and prefix
	options shell.BucketTrimOptions
}

// readTrims reads the configured trims by bucket, and tells what is wrong with
// the lines that do not count. A bucket with such a line has no trims: what the
// line would delete from a directory counts in the bucket, and other objects
// would go for it.
func readTrims(config map[string]*plugin_pb.ConfigValue) (byBucket map[string][]trim, problems []string) {
	var trims []trim
	count := make(map[string]int)     // by target
	byQuota := make(map[string]int)   // lines with -quotaPercent, by bucket
	rejected := make(map[string]bool) // by bucket, "" when a line does not tell it
	for line := range strings.Lines(pluginworker.ReadStringConfig(config, trimsField, "")) {
		if line = strings.TrimSpace(line); line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		_, args, _ := shell.SplitScriptCommand("s3.bucket.trim " + line)
		options, err := shell.ParseBucketTrimOptions(args, io.Discard)
		if shell.HasOpenQuote(line) {
			// -prefix=" would stand for the whole bucket
			err = errors.New("it ends inside quotes, or with a backslash")
		}
		// a misplaced quote, or a missing space, puts other options into the name
		if !s3_constants.IsValidBucketName(options.Bucket) || strings.ContainsAny(options.Bucket, " \t\"'=") {
			if err == nil {
				err = fmt.Errorf("%q is not a bucket name", options.Bucket)
			}
			options.Bucket = ""
		}
		if err != nil {
			problems = append(problems, fmt.Sprintf("%s: %v", line, err))
			rejected[options.Bucket] = true
			continue
		}
		target := options.Bucket + "/" + options.Prefix
		count[target]++
		if options.QuotaPercent > 0 {
			byQuota[options.Bucket]++
		}
		trims = append(trims, trim{line, target, options})
	}

	byBucket = make(map[string][]trim)
	for _, t := range trims {
		bucket, double := t.options.Bucket, ""
		if count[t.target] > 1 {
			double = "for " + t.target
		} else if t.options.QuotaPercent > 0 && byQuota[bucket] > 1 {
			// each of them would delete for the same excess
			double = "with -quotaPercent for " + bucket
		}
		if double != "" {
			problems = append(problems, fmt.Sprintf("%s: there is more than one line %s", t.line, double))
			rejected[bucket] = true
			continue
		}
		byBucket[bucket] = append(byBucket[bucket], t)
	}
	for _, bucket := range slices.Sorted(maps.Keys(byBucket)) {
		if rejected[bucket] || rejected[""] {
			problems = append(problems, fmt.Sprintf("bucket %s is not trimmed until the lines above are right", bucket))
			delete(byBucket, bucket)
		}
	}
	for _, trims := range byBucket {
		// what goes from a directory makes room in its bucket too
		slices.SortStableFunc(trims, func(a, b trim) int { return cmp.Compare(len(b.options.Prefix), len(a.options.Prefix)) })
		// the whole bucket counts for -quotaPercent: only what contains its directory comes later
		if at := slices.IndexFunc(trims, func(t trim) bool { return t.options.QuotaPercent > 0 }); at >= 0 {
			directory := trims[at].options.Prefix
			order := func(t trim) int {
				switch {
				case t.options.QuotaPercent > 0:
					return 1
				case strings.HasPrefix(directory, t.options.Prefix):
					return 2
				}
				return 0
			}
			slices.SortStableFunc(trims, func(a, b trim) int { return cmp.Compare(order(a), order(b)) })
		}
	}
	return byBucket, problems
}

func (h *Handler) Detect(ctx context.Context, request *plugin_pb.RunDetectionRequest, sender pluginworker.DetectionSender) error {
	if request == nil || sender == nil {
		return fmt.Errorf("detect: nil request or sender")
	}
	if request.JobType != "" && request.JobType != jobType {
		return fmt.Errorf("job type %q is not handled by s3 bucket trim handler", request.JobType)
	}
	byBucket, problems := readTrims(request.GetAdminConfigValues())
	if len(byBucket) == 0 && len(problems) == 0 {
		_ = sender.SendActivity(pluginworker.BuildDetectorActivity("skipped", "no bucket is configured", nil))
		return sender.SendComplete(&plugin_pb.DetectionComplete{JobType: jobType, Success: true})
	}

	// The configuration is for all filer groups, and a request for one of them.
	absent := h.absentBuckets(ctx, request.GetClusterContext(), slices.Sorted(maps.Keys(byBucket)))
	for _, bucket := range absent {
		delete(byBucket, bucket)
	}
	if len(absent) > 0 {
		_ = sender.SendActivity(pluginworker.BuildDetectorActivity("skipped", fmt.Sprintf("not in filer group %q: %s", request.GetClusterContext().GetFilerGroup(), strings.Join(absent, ", ")), nil))
	}

	var proposals []*plugin_pb.JobProposal
	for _, bucket := range slices.Sorted(maps.Keys(byBucket)) {
		var keep []string
		for _, t := range byBucket[bucket] {
			size := util.BytesToHumanReadable(uint64(t.options.KeepNewestMB) << 20)
			if t.options.QuotaPercent > 0 {
				size = fmt.Sprintf("what fits %v%% of the bucket quota", t.options.QuotaPercent)
			}
			if !t.options.Apply {
				size += " (simulation)"
			}
			keep = append(keep, fmt.Sprintf("%s: %s", t.target, size))
		}
		proposals = append(proposals, &plugin_pb.JobProposal{
			JobType:    jobType,
			ProposalId: fmt.Sprintf("s3-bucket-trim-%s-%d", bucket, time.Now().UnixNano()),
			DedupeKey:  fmt.Sprintf("%s:%s", jobType, bucket),
			Priority:   plugin_pb.JobPriority_JOB_PRIORITY_LOW,
			Summary:    "Keep the newest objects of " + strings.Join(keep, ", "),
			Parameters: map[string]*plugin_pb.ConfigValue{
				bucketParam: {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: bucket}},
			},
		})
	}
	if len(proposals) > 0 {
		if err := sender.SendProposals(&plugin_pb.DetectionProposals{JobType: jobType, Proposals: proposals}); err != nil {
			return err
		}
	}
	for _, problem := range problems {
		_ = sender.SendActivity(pluginworker.BuildDetectorActivity("config", problem, nil))
	}
	// the admin drops the proposals of a failed detection
	return sender.SendComplete(&plugin_pb.DetectionComplete{
		JobType:        jobType,
		Success:        len(problems) == 0 || len(proposals) > 0,
		ErrorMessage:   strings.Join(problems, "; "),
		TotalProposals: int32(len(proposals)),
	})
}

// absentBuckets returns the buckets that the filer does not have. One that cannot
// be looked up is not among them: its job tells what is wrong.
func (h *Handler) absentBuckets(ctx context.Context, clusterContext *plugin_pb.ClusterContext, buckets []string) (absent []string) {
	if len(buckets) == 0 || len(clusterContext.GetFilerAddresses()) == 0 {
		return nil
	}
	ctx, cancelLookup := context.WithTimeout(ctx, lookupTimeout)
	defer cancelLookup()
	commandEnv, cancel, err := pluginworker.NewShellCommandEnv(ctx, clusterContext, h.grpcDialOption)
	if err != nil {
		return nil
	}
	defer cancel()
	_ = commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		conf, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
		if err != nil {
			return err
		}
		for _, bucket := range buckets {
			_, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: conf.DirBuckets, Name: bucket})
			if errors.Is(err, filer_pb.ErrNotFound) {
				absent = append(absent, bucket)
			}
		}
		return nil
	})
	return absent
}

func (h *Handler) Execute(ctx context.Context, request *plugin_pb.ExecuteJobRequest, sender pluginworker.ExecutionSender) error {
	if request == nil || request.Job == nil || sender == nil {
		return fmt.Errorf("execute: nil request/job/sender")
	}
	if request.Job.JobType != "" && request.Job.JobType != jobType {
		return fmt.Errorf("job type %q is not handled by s3 bucket trim handler", request.Job.JobType)
	}
	bucket := pluginworker.ReadStringConfig(request.Job.Parameters, bucketParam, "")
	complete := func(summary string, err error) error {
		completed := &plugin_pb.JobCompleted{
			JobId:   request.Job.JobId,
			JobType: jobType,
			Success: err == nil,
			Result:  &plugin_pb.JobResult{Summary: summary},
		}
		if err != nil {
			completed.ErrorMessage = strings.ReplaceAll(err.Error(), "\n", "; ")
		}
		return sender.SendCompleted(completed)
	}
	// A job can wait behind others, so it goes by what is configured now.
	byBucket, _ := readTrims(request.GetAdminConfigValues())
	trims := byBucket[bucket]
	if len(trims) == 0 {
		return complete(fmt.Sprintf("no trim can run for bucket %q as it is configured now", bucket), nil)
	}

	commandEnv, cancel, err := pluginworker.NewShellCommandEnv(ctx, request.GetClusterContext(), h.grpcDialOption)
	if err != nil {
		return complete("", err)
	}
	defer cancel()
	var out bytes.Buffer
	var errs []error
	var failed []string // prefixes
	for _, t := range trims {
		if slices.ContainsFunc(failed, func(prefix string) bool { return strings.HasPrefix(prefix, t.options.Prefix) }) {
			// what the failed one left counts here too, and others would go for it
			fmt.Fprintf(&out, "%s skipped, since a trim below it failed\n", t.target)
			continue
		}
		if len(failed) > 0 && t.options.QuotaPercent > 0 {
			fmt.Fprintf(&out, "%s skipped, since another trim of the bucket failed\n", t.target)
			continue
		}
		t.options.Progress = func(message string) {
			_ = sender.SendProgress(&plugin_pb.JobProgressUpdate{
				JobId: request.Job.JobId, JobType: jobType,
				State: plugin_pb.JobState_JOB_STATE_RUNNING, Stage: "trimming",
				Message: fmt.Sprintf("%s: %s", t.target, message),
			})
		}
		t.options.Progress("listing")
		if err = shell.TrimBucket(ctx, commandEnv, &out, t.options); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", t.target, err))
			if !errors.Is(err, shell.ErrStaysOverQuotaPercent) { // it has nothing left to delete
				failed = append(failed, t.options.Prefix)
			}
		}
	}
	return complete(strings.ReplaceAll(strings.TrimSpace(out.String()), "\n", "; "), errors.Join(errs...))
}

var _ pluginworker.JobHandler = (*Handler)(nil)
