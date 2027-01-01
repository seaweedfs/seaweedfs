package s3_bucket_trim

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	pluginworker "github.com/seaweedfs/seaweedfs/weed/plugin/worker"
	"github.com/seaweedfs/seaweedfs/weed/shell"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
)

const (
	jobType = "s3_bucket_trim"

	trimsField = "trims" // in the configuration: a trim per line
	trimParam  = "trim"  // in a job: its line

	defaultDetectionMinutes = 24 * 60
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

// Handler keeps buckets, or directories in them, within a size. For each line
// of its configuration a job runs s3.bucket.trim, which deletes the objects
// that were modified longest ago and keeps the newest that fit.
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
		Description:             "Keep buckets and directories within a size: the objects modified longest ago go first.",
		Weight:                  20,
	}
}

func (h *Handler) Descriptor() *plugin_pb.JobTypeDescriptor {
	return &plugin_pb.JobTypeDescriptor{
		JobType:           jobType,
		DisplayName:       "S3 Bucket Trim",
		Description:       "Keep buckets and directories within a size: delete the objects modified longest ago, as s3.bucket.trim does.",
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
					Description: "Each line runs as a job of its own.",
					Fields: []*plugin_pb.ConfigField{
						{
							Name:        trimsField,
							Label:       "Trims",
							Description: "One bucket or directory per line, with the options of s3.bucket.trim. Without -apply a job only tells what it would delete. End the -prefix of a directory with a slash.",
							Placeholder: "-name=cache -keepNewestMB=102400 -apply\n-name=main -prefix=tmp/ -keepNewestMB=10240 -minAge=72h -apply",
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

// trimLines are the configured trims, without empty lines and comments.
func trimLines(config map[string]*plugin_pb.ConfigValue) (lines []string) {
	for line := range strings.Lines(pluginworker.ReadStringConfig(config, trimsField, "")) {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
			lines = append(lines, line)
		}
	}
	return lines
}

// parseTrim reads a line as weed shell reads the options of s3.bucket.trim.
func parseTrim(line string) (shell.BucketTrimOptions, error) {
	_, args, _ := shell.SplitScriptCommand("s3.bucket.trim " + line)
	return shell.ParseBucketTrimOptions(args, io.Discard)
}

func (h *Handler) Detect(ctx context.Context, request *plugin_pb.RunDetectionRequest, sender pluginworker.DetectionSender) error {
	if request == nil || sender == nil {
		return fmt.Errorf("detect: nil request or sender")
	}
	if request.JobType != "" && request.JobType != jobType {
		return fmt.Errorf("job type %q is not handled by s3 bucket trim handler", request.JobType)
	}
	lines := trimLines(request.GetAdminConfigValues())
	if len(lines) == 0 {
		_ = sender.SendActivity(pluginworker.BuildDetectorActivity("skipped", "no bucket is configured", nil))
		return sender.SendComplete(&plugin_pb.DetectionComplete{JobType: jobType, Success: true})
	}

	type trim struct {
		line, target string
		options      shell.BucketTrimOptions
	}
	var trims []trim
	var problems []string
	count := make(map[string]int) // by target
	for _, line := range lines {
		options, err := parseTrim(line)
		if err != nil {
			problems = append(problems, fmt.Sprintf("%s: %v", line, err))
			continue
		}
		target := options.Bucket + "/" + options.Prefix
		count[target]++
		trims = append(trims, trim{line, target, options})
	}
	// What goes from a directory also makes room in its bucket, so it goes first.
	slices.SortStableFunc(trims, func(a, b trim) int { return cmp.Compare(len(b.options.Prefix), len(a.options.Prefix)) })

	var proposals []*plugin_pb.JobProposal
	for _, trim := range trims {
		if count[trim.target] > 1 {
			problems = append(problems, fmt.Sprintf("%s: there is more than one line for %s", trim.line, trim.target))
			continue
		}
		summary := fmt.Sprintf("Keep the newest %s of %s", util.BytesToHumanReadable(uint64(trim.options.KeepNewestMB)<<20), trim.target)
		if !trim.options.Apply {
			summary += " (simulation)"
		}
		proposals = append(proposals, &plugin_pb.JobProposal{
			JobType:    jobType,
			ProposalId: fmt.Sprintf("s3-bucket-trim-%s-%d", trim.target, time.Now().UnixNano()),
			DedupeKey:  fmt.Sprintf("%s:%s", jobType, trim.target),
			Priority:   plugin_pb.JobPriority_JOB_PRIORITY_LOW,
			Summary:    summary,
			Parameters: map[string]*plugin_pb.ConfigValue{
				trimParam: {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: trim.line}},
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

func (h *Handler) Execute(ctx context.Context, request *plugin_pb.ExecuteJobRequest, sender pluginworker.ExecutionSender) error {
	if request == nil || request.Job == nil || sender == nil {
		return fmt.Errorf("execute: nil request/job/sender")
	}
	if request.Job.JobType != "" && request.Job.JobType != jobType {
		return fmt.Errorf("job type %q is not handled by s3 bucket trim handler", request.Job.JobType)
	}
	line := pluginworker.ReadStringConfig(request.Job.Parameters, trimParam, "")
	options, err := parseTrim(line)
	if err != nil {
		return fmt.Errorf("execute: %q: %w", line, err)
	}
	complete := func(summary string, err error) error {
		completed := &plugin_pb.JobCompleted{
			JobId:   request.Job.JobId,
			JobType: jobType,
			Success: err == nil,
			Result:  &plugin_pb.JobResult{Summary: summary},
		}
		if err != nil {
			completed.ErrorMessage = err.Error()
		}
		return sender.SendCompleted(completed)
	}
	// A job can wait behind others, and more may have to stay by now.
	if !slices.Contains(trimLines(request.GetAdminConfigValues()), line) {
		return complete(fmt.Sprintf("%s is no longer configured, nothing deleted", line), nil)
	}

	options.Progress = func(message string) {
		_ = sender.SendProgress(&plugin_pb.JobProgressUpdate{
			JobId: request.Job.JobId, JobType: jobType,
			State: plugin_pb.JobState_JOB_STATE_RUNNING, Stage: "trimming",
			Message: fmt.Sprintf("%s/%s: %s", options.Bucket, options.Prefix, message),
		})
	}
	options.Progress("listing")

	commandEnv, cancel, err := pluginworker.NewShellCommandEnv(ctx, request.GetClusterContext(), h.grpcDialOption)
	if err != nil {
		return complete("", err)
	}
	defer cancel()
	var out bytes.Buffer
	err = shell.TrimBucket(ctx, commandEnv, &out, options)
	return complete(strings.ReplaceAll(strings.TrimSpace(out.String()), "\n", "; "), err)
}

var _ pluginworker.JobHandler = (*Handler)(nil)
