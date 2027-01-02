package plugin

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
)

// FilerGroupLabel names the filer group a job works on. A job without it works
// on the default group, or on the whole cluster if its job type does.
const FilerGroupLabel = "filer_group"

// runsPerFilerGroup tells whether a job type works on the files of one filer
// group. The job types of the default lane work on the volumes that all groups
// share; an admin script runs once and picks the groups for each command.
func runsPerFilerGroup(jobType string) bool {
	return JobTypeLane(jobType) != LaneDefault
}

// filerGroupCount is how many filer groups a job type is detected for.
func filerGroupCount(clusterContext *plugin_pb.ClusterContext, jobType string) int {
	if !runsPerFilerGroup(jobType) {
		return 1
	}
	return max(1, len(clusterContext.GetFilerGroups()))
}

// clusterContextOf narrows a cluster context to one of its filer groups. A
// context of a single group stays as it is, but does not stand in for another:
// the group of an old job or observation may have no filer any more.
func clusterContextOf(clusterContext *plugin_pb.ClusterContext, filerGroup string) (*plugin_pb.ClusterContext, error) {
	if len(clusterContext.GetFilerGroups()) == 0 {
		if filerGroup != "" && filerGroup != clusterContext.GetFilerGroup() {
			return nil, fmt.Errorf("filer group %q has no filer", filerGroup)
		}
		return clusterContext, nil
	}
	for _, nodes := range clusterContext.FilerGroups {
		if nodes.FilerGroup != filerGroup {
			continue
		}
		narrowed := cloneClusterContext(clusterContext)
		narrowed.FilerGroup = filerGroup
		narrowed.FilerGroups = nil
		narrowed.FilerAddresses = nodes.FilerAddresses
		narrowed.S3GrpcAddresses = nodes.S3GrpcAddresses
		narrowed.LanceNamespaceUrls = nodes.LanceNamespaceUrls
		return narrowed, nil
	}
	return nil, fmt.Errorf("filer group %q has no filer", filerGroup)
}

func clusterContextForJob(clusterContext *plugin_pb.ClusterContext, job *plugin_pb.JobSpec) (*plugin_pb.ClusterContext, error) {
	if !runsPerFilerGroup(job.JobType) {
		return clusterContext, nil
	}
	filerGroup, isLabelled := job.Labels[FilerGroupLabel]
	if !isLabelled && len(clusterContext.GetFilerGroups()) == 1 {
		filerGroup = clusterContext.FilerGroup // set if the caller asked for this one
	}
	return clusterContextOf(clusterContext, filerGroup)
}

// tagProposals marks what was found in one filer group. The same bucket or
// table name can exist in several, so the keys that tell jobs apart get the
// group too.
func tagProposals(filerGroup string, proposals []*plugin_pb.JobProposal) {
	if filerGroup == "" {
		return
	}
	for _, proposal := range proposals {
		if proposal == nil {
			continue
		}
		if proposal.Labels == nil {
			proposal.Labels = make(map[string]string)
		}
		proposal.Labels[FilerGroupLabel] = filerGroup
		if proposal.DedupeKey != "" {
			proposal.DedupeKey = filerGroup + "|" + proposal.DedupeKey
		}
		if proposal.ProposalId != "" {
			proposal.ProposalId = filerGroup + "|" + proposal.ProposalId
		}
		proposal.Summary = strings.TrimSpace(fmt.Sprintf("[%s] %s", filerGroup, proposal.Summary))
	}
}

// runDetectionPerFilerGroup asks for the proposals of every filer group, one
// after the other, each within the detection timeout of the job type. A group
// that cannot be scanned does not hold back the others: its error is reported
// beside their proposals.
func (r *Plugin) runDetectionPerFilerGroup(
	ctx context.Context,
	jobType string,
	clusterContext *plugin_pb.ClusterContext,
	maxResults int32,
	avoid *streamSession,
) (*DetectionReport, error) {
	adminRuntime, err := r.resolvedAdminRuntime(jobType)
	if err != nil {
		return nil, err
	}
	timeout := durationFromSeconds(adminRuntime.GetDetectionTimeoutSeconds(), defaultScheduledDetectionTimeout)
	filerGroups := r.filerGroupsInTurn(jobType, clusterContext)

	merged := &DetectionReport{JobType: jobType, Complete: &plugin_pb.DetectionComplete{JobType: jobType, Success: true}}
	var found [][]*plugin_pb.JobProposal
	var errs []error
	scanned, skipped := 0, 0
	next, interrupted := "", false
	for i, filerGroup := range filerGroups {
		if ctx.Err() != nil {
			errs = append(errs, fmt.Errorf("%d of %d filer groups not scanned: %w", len(filerGroups)-i, len(filerGroups), ctx.Err()))
			if !interrupted {
				next = filerGroup
			}
			break
		}
		narrowed, err := clusterContextOf(clusterContext, filerGroup)
		if err != nil {
			return nil, err
		}
		detect := func(avoid *streamSession) (*DetectionReport, error) {
			detectCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			return r.requestDetection(detectCtx, jobType, narrowed, maxResults, avoid, len(filerGroups) > 1)
		}
		report, err := detect(avoid)
		var lost *detectionWorkerDisconnectedError
		if errors.As(err, &lost) {
			avoid = lost.session
			report, err = detect(avoid)
		}
		if report == nil {
			// No worker took the request, so none takes the next one either.
			errs = append(errs, err)
			next = filerGroup
			break
		}
		merged.RequestID, merged.WorkerID = report.RequestID, report.WorkerID
		if err != nil {
			if ctx.Err() != nil && i > 0 {
				// It had less time than the first one, which had all there is.
				next, interrupted = filerGroup, true
			}
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				// The worker may still be busy with this group.
				r.registry.DetectionTimedOut(report.WorkerID)
				r.clearDetectorLease(jobType, report.WorkerID)
			}
			errs = append(errs, fmt.Errorf("filer group %q: %w", filerGroup, err))
			continue
		}
		scanned++
		if message := report.Complete.GetErrorMessage(); message != "" {
			errs = append(errs, fmt.Errorf("filer group %q: %s", filerGroup, message))
		}
		if reason := report.Complete.GetSkippedReason(); reason != "" {
			skipped++
			merged.Complete.SkippedReason = reason
			if at := report.Complete.EligibleAfter; at != nil && (merged.Complete.EligibleAfter == nil || at.AsTime().Before(merged.Complete.EligibleAfter.AsTime())) {
				merged.Complete.EligibleAfter = at
			}
		}
		tagProposals(filerGroup, report.Proposals)
		found = append(found, report.Proposals)
		merged.Complete.TotalProposals += report.Complete.GetTotalProposals()
	}
	r.setNextFilerGroup(jobType, next)

	if err := errors.Join(errs...); err != nil {
		if scanned == 0 {
			if merged.RequestID == "" {
				return nil, err
			}
			return merged, err
		}
		merged.Complete.ErrorMessage = strings.ReplaceAll(err.Error(), "\n", "; ")
	}
	if skipped < scanned {
		merged.Complete.SkippedReason, merged.Complete.EligibleAfter = "", nil
	}
	merged.Proposals = interleave(found)
	return merged, nil
}

// interleave takes one proposal of each group in turn, so that a group with
// many does not use up the time of the run.
func interleave(found [][]*plugin_pb.JobProposal) (proposals []*plugin_pb.JobProposal) {
	for i := 0; ; i++ {
		more := false
		for _, group := range found {
			if i < len(group) {
				proposals, more = append(proposals, group[i]), true
			}
		}
		if !more {
			return
		}
	}
}

// filerGroupsInTurn lists the groups, starting with the one that the last
// detection did not get to or not finish.
func (r *Plugin) filerGroupsInTurn(jobType string, clusterContext *plugin_pb.ClusterContext) []string {
	var filerGroups []string
	for _, nodes := range clusterContext.FilerGroups {
		filerGroups = append(filerGroups, nodes.FilerGroup)
	}
	r.schedulerMu.Lock()
	start := slices.Index(filerGroups, r.nextFilerGroup[jobType])
	r.schedulerMu.Unlock()
	if start <= 0 {
		return filerGroups
	}
	return slices.Concat(filerGroups[start:], filerGroups[:start])
}

func (r *Plugin) setNextFilerGroup(jobType, filerGroup string) {
	r.schedulerMu.Lock()
	defer r.schedulerMu.Unlock()
	if r.nextFilerGroup == nil {
		r.nextFilerGroup = make(map[string]string)
	}
	r.nextFilerGroup[jobType] = filerGroup
}

// executionConcurrency is how many jobs of a type may run at once. Without a
// configured value, each worker may take the job of another filer group, so
// that a long job in one does not hold back all the others.
func (r *Plugin) executionConcurrency(jobType string, configured int, filerGroups int) int {
	if configured > 0 || filerGroups <= 1 {
		return max(1, configured)
	}
	return max(1, min(filerGroups, r.registry.CountCapableExecutors(jobType), maxScheduledExecutionConcurrency))
}

// resolvedAdminRuntime is the configuration of a job type with the defaults of its
// descriptor for what is not set, as the scheduler uses it.
func (r *Plugin) resolvedAdminRuntime(jobType string) (*plugin_pb.AdminRuntimeConfig, error) {
	cfg, err := r.store.LoadJobTypeConfig(jobType)
	if err != nil {
		return nil, err
	}
	descriptor, err := r.store.LoadDescriptor(jobType)
	if err != nil {
		return nil, err
	}
	return deriveSchedulerAdminRuntime(cfg, descriptor), nil
}

// concurrentJobs is how many jobs of a type can run at once in the cluster.
func (r *Plugin) concurrentJobs(jobType string, adminRuntime *plugin_pb.AdminRuntimeConfig, filerGroups int) int {
	perDetection := int(adminRuntime.GetMaxJobsPerDetection())
	if filerGroups <= 1 {
		return perDetection
	}
	concurrency := r.executionConcurrency(jobType, int(adminRuntime.GetGlobalExecutionConcurrency()), filerGroups)
	if perDetection <= 0 {
		return concurrency
	}
	return min(perDetection*filerGroups, concurrency)
}
