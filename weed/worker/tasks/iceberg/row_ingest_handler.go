package iceberg

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	pluginworker "github.com/seaweedfs/seaweedfs/weed/plugin/worker"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	rowIngestJobType = "s3tables_row_ingest"
	// a table is due once this many admitted bytes are pending
	rowIngestDueBytes = 128 << 20
	// or once its oldest pending batch is this old, by default
	rowIngestDueAge = time.Minute
	// rowIngestMaxRuns bounds the commits of one job
	rowIngestMaxRuns = 16
)

func init() {
	pluginworker.RegisterHandler(pluginworker.HandlerFactory{
		JobType:  rowIngestJobType,
		Category: pluginworker.CategoryHeavy,
		Aliases:  []string{"s3tables-row-ingest", "row_ingest"},
		Build: func(opts pluginworker.HandlerBuildOptions) (pluginworker.JobHandler, error) {
			return NewRowIngestHandler(opts.GrpcDialOption), nil
		},
	})
}

// RowIngestHandler commits the rows PutRows admitted into their Iceberg
// tables, exactly once per admitted batch.
type RowIngestHandler struct {
	maintenance *Handler
}

func NewRowIngestHandler(grpcDialOption grpc.DialOption) *RowIngestHandler {
	return &RowIngestHandler{maintenance: NewHandler(grpcDialOption)}
}

func (h *RowIngestHandler) Capability() *plugin_pb.JobTypeCapability {
	return &plugin_pb.JobTypeCapability{
		JobType:                 rowIngestJobType,
		CanDetect:               true,
		CanExecute:              true,
		MaxDetectionConcurrency: 1,
		MaxExecutionConcurrency: 4,
		DisplayName:             "S3 Tables Row Ingest",
		Description:             "Commits the rows PutRows admitted into their Iceberg tables",
		Weight:                  50,
	}
}

func (h *RowIngestHandler) Descriptor() *plugin_pb.JobTypeDescriptor {
	return &plugin_pb.JobTypeDescriptor{
		JobType:           rowIngestJobType,
		DisplayName:       "S3 Tables Row Ingest",
		Description:       "Appends the batches admitted to each table with row ingestion enabled to the table once 128 MiB is pending or its oldest batch reaches the due age, a minute by default, advancing the table's committed watermark in the same catalog write, then deletes the committed batches, also for a table a failed run left them in. Each run also revokes overdue reservations, pages a ring above half its capacity and sweeps orphaned batches.",
		Icon:              "fas fa-file-import",
		DescriptorVersion: 1,
		AdminRuntimeDefaults: &plugin_pb.AdminRuntimeDefaults{
			Enabled:                       true,
			DetectionIntervalMinutes:      1,
			DetectionTimeoutSeconds:       120,
			MaxJobsPerDetection:           100,
			GlobalExecutionConcurrency:    4,
			PerWorkerExecutionConcurrency: 2,
			RetryLimit:                    1,
			RetryBackoffSeconds:           60,
			JobTypeMaxRuntimeSeconds:      3600,
			ExecutionTimeoutSeconds:       3600,
		},
		WorkerConfigForm: &plugin_pb.ConfigForm{
			FormId:      "s3tables-row-ingest-worker",
			Title:       "S3 Tables Row Ingest Worker Config",
			Description: "When admitted rows are committed.",
			Sections: []*plugin_pb.ConfigSection{
				{
					SectionId:   "commit",
					Title:       "Commit",
					Description: "How soon admitted rows become visible in their table.",
					Fields: []*plugin_pb.ConfigField{
						{
							Name:        "due_age_seconds",
							Label:       "Due Age (seconds)",
							Description: "Commit a table's rows once its oldest pending batch is this old. Rows become visible up to this plus the scheduled detection interval after they are admitted; set the interval in seconds to commit within the minute. Shorter makes more, smaller files and snapshots.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
						},
					},
				},
			},
			DefaultValues: map[string]*plugin_pb.ConfigValue{
				"due_age_seconds": {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: int64(rowIngestDueAge / time.Second)}},
			},
		},
		WorkerDefaultValues: map[string]*plugin_pb.ConfigValue{
			"due_age_seconds": {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: int64(rowIngestDueAge / time.Second)}},
		},
	}
}

// rowIngestDueAgeConfig is the due age values set, or the default.
func rowIngestDueAgeConfig(values map[string]*plugin_pb.ConfigValue) time.Duration {
	seconds := readInt64Config(values, "due_age_seconds", int64(rowIngestDueAge/time.Second))
	if seconds < 0 {
		return rowIngestDueAge
	}
	return time.Duration(seconds) * time.Second
}

func (h *RowIngestHandler) Detect(ctx context.Context, request *plugin_pb.RunDetectionRequest, sender pluginworker.DetectionSender) error {
	if request == nil || sender == nil {
		return fmt.Errorf("detect: nil request or sender")
	}
	if request.JobType != "" && request.JobType != rowIngestJobType {
		return fmt.Errorf("job type %q is not handled by the row ingest handler", request.JobType)
	}
	filers := pluginworker.ClusterFilerAddresses(request.GetClusterContext())
	if len(filers) == 0 {
		_ = sender.SendActivity(pluginworker.BuildDetectorActivity("skipped", "no filer addresses in cluster context", nil))
		return sender.SendComplete(&plugin_pb.DetectionComplete{JobType: rowIngestJobType, Success: true})
	}
	addresses := make([]string, len(filers))
	for i, filerAddress := range filers {
		addresses[i] = filerAddress.ToGrpcAddress()
	}
	grpcAddress, conn, err := h.maintenance.connectToFiler(ctx, addresses)
	if err != nil {
		return fmt.Errorf("connect to filer: %w", err)
	}
	defer conn.Close()
	filerAddress := filers[0]
	for _, candidate := range filers {
		if candidate.ToGrpcAddress() == grpcAddress {
			filerAddress = candidate
		}
	}
	client := filer_pb.NewSeaweedFilerClient(security.WithFilerClientAuth(conn, security.FilerAdminToken))

	due, scanErrors := scanRowIngestTables(ctx, client, time.Now(), rowIngestDueAgeConfig(request.GetWorkerConfigValues()))
	deleted, err := rowchannel.DeletedChannels(ctx, client)
	if err != nil {
		scanErrors = append(scanErrors, fmt.Sprintf("sweep %s: %v", rowchannel.IngestRoot, err))
	}
	for _, t := range deleted {
		due = append(due, rowIngestDue{table: t, reason: "its table was deleted"})
	}
	for _, scanErr := range scanErrors {
		_ = sender.SendActivity(pluginworker.BuildDetectorActivity("scan_error", scanErr, nil))
	}
	maxResults := int(request.MaxResults)
	hasMore := maxResults > 0 && len(due) > maxResults
	if hasMore {
		due = due[:maxResults]
	}
	proposals := make([]*plugin_pb.JobProposal, 0, len(due))
	for _, d := range due {
		if d.bucket == "" {
			proposals = append(proposals, &plugin_pb.JobProposal{
				JobType:    rowIngestJobType,
				ProposalId: fmt.Sprintf("row-ingest-discard-%s-%s-%d", d.table.TableUUID, d.table.Incarnation, time.Now().UnixNano()),
				DedupeKey:  fmt.Sprintf("%s:%s", rowIngestJobType, d.table.Root()),
				Priority:   plugin_pb.JobPriority_JOB_PRIORITY_LOW,
				Summary:    fmt.Sprintf("Discard the channel %s: %s", d.table.Root(), d.reason),
				Parameters: map[string]*plugin_pb.ConfigValue{
					"discard_owner": stringValue(d.table.Owner),
					"table_uuid":    stringValue(d.table.TableUUID),
					"incarnation":   stringValue(d.table.Incarnation),
					"filer_address": stringValue(string(filerAddress)),
				},
			})
			continue
		}
		proposals = append(proposals, &plugin_pb.JobProposal{
			JobType:    rowIngestJobType,
			ProposalId: fmt.Sprintf("row-ingest-%s-%s-%s-%d", d.bucket, d.namespace, d.name, time.Now().UnixNano()),
			DedupeKey:  fmt.Sprintf("%s:%s/%s/%s", rowIngestJobType, d.bucket, d.namespace, d.name),
			Priority:   plugin_pb.JobPriority_JOB_PRIORITY_NORMAL,
			Summary:    fmt.Sprintf("Commit rows of table %s/%s.%s: %s", d.bucket, d.namespace, d.name, d.reason),
			Parameters: map[string]*plugin_pb.ConfigValue{
				"table_bucket":    stringValue(d.bucket),
				"table_namespace": stringValue(d.namespace),
				"table_name":      stringValue(d.name),
				"table_uuid":      stringValue(d.table.TableUUID),
				"incarnation":     stringValue(d.table.Incarnation),
				"filer_address":   stringValue(string(filerAddress)),
			},
		})
	}
	if err := sender.SendProposals(&plugin_pb.DetectionProposals{JobType: rowIngestJobType, Proposals: proposals, HasMore: hasMore}); err != nil {
		return err
	}
	// the admin drops the proposals of a failed detection
	return sender.SendComplete(&plugin_pb.DetectionComplete{
		JobType:        rowIngestJobType,
		Success:        len(scanErrors) == 0 || len(proposals) > 0,
		ErrorMessage:   strings.Join(scanErrors, "; "),
		TotalProposals: int32(len(proposals)),
	})
}

// rowIngestDue is a table's channel the worker commits, or with no bucket,
// the channel of a deleted table it discards.
type rowIngestDue struct {
	bucket, namespace, name string
	table                   rowchannel.Table
	reason                  string
}

// scanRowIngestTables finds every table with ingestion enabled whose channel
// needs the worker: rows due for a commit, a ring to page, a reservation to
// revoke or committed batches to delete. A table that cannot be read is reported and passed over.
func scanRowIngestTables(ctx context.Context, client filer_pb.SeaweedFilerClient, now time.Time, dueAge time.Duration) (due []rowIngestDue, scanErrors []string) {
	buckets, err := listFilerEntries(ctx, client, s3tables.TablesPath, "")
	if err != nil {
		return nil, []string{fmt.Sprintf("list %s: %v", s3tables.TablesPath, err)}
	}
	in := rowchannel.NewIngester(singleFilerClient{client})
	for _, bucket := range buckets {
		if !bucket.IsDirectory || !s3tables.IsTableBucketEntry(bucket) {
			continue
		}
		namespaces, err := listDirNames(ctx, client, path.Join(s3tables.TablesPath, bucket.Name))
		if err != nil {
			scanErrors = append(scanErrors, fmt.Sprintf("list bucket %s: %v", bucket.Name, err))
			continue
		}
		for _, namespace := range namespaces {
			if strings.HasPrefix(namespace, ".") {
				continue
			}
			tables, err := listFilerEntries(ctx, client, path.Join(s3tables.TablesPath, bucket.Name, namespace), "")
			if err != nil {
				scanErrors = append(scanErrors, fmt.Sprintf("list namespace %s/%s: %v", bucket.Name, namespace, err))
				continue
			}
			for _, entry := range tables {
				if s3tables.TableLockName(entry) == "" || s3tables.EntryType(entry.Extended) != s3tables.EntryTypeTable {
					continue
				}
				record, err := rowchannel.ReadRecord(entry)
				if err != nil || !record.Enabled(entry) {
					continue
				}
				reason, err := rowIngestDueReason(ctx, in, record, now, dueAge)
				if err != nil {
					scanErrors = append(scanErrors, fmt.Sprintf("table %s/%s/%s: %v", bucket.Name, namespace, entry.Name, err))
					continue
				}
				if reason != "" {
					due = append(due, rowIngestDue{bucket: bucket.Name, namespace: namespace, name: entry.Name, table: record.Table(), reason: reason})
				}
			}
		}
	}
	return due, scanErrors
}

// rowIngestDueReason says why a table's channel needs the worker, or "".
// Pending rows are due once the oldest is dueAge old.
func rowIngestDueReason(ctx context.Context, in *rowchannel.Ingester, record *rowchannel.Record, now time.Time, dueAge time.Duration) (string, error) {
	state, _, err := in.Read(ctx, record.Table())
	if errors.Is(err, rowchannel.ErrNotEnabled) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	watermark := record.Ingest.Watermark
	switch fence := record.Ingest.Fence; {
	case fence.State == s3tables.FenceClosing && state.State != rowchannel.StateDeleting && state.Head.Sequence > watermark.Sequence:
		return fmt.Sprintf("a change at epoch %d waits for %d batches", fence.Epoch, state.Head.Sequence-watermark.Sequence), nil
	case fence.State == s3tables.FenceReleasing,
		fence.State == s3tables.FenceClosing && now.UnixNano() >= fence.DeadlineNs:
		return fmt.Sprintf("the fence at epoch %d was left %s", fence.Epoch, fence.State), nil
	}
	if state.Head.Sequence > watermark.Sequence {
		if pending := state.Head.Bytes - watermark.Bytes; pending >= rowIngestDueBytes {
			return fmt.Sprintf("%d bytes pending", pending), nil
		}
		if state.PagedThrough > watermark.Sequence {
			return fmt.Sprintf("pending batches paged through %d", state.PagedThrough), nil
		}
		for _, ref := range state.Ring {
			if ref.Sequence == watermark.Sequence+1 && now.Sub(time.Unix(0, ref.AdmittedNs)) >= dueAge {
				return fmt.Sprintf("batch %d pending since %s", ref.Sequence, time.Unix(0, ref.AdmittedNs).UTC().Format(time.RFC3339)), nil
			}
		}
	}
	capacity := state.Limits.RingCapacity
	if capacity <= 0 {
		capacity = rowchannel.DefaultRingCapacity
	}
	if len(state.Ring) > capacity/2 {
		return fmt.Sprintf("ring holds %d of %d references", len(state.Ring), capacity), nil
	}
	for _, res := range state.Reservations {
		if res.DeadlineNs < now.UnixNano() {
			return fmt.Sprintf("reservation %s is overdue", res.BatchID), nil
		}
	}
	// a run that died between its commit and its trim left these
	untrimmed, err := in.Untrimmed(ctx, record.Table(), watermark.Sequence)
	if err != nil {
		return "", err
	}
	if untrimmed {
		return fmt.Sprintf("batches through %d are committed and not deleted", watermark.Sequence), nil
	}
	return "", nil
}

func (h *RowIngestHandler) Execute(ctx context.Context, request *plugin_pb.ExecuteJobRequest, sender pluginworker.ExecutionSender) error {
	if request == nil || request.Job == nil || sender == nil {
		return fmt.Errorf("execute: nil request/job/sender")
	}
	if request.Job.JobType != "" && request.Job.JobType != rowIngestJobType {
		return fmt.Errorf("job type %q is not handled by the row ingest handler", request.Job.JobType)
	}
	params := request.Job.Parameters
	if owner := readStringConfig(params, "discard_owner", ""); owner != "" {
		return h.discard(ctx, request, sender, rowchannel.Table{Owner: owner, TableUUID: readStringConfig(params, "table_uuid", ""), Incarnation: readStringConfig(params, "incarnation", "")})
	}
	bucket := readStringConfig(params, "table_bucket", "")
	namespace := readStringConfig(params, "table_namespace", "")
	name := readStringConfig(params, "table_name", "")
	want := &rowchannel.Table{TableUUID: readStringConfig(params, "table_uuid", ""), Incarnation: readStringConfig(params, "incarnation", "")}
	filerAddress := pb.ServerAddress(readStringConfig(params, "filer_address", ""))
	if bucket == "" || namespace == "" || name == "" || filerAddress == "" {
		return fmt.Errorf("missing parameters: table %q/%q/%q filer %q", bucket, namespace, name, filerAddress)
	}
	for _, part := range []string{bucket, namespace, name} {
		if strings.Contains(part, "..") || strings.ContainsAny(part, "/\\") {
			return fmt.Errorf("invalid table path component %q", part)
		}
	}
	if want.TableUUID == "" || want.Incarnation == "" {
		want = nil
	}
	tablePath := path.Join(namespace, name)

	_ = sender.SendProgress(&plugin_pb.JobProgressUpdate{
		JobId: request.Job.JobId, JobType: rowIngestJobType,
		State: plugin_pb.JobState_JOB_STATE_RUNNING, Stage: "committing",
		Message: fmt.Sprintf("table %s/%s", bucket, tablePath),
	})

	conn, err := h.maintenance.dialFiler(ctx, filerAddress.ToGrpcAddress())
	if err != nil {
		return fmt.Errorf("connect to filer %s: %w", filerAddress, err)
	}
	defer conn.Close()
	client := filer_pb.NewSeaweedFilerClient(security.WithFilerClientAuth(conn, security.FilerAdminToken))
	runner := newRowIngest(h.maintenance, client, rowIngestJobType+"-"+request.Job.JobId)

	var rows, files int64
	var last *rowIngestResult
	for i := 0; i < rowIngestMaxRuns; i++ {
		var result *rowIngestResult
		result, err = runner.run(ctx, bucket, tablePath, want)
		if result != nil {
			last = result
			rows += result.rows
			files += result.files
		}
		if err != nil || result == nil || !result.committed || !result.more {
			break
		}
	}
	summary := fmt.Sprintf("table %s/%s", bucket, tablePath)
	switch {
	case errors.Is(err, errRowIngestNotEnabled), errors.Is(err, errRowIngestBusy):
		summary, err = fmt.Sprintf("%s: skipped, %v", summary, err), nil
	case last != nil:
		summary = fmt.Sprintf("%s: committed %d rows in %d files, watermark %d", summary, rows, files, last.watermark.Sequence)
		if last.message != "" {
			summary += ", " + last.message
		}
	}
	if err != nil {
		summary = fmt.Sprintf("%s: %v", summary, err)
	}
	outputs := map[string]*plugin_pb.ConfigValue{
		"rows_committed": {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: rows}},
		"files_written":  {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: files}},
	}
	if last != nil {
		outputs["watermark_sequence"] = &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: int64(last.watermark.Sequence)}}
	}
	completed := &plugin_pb.JobCompleted{
		JobId:       request.Job.JobId,
		JobType:     rowIngestJobType,
		Success:     err == nil,
		Result:      &plugin_pb.JobResult{Summary: summary, OutputValues: outputs},
		Activities:  []*plugin_pb.ActivityEvent{pluginworker.BuildExecutorActivity("completed", summary)},
		CompletedAt: timestamppb.Now(),
	}
	if err != nil {
		completed.ErrorMessage = err.Error()
	}
	return sender.SendCompleted(completed)
}

// discard finishes the discard of the channel of a deleted table, which
// rowchannel.SweepDeleted checks again before it removes anything.
func (h *RowIngestHandler) discard(ctx context.Context, request *plugin_pb.ExecuteJobRequest, sender pluginworker.ExecutionSender, t rowchannel.Table) error {
	filerAddress := pb.ServerAddress(readStringConfig(request.Job.Parameters, "filer_address", ""))
	if filerAddress == "" {
		return fmt.Errorf("missing parameters: filer address")
	}
	conn, err := h.maintenance.dialFiler(ctx, filerAddress.ToGrpcAddress())
	if err != nil {
		return fmt.Errorf("connect to filer %s: %w", filerAddress, err)
	}
	defer conn.Close()
	client := filer_pb.NewSeaweedFilerClient(security.WithFilerClientAuth(conn, security.FilerAdminToken))
	discarded, err := rowchannel.SweepDeleted(ctx, client, t)
	summary := fmt.Sprintf("channel %s: ", t.Root())
	switch {
	case err != nil:
		summary += err.Error()
	case discarded:
		summary += "discarded, its table was deleted"
	default:
		summary += "skipped, its table is not deleted"
	}
	completed := &plugin_pb.JobCompleted{
		JobId:       request.Job.JobId,
		JobType:     rowIngestJobType,
		Success:     err == nil,
		Result:      &plugin_pb.JobResult{Summary: summary},
		Activities:  []*plugin_pb.ActivityEvent{pluginworker.BuildExecutorActivity("completed", summary)},
		CompletedAt: timestamppb.Now(),
	}
	if err != nil {
		completed.ErrorMessage = err.Error()
	}
	return sender.SendCompleted(completed)
}

var _ pluginworker.JobHandler = (*RowIngestHandler)(nil)
