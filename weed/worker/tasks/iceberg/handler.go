package iceberg

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	pluginworker "github.com/seaweedfs/seaweedfs/weed/plugin/worker"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func init() {
	pluginworker.RegisterHandler(pluginworker.HandlerFactory{
		JobType:  jobType,
		Category: pluginworker.CategoryHeavy,
		Aliases:  []string{"iceberg-maintenance", "iceberg.maintenance", "iceberg"},
		Build: func(opts pluginworker.HandlerBuildOptions) (pluginworker.JobHandler, error) {
			return NewHandler(opts.GrpcDialOption), nil
		},
	})
}

// Handler implements the JobHandler interface for Iceberg table maintenance:
// snapshot expiration, orphan file removal, and manifest rewriting.
type Handler struct {
	grpcDialOption grpc.DialOption

	// sightings are when this worker first loaded each snapshot of the
	// topic tables it copies to, by table UUID
	sightingsMu sync.Mutex
	sightings   map[string]tableSightings
}

const filerConnectTimeout = 5 * time.Second

// NewHandler creates a new handler for iceberg table maintenance.
func NewHandler(grpcDialOption grpc.DialOption) *Handler {
	return &Handler{grpcDialOption: grpcDialOption}
}

func (h *Handler) Capability() *plugin_pb.JobTypeCapability {
	return &plugin_pb.JobTypeCapability{
		JobType:                 jobType,
		CanDetect:               true,
		CanExecute:              true,
		MaxDetectionConcurrency: 1,
		MaxExecutionConcurrency: 4,
		DisplayName:             "Iceberg Maintenance",
		Description:             "Compacts data, rewrites delete files, expires snapshots, removes orphans, and rewrites manifests for Iceberg tables in S3 table buckets",
		Weight:                  50,
	}
}

func (h *Handler) Descriptor() *plugin_pb.JobTypeDescriptor {
	return &plugin_pb.JobTypeDescriptor{
		JobType:           jobType,
		DisplayName:       "Iceberg Maintenance",
		Description:       "Automated maintenance for Iceberg tables: data compaction, delete-file rewrite, snapshot expiration, orphan removal, and manifest rewriting",
		Icon:              "fas fa-snowflake",
		DescriptorVersion: 5,
		AdminConfigForm: &plugin_pb.ConfigForm{
			FormId:      "iceberg-maintenance-admin",
			Title:       "Iceberg Maintenance Admin Config",
			Description: "Admin-side controls for Iceberg table maintenance scope.",
			Sections: []*plugin_pb.ConfigSection{
				{
					SectionId:   "scope",
					Title:       "Scope",
					Description: "Filters to restrict which tables are scanned for maintenance.",
					Fields: []*plugin_pb.ConfigField{
						{
							Name:        "bucket_filter",
							Label:       "Bucket Filter",
							Description: "Comma-separated wildcard patterns for table buckets (* and ? supported). Blank = all.",
							Placeholder: "prod-*, staging-*",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_STRING,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TEXT,
						},
						{
							Name:        "namespace_filter",
							Label:       "Namespace Filter",
							Description: "Comma-separated wildcard patterns for namespaces (* and ? supported). Blank = all.",
							Placeholder: "analytics, events-*",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_STRING,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TEXT,
						},
						{
							Name:        "table_filter",
							Label:       "Table Filter",
							Description: "Comma-separated wildcard patterns for table names (* and ? supported). Blank = all.",
							Placeholder: "clicks, orders-*",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_STRING,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TEXT,
						},
					},
				},
				{
					SectionId:   "resources",
					Title:       "Resource Groups",
					Description: "Controls for fair proposal distribution across buckets or namespaces.",
					Fields: []*plugin_pb.ConfigField{
						{
							Name:        "resource_group_by",
							Label:       "Group Proposals By",
							Description: "When set, detection emits proposals in round-robin order across the selected resource group.",
							Placeholder: "none, bucket, namespace, or bucket_namespace",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_STRING,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TEXT,
						},
						{
							Name:        "max_tables_per_resource_group",
							Label:       "Max Tables Per Group",
							Description: "Optional cap on how many proposals a single resource group can receive in one detection run. Zero disables the cap.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
						},
					},
				},
			},
			DefaultValues: map[string]*plugin_pb.ConfigValue{
				"bucket_filter":                 {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: ""}},
				"namespace_filter":              {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: ""}},
				"table_filter":                  {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: ""}},
				"resource_group_by":             {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: resourceGroupNone}},
				"max_tables_per_resource_group": {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
			},
		},
		WorkerConfigForm: &plugin_pb.ConfigForm{
			FormId:      "iceberg-maintenance-worker",
			Title:       "Iceberg Maintenance Worker Config",
			Description: "Worker-side thresholds for maintenance operations.",
			Sections: []*plugin_pb.ConfigSection{
				{
					SectionId:   "snapshots",
					Title:       "Snapshot Expiration",
					Description: "Controls for automatic snapshot cleanup.",
					Fields: []*plugin_pb.ConfigField{
						{
							Name:        "snapshot_retention_hours",
							Label:       "Retention (hours)",
							Description: "Expire snapshots older than this many hours.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 1}},
						},
						{
							Name:        "max_snapshots_to_keep",
							Label:       "Max Snapshots",
							Description: "Always keep at least this many most recent snapshots.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 1}},
						},
					},
				},
				{
					SectionId:   "compaction",
					Title:       "Data Compaction",
					Description: "Controls for bin-packing or sorting small Parquet data files.",
					Fields: []*plugin_pb.ConfigField{
						{
							Name:        "target_file_size_mb",
							Label:       "Target File Size (MB)",
							Description: "Files smaller than this (in megabytes) are candidates for compaction.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 1}},
						},
						{
							Name:        "min_input_files",
							Label:       "Min Input Files",
							Description: "Minimum number of small files in a partition to trigger compaction.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 2}},
						},
						{
							Name:        "compact_max_input_mb",
							Label:       "Compact Max Input (MB)",
							Description: "About the most one job merges of a table's files, whole bins, oldest data first; the next job, proposed by a later detection, goes on. A job that reaches its execution timeout loses all it merged, so without a limit a large backlog may never finish. Zero = no limit.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
						},
						{
							Name:        "compact_full_bins",
							Label:       "Compact Full Bins",
							Description: "Also merge a full bin that holds fewer files than Min Input Files. Files of more than Target File Size / Min Input Files never gather enough of them in one bin, so without this they are never merged.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_BOOL,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TOGGLE,
						},
						{
							Name:        "apply_deletes",
							Label:       "Apply Deletes",
							Description: "When true, compaction applies position and equality deletes to data files. When false, tables with delete manifests are skipped.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_BOOL,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TOGGLE,
						},
						{
							Name:        "delete_ratio_threshold_percent",
							Label:       "Delete Ratio Threshold (%)",
							Description: "A data file whose deletion vector deletes at least this share of its rows is rewritten with its deletes applied, alone if need be, whatever Min Input Files says; a file with every row deleted is dropped without being read. 0 turns this off.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
							MaxValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 100}},
						},
						{
							Name:        "rewrite_strategy",
							Label:       "Rewrite Strategy",
							Description: "binpack keeps the existing row order; sort rewrites each compaction bin using the Iceberg table sort order; auto sorts tables that declare one and bin-packs the rest.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_STRING,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TEXT,
							Placeholder: "binpack or sort",
						},
						{
							Name:        "sort_buffer_rows",
							Label:       "Sort Buffer Rows",
							Description: "Rows a sorted rewrite holds in memory before spilling a sorted run to disk. The writer merges at most 32K runs, so this also bounds how many rows one output file can hold.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: minSortBufferRows}},
						},
						{
							Name:        "sort_spill_dir",
							Label:       "Sort Spill Directory",
							Description: "Directory holding a sorted rewrite's temporary runs. Empty uses the system temp directory.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_STRING,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TEXT,
						},
						{
							Name:        "row_group_size_mb",
							Label:       "Row Group Size (MB)",
							Description: "Approximate size of one row group in a compacted file, for tables that set no write.parquet.row-group-size-bytes (the table property wins). Zero = Iceberg's default, 128 MB. A spatially ordered rewrite targets Spatial Row Group Size instead, which this only caps.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
						},
						{
							Name:        "spatial_clustering",
							Label:       "Spatial Clustering",
							Description: "Write a format-version 3 table with one geometry column and no declared sort order in the Hilbert order of its geometries, so readers skip files and row groups by location. The table property seaweedfs.compaction.spatial-column names the column when there are several, or opts the table out with none. Off by default.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_BOOL,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TOGGLE,
						},
						{
							Name:        "spatial_hold_open_partitions",
							Label:       "Hold Open Time Partitions",
							Description: "With spatial clustering, leave a day or hour partition in the order it was written until it has closed (plus the grace below), then order it in space: a spatially ordered partition answers area queries, a time-ordered one the newest rows, which is what an open partition is asked for.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_BOOL,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TOGGLE,
						},
						{
							Name:        "spatial_open_partition_grace_minutes",
							Label:       "Open Partition Grace (minutes)",
							Description: "How long after a day or hour partition ends its spatial rewrite waits for late rows.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
						},
						{
							Name:        "spatial_row_group_size_mb",
							Label:       "Spatial Row Group Size (MB)",
							Description: "Approximate compressed size of one row group of a spatially ordered file; Row Group Size above, or the table property write.parquet.row-group-size-bytes, caps it. Small row groups are what a spatial filter skips.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 1}},
						},
						{
							Name:        "spatial_tier_min_files",
							Label:       "Spatial Tier Min Files",
							Description: "With spatial clustering, also sort files past the target size together again, where at least this many overlap in space and it saves enough reads for what it writes; a file under half the target size counts for its share. 6 is a good value. Zero = off: a file at the target size is never rewritten, so every target size of scattered appends adds one more file to a lookup.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
						},
						{
							Name:        "spatial_tier_max_input_mb",
							Label:       "Spatial Tier Max Input (MB)",
							Description: "The most one run rewrites of a table's files past the target size. Raised to Spatial Tier Min Files + 2 files of the target size when less, but never past Sort Max Input: a limit there of less than that many files leaves nothing to merge.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 1}},
						},
						{
							Name:        "sort_max_input_mb",
							Label:       "Sort Max Input (MB)",
							Description: "Optional hard cap for the total bytes in a sorted compaction bin. Zero = no extra cap beyond binning.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
						},
					},
				},
				{
					SectionId:   "delete_rewrite",
					Title:       "Delete Rewrite",
					Description: "Controls for rewriting small position-delete files into fewer larger files.",
					Fields: []*plugin_pb.ConfigField{
						{
							Name:        "delete_target_file_size_mb",
							Label:       "Delete Target File Size (MB)",
							Description: "Target size for rewritten position-delete files.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 1}},
						},
						{
							Name:        "delete_min_input_files",
							Label:       "Delete Min Input Files",
							Description: "Minimum number of position-delete files in a group before rewrite is triggered.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 2}},
						},
						{
							Name:        "delete_max_file_group_size_mb",
							Label:       "Delete Max Group Size (MB)",
							Description: "Skip rewriting delete groups larger than this bound.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 1}},
						},
						{
							Name:        "delete_max_output_files",
							Label:       "Delete Max Output Files",
							Description: "Maximum number of rewritten delete files a single group may produce.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 1}},
						},
					},
				},
				{
					SectionId:   "orphans",
					Title:       "Orphan Removal",
					Description: "Controls for orphan file cleanup.",
					Fields: []*plugin_pb.ConfigField{
						{
							Name:        "orphan_older_than_hours",
							Label:       "Safety Window (hours)",
							Description: "Only remove orphan files older than this many hours.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 1}},
						},
					},
				},
				{
					SectionId:   "manifests",
					Title:       "Manifest Rewriting",
					Description: "Controls for merging small manifests.",
					Fields: []*plugin_pb.ConfigField{
						{
							Name:        "min_manifests_to_rewrite",
							Label:       "Min Manifests",
							Description: "Minimum number of manifests before rewriting is triggered.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 2}},
						},
					},
				},
				{
					SectionId:   "general",
					Title:       "General",
					Description: "General maintenance settings.",
					Fields: []*plugin_pb.ConfigField{
						{
							Name:        "max_commit_retries",
							Label:       "Max Commit Retries",
							Description: "Maximum number of commit retries on version conflict.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_INT64,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_NUMBER,
							MinValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 1}},
							MaxValue:    &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 20}},
						},
						{
							Name:        "operations",
							Label:       "Operations",
							Description: "Comma-separated list of operations to run: compact, rewrite_position_delete_files, expire_snapshots, remove_orphans, rewrite_manifests, or 'all'.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_STRING,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TEXT,
						},
						{
							Name:        "table_properties_override",
							Label:       "Table Properties Win",
							Description: "Let a table's own Iceberg properties override these settings and its maintenance configuration. Clear to make the maintenance configuration authoritative.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_BOOL,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TOGGLE,
						},
						{
							Name:        "where",
							Label:       "Where Filter",
							Description: "Optional partition filter for compact, rewrite_position_delete_files, and rewrite_manifests. Supports field = literal, field IN (...), and AND.",
							FieldType:   plugin_pb.ConfigFieldType_CONFIG_FIELD_TYPE_STRING,
							Widget:      plugin_pb.ConfigWidget_CONFIG_WIDGET_TEXT,
							Placeholder: "region = 'us' AND dt IN ('2026-03-15')",
						},
					},
				},
			},
			DefaultValues: map[string]*plugin_pb.ConfigValue{
				"target_file_size_mb":                  {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultTargetFileSizeMB}},
				"min_input_files":                      {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultMinInputFiles}},
				"delete_ratio_threshold_percent":       {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultDeleteRatioThresholdPercent}},
				"delete_target_file_size_mb":           {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultDeleteTargetFileSizeMB}},
				"delete_min_input_files":               {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultDeleteMinInputFiles}},
				"delete_max_file_group_size_mb":        {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultDeleteMaxGroupSizeMB}},
				"delete_max_output_files":              {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultDeleteMaxOutputFiles}},
				"min_manifests_to_rewrite":             {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultMinManifestsToRewrite}},
				"snapshot_retention_hours":             {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultSnapshotRetentionHours}},
				"max_snapshots_to_keep":                {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultMaxSnapshotsToKeep}},
				"orphan_older_than_hours":              {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultOrphanOlderThanHours}},
				"max_commit_retries":                   {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultMaxCommitRetries}},
				"operations":                           {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: defaultOperations}},
				"apply_deletes":                        {Kind: &plugin_pb.ConfigValue_BoolValue{BoolValue: true}},
				"table_properties_override":            {Kind: &plugin_pb.ConfigValue_BoolValue{BoolValue: true}},
				"rewrite_strategy":                     {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: defaultRewriteStrategy}},
				"sort_max_input_mb":                    {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
				"sort_buffer_rows":                     {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultSortBufferRows}},
				"sort_spill_dir":                       {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: ""}},
				"row_group_size_mb":                    {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
				"spatial_clustering":                   {Kind: &plugin_pb.ConfigValue_BoolValue{BoolValue: false}},
				"spatial_row_group_size_mb":            {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultSpatialRowGroupSizeMB}},
				"spatial_hold_open_partitions":         {Kind: &plugin_pb.ConfigValue_BoolValue{BoolValue: true}},
				"spatial_open_partition_grace_minutes": {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultSpatialOpenPartitionGraceMinutes}},
				"spatial_tier_min_files":               {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
				"spatial_tier_max_input_mb":            {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultSpatialTierMaxInputMB}},
				"compact_max_input_mb":                 {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
				"compact_full_bins":                    {Kind: &plugin_pb.ConfigValue_BoolValue{BoolValue: false}},
				"where":                                {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: ""}},
			},
		},
		AdminRuntimeDefaults: &plugin_pb.AdminRuntimeDefaults{
			Enabled:                       false, // disabled by default
			DetectionIntervalMinutes:      60,    // 1 hour
			DetectionTimeoutSeconds:       300,
			MaxJobsPerDetection:           100,
			GlobalExecutionConcurrency:    4,
			PerWorkerExecutionConcurrency: 2,
			RetryLimit:                    1,
			RetryBackoffSeconds:           60,
			JobTypeMaxRuntimeSeconds:      3600, // 1 hour max
			ExecutionTimeoutSeconds:       3600,
		},
		WorkerDefaultValues: map[string]*plugin_pb.ConfigValue{
			"target_file_size_mb":                  {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultTargetFileSizeMB}},
			"min_input_files":                      {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultMinInputFiles}},
			"delete_ratio_threshold_percent":       {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultDeleteRatioThresholdPercent}},
			"delete_target_file_size_mb":           {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultDeleteTargetFileSizeMB}},
			"delete_min_input_files":               {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultDeleteMinInputFiles}},
			"delete_max_file_group_size_mb":        {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultDeleteMaxGroupSizeMB}},
			"delete_max_output_files":              {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultDeleteMaxOutputFiles}},
			"snapshot_retention_hours":             {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultSnapshotRetentionHours}},
			"max_snapshots_to_keep":                {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultMaxSnapshotsToKeep}},
			"orphan_older_than_hours":              {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultOrphanOlderThanHours}},
			"max_commit_retries":                   {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultMaxCommitRetries}},
			"operations":                           {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: defaultOperations}},
			"apply_deletes":                        {Kind: &plugin_pb.ConfigValue_BoolValue{BoolValue: true}},
			"table_properties_override":            {Kind: &plugin_pb.ConfigValue_BoolValue{BoolValue: true}},
			"rewrite_strategy":                     {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: defaultRewriteStrategy}},
			"sort_max_input_mb":                    {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
			"sort_buffer_rows":                     {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultSortBufferRows}},
			"sort_spill_dir":                       {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: ""}},
			"row_group_size_mb":                    {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
			"spatial_clustering":                   {Kind: &plugin_pb.ConfigValue_BoolValue{BoolValue: false}},
			"spatial_row_group_size_mb":            {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultSpatialRowGroupSizeMB}},
			"spatial_hold_open_partitions":         {Kind: &plugin_pb.ConfigValue_BoolValue{BoolValue: true}},
			"spatial_open_partition_grace_minutes": {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultSpatialOpenPartitionGraceMinutes}},
			"spatial_tier_min_files":               {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
			"spatial_tier_max_input_mb":            {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: defaultSpatialTierMaxInputMB}},
			"compact_max_input_mb":                 {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 0}},
			"compact_full_bins":                    {Kind: &plugin_pb.ConfigValue_BoolValue{BoolValue: false}},
			"where":                                {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: ""}},
		},
	}
}

func (h *Handler) Detect(ctx context.Context, request *plugin_pb.RunDetectionRequest, sender pluginworker.DetectionSender) error {
	if request == nil {
		return fmt.Errorf("run detection request is nil")
	}
	if sender == nil {
		return fmt.Errorf("detection sender is nil")
	}
	if request.JobType != "" && request.JobType != jobType {
		return fmt.Errorf("job type %q is not handled by iceberg maintenance handler", request.JobType)
	}

	workerConfig := ParseConfig(request.GetWorkerConfigValues())
	ops, err := parseOperations(workerConfig.Operations)
	if err != nil {
		return fmt.Errorf("invalid operations config: %w", err)
	}
	if err := validateWhereOperations(workerConfig.Where, ops); err != nil {
		return fmt.Errorf("invalid where config: %w", err)
	}

	// Detection interval is managed by the scheduler via AdminRuntimeDefaults.DetectionIntervalMinutes.

	// ClusterContext.FilerAddresses are pb.ServerAddress strings
	// (host:httpPort.grpcPort); collapse each to a dialable gRPC address.
	filerGrpcAddresses := make([]string, 0)
	if request.ClusterContext != nil {
		for _, filer := range request.ClusterContext.FilerAddresses {
			filerGrpcAddresses = append(filerGrpcAddresses, pb.ServerAddress(filer).ToGrpcAddress())
		}
	}
	if len(filerGrpcAddresses) == 0 {
		_ = sender.SendActivity(pluginworker.BuildDetectorActivity("skipped", "no filer addresses in cluster context", nil))
		return h.sendEmptyDetection(sender)
	}

	// Read scope filters
	bucketFilter := strings.TrimSpace(readStringConfig(request.GetAdminConfigValues(), "bucket_filter", ""))
	namespaceFilter := strings.TrimSpace(readStringConfig(request.GetAdminConfigValues(), "namespace_filter", ""))
	tableFilter := strings.TrimSpace(readStringConfig(request.GetAdminConfigValues(), "table_filter", ""))
	resourceGroups, err := readResourceGroupConfig(request.GetAdminConfigValues())
	if err != nil {
		return fmt.Errorf("invalid admin resource group config: %w", err)
	}

	// Connect to filer — try each address until one succeeds.
	filerGrpcAddress, conn, err := h.connectToFiler(ctx, filerGrpcAddresses)
	if err != nil {
		return fmt.Errorf("connect to filer: %w", err)
	}
	defer conn.Close()
	filerClient := filer_pb.NewSeaweedFilerClient(security.WithFilerClientAuth(conn, security.FilerAdminToken))

	maxResults := int(request.MaxResults)
	scanLimit := maxResults
	if resourceGroups.enabled() {
		scanLimit = 0
	}
	tables, err := h.scanTablesForMaintenance(ctx, filerClient, workerConfig, bucketFilter, namespaceFilter, tableFilter, scanLimit)
	if err != nil {
		_ = sender.SendActivity(pluginworker.BuildDetectorActivity("scan_error", fmt.Sprintf("error scanning tables: %v", err), nil))
		return fmt.Errorf("scan tables: %w", err)
	}

	_ = sender.SendActivity(pluginworker.BuildDetectorActivity("scan_complete",
		fmt.Sprintf("found %d table(s) needing maintenance", len(tables)),
		map[string]*plugin_pb.ConfigValue{
			"tables_found": {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: int64(len(tables))}},
		}))

	tables, hasMore := selectTablesByResourceGroup(tables, resourceGroups, maxResults)

	proposals := make([]*plugin_pb.JobProposal, 0, len(tables))
	for _, t := range tables {
		proposal := h.buildMaintenanceProposal(t, filerGrpcAddress, resourceGroupKey(t, resourceGroups.GroupBy))
		proposals = append(proposals, proposal)
	}

	if err := sender.SendProposals(&plugin_pb.DetectionProposals{
		JobType:   jobType,
		Proposals: proposals,
		HasMore:   hasMore,
	}); err != nil {
		return err
	}

	return sender.SendComplete(&plugin_pb.DetectionComplete{
		JobType:        jobType,
		Success:        true,
		TotalProposals: int32(len(proposals)),
	})
}

func (h *Handler) Execute(ctx context.Context, request *plugin_pb.ExecuteJobRequest, sender pluginworker.ExecutionSender) error {
	if request == nil || request.Job == nil {
		return fmt.Errorf("execute request/job is nil")
	}
	if sender == nil {
		return fmt.Errorf("execution sender is nil")
	}
	if request.Job.JobType != "" && request.Job.JobType != jobType {
		return fmt.Errorf("job type %q is not handled by iceberg maintenance handler", request.Job.JobType)
	}
	canonicalJobType := request.Job.JobType
	if canonicalJobType == "" {
		canonicalJobType = jobType
	}

	params := request.Job.Parameters
	bucketName := readStringConfig(params, "bucket_name", "")
	namespace := readStringConfig(params, "namespace", "")
	tableName := readStringConfig(params, "table_name", "")
	tablePath := readStringConfig(params, "table_path", "")
	filerGrpcAddress := readStringConfig(params, "filer_address", "")

	if bucketName == "" || namespace == "" || tableName == "" || filerGrpcAddress == "" {
		return fmt.Errorf("missing required parameters: bucket_name=%q, namespace=%q, table_name=%q, filer_address=%q", bucketName, namespace, tableName, filerGrpcAddress)
	}
	// Reject path traversal in bucket/namespace/table names.
	for _, name := range []string{bucketName, namespace, tableName} {
		if strings.Contains(name, "..") || strings.ContainsAny(name, "/\\") {
			return fmt.Errorf("invalid name %q: must not contain path separators or '..'", name)
		}
	}
	if tablePath == "" {
		tablePath = path.Join(namespace, tableName)
	}
	// Sanitize tablePath to prevent directory traversal.
	tablePath = path.Clean(tablePath)
	expected := path.Join(namespace, tableName)
	if tablePath != expected && !strings.HasPrefix(tablePath, expected+"/") {
		return fmt.Errorf("invalid table_path %q: must be %q or a subpath", tablePath, expected)
	}

	workerConfig := ParseConfig(request.GetWorkerConfigValues())
	ops, opsErr := parseOperations(workerConfig.Operations)
	if opsErr != nil {
		return fmt.Errorf("invalid operations config: %w", opsErr)
	}
	if err := validateWhereOperations(workerConfig.Where, ops); err != nil {
		return fmt.Errorf("invalid where config: %w", err)
	}

	// Send initial progress
	if err := sender.SendProgress(&plugin_pb.JobProgressUpdate{
		JobId:           request.Job.JobId,
		JobType:         canonicalJobType,
		State:           plugin_pb.JobState_JOB_STATE_ASSIGNED,
		ProgressPercent: 0,
		Stage:           "assigned",
		Message:         fmt.Sprintf("maintenance job accepted for %s/%s/%s", bucketName, namespace, tableName),
		Activities: []*plugin_pb.ActivityEvent{
			pluginworker.BuildExecutorActivity("assigned", fmt.Sprintf("maintenance job accepted for %s/%s/%s", bucketName, namespace, tableName)),
		},
	}); err != nil {
		return err
	}

	// Connect to filer
	conn, err := h.dialFiler(ctx, filerGrpcAddress)
	if err != nil {
		return fmt.Errorf("connect to filer %s: %w", filerGrpcAddress, err)
	}
	defer conn.Close()
	filerClient := filer_pb.NewSeaweedFilerClient(security.WithFilerClientAuth(conn, security.FilerAdminToken))

	// Resolve once for the whole job: compaction commits new metadata as it
	// runs, and a job should not change settings halfway through. Both reads
	// fail the job rather than fall back, since without the configuration a
	// disabled operation would run anyway, and without the properties the
	// operations would rewrite the table to a size it did not ask for. The
	// record comes first: the operations refuse a table registered again
	// after it, so the settings cannot come from a later registration.
	state, err := loadCurrentMetadata(ctx, filerClient, bucketName, tablePath)
	if err != nil {
		return fmt.Errorf("read table properties for %s/%s: %w", bucketName, tablePath, err)
	}
	maintenance, err := loadMaintenanceConfiguration(ctx, filerClient, bucketName, tablePath)
	if err != nil {
		return fmt.Errorf("read maintenance configuration for %s/%s: %w", bucketName, tablePath, err)
	}
	ops = filterDisabledOperations(ops, maintenance)
	workerConfig = resolveTableConfig(workerConfig, state.Metadata.Properties(), maintenance)
	workerConfig.registration = &state.CreatedAt

	var results []string
	if len(ops) == 0 {
		results = append(results, "all maintenance operations are disabled for this table")
	}
	var lastErr error
	totalOps := len(ops)
	completedOps := 0
	allMetrics := make(map[string]int64)
	opErrors := make(map[string]error, totalOps)

	// Execute operations in canonical maintenance order as defined by
	// parseOperations.
	for _, op := range ops {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		progress := float64(completedOps) / float64(totalOps) * 100
		if err := sender.SendProgress(&plugin_pb.JobProgressUpdate{
			JobId:           request.Job.JobId,
			JobType:         canonicalJobType,
			State:           plugin_pb.JobState_JOB_STATE_RUNNING,
			ProgressPercent: progress,
			Stage:           op,
			Message:         fmt.Sprintf("running %s", op),
			Activities: []*plugin_pb.ActivityEvent{
				pluginworker.BuildExecutorActivity(op, fmt.Sprintf("starting %s for %s/%s/%s", op, bucketName, namespace, tableName)),
			},
		}); err != nil {
			return err
		}

		var opResult string
		var opErr error
		var opMetrics map[string]int64

		// A panic in an operation (a row decoder on a corrupt page) fails that
		// operation for this table instead of ending the worker process.
		opResult, opMetrics, opErr = func() (res string, metrics map[string]int64, err error) {
			defer recoverRead(&err, fmt.Sprintf("%s on %s/%s", op, bucketName, tablePath))
			switch op {
			case "compact":
				return h.compactDataFiles(ctx, filerClient, bucketName, tablePath, workerConfig, func(binIdx, totalBins int) {
					binProgress := progress + float64(binIdx+1)/float64(totalBins)*(100.0/float64(totalOps))
					_ = sender.SendProgress(&plugin_pb.JobProgressUpdate{
						JobId:           request.Job.JobId,
						JobType:         canonicalJobType,
						State:           plugin_pb.JobState_JOB_STATE_RUNNING,
						ProgressPercent: binProgress,
						Stage:           fmt.Sprintf("compact bin %d/%d", binIdx+1, totalBins),
						Message:         fmt.Sprintf("compacting bin %d of %d", binIdx+1, totalBins),
					})
				})
			case "rewrite_position_delete_files":
				return h.rewritePositionDeleteFiles(ctx, filerClient, bucketName, tablePath, workerConfig)
			case "expire_snapshots":
				return h.expireSnapshots(ctx, filerClient, bucketName, tablePath, workerConfig)
			case "remove_orphans":
				return h.removeOrphans(ctx, filerClient, bucketName, tablePath, workerConfig)
			case "rewrite_manifests":
				return h.rewriteManifests(ctx, filerClient, bucketName, tablePath, workerConfig)
			default:
				return "", nil, errUnknownOperation
			}
		}()
		if errors.Is(opErr, errUnknownOperation) {
			glog.Warningf("unknown maintenance operation: %s", op)
			continue
		}

		// Accumulate per-operation metrics with dot-prefixed keys
		for k, v := range opMetrics {
			allMetrics[op+"."+k] = v
		}

		completedOps++
		opErrors[op] = opErr
		if opErr != nil {
			glog.Warningf("iceberg maintenance %s failed for %s/%s/%s: %v", op, bucketName, namespace, tableName, opErr)
			results = append(results, fmt.Sprintf("%s: error: %v", op, opErr))
			lastErr = opErr
		} else {
			results = append(results, fmt.Sprintf("%s: %s", op, opResult))
		}
	}

	recordJobStatus(ctx, filerClient, bucketName, tablePath, state.Metadata.TableUUID().String(), buildJobStatus(opErrors, time.Now().UTC()))

	resultSummary := strings.Join(results, "; ")
	success := lastErr == nil

	// Build OutputValues with base table info + per-operation metrics
	outputValues := map[string]*plugin_pb.ConfigValue{
		"bucket":    {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: bucketName}},
		"namespace": {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: namespace}},
		"table":     {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: tableName}},
	}
	for k, v := range allMetrics {
		outputValues[k] = &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: v}}
	}

	return sender.SendCompleted(&plugin_pb.JobCompleted{
		JobId:   request.Job.JobId,
		JobType: canonicalJobType,
		Success: success,
		ErrorMessage: func() string {
			if lastErr != nil {
				return lastErr.Error()
			}
			return ""
		}(),
		Result: &plugin_pb.JobResult{
			Summary:      resultSummary,
			OutputValues: outputValues,
		},
		Activities: []*plugin_pb.ActivityEvent{
			pluginworker.BuildExecutorActivity("completed", resultSummary),
		},
		CompletedAt: timestamppb.Now(),
	})
}

func (h *Handler) sendEmptyDetection(sender pluginworker.DetectionSender) error {
	if err := sender.SendProposals(&plugin_pb.DetectionProposals{
		JobType:   jobType,
		Proposals: []*plugin_pb.JobProposal{},
		HasMore:   false,
	}); err != nil {
		return err
	}
	return sender.SendComplete(&plugin_pb.DetectionComplete{
		JobType:        jobType,
		Success:        true,
		TotalProposals: 0,
	})
}

// dialFiler connects to a filer at the given gRPC address. The address must
// already be a dialable host:grpcPort: Detect resolves it from
// ClusterContext.FilerAddresses via ToGrpcAddress and stores that resolved form
// in the job proposal parameter, so dialFiler dials it verbatim.
func (h *Handler) dialFiler(ctx context.Context, grpcAddress string) (*grpc.ClientConn, error) {
	opCtx, opCancel := context.WithTimeout(ctx, filerConnectTimeout)
	defer opCancel()

	conn, err := pb.GrpcDial(opCtx, grpcAddress, false, h.grpcDialOption)
	if err != nil {
		return nil, err
	}

	client := filer_pb.NewSeaweedFilerClient(security.WithFilerClientAuth(conn, security.FilerAdminToken))
	if _, err := client.Ping(opCtx, &filer_pb.PingRequest{}); err != nil {
		_ = conn.Close()
		return nil, err
	}

	return conn, nil
}

// connectToFiler tries each filer gRPC address in order and returns the
// first address whose gRPC connection and Ping request succeed.
func (h *Handler) connectToFiler(ctx context.Context, grpcAddresses []string) (string, *grpc.ClientConn, error) {
	var lastErr error
	for _, grpcAddr := range grpcAddresses {
		conn, err := h.dialFiler(ctx, grpcAddr)
		if err != nil {
			lastErr = fmt.Errorf("filer %s: %w", grpcAddr, err)
			continue
		}
		return grpcAddr, conn, nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no filer addresses provided")
	}
	return "", nil, lastErr
}

// Ensure Handler implements JobHandler.
var _ pluginworker.JobHandler = (*Handler)(nil)

// errUnknownOperation is returned for a maintenance operation Execute does not know.
var errUnknownOperation = errors.New("unknown maintenance operation")
