package seaweedfs

import (
	"context"
	"fmt"
	"strings"

	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/tfsdk"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

type s3TableMaintenanceResource struct {
	client *iamClient
	data   *providerData
	table  bool
}

type s3TableMaintenanceResourceModel struct {
	ID                  types.String
	TableBucketARN      types.String
	Namespace           types.String
	Name                types.String
	Type                types.String
	Status              types.String
	Strategy            types.String
	TargetFileSizeMB    types.Int64
	MinSnapshotsToKeep  types.Int64
	MaxSnapshotAgeHours types.Int64
	UnreferencedDays    types.Int64
	NonCurrentDays      types.Int64
}

type s3TableMaintenanceTerraformData interface {
	GetAttribute(context.Context, path.Path, interface{}) diag.Diagnostics
}

var (
	_ resource.Resource                = &s3TableMaintenanceResource{}
	_ resource.ResourceWithConfigure   = &s3TableMaintenanceResource{}
	_ resource.ResourceWithImportState = &s3TableMaintenanceResource{}
)

func NewS3TableBucketMaintenanceConfigurationResource() resource.Resource {
	return &s3TableMaintenanceResource{}
}

func NewS3TableMaintenanceConfigurationResource() resource.Resource {
	return &s3TableMaintenanceResource{table: true}
}

func (r *s3TableMaintenanceResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	suffix := "_table_bucket_maintenance_configuration"
	if r.table {
		suffix = "_table_maintenance_configuration"
	}
	resp.TypeName = req.ProviderTypeName + suffix
}

func (r *s3TableMaintenanceResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	attributes := map[string]schema.Attribute{
		"id": schema.StringAttribute{Computed: true},
		"table_bucket_arn": schema.StringAttribute{
			Required: true,
			PlanModifiers: []planmodifier.String{
				stringplanmodifier.RequiresReplace(),
			},
		},
		"status": schema.StringAttribute{
			Required:    true,
			Description: "Whether the maintenance operation is enabled or disabled.",
		},
	}
	if r.table {
		attributes["namespace"] = schema.StringAttribute{
			Required: true,
			PlanModifiers: []planmodifier.String{
				stringplanmodifier.RequiresReplace(),
			},
		}
		attributes["name"] = schema.StringAttribute{
			Required: true,
			PlanModifiers: []planmodifier.String{
				stringplanmodifier.RequiresReplace(),
			},
		}
		attributes["type"] = schema.StringAttribute{
			Required:    true,
			Description: "Maintenance type: icebergCompaction or icebergSnapshotManagement.",
			PlanModifiers: []planmodifier.String{
				stringplanmodifier.RequiresReplace(),
			},
		}
		attributes["strategy"] = schema.StringAttribute{
			Optional:    true,
			Description: "Compaction strategy: auto, binpack, or sort. Only applies to icebergCompaction.",
		}
		attributes["target_file_size_mb"] = schema.Int64Attribute{
			Optional:    true,
			Description: "Target compacted file size in MiB. Only applies to icebergCompaction.",
		}
		attributes["min_snapshots_to_keep"] = schema.Int64Attribute{
			Optional:    true,
			Description: "Minimum snapshots to retain. Only applies to icebergSnapshotManagement.",
		}
		attributes["max_snapshot_age_hours"] = schema.Int64Attribute{
			Optional:    true,
			Description: "Maximum snapshot age in hours. Only applies to icebergSnapshotManagement.",
		}
	} else {
		attributes["type"] = schema.StringAttribute{
			Computed:    true,
			Description: "The bucket maintenance type is icebergUnreferencedFileRemoval.",
		}
		attributes["unreferenced_days"] = schema.Int64Attribute{
			Optional:    true,
			Description: "Age in days after which unreferenced files may be removed.",
		}
		attributes["non_current_days"] = schema.Int64Attribute{
			Optional:    true,
			Description: "Age in days after which non-current files may be removed.",
		}
	}

	importDescription := "`table_bucket_arn`"
	if r.table {
		importDescription = "`table_bucket_arn,namespace,table_name,type`"
	}
	resp.Schema = schema.Schema{
		Description: "Manages a SeaweedFS S3 Tables maintenance configuration. Import using " + importDescription + ". Deletion disables the configuration because the S3 Tables API has no delete operation.",
		Attributes:  attributes,
	}
}

func (r *s3TableMaintenanceResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	if req.ProviderData == nil {
		return
	}
	data, ok := req.ProviderData.(*providerData)
	if !ok {
		resp.Diagnostics.AddError("Unexpected provider data type", fmt.Sprintf("Expected *providerData, got %T", req.ProviderData))
		return
	}
	r.client = data.client
	r.data = data
}

func (r *s3TableMaintenanceResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	plan, diags := r.modelFromData(ctx, req.Plan)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	value, err := r.value(plan)
	if err != nil {
		resp.Diagnostics.AddError("Invalid S3 Tables maintenance configuration", err.Error())
		return
	}
	lock := r.data.getBucketLock("tables:" + plan.TableBucketARN.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.put(ctx, plan, value); err != nil {
		resp.Diagnostics.AddError("Failed to create S3 Tables maintenance configuration", err.Error())
		return
	}
	current, err := r.get(ctx, plan)
	if err != nil {
		message := r.cleanupFailedCreate(ctx, plan, err.Error())
		resp.Diagnostics.AddError("Failed to read created S3 Tables maintenance configuration", message)
		return
	}
	if current == nil {
		message := r.cleanupFailedCreate(ctx, plan, "SeaweedFS did not return the configuration that was just created.")
		resp.Diagnostics.AddError("Missing S3 Tables maintenance configuration", message)
		return
	}
	if err := r.setState(&plan, current); err != nil {
		message := r.cleanupFailedCreate(ctx, plan, err.Error())
		resp.Diagnostics.AddError("Invalid S3 Tables maintenance configuration returned by SeaweedFS", message)
		return
	}
	resp.Diagnostics.Append(r.writeState(ctx, &resp.State, plan)...)
}

func (r *s3TableMaintenanceResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	state, diags := r.modelFromData(ctx, req.State)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	lock := r.data.getBucketLock("tables:" + state.TableBucketARN.ValueString())
	lock.Lock()
	defer lock.Unlock()

	current, err := r.get(ctx, state)
	if err != nil {
		if isNoSuchS3TablesEntityError(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError("Failed to read S3 Tables maintenance configuration", err.Error())
		return
	}
	if current == nil {
		resp.State.RemoveResource(ctx)
		return
	}
	if err := r.setState(&state, current); err != nil {
		resp.Diagnostics.AddError("Invalid S3 Tables maintenance configuration returned by SeaweedFS", err.Error())
		return
	}
	resp.Diagnostics.Append(r.writeState(ctx, &resp.State, state)...)
}

func (r *s3TableMaintenanceResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	plan, diags := r.modelFromData(ctx, req.Plan)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	value, err := r.value(plan)
	if err != nil {
		resp.Diagnostics.AddError("Invalid S3 Tables maintenance configuration", err.Error())
		return
	}
	lock := r.data.getBucketLock("tables:" + plan.TableBucketARN.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.put(ctx, plan, value); err != nil {
		resp.Diagnostics.AddError("Failed to update S3 Tables maintenance configuration", err.Error())
		return
	}
	current, err := r.get(ctx, plan)
	if err != nil {
		resp.Diagnostics.AddError("Failed to read updated S3 Tables maintenance configuration", err.Error())
		return
	}
	if current == nil {
		resp.Diagnostics.AddError("Missing S3 Tables maintenance configuration", "SeaweedFS did not return the configuration that was just updated.")
		return
	}
	if err := r.setState(&plan, current); err != nil {
		resp.Diagnostics.AddError("Invalid S3 Tables maintenance configuration returned by SeaweedFS", err.Error())
		return
	}
	resp.Diagnostics.Append(r.writeState(ctx, &resp.State, plan)...)
}

func (r *s3TableMaintenanceResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	state, diags := r.modelFromData(ctx, req.State)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	lock := r.data.getBucketLock("tables:" + state.TableBucketARN.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.put(ctx, state, s3TableMaintenanceValue{Status: "disabled"}); err != nil && !isNoSuchS3TablesEntityError(err) {
		resp.Diagnostics.AddError("Failed to disable S3 Tables maintenance configuration", err.Error())
	}
}

func (r *s3TableMaintenanceResource) modelFromData(ctx context.Context, data s3TableMaintenanceTerraformData) (s3TableMaintenanceResourceModel, diag.Diagnostics) {
	var model s3TableMaintenanceResourceModel
	var diags diag.Diagnostics
	diags.Append(data.GetAttribute(ctx, path.Root("id"), &model.ID)...)
	diags.Append(data.GetAttribute(ctx, path.Root("table_bucket_arn"), &model.TableBucketARN)...)
	diags.Append(data.GetAttribute(ctx, path.Root("type"), &model.Type)...)
	diags.Append(data.GetAttribute(ctx, path.Root("status"), &model.Status)...)

	if r.table {
		diags.Append(data.GetAttribute(ctx, path.Root("namespace"), &model.Namespace)...)
		diags.Append(data.GetAttribute(ctx, path.Root("name"), &model.Name)...)
		diags.Append(data.GetAttribute(ctx, path.Root("strategy"), &model.Strategy)...)
		diags.Append(data.GetAttribute(ctx, path.Root("target_file_size_mb"), &model.TargetFileSizeMB)...)
		diags.Append(data.GetAttribute(ctx, path.Root("min_snapshots_to_keep"), &model.MinSnapshotsToKeep)...)
		diags.Append(data.GetAttribute(ctx, path.Root("max_snapshot_age_hours"), &model.MaxSnapshotAgeHours)...)
	} else {
		diags.Append(data.GetAttribute(ctx, path.Root("unreferenced_days"), &model.UnreferencedDays)...)
		diags.Append(data.GetAttribute(ctx, path.Root("non_current_days"), &model.NonCurrentDays)...)
	}
	return model, diags
}

func (r *s3TableMaintenanceResource) writeState(ctx context.Context, state *tfsdk.State, model s3TableMaintenanceResourceModel) diag.Diagnostics {
	var diags diag.Diagnostics
	diags.Append(state.SetAttribute(ctx, path.Root("id"), model.ID)...)
	diags.Append(state.SetAttribute(ctx, path.Root("table_bucket_arn"), model.TableBucketARN)...)
	diags.Append(state.SetAttribute(ctx, path.Root("type"), model.Type)...)
	diags.Append(state.SetAttribute(ctx, path.Root("status"), model.Status)...)

	if r.table {
		diags.Append(state.SetAttribute(ctx, path.Root("namespace"), model.Namespace)...)
		diags.Append(state.SetAttribute(ctx, path.Root("name"), model.Name)...)
		diags.Append(state.SetAttribute(ctx, path.Root("strategy"), model.Strategy)...)
		diags.Append(state.SetAttribute(ctx, path.Root("target_file_size_mb"), model.TargetFileSizeMB)...)
		diags.Append(state.SetAttribute(ctx, path.Root("min_snapshots_to_keep"), model.MinSnapshotsToKeep)...)
		diags.Append(state.SetAttribute(ctx, path.Root("max_snapshot_age_hours"), model.MaxSnapshotAgeHours)...)
	} else {
		diags.Append(state.SetAttribute(ctx, path.Root("unreferenced_days"), model.UnreferencedDays)...)
		diags.Append(state.SetAttribute(ctx, path.Root("non_current_days"), model.NonCurrentDays)...)
	}
	return diags
}

func (r *s3TableMaintenanceResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	if !r.table {
		arn, err := parseTableBucketARN(req.ID)
		if err != nil {
			resp.Diagnostics.AddError("Invalid import ID", err.Error())
			return
		}
		resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), arn)...)
		resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("table_bucket_arn"), arn)...)
		return
	}
	arn, namespace, name, maintenanceType, err := parseTableMaintenanceImportID(req.ID)
	if err != nil {
		resp.Diagnostics.AddError("Invalid import ID", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), req.ID)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("table_bucket_arn"), arn)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("namespace"), namespace)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("name"), name)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("type"), maintenanceType)...)
}

func (r *s3TableMaintenanceResource) get(ctx context.Context, model s3TableMaintenanceResourceModel) (*s3TableMaintenanceValue, error) {
	maintenanceType := r.maintenanceType(model)
	var configuration map[string]*s3TableMaintenanceValue
	var err error
	if r.table {
		configuration, err = r.client.GetS3TableMaintenanceConfiguration(ctx, model.TableBucketARN.ValueString(), model.Namespace.ValueString(), model.Name.ValueString())
	} else {
		configuration, err = r.client.GetS3TableBucketMaintenanceConfiguration(ctx, model.TableBucketARN.ValueString())
	}
	if err != nil {
		return nil, err
	}
	return configuration[maintenanceType], nil
}

func (r *s3TableMaintenanceResource) put(ctx context.Context, model s3TableMaintenanceResourceModel, value s3TableMaintenanceValue) error {
	if r.table {
		return r.client.PutS3TableMaintenanceConfiguration(ctx, model.TableBucketARN.ValueString(), model.Namespace.ValueString(), model.Name.ValueString(), r.maintenanceType(model), value)
	}
	return r.client.PutS3TableBucketMaintenanceConfiguration(ctx, model.TableBucketARN.ValueString(), value)
}

func (r *s3TableMaintenanceResource) maintenanceType(model s3TableMaintenanceResourceModel) string {
	if !r.table {
		return s3TableMaintenanceUnreferencedFiles
	}
	return model.Type.ValueString()
}

func (r *s3TableMaintenanceResource) value(model s3TableMaintenanceResourceModel) (s3TableMaintenanceValue, error) {
	status := model.Status.ValueString()
	if status != "enabled" && status != "disabled" {
		return s3TableMaintenanceValue{}, fmt.Errorf("status must be either enabled or disabled")
	}
	settings := &s3TableMaintenanceSettings{}
	hasSettings := false
	if r.table {
		switch model.Type.ValueString() {
		case s3TableMaintenanceCompaction:
			if !model.MinSnapshotsToKeep.IsNull() || !model.MaxSnapshotAgeHours.IsNull() {
				return s3TableMaintenanceValue{}, fmt.Errorf("snapshot management settings cannot be used with %s", model.Type.ValueString())
			}
			strategy := model.Strategy.ValueString()
			if !model.Strategy.IsNull() && !model.Strategy.IsUnknown() && strategy == "" {
				return s3TableMaintenanceValue{}, fmt.Errorf("strategy must be auto, binpack, or sort; omit it to use the server default")
			}
			if strategy != "" && strategy != "auto" && strategy != "binpack" && strategy != "sort" {
				return s3TableMaintenanceValue{}, fmt.Errorf("strategy must be auto, binpack, or sort")
			}
			compaction := &s3TableCompactionSettings{Strategy: strategy}
			hasSettings = strategy != ""
			if !model.TargetFileSizeMB.IsNull() {
				compaction.TargetFileSizeMB = int64Pointer(model.TargetFileSizeMB.ValueInt64())
				hasSettings = true
			}
			if hasSettings {
				settings.IcebergCompaction = compaction
			}
		case s3TableMaintenanceSnapshotManagement:
			if !model.Strategy.IsNull() && model.Strategy.ValueString() != "" || !model.TargetFileSizeMB.IsNull() {
				return s3TableMaintenanceValue{}, fmt.Errorf("compaction settings cannot be used with %s", model.Type.ValueString())
			}
			snapshotManagement := &s3TableSnapshotManagementSettings{}
			if !model.MinSnapshotsToKeep.IsNull() {
				snapshotManagement.MinSnapshotsToKeep = int64Pointer(model.MinSnapshotsToKeep.ValueInt64())
				hasSettings = true
			}
			if !model.MaxSnapshotAgeHours.IsNull() {
				snapshotManagement.MaxSnapshotAgeHours = int64Pointer(model.MaxSnapshotAgeHours.ValueInt64())
				hasSettings = true
			}
			if hasSettings {
				settings.IcebergSnapshotManagement = snapshotManagement
			}
		default:
			return s3TableMaintenanceValue{}, fmt.Errorf("type must be %s or %s", s3TableMaintenanceCompaction, s3TableMaintenanceSnapshotManagement)
		}
	} else {
		if (!model.Strategy.IsNull() && model.Strategy.ValueString() != "") ||
			!model.TargetFileSizeMB.IsNull() || !model.MinSnapshotsToKeep.IsNull() || !model.MaxSnapshotAgeHours.IsNull() {
			return s3TableMaintenanceValue{}, fmt.Errorf("table maintenance settings cannot be used for bucket-level maintenance")
		}
		unreferencedFiles := &s3TableUnreferencedFileRemovalSettings{}
		if !model.UnreferencedDays.IsNull() {
			unreferencedFiles.UnreferencedDays = int64Pointer(model.UnreferencedDays.ValueInt64())
			hasSettings = true
		}
		if !model.NonCurrentDays.IsNull() {
			unreferencedFiles.NonCurrentDays = int64Pointer(model.NonCurrentDays.ValueInt64())
			hasSettings = true
		}
		if hasSettings {
			settings.IcebergUnreferencedFileRemoval = unreferencedFiles
		}
	}
	for _, field := range []struct {
		name  string
		value *int64
	}{
		{"target_file_size_mb", maintenanceSettingValue(settings, "target_file_size_mb")},
		{"min_snapshots_to_keep", maintenanceSettingValue(settings, "min_snapshots_to_keep")},
		{"max_snapshot_age_hours", maintenanceSettingValue(settings, "max_snapshot_age_hours")},
		{"unreferenced_days", maintenanceSettingValue(settings, "unreferenced_days")},
		{"non_current_days", maintenanceSettingValue(settings, "non_current_days")},
	} {
		if field.value != nil && (*field.value < 1 || *field.value > 2147483647) {
			return s3TableMaintenanceValue{}, fmt.Errorf("%s must be between 1 and 2147483647", field.name)
		}
	}
	if !hasSettings {
		settings = nil
	}
	return s3TableMaintenanceValue{Status: status, Settings: settings}, nil
}

func (r *s3TableMaintenanceResource) setState(state *s3TableMaintenanceResourceModel, value *s3TableMaintenanceValue) error {
	if value == nil || (value.Status != "enabled" && value.Status != "disabled") {
		return fmt.Errorf("configuration must include a valid status")
	}
	state.Type = types.StringValue(r.maintenanceType(*state))
	state.Status = types.StringValue(value.Status)
	state.Strategy = types.StringNull()
	state.TargetFileSizeMB = types.Int64Null()
	state.MinSnapshotsToKeep = types.Int64Null()
	state.MaxSnapshotAgeHours = types.Int64Null()
	state.UnreferencedDays = types.Int64Null()
	state.NonCurrentDays = types.Int64Null()
	if value.Settings == nil {
		state.ID = types.StringValue(r.resourceID(*state))
		return nil
	}
	switch state.Type.ValueString() {
	case s3TableMaintenanceCompaction:
		if value.Settings.IcebergSnapshotManagement != nil || value.Settings.IcebergUnreferencedFileRemoval != nil {
			return fmt.Errorf("settings do not match maintenance type %q", state.Type.ValueString())
		}
		if settings := value.Settings.IcebergCompaction; settings != nil {
			if settings.Strategy != "" {
				state.Strategy = types.StringValue(settings.Strategy)
			}
			if settings.TargetFileSizeMB != nil {
				state.TargetFileSizeMB = types.Int64Value(*settings.TargetFileSizeMB)
			}
		}
	case s3TableMaintenanceSnapshotManagement:
		if value.Settings.IcebergCompaction != nil || value.Settings.IcebergUnreferencedFileRemoval != nil {
			return fmt.Errorf("settings do not match maintenance type %q", state.Type.ValueString())
		}
		if settings := value.Settings.IcebergSnapshotManagement; settings != nil {
			if settings.MinSnapshotsToKeep != nil {
				state.MinSnapshotsToKeep = types.Int64Value(*settings.MinSnapshotsToKeep)
			}
			if settings.MaxSnapshotAgeHours != nil {
				state.MaxSnapshotAgeHours = types.Int64Value(*settings.MaxSnapshotAgeHours)
			}
		}
	case s3TableMaintenanceUnreferencedFiles:
		if value.Settings.IcebergCompaction != nil || value.Settings.IcebergSnapshotManagement != nil {
			return fmt.Errorf("settings do not match maintenance type %q", state.Type.ValueString())
		}
		if settings := value.Settings.IcebergUnreferencedFileRemoval; settings != nil {
			if settings.UnreferencedDays != nil {
				state.UnreferencedDays = types.Int64Value(*settings.UnreferencedDays)
			}
			if settings.NonCurrentDays != nil {
				state.NonCurrentDays = types.Int64Value(*settings.NonCurrentDays)
			}
		}
	default:
		return fmt.Errorf("unsupported maintenance type %q", state.Type.ValueString())
	}
	state.ID = types.StringValue(r.resourceID(*state))
	return nil
}

func maintenanceSettingValue(settings *s3TableMaintenanceSettings, name string) *int64 {
	switch name {
	case "target_file_size_mb":
		if settings.IcebergCompaction != nil {
			return settings.IcebergCompaction.TargetFileSizeMB
		}
	case "min_snapshots_to_keep":
		if settings.IcebergSnapshotManagement != nil {
			return settings.IcebergSnapshotManagement.MinSnapshotsToKeep
		}
	case "max_snapshot_age_hours":
		if settings.IcebergSnapshotManagement != nil {
			return settings.IcebergSnapshotManagement.MaxSnapshotAgeHours
		}
	case "unreferenced_days":
		if settings.IcebergUnreferencedFileRemoval != nil {
			return settings.IcebergUnreferencedFileRemoval.UnreferencedDays
		}
	case "non_current_days":
		if settings.IcebergUnreferencedFileRemoval != nil {
			return settings.IcebergUnreferencedFileRemoval.NonCurrentDays
		}
	}
	return nil
}

func (r *s3TableMaintenanceResource) resourceID(model s3TableMaintenanceResourceModel) string {
	if !r.table {
		return model.TableBucketARN.ValueString()
	}
	return strings.Join([]string{
		model.TableBucketARN.ValueString(),
		model.Namespace.ValueString(),
		model.Name.ValueString(),
		model.Type.ValueString(),
	}, ",")
}

func (r *s3TableMaintenanceResource) cleanupFailedCreate(ctx context.Context, model s3TableMaintenanceResourceModel, message string) string {
	if err := r.put(ctx, model, s3TableMaintenanceValue{Status: "disabled"}); err != nil && !isNoSuchS3TablesEntityError(err) {
		message += "; cleanup failed: " + err.Error()
	}
	return message
}

func parseTableMaintenanceImportID(id string) (string, string, string, string, error) {
	parts := strings.SplitN(id, ",", 4)
	if len(parts) != 4 || parts[0] == "" || parts[1] == "" || parts[2] == "" || parts[3] == "" {
		return "", "", "", "", fmt.Errorf("expected import ID `table_bucket_arn,namespace,table_name,type`")
	}
	if _, err := parseTableBucketARN(parts[0]); err != nil {
		return "", "", "", "", err
	}
	if parts[3] != s3TableMaintenanceCompaction && parts[3] != s3TableMaintenanceSnapshotManagement {
		return "", "", "", "", fmt.Errorf("unsupported table maintenance type %q", parts[3])
	}
	return parts[0], parts[1], parts[2], parts[3], nil
}

func int64Pointer(value int64) *int64 {
	return &value
}
