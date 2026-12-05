package seaweedfs

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var (
	_ resource.Resource                = &s3TableBucketResource{}
	_ resource.ResourceWithConfigure   = &s3TableBucketResource{}
	_ resource.ResourceWithImportState = &s3TableBucketResource{}
)

type s3TableBucketResource struct {
	client *iamClient
	data   *providerData
}

type s3TableBucketResourceModel struct {
	ID             types.String `tfsdk:"id"`
	Name           types.String `tfsdk:"name"`
	ARN            types.String `tfsdk:"arn"`
	OwnerAccountID types.String `tfsdk:"owner_account_id"`
	CreatedAt      types.String `tfsdk:"created_at"`
	Format         types.String `tfsdk:"format"`
	Tags           types.Map    `tfsdk:"tags"`
}

func NewS3TableBucketResource() resource.Resource {
	return &s3TableBucketResource{}
}

func (r *s3TableBucketResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_table_bucket"
}

func (r *s3TableBucketResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages a SeaweedFS S3 Tables bucket. Import using its table bucket ARN.",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{Computed: true},
			"arn": schema.StringAttribute{
				Computed: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
				},
			},
			"owner_account_id": schema.StringAttribute{Computed: true},
			"created_at":       schema.StringAttribute{Computed: true},
			"name": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
				Description: "Table bucket name.",
			},
			"format": schema.StringAttribute{
				Optional: true,
				Computed: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
				Description: "Table format served by the bucket, such as ICEBERG.",
			},
			"tags": schema.MapAttribute{
				Optional:    true,
				Computed:    true,
				ElementType: types.StringType,
				Description: "Tags applied to the table bucket.",
			},
		},
	}
}

func (r *s3TableBucketResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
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

func (r *s3TableBucketResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan s3TableBucketResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	tags, diags := stringMapFromTerraformMap(ctx, plan.Tags)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	lock := r.data.getBucketLock("tables:" + plan.Name.ValueString())
	lock.Lock()
	defer lock.Unlock()

	arn, err := r.client.CreateS3TableBucket(ctx, plan.Name.ValueString(), plan.Format.ValueString(), tags)
	if err != nil {
		resp.Diagnostics.AddError("Failed to create S3 table bucket", err.Error())
		return
	}
	if arn == "" {
		resp.Diagnostics.AddError("Invalid S3 table bucket response", "SeaweedFS did not return the created table bucket ARN.")
		return
	}
	bucket, err := r.client.GetS3TableBucket(ctx, arn)
	if err != nil {
		message := err.Error()
		if cleanupErr := r.client.DeleteS3TableBucket(ctx, arn); cleanupErr != nil && !isNoSuchS3TablesEntityError(cleanupErr) {
			message += "; cleanup failed: " + cleanupErr.Error()
			plan.ID = types.StringValue(arn)
			plan.ARN = types.StringValue(arn)
			nullUnknownValues(ctx, &plan)
			resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
		}
		resp.Diagnostics.AddError("Failed to read created S3 table bucket", message)
		return
	}
	r.setState(ctx, &plan, bucket, &resp.Diagnostics)
	if resp.Diagnostics.HasError() {
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *s3TableBucketResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state s3TableBucketResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	arn := state.ARN.ValueString()
	if arn == "" {
		arn = state.ID.ValueString()
	}
	lock := r.data.getBucketLock("tables:" + arn)
	lock.Lock()
	defer lock.Unlock()

	bucket, err := r.client.GetS3TableBucket(ctx, arn)
	if err != nil {
		if isNoSuchS3TablesEntityError(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError("Failed to read S3 table bucket", err.Error())
		return
	}
	r.setState(ctx, &state, bucket, &resp.Diagnostics)
	if resp.Diagnostics.HasError() {
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *s3TableBucketResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan s3TableBucketResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	var state s3TableBucketResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	arn := plan.ARN.ValueString()
	if plan.ARN.IsUnknown() || arn == "" {
		arn = state.ARN.ValueString()
		if arn == "" {
			arn = state.ID.ValueString()
		}
	}
	if arn == "" {
		resp.Diagnostics.AddError("Missing S3 table bucket ARN", "Terraform state and plan do not contain the table bucket ARN.")
		return
	}
	tags, diags := stringMapFromTerraformMap(ctx, plan.Tags)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	lock := r.data.getBucketLock("tables:" + arn)
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.SetS3TableTags(ctx, arn, tags); err != nil {
		resp.Diagnostics.AddError("Failed to update S3 table bucket tags", err.Error())
		return
	}
	bucket, err := r.client.GetS3TableBucket(ctx, arn)
	if err != nil {
		resp.Diagnostics.AddError("Failed to read updated S3 table bucket", err.Error())
		return
	}
	r.setState(ctx, &plan, bucket, &resp.Diagnostics)
	if resp.Diagnostics.HasError() {
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *s3TableBucketResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state s3TableBucketResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	arn := state.ARN.ValueString()
	if arn == "" {
		arn = state.ID.ValueString()
	}
	lock := r.data.getBucketLock("tables:" + arn)
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.DeleteS3TableBucket(ctx, arn); err != nil && !isNoSuchS3TablesEntityError(err) {
		resp.Diagnostics.AddError("Failed to delete S3 table bucket", err.Error())
	}
}

func (r *s3TableBucketResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	arn, err := parseTableBucketARN(req.ID)
	if err != nil {
		resp.Diagnostics.AddError("Invalid import ID", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), arn)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("arn"), arn)...)
}

func (r *s3TableBucketResource) setState(ctx context.Context, state *s3TableBucketResourceModel, bucket s3TableBucket, diags *diag.Diagnostics) {
	state.ID = types.StringValue(bucket.ARN)
	state.ARN = types.StringValue(bucket.ARN)
	state.Name = types.StringValue(bucket.Name)
	state.OwnerAccountID = types.StringValue(bucket.OwnerAccountID)
	state.CreatedAt = types.StringValue(bucket.CreatedAt.UTC().Format(time.RFC3339))
	state.Format = types.StringValue(bucket.Format)
	tags, tagsDiags := terraformMapFromStringMap(ctx, bucket.Tags)
	diags.Append(tagsDiags...)
	state.Tags = tags
}

var (
	_ resource.Resource                = &s3TableNamespaceResource{}
	_ resource.ResourceWithConfigure   = &s3TableNamespaceResource{}
	_ resource.ResourceWithImportState = &s3TableNamespaceResource{}
)

type s3TableNamespaceResource struct {
	client *iamClient
	data   *providerData
}

type s3TableNamespaceResourceModel struct {
	ID             types.String `tfsdk:"id"`
	TableBucketARN types.String `tfsdk:"table_bucket_arn"`
	Namespace      types.String `tfsdk:"namespace"`
	OwnerAccountID types.String `tfsdk:"owner_account_id"`
	CreatedAt      types.String `tfsdk:"created_at"`
}

func NewS3TableNamespaceResource() resource.Resource {
	return &s3TableNamespaceResource{}
}

func (r *s3TableNamespaceResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_table_namespace"
}

func (r *s3TableNamespaceResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages a namespace in a SeaweedFS S3 Tables bucket. Use a dot-separated path for nested namespaces. Import using `table_bucket_arn,namespace`.",
		Attributes: map[string]schema.Attribute{
			"id":               schema.StringAttribute{Computed: true},
			"owner_account_id": schema.StringAttribute{Computed: true},
			"created_at":       schema.StringAttribute{Computed: true},
			"table_bucket_arn": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"namespace": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
				Description: "Namespace name or dot-separated namespace path.",
			},
		},
	}
}

func (r *s3TableNamespaceResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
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

func (r *s3TableNamespaceResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan s3TableNamespaceResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	lock := r.data.getBucketLock("tables:" + plan.TableBucketARN.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.CreateS3TableNamespace(ctx, plan.TableBucketARN.ValueString(), plan.Namespace.ValueString()); err != nil {
		resp.Diagnostics.AddError("Failed to create S3 table namespace", err.Error())
		return
	}
	namespace, err := r.client.GetS3TableNamespace(ctx, plan.TableBucketARN.ValueString(), plan.Namespace.ValueString())
	if err != nil {
		message := err.Error()
		if cleanupErr := r.client.DeleteS3TableNamespace(ctx, plan.TableBucketARN.ValueString(), plan.Namespace.ValueString()); cleanupErr != nil && !isNoSuchS3TablesEntityError(cleanupErr) {
			message += "; cleanup failed: " + cleanupErr.Error()
			plan.ID = types.StringValue(plan.TableBucketARN.ValueString() + "," + plan.Namespace.ValueString())
			nullUnknownValues(ctx, &plan)
			resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
		}
		resp.Diagnostics.AddError("Failed to read created S3 table namespace", message)
		return
	}
	r.setState(&plan, namespace)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *s3TableNamespaceResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state s3TableNamespaceResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	lock := r.data.getBucketLock("tables:" + state.TableBucketARN.ValueString())
	lock.Lock()
	defer lock.Unlock()

	namespace, err := r.client.GetS3TableNamespace(ctx, state.TableBucketARN.ValueString(), state.Namespace.ValueString())
	if err != nil {
		if isNoSuchS3TablesEntityError(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError("Failed to read S3 table namespace", err.Error())
		return
	}
	r.setState(&state, namespace)
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *s3TableNamespaceResource) Update(_ context.Context, _ resource.UpdateRequest, resp *resource.UpdateResponse) {
	resp.Diagnostics.AddError("Unsupported S3 table namespace update", "Changing a namespace name requires replacing it.")
}

func (r *s3TableNamespaceResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state s3TableNamespaceResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	lock := r.data.getBucketLock("tables:" + state.TableBucketARN.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.DeleteS3TableNamespace(ctx, state.TableBucketARN.ValueString(), state.Namespace.ValueString()); err != nil && !isNoSuchS3TablesEntityError(err) {
		resp.Diagnostics.AddError("Failed to delete S3 table namespace", err.Error())
	}
}

func (r *s3TableNamespaceResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	bucketARN, namespace, err := parseTableNamespaceImportID(req.ID)
	if err != nil {
		resp.Diagnostics.AddError("Invalid import ID", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), req.ID)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("table_bucket_arn"), bucketARN)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("namespace"), namespace)...)
}

func (r *s3TableNamespaceResource) setState(state *s3TableNamespaceResourceModel, namespace s3TableNamespace) {
	name := strings.Join(namespace.Namespace, ".")
	state.ID = types.StringValue(state.TableBucketARN.ValueString() + "," + name)
	state.Namespace = types.StringValue(name)
	state.OwnerAccountID = types.StringValue(namespace.OwnerAccountID)
	state.CreatedAt = types.StringValue(namespace.CreatedAt.UTC().Format(time.RFC3339))
}

var (
	_ resource.Resource                = &s3TableResource{}
	_ resource.ResourceWithConfigure   = &s3TableResource{}
	_ resource.ResourceWithImportState = &s3TableResource{}
)

type s3TableResource struct {
	client *iamClient
	data   *providerData
}

type s3TableResourceModel struct {
	ID               types.String `tfsdk:"id"`
	TableBucketARN   types.String `tfsdk:"table_bucket_arn"`
	Namespace        types.String `tfsdk:"namespace"`
	Name             types.String `tfsdk:"name"`
	Format           types.String `tfsdk:"format"`
	Metadata         types.String `tfsdk:"metadata"`
	TableARN         types.String `tfsdk:"table_arn"`
	VersionToken     types.String `tfsdk:"version_token"`
	MetadataLocation types.String `tfsdk:"metadata_location"`
	CreatedAt        types.String `tfsdk:"created_at"`
	ModifiedAt       types.String `tfsdk:"modified_at"`
	Tags             types.Map    `tfsdk:"tags"`
}

func NewS3TableResource() resource.Resource {
	return &s3TableResource{}
}

func (r *s3TableResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_table"
}

func (r *s3TableResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages an Iceberg table in a SeaweedFS S3 Tables namespace. Table schema metadata is JSON encoded. Import using `table_bucket_arn,namespace,table_name`.",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{Computed: true},
			"table_arn": schema.StringAttribute{
				Computed: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
				},
			},
			"version_token":     schema.StringAttribute{Computed: true},
			"metadata_location": schema.StringAttribute{Computed: true},
			"created_at":        schema.StringAttribute{Computed: true},
			"modified_at":       schema.StringAttribute{Computed: true},
			"table_bucket_arn": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"namespace": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"name": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"format": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
				Description: "Table format, typically ICEBERG.",
			},
			"metadata": schema.StringAttribute{
				Optional: true,
				Computed: true,
				PlanModifiers: []planmodifier.String{
					equivalentTableMetadata{},
					stringplanmodifier.RequiresReplace(),
				},
				Description: "Optional JSON encoded table metadata, including Iceberg schema fields.",
			},
			"tags": schema.MapAttribute{
				Optional:    true,
				Computed:    true,
				ElementType: types.StringType,
				Description: "Tags applied to the table.",
			},
		},
	}
}

func (r *s3TableResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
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

func (r *s3TableResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan s3TableResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var metadata json.RawMessage
	if !plan.Metadata.IsNull() && !plan.Metadata.IsUnknown() && plan.Metadata.ValueString() != "" {
		if !json.Valid([]byte(plan.Metadata.ValueString())) {
			resp.Diagnostics.AddError("Invalid table metadata", "metadata must contain valid JSON.")
			return
		}
		metadata = json.RawMessage(plan.Metadata.ValueString())
	}
	tags, tagDiags := stringMapFromTerraformMap(ctx, plan.Tags)
	resp.Diagnostics.Append(tagDiags...)
	if resp.Diagnostics.HasError() {
		return
	}
	lock := r.data.getBucketLock("tables:" + plan.TableBucketARN.ValueString())
	lock.Lock()
	defer lock.Unlock()

	created, err := r.client.CreateS3Table(ctx, plan.TableBucketARN.ValueString(), plan.Namespace.ValueString(), plan.Name.ValueString(), plan.Format.ValueString(), metadata, tags)
	if err != nil {
		resp.Diagnostics.AddError("Failed to create S3 table", err.Error())
		return
	}
	table, err := r.client.GetS3Table(ctx, plan.TableBucketARN.ValueString(), plan.Namespace.ValueString(), plan.Name.ValueString())
	if err != nil {
		message := err.Error()
		if cleanupErr := r.client.DeleteS3Table(ctx, plan.TableBucketARN.ValueString(), plan.Namespace.ValueString(), plan.Name.ValueString(), created.VersionToken); cleanupErr != nil && !isNoSuchS3TablesEntityError(cleanupErr) {
			message += "; cleanup failed: " + cleanupErr.Error()
			id := created.TableARN
			if id == "" {
				id = plan.TableBucketARN.ValueString() + "," + plan.Namespace.ValueString() + "," + plan.Name.ValueString()
			}
			plan.ID = types.StringValue(id)
			nullUnknownValues(ctx, &plan)
			resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
		}
		resp.Diagnostics.AddError("Failed to read created S3 table", message)
		return
	}
	r.setState(ctx, &plan, table, &resp.Diagnostics)
	if resp.Diagnostics.HasError() {
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *s3TableResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state s3TableResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	lock := r.data.getBucketLock("tables:" + state.TableBucketARN.ValueString())
	lock.Lock()
	defer lock.Unlock()

	table, err := r.client.GetS3Table(ctx, state.TableBucketARN.ValueString(), state.Namespace.ValueString(), state.Name.ValueString())
	if err != nil {
		if isNoSuchS3TablesEntityError(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError("Failed to read S3 table", err.Error())
		return
	}
	r.setState(ctx, &state, table, &resp.Diagnostics)
	if resp.Diagnostics.HasError() {
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *s3TableResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan s3TableResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	var state s3TableResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	tableARN := plan.TableARN.ValueString()
	if plan.TableARN.IsUnknown() || tableARN == "" {
		tableARN = state.TableARN.ValueString()
		if tableARN == "" {
			tableARN = state.ID.ValueString()
		}
	}
	tableBucketARN := plan.TableBucketARN.ValueString()
	if plan.TableBucketARN.IsUnknown() || tableBucketARN == "" {
		tableBucketARN = state.TableBucketARN.ValueString()
	}
	if tableARN == "" || tableBucketARN == "" {
		resp.Diagnostics.AddError("Missing S3 table ARN", "Terraform state and plan do not contain the table and table bucket ARNs.")
		return
	}
	tags, tagDiags := stringMapFromTerraformMap(ctx, plan.Tags)
	resp.Diagnostics.Append(tagDiags...)
	if resp.Diagnostics.HasError() {
		return
	}
	lock := r.data.getBucketLock("tables:" + tableBucketARN)
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.SetS3TableTags(ctx, tableARN, tags); err != nil {
		resp.Diagnostics.AddError("Failed to update S3 table tags", err.Error())
		return
	}
	table, err := r.client.GetS3Table(ctx, tableBucketARN, plan.Namespace.ValueString(), plan.Name.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Failed to read updated S3 table", err.Error())
		return
	}
	r.setState(ctx, &plan, table, &resp.Diagnostics)
	if resp.Diagnostics.HasError() {
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *s3TableResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state s3TableResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	lock := r.data.getBucketLock("tables:" + state.TableBucketARN.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.DeleteS3Table(ctx, state.TableBucketARN.ValueString(), state.Namespace.ValueString(), state.Name.ValueString(), state.VersionToken.ValueString()); err != nil && !isNoSuchS3TablesEntityError(err) {
		resp.Diagnostics.AddError("Failed to delete S3 table", err.Error())
	}
}

func (r *s3TableResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	bucketARN, namespace, name, err := parseS3TableImportID(req.ID)
	if err != nil {
		resp.Diagnostics.AddError("Invalid import ID", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), req.ID)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("table_bucket_arn"), bucketARN)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("namespace"), namespace)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("name"), name)...)
}

func (r *s3TableResource) setState(ctx context.Context, state *s3TableResourceModel, table s3Table, diags *diag.Diagnostics) {
	state.ID = types.StringValue(table.TableARN)
	state.TableARN = types.StringValue(table.TableARN)
	state.Name = types.StringValue(table.Name)
	state.Namespace = types.StringValue(strings.Join(table.Namespace, "."))
	state.Format = types.StringValue(table.Format)
	state.VersionToken = types.StringValue(table.VersionToken)
	state.MetadataLocation = types.StringValue(table.MetadataLocation)
	state.CreatedAt = types.StringValue(table.CreatedAt.UTC().Format(time.RFC3339))
	state.ModifiedAt = types.StringValue(table.ModifiedAt.UTC().Format(time.RFC3339))
	tags, tagsDiags := terraformMapFromStringMap(ctx, table.Tags)
	diags.Append(tagsDiags...)
	state.Tags = tags
	if len(table.Metadata) == 0 || string(table.Metadata) == "null" {
		state.Metadata = types.StringNull()
		return
	}
	normalized, err := normalizeJSONString(string(table.Metadata))
	if err != nil {
		diags.AddError("Invalid table metadata returned by SeaweedFS", err.Error())
		return
	}
	if !state.Metadata.IsNull() && !state.Metadata.IsUnknown() &&
		tableMetadataEqual(state.Metadata.ValueString(), normalized) {
		return
	}
	state.Metadata = types.StringValue(normalized)
}

type equivalentTableMetadata struct{}

func (equivalentTableMetadata) Description(context.Context) string {
	return "Keeps the stored metadata when the configured JSON is equivalent."
}

func (m equivalentTableMetadata) MarkdownDescription(ctx context.Context) string {
	return m.Description(ctx)
}

func (equivalentTableMetadata) PlanModifyString(_ context.Context, req planmodifier.StringRequest, resp *planmodifier.StringResponse) {
	if req.StateValue.IsNull() || req.StateValue.IsUnknown() || req.PlanValue.IsNull() || req.PlanValue.IsUnknown() {
		return
	}
	if tableMetadataEqual(req.StateValue.ValueString(), req.PlanValue.ValueString()) {
		resp.PlanValue = req.StateValue
	}
}

func tableMetadataEqual(a, b string) bool {
	na, errA := normalizeTableMetadata(a)
	nb, errB := normalizeTableMetadata(b)
	return errA == nil && errB == nil && na == nb
}

func normalizeTableMetadata(raw string) (string, error) {
	value, err := decodeJSONValue(raw)
	if err != nil {
		return "", err
	}
	if document, ok := value.(map[string]any); ok {
		if iceberg, ok := document["iceberg"].(map[string]any); ok {
			if schema, ok := iceberg["schema"].(map[string]any); ok {
				if fields, ok := schema["fields"].([]any); ok {
					for _, rawField := range fields {
						if field, ok := rawField.(map[string]any); ok && field["required"] == false {
							delete(field, "required")
						}
					}
				}
			}
		}
	}
	normalized, err := json.Marshal(omitNullJSONValues(value))
	if err != nil {
		return "", err
	}
	return string(normalized), nil
}

func nullUnknownValues(ctx context.Context, model any) {
	fields := reflect.ValueOf(model).Elem()
	for i := 0; i < fields.NumField(); i++ {
		switch value := fields.Field(i).Interface().(type) {
		case types.String:
			if value.IsUnknown() {
				fields.Field(i).Set(reflect.ValueOf(types.StringNull()))
			}
		case types.Map:
			if value.IsUnknown() {
				fields.Field(i).Set(reflect.ValueOf(types.MapNull(value.ElementType(ctx))))
			}
		}
	}
}

func parseTableBucketARN(arn string) (string, error) {
	if !strings.HasPrefix(arn, "arn:") || strings.TrimSpace(arn) != arn || !strings.Contains(arn, ":bucket/") {
		return "", fmt.Errorf("expected a table bucket ARN")
	}
	return arn, nil
}

func parseTableNamespaceImportID(id string) (string, string, error) {
	parts := strings.SplitN(id, ",", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("expected import ID `table_bucket_arn,namespace`")
	}
	if _, err := parseTableBucketARN(parts[0]); err != nil {
		return "", "", err
	}
	return parts[0], parts[1], nil
}

func parseS3TableImportID(id string) (string, string, string, error) {
	parts := strings.SplitN(id, ",", 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", "", "", fmt.Errorf("expected import ID `table_bucket_arn,namespace,table_name`")
	}
	if _, err := parseTableBucketARN(parts[0]); err != nil {
		return "", "", "", err
	}
	return parts[0], parts[1], parts[2], nil
}
