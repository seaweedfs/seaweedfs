package seaweedfs

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"

	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var (
	_ resource.Resource                = &bucketQuotaResource{}
	_ resource.ResourceWithConfigure   = &bucketQuotaResource{}
	_ resource.ResourceWithImportState = &bucketQuotaResource{}
)

type bucketQuotaResource struct {
	client *iamClient
	data   *providerData
}

type bucketQuotaResourceModel struct {
	ID         types.String `tfsdk:"id"`
	Bucket     types.String `tfsdk:"bucket"`
	QuotaBytes types.Int64  `tfsdk:"quota_bytes"`
	Enabled    types.Bool   `tfsdk:"enabled"`
}

type bucketQuotaConfiguration struct {
	QuotaSize    int64  `json:"quota_size"`
	QuotaUnit    string `json:"quota_unit"`
	QuotaEnabled bool   `json:"quota_enabled"`
}

func NewBucketQuotaResource() resource.Resource {
	return &bucketQuotaResource{}
}

func (r *bucketQuotaResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_bucket_quota"
}

func (r *bucketQuotaResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages a SeaweedFS-specific S3 bucket storage quota. Import using the bucket name.",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{Computed: true},
			"bucket": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
				Description: "S3 bucket name.",
			},
			"quota_bytes": schema.Int64Attribute{
				Required:    true,
				Description: "Maximum bucket size in bytes. Use zero only when the quota is disabled.",
			},
			"enabled": schema.BoolAttribute{
				Required:    true,
				Description: "Whether SeaweedFS enforces the quota.",
			},
		},
	}
}

func (r *bucketQuotaResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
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

func (r *bucketQuotaResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan bucketQuotaResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getBucketLock(plan.Bucket.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.put(ctx, plan); err != nil {
		resp.Diagnostics.AddError("Failed to create bucket quota", err.Error())
		return
	}
	if !r.refresh(ctx, &plan, &resp.Diagnostics) {
		if !resp.Diagnostics.HasError() {
			resp.Diagnostics.AddError("Bucket quota not found after create", "SeaweedFS accepted the write but did not return the quota on read.")
		}
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *bucketQuotaResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state bucketQuotaResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getBucketLock(state.Bucket.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if !r.refresh(ctx, &state, &resp.Diagnostics) {
		if !resp.Diagnostics.HasError() {
			resp.State.RemoveResource(ctx)
		}
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *bucketQuotaResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan bucketQuotaResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getBucketLock(plan.Bucket.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.put(ctx, plan); err != nil {
		resp.Diagnostics.AddError("Failed to update bucket quota", err.Error())
		return
	}
	if !r.refresh(ctx, &plan, &resp.Diagnostics) {
		if !resp.Diagnostics.HasError() {
			resp.Diagnostics.AddError("Bucket quota not found after update", "SeaweedFS accepted the write but did not return the quota on read.")
		}
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *bucketQuotaResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state bucketQuotaResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getBucketLock(state.Bucket.ValueString())
	lock.Lock()
	defer lock.Unlock()

	_, err := r.client.doSignedRequest(ctx, "s3", http.MethodPut,
		bucketQuotaURL(r.client.endpoint, state.Bucket.ValueString()), "application/json",
		`{"quota_size":0,"quota_unit":"B","quota_enabled":false}`, nil)
	if err != nil && !isNoSuchBucketError(err) {
		resp.Diagnostics.AddError("Failed to delete bucket quota", err.Error())
	}
}

func (r *bucketQuotaResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	bucket, err := parseBucketImportID(req.ID)
	if err != nil {
		resp.Diagnostics.AddError("Invalid import ID", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), bucket)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("bucket"), bucket)...)
}

func (r *bucketQuotaResource) put(ctx context.Context, model bucketQuotaResourceModel) error {
	if model.QuotaBytes.ValueInt64() < 0 {
		return fmt.Errorf("quota_bytes must not be negative")
	}
	configuration, err := json.Marshal(bucketQuotaConfiguration{
		QuotaSize:    model.QuotaBytes.ValueInt64(),
		QuotaUnit:    "B",
		QuotaEnabled: model.Enabled.ValueBool(),
	})
	if err != nil {
		return fmt.Errorf("encode bucket quota: %w", err)
	}
	_, err = r.client.doSignedRequest(ctx, "s3", http.MethodPut,
		bucketQuotaURL(r.client.endpoint, model.Bucket.ValueString()), "application/json",
		string(configuration), nil)
	return err
}

func (r *bucketQuotaResource) refresh(ctx context.Context, state *bucketQuotaResourceModel, diags *diag.Diagnostics) bool {
	response, err := r.client.doSignedRequest(ctx, "s3", http.MethodGet,
		bucketQuotaURL(r.client.endpoint, state.Bucket.ValueString()), "", "", nil)
	if err != nil {
		if isNoSuchBucketError(err) {
			return false
		}
		diags.AddError("Failed to read bucket quota", err.Error())
		return false
	}

	var configuration bucketQuotaConfiguration
	if err := json.Unmarshal(response, &configuration); err != nil {
		diags.AddError("Failed to decode bucket quota", err.Error())
		return false
	}
	if configuration.QuotaUnit != "B" {
		diags.AddError("Unexpected bucket quota unit", fmt.Sprintf("Expected SeaweedFS to return quota_unit B, got %q", configuration.QuotaUnit))
		return false
	}
	state.ID = types.StringValue(state.Bucket.ValueString())
	state.QuotaBytes = types.Int64Value(configuration.QuotaSize)
	state.Enabled = types.BoolValue(configuration.QuotaEnabled)
	return true
}

func bucketQuotaURL(endpoint, bucket string) string {
	query := url.Values{}
	query.Set("seaweedfs-quota", "")
	return endpoint + "/" + url.PathEscape(bucket) + "?" + query.Encode()
}
