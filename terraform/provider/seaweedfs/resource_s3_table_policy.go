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

type s3TablePolicyOperations struct {
	suffix string
	table  bool
}

type s3TablePolicyResource struct {
	client *iamClient
	data   *providerData
	ops    s3TablePolicyOperations
}

type s3TablePolicyResourceModel struct {
	ID             types.String
	TableBucketARN types.String
	Namespace      types.String
	Name           types.String
	Policy         types.String
}

type s3TablePolicyTerraformData interface {
	GetAttribute(context.Context, path.Path, interface{}) diag.Diagnostics
}

var (
	_ resource.Resource                = &s3TablePolicyResource{}
	_ resource.ResourceWithConfigure   = &s3TablePolicyResource{}
	_ resource.ResourceWithImportState = &s3TablePolicyResource{}
)

func NewS3TableBucketPolicyResource() resource.Resource {
	return &s3TablePolicyResource{ops: s3TablePolicyOperations{suffix: "table_bucket_policy"}}
}

func NewS3TablePolicyResource() resource.Resource {
	return &s3TablePolicyResource{ops: s3TablePolicyOperations{suffix: "table_policy", table: true}}
}

func (r *s3TablePolicyResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_" + r.ops.suffix
}

func (r *s3TablePolicyResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	attributes := map[string]schema.Attribute{
		"id": schema.StringAttribute{Computed: true},
		"table_bucket_arn": schema.StringAttribute{
			Required: true,
			PlanModifiers: []planmodifier.String{
				stringplanmodifier.RequiresReplace(),
			},
		},
		"policy": schema.StringAttribute{
			Required:    true,
			Description: "JSON resource policy.",
		},
	}
	importDescription := "`table_bucket_arn`"
	if r.ops.table {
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
		importDescription = "`table_bucket_arn,namespace,table_name`"
	}
	resp.Schema = schema.Schema{
		Description: fmt.Sprintf("Manages a SeaweedFS S3 Tables %s policy. Import using %s.", strings.ReplaceAll(r.ops.suffix, "_", " "), importDescription),
		Attributes:  attributes,
	}
}

func (r *s3TablePolicyResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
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

func (r *s3TablePolicyResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	plan, diags := r.modelFromData(ctx, req.Plan)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	policy, err := normalizeJSONString(plan.Policy.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Invalid S3 Tables policy", err.Error())
		return
	}
	lock := r.data.getBucketLock("tables:" + plan.TableBucketARN.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.PutS3TablePolicy(ctx, plan.TableBucketARN.ValueString(), r.namespace(plan), r.name(plan), policy); err != nil {
		resp.Diagnostics.AddError("Failed to create S3 Tables policy", err.Error())
		return
	}
	plan.ID = r.resourceID(plan)
	resp.Diagnostics.Append(r.writeState(ctx, &resp.State, plan)...)
}

func (r *s3TablePolicyResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	state, diags := r.modelFromData(ctx, req.State)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	lock := r.data.getBucketLock("tables:" + state.TableBucketARN.ValueString())
	lock.Lock()
	defer lock.Unlock()

	policy, err := r.client.GetS3TablePolicy(ctx, state.TableBucketARN.ValueString(), r.namespace(state), r.name(state))
	if err != nil {
		if isNoSuchS3TablesEntityError(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError("Failed to read S3 Tables policy", err.Error())
		return
	}
	normalized, err := normalizeJSONString(policy)
	if err != nil {
		resp.Diagnostics.AddError("Invalid S3 Tables policy returned by SeaweedFS", err.Error())
		return
	}
	state.ID = r.resourceID(state)
	if !policiesSemanticallyEqual(state.Policy.ValueString(), normalized) {
		state.Policy = types.StringValue(normalized)
	}
	resp.Diagnostics.Append(r.writeState(ctx, &resp.State, state)...)
}

func (r *s3TablePolicyResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	plan, diags := r.modelFromData(ctx, req.Plan)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	policy, err := normalizeJSONString(plan.Policy.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Invalid S3 Tables policy", err.Error())
		return
	}
	lock := r.data.getBucketLock("tables:" + plan.TableBucketARN.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.PutS3TablePolicy(ctx, plan.TableBucketARN.ValueString(), r.namespace(plan), r.name(plan), policy); err != nil {
		resp.Diagnostics.AddError("Failed to update S3 Tables policy", err.Error())
		return
	}
	plan.ID = r.resourceID(plan)
	resp.Diagnostics.Append(r.writeState(ctx, &resp.State, plan)...)
}

func (r *s3TablePolicyResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	state, diags := r.modelFromData(ctx, req.State)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	lock := r.data.getBucketLock("tables:" + state.TableBucketARN.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.DeleteS3TablePolicy(ctx, state.TableBucketARN.ValueString(), r.namespace(state), r.name(state)); err != nil && !isNoSuchS3TablesEntityError(err) {
		resp.Diagnostics.AddError("Failed to delete S3 Tables policy", err.Error())
	}
}

func (r *s3TablePolicyResource) modelFromData(ctx context.Context, data s3TablePolicyTerraformData) (s3TablePolicyResourceModel, diag.Diagnostics) {
	var model s3TablePolicyResourceModel
	var diags diag.Diagnostics
	diags.Append(data.GetAttribute(ctx, path.Root("id"), &model.ID)...)
	diags.Append(data.GetAttribute(ctx, path.Root("table_bucket_arn"), &model.TableBucketARN)...)
	diags.Append(data.GetAttribute(ctx, path.Root("policy"), &model.Policy)...)
	if r.ops.table {
		diags.Append(data.GetAttribute(ctx, path.Root("namespace"), &model.Namespace)...)
		diags.Append(data.GetAttribute(ctx, path.Root("name"), &model.Name)...)
		if !diags.HasError() && (model.Namespace.ValueString() == "" || model.Name.ValueString() == "") {
			diags.AddError("Invalid S3 table policy target", "namespace and name must be non-empty for a table policy.")
		}
	}
	return model, diags
}

func (r *s3TablePolicyResource) writeState(ctx context.Context, state *tfsdk.State, model s3TablePolicyResourceModel) diag.Diagnostics {
	var diags diag.Diagnostics
	diags.Append(state.SetAttribute(ctx, path.Root("id"), model.ID)...)
	diags.Append(state.SetAttribute(ctx, path.Root("table_bucket_arn"), model.TableBucketARN)...)
	diags.Append(state.SetAttribute(ctx, path.Root("policy"), model.Policy)...)
	if r.ops.table {
		diags.Append(state.SetAttribute(ctx, path.Root("namespace"), model.Namespace)...)
		diags.Append(state.SetAttribute(ctx, path.Root("name"), model.Name)...)
	}
	return diags
}

func (r *s3TablePolicyResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	if !r.ops.table {
		arn, err := parseTableBucketARN(req.ID)
		if err != nil {
			resp.Diagnostics.AddError("Invalid import ID", err.Error())
			return
		}
		resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), arn)...)
		resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("table_bucket_arn"), arn)...)
		return
	}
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

func (r *s3TablePolicyResource) namespace(model s3TablePolicyResourceModel) string {
	if !r.ops.table {
		return ""
	}
	return model.Namespace.ValueString()
}

func (r *s3TablePolicyResource) name(model s3TablePolicyResourceModel) string {
	if !r.ops.table {
		return ""
	}
	return model.Name.ValueString()
}

func (r *s3TablePolicyResource) resourceID(model s3TablePolicyResourceModel) types.String {
	if !r.ops.table {
		return types.StringValue(model.TableBucketARN.ValueString())
	}
	return types.StringValue(model.TableBucketARN.ValueString() + "," + model.Namespace.ValueString() + "," + model.Name.ValueString())
}
