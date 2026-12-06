package seaweedfs

import (
	"context"
	"fmt"

	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/int64planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var (
	_ resource.Resource                = &iamRoleResource{}
	_ resource.ResourceWithConfigure   = &iamRoleResource{}
	_ resource.ResourceWithImportState = &iamRoleResource{}
)

type iamRoleResource struct {
	client *iamClient
	data   *providerData
}

type iamRoleResourceModel struct {
	ID                 types.String `tfsdk:"id"`
	Name               types.String `tfsdk:"name"`
	AssumeRolePolicy   types.String `tfsdk:"assume_role_policy"`
	Description        types.String `tfsdk:"description"`
	MaxSessionDuration types.Int64  `tfsdk:"max_session_duration"`
}

func NewIAMRoleResource() resource.Resource {
	return &iamRoleResource{}
}

func (r *iamRoleResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_iam_role"
}

func (r *iamRoleResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages a SeaweedFS IAM role. SeaweedFS roles do not support paths or mutable descriptions/session duration; changing those attributes replaces the role. Import using the role name.",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{Computed: true},
			"name": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
				Description: "IAM role name.",
			},
			"assume_role_policy": schema.StringAttribute{
				Required:    true,
				Description: "JSON trust policy document.",
			},
			"description": schema.StringAttribute{
				Optional: true,
				Computed: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
					stringplanmodifier.RequiresReplace(),
				},
				Description: "Role description.",
			},
			"max_session_duration": schema.Int64Attribute{
				Optional: true,
				Computed: true,
				PlanModifiers: []planmodifier.Int64{
					int64planmodifier.UseStateForUnknown(),
					int64planmodifier.RequiresReplace(),
				},
				Description: "Maximum role session duration in seconds.",
			},
		},
	}
}

func (r *iamRoleResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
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

func (r *iamRoleResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan iamRoleResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	normalized, err := normalizeJSONString(plan.AssumeRolePolicy.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Invalid role trust policy", err.Error())
		return
	}
	maxSession := int64(0)
	if !plan.MaxSessionDuration.IsNull() && !plan.MaxSessionDuration.IsUnknown() {
		maxSession = plan.MaxSessionDuration.ValueInt64()
	}

	lock := r.data.getIAMPrincipalLock("role", plan.Name.ValueString())
	lock.Lock()
	defer lock.Unlock()

	role, err := r.client.CreateRole(ctx, plan.Name.ValueString(), normalized, plan.Description.ValueString(), maxSession)
	if err != nil {
		resp.Diagnostics.AddError("Failed to create IAM role", err.Error())
		return
	}
	if err := r.setState(&plan, role, &resp.Diagnostics); err != nil {
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *iamRoleResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state iamRoleResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getIAMPrincipalLock("role", state.Name.ValueString())
	lock.Lock()
	defer lock.Unlock()

	role, err := r.client.GetRole(ctx, state.Name.ValueString())
	if err != nil {
		if isNoSuchEntityError(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError("Failed to read IAM role", err.Error())
		return
	}
	if err := r.setState(&state, role, &resp.Diagnostics); err != nil {
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *iamRoleResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan iamRoleResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	normalized, err := normalizeJSONString(plan.AssumeRolePolicy.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Invalid role trust policy", err.Error())
		return
	}

	lock := r.data.getIAMPrincipalLock("role", plan.Name.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.UpdateAssumeRolePolicy(ctx, plan.Name.ValueString(), normalized); err != nil {
		resp.Diagnostics.AddError("Failed to update IAM role trust policy", err.Error())
		return
	}
	role, err := r.client.GetRole(ctx, plan.Name.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Failed to read updated IAM role", err.Error())
		return
	}
	if err := r.setState(&plan, role, &resp.Diagnostics); err != nil {
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *iamRoleResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state iamRoleResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getIAMPrincipalLock("role", state.Name.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.DeleteRole(ctx, state.Name.ValueString()); err != nil && !isNoSuchEntityError(err) {
		resp.Diagnostics.AddError("Failed to delete IAM role", err.Error())
	}
}

func (r *iamRoleResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	name, err := parseIAMImportID(req.ID)
	if err != nil {
		resp.Diagnostics.AddError("Invalid import ID", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), name)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("name"), name)...)
}

func (r *iamRoleResource) setState(state *iamRoleResourceModel, role iamRole, diags *diag.Diagnostics) error {
	policy, err := normalizeJSONString(role.AssumeRolePolicy)
	if err != nil {
		diags.AddError("Invalid role trust policy returned by SeaweedFS", err.Error())
		return err
	}
	if !state.AssumeRolePolicy.IsNull() && !state.AssumeRolePolicy.IsUnknown() &&
		policiesSemanticallyEqual(state.AssumeRolePolicy.ValueString(), policy) {
		policy = state.AssumeRolePolicy.ValueString()
	}
	state.ID = types.StringValue(role.Name)
	state.Name = types.StringValue(role.Name)
	state.AssumeRolePolicy = types.StringValue(policy)
	state.Description = types.StringValue(role.Description)
	state.MaxSessionDuration = types.Int64Value(role.MaxSessionDuration)
	return nil
}
