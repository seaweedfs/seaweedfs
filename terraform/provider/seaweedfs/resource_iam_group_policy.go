package seaweedfs

import (
	"context"
	"fmt"
	"strings"

	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var (
	_ resource.Resource                = &iamGroupPolicyResource{}
	_ resource.ResourceWithConfigure   = &iamGroupPolicyResource{}
	_ resource.ResourceWithImportState = &iamGroupPolicyResource{}
)

type iamGroupPolicyResource struct {
	client *iamClient
	data   *providerData
}

type iamGroupPolicyResourceModel struct {
	ID        types.String `tfsdk:"id"`
	GroupName types.String `tfsdk:"group_name"`
	Name      types.String `tfsdk:"name"`
	Policy    types.String `tfsdk:"policy"`
}

func NewIAMGroupPolicyResource() resource.Resource {
	return &iamGroupPolicyResource{}
}

func (r *iamGroupPolicyResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_iam_group_policy"
}

func (r *iamGroupPolicyResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages an inline IAM group policy in SeaweedFS. Import using `group_name,policy_name`.",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{Computed: true},
			"group_name": schema.StringAttribute{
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
			"policy": schema.StringAttribute{
				Required:    true,
				Description: "JSON policy document.",
			},
		},
	}
}

func (r *iamGroupPolicyResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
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

func (r *iamGroupPolicyResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan iamGroupPolicyResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	policy, err := normalizeJSONString(plan.Policy.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Invalid IAM group policy", err.Error())
		return
	}

	lock := r.data.getIAMPrincipalLock("group", plan.GroupName.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := retryIAMEventuallyConsistent(ctx, 20, func() error {
		return r.client.PutGroupPolicy(ctx, plan.GroupName.ValueString(), plan.Name.ValueString(), policy)
	}); err != nil {
		resp.Diagnostics.AddError("Failed to create IAM group policy", err.Error())
		return
	}
	plan.ID = types.StringValue(plan.GroupName.ValueString() + ":" + plan.Name.ValueString())
	plan.Policy = types.StringValue(policy)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *iamGroupPolicyResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state iamGroupPolicyResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getIAMPrincipalLock("group", state.GroupName.ValueString())
	lock.Lock()
	defer lock.Unlock()

	var remotePolicy string
	err := retryIAMRead(ctx, 6, func() error {
		var innerErr error
		remotePolicy, innerErr = r.client.GetGroupPolicy(ctx, state.GroupName.ValueString(), state.Name.ValueString())
		return innerErr
	})
	if err != nil {
		if isNoSuchEntityError(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError("Failed to read IAM group policy", err.Error())
		return
	}
	state.ID = types.StringValue(state.GroupName.ValueString() + ":" + state.Name.ValueString())
	if !policiesSemanticallyEqual(state.Policy.ValueString(), remotePolicy) {
		state.Policy = types.StringValue(remotePolicy)
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *iamGroupPolicyResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan iamGroupPolicyResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	policy, err := normalizeJSONString(plan.Policy.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Invalid IAM group policy", err.Error())
		return
	}

	lock := r.data.getIAMPrincipalLock("group", plan.GroupName.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := retryIAMEventuallyConsistent(ctx, 20, func() error {
		return r.client.PutGroupPolicy(ctx, plan.GroupName.ValueString(), plan.Name.ValueString(), policy)
	}); err != nil {
		resp.Diagnostics.AddError("Failed to update IAM group policy", err.Error())
		return
	}
	plan.ID = types.StringValue(plan.GroupName.ValueString() + ":" + plan.Name.ValueString())
	plan.Policy = types.StringValue(policy)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *iamGroupPolicyResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state iamGroupPolicyResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getIAMPrincipalLock("group", state.GroupName.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := retryIAMEventuallyConsistent(ctx, 20, func() error {
		return r.client.DeleteGroupPolicy(ctx, state.GroupName.ValueString(), state.Name.ValueString())
	}); err != nil && !isNoSuchEntityError(err) {
		resp.Diagnostics.AddError("Failed to delete IAM group policy", err.Error())
	}
}

func (r *iamGroupPolicyResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	parts := strings.SplitN(req.ID, ",", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		resp.Diagnostics.AddError("Invalid import ID", "Expected import ID in the format `group_name,policy_name`.")
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), parts[0]+":"+parts[1])...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("group_name"), parts[0])...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("name"), parts[1])...)
}
