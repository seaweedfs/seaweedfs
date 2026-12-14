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

type iamPolicyAttachmentOperations struct {
	suffix        string
	principalType string
	principalAttr string
}

type iamPolicyAttachmentResource struct {
	client *iamClient
	data   *providerData
	ops    iamPolicyAttachmentOperations
}

type iamPolicyAttachmentResourceModel struct {
	ID            types.String
	PrincipalName types.String
	PolicyARN     types.String
}

type iamPolicyAttachmentTerraformData interface {
	GetAttribute(context.Context, path.Path, interface{}) diag.Diagnostics
}

var (
	_ resource.Resource                = &iamPolicyAttachmentResource{}
	_ resource.ResourceWithConfigure   = &iamPolicyAttachmentResource{}
	_ resource.ResourceWithImportState = &iamPolicyAttachmentResource{}
)

func NewIAMUserPolicyAttachmentResource() resource.Resource {
	return newIAMPolicyAttachmentResource(iamPolicyAttachmentOperations{
		suffix: "iam_user_policy_attachment", principalType: "user", principalAttr: "user_name",
	})
}

func NewIAMGroupPolicyAttachmentResource() resource.Resource {
	return newIAMPolicyAttachmentResource(iamPolicyAttachmentOperations{
		suffix: "iam_group_policy_attachment", principalType: "group", principalAttr: "group_name",
	})
}

func NewIAMRolePolicyAttachmentResource() resource.Resource {
	return newIAMPolicyAttachmentResource(iamPolicyAttachmentOperations{
		suffix: "iam_role_policy_attachment", principalType: "role", principalAttr: "role_name",
	})
}

func newIAMPolicyAttachmentResource(ops iamPolicyAttachmentOperations) resource.Resource {
	return &iamPolicyAttachmentResource{ops: ops}
}

func (r *iamPolicyAttachmentResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_" + r.ops.suffix
}

func (r *iamPolicyAttachmentResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: fmt.Sprintf("Manages attachment of an existing managed IAM policy to a SeaweedFS IAM %s. Import using `%s,policy_arn`.", r.ops.principalType, r.ops.principalAttr),
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{Computed: true},
			r.ops.principalAttr: schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
				Description: fmt.Sprintf("IAM %s name.", r.ops.principalType),
			},
			"policy_arn": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
				Description: "ARN of the managed IAM policy.",
			},
		},
	}
}

func (r *iamPolicyAttachmentResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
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

func (r *iamPolicyAttachmentResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	plan, diags := r.modelFromData(ctx, req.Plan)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	principal := plan.PrincipalName.ValueString()
	lock := r.principalLock(principal)
	lock.Lock()
	defer lock.Unlock()

	if err := retryIAMEventuallyConsistent(ctx, 20, func() error {
		return r.client.AttachManagedPolicy(ctx, r.ops.principalType, principal, plan.PolicyARN.ValueString(), true)
	}); err != nil {
		resp.Diagnostics.AddError("Failed to attach IAM policy", err.Error())
		return
	}
	plan.ID = types.StringValue(principal + "," + plan.PolicyARN.ValueString())
	resp.Diagnostics.Append(r.writeState(ctx, &resp.State, plan)...)
}

func (r *iamPolicyAttachmentResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	state, diags := r.modelFromData(ctx, req.State)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	principal := state.PrincipalName.ValueString()
	lock := r.principalLock(principal)
	lock.Lock()
	defer lock.Unlock()

	var attachedPolicies []iamAttachedPolicy
	err := retryIAMRead(ctx, 6, func() error {
		var innerErr error
		attachedPolicies, innerErr = r.client.ListAttachedManagedPolicies(ctx, r.ops.principalType, principal)
		return innerErr
	})
	if err != nil {
		if isNoSuchEntityError(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError("Failed to read IAM policy attachment", err.Error())
		return
	}
	found := false
	for _, attached := range attachedPolicies {
		if attached.ARN == state.PolicyARN.ValueString() {
			found = true
			break
		}
	}
	if !found {
		resp.State.RemoveResource(ctx)
		return
	}

	state.ID = types.StringValue(principal + "," + state.PolicyARN.ValueString())
	resp.Diagnostics.Append(r.writeState(ctx, &resp.State, state)...)
}

func (r *iamPolicyAttachmentResource) Update(_ context.Context, _ resource.UpdateRequest, resp *resource.UpdateResponse) {
	resp.Diagnostics.AddError("Unsupported IAM policy attachment update", "Changing the IAM principal or policy requires replacing this attachment.")
}

func (r *iamPolicyAttachmentResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	state, diags := r.modelFromData(ctx, req.State)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	principal := state.PrincipalName.ValueString()
	lock := r.principalLock(principal)
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.AttachManagedPolicy(ctx, r.ops.principalType, principal, state.PolicyARN.ValueString(), false); err != nil && !isNoSuchEntityError(err) {
		resp.Diagnostics.AddError("Failed to detach IAM policy", err.Error())
	}
}

func (r *iamPolicyAttachmentResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	parts := strings.SplitN(req.ID, ",", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" || strings.TrimSpace(parts[0]) != parts[0] || strings.TrimSpace(parts[1]) != parts[1] {
		resp.Diagnostics.AddError("Invalid import ID", "Expected import ID in the format `principal_name,policy_arn`.")
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), types.StringValue(req.ID))...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root(r.ops.principalAttr), parts[0])...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("policy_arn"), parts[1])...)
}

func (r *iamPolicyAttachmentResource) modelFromData(ctx context.Context, data iamPolicyAttachmentTerraformData) (iamPolicyAttachmentResourceModel, diag.Diagnostics) {
	var model iamPolicyAttachmentResourceModel
	var diags diag.Diagnostics
	diags.Append(data.GetAttribute(ctx, path.Root("id"), &model.ID)...)
	diags.Append(data.GetAttribute(ctx, path.Root(r.ops.principalAttr), &model.PrincipalName)...)
	diags.Append(data.GetAttribute(ctx, path.Root("policy_arn"), &model.PolicyARN)...)
	return model, diags
}

func (r *iamPolicyAttachmentResource) writeState(ctx context.Context, state *tfsdk.State, model iamPolicyAttachmentResourceModel) diag.Diagnostics {
	var diags diag.Diagnostics
	diags.Append(state.SetAttribute(ctx, path.Root("id"), model.ID)...)
	diags.Append(state.SetAttribute(ctx, path.Root(r.ops.principalAttr), model.PrincipalName)...)
	diags.Append(state.SetAttribute(ctx, path.Root("policy_arn"), model.PolicyARN)...)
	return diags
}

func (r *iamPolicyAttachmentResource) principalLock(name string) interface {
	Lock()
	Unlock()
} {
	if r.ops.principalType == "user" {
		return r.data.getUserLock(name)
	}
	return r.data.getIAMPrincipalLock(r.ops.principalType, name)
}
