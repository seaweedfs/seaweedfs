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
	_ resource.Resource                = &iamPolicyResource{}
	_ resource.ResourceWithConfigure   = &iamPolicyResource{}
	_ resource.ResourceWithImportState = &iamPolicyResource{}
)

type iamPolicyResource struct {
	client *iamClient
	data   *providerData
}

type iamPolicyResourceModel struct {
	ID     types.String `tfsdk:"id"`
	Name   types.String `tfsdk:"name"`
	ARN    types.String `tfsdk:"arn"`
	Policy types.String `tfsdk:"policy"`
}

func NewIAMPolicyResource() resource.Resource {
	return &iamPolicyResource{}
}

func (r *iamPolicyResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_iam_policy"
}

func (r *iamPolicyResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages a SeaweedFS IAM managed policy. SeaweedFS stores one active policy version; updates replace that document in place. Import using the policy ARN or name.",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{Computed: true},
			"name": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
				Description: "Managed policy name.",
			},
			"arn": schema.StringAttribute{
				Computed: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
				},
				Description: "Managed policy ARN.",
			},
			"policy": schema.StringAttribute{
				Required:    true,
				Description: "JSON policy document.",
			},
		},
	}
}

func (r *iamPolicyResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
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

func (r *iamPolicyResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan iamPolicyResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	policy, err := normalizeJSONString(plan.Policy.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Invalid IAM policy", err.Error())
		return
	}

	managedPolicy, err := r.client.CreateManagedPolicy(ctx, plan.Name.ValueString(), policy)
	if err != nil {
		resp.Diagnostics.AddError("Failed to create IAM policy", err.Error())
		return
	}
	arn := managedPolicy.ARN
	if arn == "" {
		arn = iamPolicyARN(plan.Name.ValueString())
	}
	plan.ID = types.StringValue(arn)
	plan.ARN = types.StringValue(arn)
	plan.Policy = types.StringValue(policy)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *iamPolicyResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state iamPolicyResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	arn := state.ARN.ValueString()
	if arn == "" {
		arn = state.ID.ValueString()
	}
	if !strings.HasPrefix(arn, "arn:") {
		arn = iamPolicyARN(state.Name.ValueString())
	}

	policy, err := r.client.GetManagedPolicy(ctx, arn)
	if err != nil {
		if isNoSuchEntityError(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError("Failed to read IAM policy", err.Error())
		return
	}
	document, err := r.client.GetManagedPolicyDocument(ctx, arn, policy.DefaultVersion)
	if err != nil {
		resp.Diagnostics.AddError("Failed to read IAM policy document", err.Error())
		return
	}
	normalized, err := normalizeJSONString(document)
	if err != nil {
		resp.Diagnostics.AddError("Invalid IAM policy returned by SeaweedFS", err.Error())
		return
	}

	state.ID = types.StringValue(policy.ARN)
	state.ARN = types.StringValue(policy.ARN)
	state.Name = types.StringValue(policy.Name)
	if !policiesSemanticallyEqual(state.Policy.ValueString(), normalized) {
		state.Policy = types.StringValue(normalized)
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *iamPolicyResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan iamPolicyResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	var state iamPolicyResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	policy, err := normalizeJSONString(plan.Policy.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Invalid IAM policy", err.Error())
		return
	}
	arn := plan.ARN.ValueString()
	if plan.ARN.IsUnknown() || arn == "" {
		arn = state.ARN.ValueString()
	}
	if arn == "" {
		arn = iamPolicyARN(plan.Name.ValueString())
	}
	if err := r.client.UpdateManagedPolicy(ctx, arn, policy); err != nil {
		resp.Diagnostics.AddError("Failed to update IAM policy", err.Error())
		return
	}
	plan.ID = types.StringValue(arn)
	plan.ARN = types.StringValue(arn)
	plan.Policy = types.StringValue(policy)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *iamPolicyResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state iamPolicyResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	arn := state.ARN.ValueString()
	if arn == "" {
		arn = iamPolicyARN(state.Name.ValueString())
	}
	if err := r.client.DeleteManagedPolicy(ctx, arn); err != nil && !isNoSuchEntityError(err) {
		resp.Diagnostics.AddError("Failed to delete IAM policy", err.Error())
	}
}

func (r *iamPolicyResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	id := req.ID
	name := id
	arn := id
	if strings.HasPrefix(id, "arn:") {
		var err error
		name, err = iamPolicyNameFromARN(id)
		if err != nil {
			resp.Diagnostics.AddError("Invalid import ID", err.Error())
			return
		}
	} else {
		var err error
		name, err = parseIAMImportID(id)
		if err != nil {
			resp.Diagnostics.AddError("Invalid import ID", err.Error())
			return
		}
		arn = iamPolicyARN(name)
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), arn)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("arn"), arn)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("name"), name)...)
}
