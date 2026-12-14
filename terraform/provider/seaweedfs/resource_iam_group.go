package seaweedfs

import (
	"context"
	"fmt"
	"sort"

	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var (
	_ resource.Resource                = &iamGroupResource{}
	_ resource.ResourceWithConfigure   = &iamGroupResource{}
	_ resource.ResourceWithImportState = &iamGroupResource{}
)

type iamGroupResource struct {
	client *iamClient
	data   *providerData
}

type iamGroupResourceModel struct {
	ID   types.String `tfsdk:"id"`
	Name types.String `tfsdk:"name"`
}

func NewIAMGroupResource() resource.Resource {
	return &iamGroupResource{}
}

func (r *iamGroupResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_iam_group"
}

func (r *iamGroupResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages a SeaweedFS IAM group. Group membership and attached policies are managed by separate resources. Import using the group name.",
		Attributes: map[string]schema.Attribute{
			"id":   schema.StringAttribute{Computed: true},
			"name": schema.StringAttribute{Required: true, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
		},
	}
}

func (r *iamGroupResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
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

func (r *iamGroupResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan iamGroupResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getIAMPrincipalLock("group", plan.Name.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.CreateGroup(ctx, plan.Name.ValueString()); err != nil {
		resp.Diagnostics.AddError("Failed to create IAM group", err.Error())
		return
	}
	plan.ID = types.StringValue(plan.Name.ValueString())
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *iamGroupResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state iamGroupResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getIAMPrincipalLock("group", state.Name.ValueString())
	lock.Lock()
	defer lock.Unlock()

	group, err := r.client.GetGroup(ctx, state.Name.ValueString())
	if err != nil {
		if isNoSuchEntityError(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError("Failed to read IAM group", err.Error())
		return
	}
	state.ID = types.StringValue(group.Name)
	state.Name = types.StringValue(group.Name)
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *iamGroupResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan iamGroupResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	resp.Diagnostics.AddError("Unsupported IAM group update", "Group names are immutable; Terraform should replace the group.")
}

func (r *iamGroupResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state iamGroupResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getIAMPrincipalLock("group", state.Name.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.DeleteGroup(ctx, state.Name.ValueString()); err != nil && !isNoSuchEntityError(err) {
		resp.Diagnostics.AddError("Failed to delete IAM group", err.Error())
	}
}

func (r *iamGroupResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	name, err := parseIAMImportID(req.ID)
	if err != nil {
		resp.Diagnostics.AddError("Invalid import ID", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), name)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("name"), name)...)
}

var (
	_ resource.Resource                = &iamGroupMembershipResource{}
	_ resource.ResourceWithConfigure   = &iamGroupMembershipResource{}
	_ resource.ResourceWithImportState = &iamGroupMembershipResource{}
)

type iamGroupMembershipResource struct {
	client *iamClient
	data   *providerData
}

type iamGroupMembershipResourceModel struct {
	ID        types.String `tfsdk:"id"`
	GroupName types.String `tfsdk:"group_name"`
	Users     types.Set    `tfsdk:"users"`
}

func NewIAMGroupMembershipResource() resource.Resource {
	return &iamGroupMembershipResource{}
}

func (r *iamGroupMembershipResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_iam_group_membership"
}

func (r *iamGroupMembershipResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages the complete user membership set for a SeaweedFS IAM group. Import using the group name.",
		Attributes: map[string]schema.Attribute{
			"id":         schema.StringAttribute{Computed: true},
			"group_name": schema.StringAttribute{Required: true, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"users": schema.SetAttribute{
				Required:    true,
				ElementType: types.StringType,
				Description: "IAM user names that belong to the group.",
			},
		},
	}
}

func (r *iamGroupMembershipResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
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

func (r *iamGroupMembershipResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan iamGroupMembershipResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	users, diags := stringSetElements(ctx, plan.Users)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getIAMPrincipalLock("group", plan.GroupName.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.reconcile(ctx, plan.GroupName.ValueString(), users); err != nil {
		resp.Diagnostics.AddError("Failed to create IAM group membership", err.Error())
		return
	}
	plan.ID = types.StringValue(plan.GroupName.ValueString())
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *iamGroupMembershipResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state iamGroupMembershipResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getIAMPrincipalLock("group", state.GroupName.ValueString())
	lock.Lock()
	defer lock.Unlock()

	group, err := r.client.GetGroup(ctx, state.GroupName.ValueString())
	if err != nil {
		if isNoSuchEntityError(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError("Failed to read IAM group membership", err.Error())
		return
	}
	users := make([]string, 0, len(group.Users))
	for _, user := range group.Users {
		users = append(users, user.Name)
	}
	sort.Strings(users)
	state.ID = types.StringValue(group.Name)
	state.GroupName = types.StringValue(group.Name)
	var diags diag.Diagnostics
	state.Users, diags = types.SetValueFrom(ctx, types.StringType, users)
	resp.Diagnostics.Append(diags...)
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *iamGroupMembershipResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan iamGroupMembershipResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	users, diags := stringSetElements(ctx, plan.Users)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getIAMPrincipalLock("group", plan.GroupName.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.reconcile(ctx, plan.GroupName.ValueString(), users); err != nil {
		resp.Diagnostics.AddError("Failed to update IAM group membership", err.Error())
		return
	}
	group, err := r.client.GetGroup(ctx, plan.GroupName.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Failed to read updated IAM group membership", err.Error())
		return
	}
	plan.ID = types.StringValue(group.Name)
	plan.Users, diags = groupUsersToSet(ctx, group.Users)
	resp.Diagnostics.Append(diags...)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *iamGroupMembershipResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state iamGroupMembershipResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getIAMPrincipalLock("group", state.GroupName.ValueString())
	lock.Lock()
	defer lock.Unlock()

	group, err := r.client.GetGroup(ctx, state.GroupName.ValueString())
	if err != nil {
		if isNoSuchEntityError(err) {
			return
		}
		resp.Diagnostics.AddError("Failed to read IAM group before removing membership", err.Error())
		return
	}
	for _, user := range group.Users {
		if err := r.client.RemoveUserFromGroup(ctx, state.GroupName.ValueString(), user.Name); err != nil && !isNoSuchEntityError(err) {
			resp.Diagnostics.AddError("Failed to remove IAM group member", err.Error())
			return
		}
	}
}

func (r *iamGroupMembershipResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	groupName, err := parseIAMImportID(req.ID)
	if err != nil {
		resp.Diagnostics.AddError("Invalid import ID", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), groupName)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("group_name"), groupName)...)
}

func (r *iamGroupMembershipResource) reconcile(ctx context.Context, groupName string, desired []string) error {
	group, err := r.client.GetGroup(ctx, groupName)
	if err != nil {
		return err
	}

	desiredSet := make(map[string]struct{}, len(desired))
	for _, user := range desired {
		desiredSet[user] = struct{}{}
	}
	currentSet := make(map[string]struct{}, len(group.Users))
	for _, user := range group.Users {
		currentSet[user.Name] = struct{}{}
	}
	sort.Strings(desired)
	for _, user := range desired {
		if _, ok := currentSet[user]; ok {
			continue
		}
		if err := r.client.AddUserToGroup(ctx, groupName, user); err != nil {
			return err
		}
	}
	for _, user := range group.Users {
		if _, ok := desiredSet[user.Name]; ok {
			continue
		}
		if err := r.client.RemoveUserFromGroup(ctx, groupName, user.Name); err != nil && !isNoSuchEntityError(err) {
			return err
		}
	}
	return nil
}

func stringSetElements(ctx context.Context, value types.Set) ([]string, diag.Diagnostics) {
	if value.IsNull() || value.IsUnknown() {
		return []string{}, nil
	}
	var elements []string
	diags := value.ElementsAs(ctx, &elements, false)
	return elements, diags
}

func groupUsersToSet(ctx context.Context, users []iamGroupUser) (types.Set, diag.Diagnostics) {
	elements := make([]string, 0, len(users))
	for _, user := range users {
		elements = append(elements, user.Name)
	}
	sort.Strings(elements)
	return types.SetValueFrom(ctx, types.StringType, elements)
}
