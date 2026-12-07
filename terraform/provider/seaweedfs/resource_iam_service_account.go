package seaweedfs

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var (
	_ resource.Resource                = &iamServiceAccountResource{}
	_ resource.ResourceWithConfigure   = &iamServiceAccountResource{}
	_ resource.ResourceWithImportState = &iamServiceAccountResource{}
)

type iamServiceAccountResource struct {
	client *iamClient
	data   *providerData
}

type iamServiceAccountResourceModel struct {
	ID               types.String `tfsdk:"id"`
	ServiceAccountID types.String `tfsdk:"service_account_id"`
	ParentUser       types.String `tfsdk:"parent_user"`
	Description      types.String `tfsdk:"description"`
	Expiration       types.String `tfsdk:"expiration"`
	Status           types.String `tfsdk:"status"`
	AccessKeyID      types.String `tfsdk:"access_key_id"`
	SecretAccessKey  types.String `tfsdk:"secret_key"`
}

func NewIAMServiceAccountResource() resource.Resource {
	return &iamServiceAccountResource{}
}

func (r *iamServiceAccountResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_iam_service_account"
}

func (r *iamServiceAccountResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages a SeaweedFS IAM service account. The secret key is returned only at creation and is retained in Terraform state; mark state storage as sensitive. Import using the service account ID.",
		Attributes: map[string]schema.Attribute{
			"id":                 schema.StringAttribute{Computed: true},
			"service_account_id": schema.StringAttribute{Computed: true},
			"parent_user": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
				Description: "IAM user that owns this service account.",
			},
			"description": schema.StringAttribute{
				Optional: true,
				Computed: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
				},
				Description: "Service account description. Set to an empty string to clear it.",
			},
			"expiration": schema.StringAttribute{
				Optional: true,
				Computed: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
				},
				Description: "Expiration time in RFC3339 format. Set to an empty string to remove expiration.",
			},
			"status": schema.StringAttribute{
				Optional: true,
				Computed: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
				},
				Description: "Credential status: Active or Inactive.",
			},
			"access_key_id": schema.StringAttribute{Computed: true},
			"secret_key": schema.StringAttribute{
				Computed:  true,
				Sensitive: true,
			},
		},
	}
}

func (r *iamServiceAccountResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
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

func (r *iamServiceAccountResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan iamServiceAccountResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	expiration, err := expirationToUnix(plan.Expiration.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Invalid service account expiration", err.Error())
		return
	}

	lock := r.data.getUserLock(plan.ParentUser.ValueString())
	lock.Lock()
	defer lock.Unlock()

	account, err := r.client.CreateServiceAccount(ctx, plan.ParentUser.ValueString(), plan.Description.ValueString(), expiration)
	if err != nil {
		resp.Diagnostics.AddError("Failed to create IAM service account", err.Error())
		return
	}
	if account.ID == "" || account.AccessKeyID == "" || account.SecretAccessKey == "" {
		cleanupErr := r.client.DeleteServiceAccount(ctx, account.ID)
		message := "SeaweedFS did not return the service account ID and credentials."
		if cleanupErr != nil && !isNoSuchEntityError(cleanupErr) {
			message += " Cleanup also failed: " + cleanupErr.Error()
		}
		resp.Diagnostics.AddError("Invalid service account response", message)
		return
	}
	if !plan.Status.IsNull() && plan.Status.ValueString() != "" && plan.Status.ValueString() != account.Status {
		if err := r.client.UpdateServiceAccount(ctx, account.ID, plan.Status.ValueString(), account.Description, nil); err != nil {
			cleanupErr := r.client.DeleteServiceAccount(ctx, account.ID)
			message := err.Error()
			if cleanupErr != nil && !isNoSuchEntityError(cleanupErr) {
				message += "; cleanup failed: " + cleanupErr.Error()
			}
			resp.Diagnostics.AddError("Failed to set initial service account status", message)
			return
		}
		account.Status = plan.Status.ValueString()
	}
	r.setServiceAccountState(&plan, account)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *iamServiceAccountResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state iamServiceAccountResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	accountID := state.ServiceAccountID.ValueString()
	if accountID == "" {
		accountID = state.ID.ValueString()
	}

	lock := r.data.getUserLock(state.ParentUser.ValueString())
	lock.Lock()
	defer lock.Unlock()

	account, err := r.client.GetServiceAccount(ctx, accountID)
	if err != nil {
		if isNoSuchEntityError(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError("Failed to read IAM service account", err.Error())
		return
	}
	secret := state.SecretAccessKey
	r.setServiceAccountState(&state, account)
	state.SecretAccessKey = secret
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *iamServiceAccountResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan iamServiceAccountResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	var state iamServiceAccountResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	accountID := plan.ServiceAccountID.ValueString()
	if plan.ServiceAccountID.IsUnknown() || accountID == "" {
		accountID = state.ServiceAccountID.ValueString()
	}
	if accountID == "" {
		accountID = state.ID.ValueString()
	}
	if accountID == "" {
		resp.Diagnostics.AddError("Missing service account ID", "Terraform state and plan do not contain the service account ID.")
		return
	}
	plan.ID = types.StringValue(accountID)
	plan.ServiceAccountID = types.StringValue(accountID)
	if plan.SecretAccessKey.IsUnknown() || plan.SecretAccessKey.IsNull() {
		plan.SecretAccessKey = state.SecretAccessKey
	}
	var expiration *string
	if !sameExpirationInstant(plan.Expiration.ValueString(), state.Expiration.ValueString()) {
		unix, err := expirationToUnix(plan.Expiration.ValueString())
		if err != nil {
			resp.Diagnostics.AddError("Invalid service account expiration", err.Error())
			return
		}
		expiration = &unix
	}
	if plan.Status.ValueString() != "" && plan.Status.ValueString() != "Active" && plan.Status.ValueString() != "Inactive" {
		resp.Diagnostics.AddError("Invalid service account status", "Status must be Active or Inactive.")
		return
	}

	lock := r.data.getUserLock(plan.ParentUser.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.UpdateServiceAccount(ctx, accountID, plan.Status.ValueString(), plan.Description.ValueString(), expiration); err != nil {
		resp.Diagnostics.AddError("Failed to update IAM service account", err.Error())
		return
	}
	account, err := r.client.GetServiceAccount(ctx, accountID)
	if err != nil {
		resp.Diagnostics.AddError("Failed to read updated IAM service account", err.Error())
		return
	}
	secret := plan.SecretAccessKey
	r.setServiceAccountState(&plan, account)
	plan.SecretAccessKey = secret
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *iamServiceAccountResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state iamServiceAccountResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	accountID := state.ServiceAccountID.ValueString()
	if accountID == "" {
		accountID = state.ID.ValueString()
	}

	lock := r.data.getUserLock(state.ParentUser.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.DeleteServiceAccount(ctx, accountID); err != nil && !isNoSuchEntityError(err) {
		resp.Diagnostics.AddError("Failed to delete IAM service account", err.Error())
	}
}

func (r *iamServiceAccountResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	id := req.ID
	if !strings.HasPrefix(id, "sa:") || strings.TrimSpace(id) != id {
		resp.Diagnostics.AddError("Invalid import ID", "Expected import ID in the format `sa:parent_user:identifier`.")
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), id)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("service_account_id"), id)...)
}

func (r *iamServiceAccountResource) setServiceAccountState(state *iamServiceAccountResourceModel, account iamServiceAccount) {
	state.ID = types.StringValue(account.ID)
	state.ServiceAccountID = types.StringValue(account.ID)
	state.ParentUser = types.StringValue(account.ParentUser)
	state.Description = types.StringValue(account.Description)
	if state.Expiration.IsUnknown() || state.Expiration.IsNull() || !sameExpirationInstant(state.Expiration.ValueString(), account.Expiration) {
		state.Expiration = types.StringValue(account.Expiration)
	}
	state.Status = types.StringValue(account.Status)
	state.AccessKeyID = types.StringValue(account.AccessKeyID)
	if account.SecretAccessKey != "" {
		state.SecretAccessKey = types.StringValue(account.SecretAccessKey)
	}
}

func sameExpirationInstant(a, b string) bool {
	if a == b {
		return true
	}
	ta, errA := time.Parse(time.RFC3339, a)
	tb, errB := time.Parse(time.RFC3339, b)
	return errA == nil && errB == nil && ta.Unix() == tb.Unix()
}

func expirationToUnix(value string) (string, error) {
	if value == "" {
		return "", nil
	}
	expiration, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return "", fmt.Errorf("expiration must use RFC3339 format: %w", err)
	}
	return strconv.FormatInt(expiration.Unix(), 10), nil
}
