package seaweedfs

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var (
	_ resource.Resource                = &iamOIDCProviderResource{}
	_ resource.ResourceWithConfigure   = &iamOIDCProviderResource{}
	_ resource.ResourceWithImportState = &iamOIDCProviderResource{}
)

type iamOIDCProviderResource struct {
	client *iamClient
	data   *providerData
}

type iamOIDCProviderResourceModel struct {
	ID          types.String `tfsdk:"id"`
	ARN         types.String `tfsdk:"arn"`
	URL         types.String `tfsdk:"url"`
	ClientIDs   types.Set    `tfsdk:"client_ids"`
	Thumbprints types.Set    `tfsdk:"thumbprints"`
}

func NewIAMOIDCProviderResource() resource.Resource {
	return &iamOIDCProviderResource{}
}

func (r *iamOIDCProviderResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_iam_oidc_provider"
}

func (r *iamOIDCProviderResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages a SeaweedFS IAM OpenID Connect provider. Import using the provider ARN.",
		Attributes: map[string]schema.Attribute{
			"id":  schema.StringAttribute{Computed: true},
			"arn": schema.StringAttribute{Computed: true},
			"url": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
				Description: "Issuer URL for the OIDC provider.",
			},
			"client_ids": schema.SetAttribute{
				Required:    true,
				ElementType: types.StringType,
				Description: "Client IDs allowed to use the provider.",
			},
			"thumbprints": schema.SetAttribute{
				Required:    true,
				ElementType: types.StringType,
				Description: "TLS certificate thumbprints trusted for the provider. At least one is required.",
			},
		},
	}
}

func (r *iamOIDCProviderResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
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

func (r *iamOIDCProviderResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan iamOIDCProviderResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	clientIDs, diags := stringSetElements(ctx, plan.ClientIDs)
	resp.Diagnostics.Append(diags...)
	thumbprints, thumbDiags := stringSetElements(ctx, plan.Thumbprints)
	resp.Diagnostics.Append(thumbDiags...)
	if resp.Diagnostics.HasError() {
		return
	}
	if err := validateOIDCProviderSettings(plan.URL.ValueString(), clientIDs, thumbprints); err != nil {
		resp.Diagnostics.AddError("Invalid OIDC provider settings", err.Error())
		return
	}
	sort.Strings(clientIDs)
	sort.Strings(thumbprints)

	lock := r.data.getIAMPrincipalLock("oidc", plan.URL.ValueString())
	lock.Lock()
	defer lock.Unlock()

	arn, err := r.client.CreateOIDCProvider(ctx, plan.URL.ValueString(), clientIDs, thumbprints)
	if err != nil {
		resp.Diagnostics.AddError("Failed to create IAM OIDC provider", err.Error())
		return
	}
	if arn == "" {
		resp.Diagnostics.AddError("Invalid OIDC provider response", "SeaweedFS did not return the created provider ARN.")
		return
	}
	plan.ID = types.StringValue(arn)
	plan.ARN = types.StringValue(arn)
	plan.ClientIDs, diags = types.SetValueFrom(ctx, types.StringType, clientIDs)
	resp.Diagnostics.Append(diags...)
	plan.Thumbprints, thumbDiags = types.SetValueFrom(ctx, types.StringType, thumbprints)
	resp.Diagnostics.Append(thumbDiags...)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *iamOIDCProviderResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state iamOIDCProviderResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	arn := state.ARN.ValueString()
	if arn == "" {
		arn = state.ID.ValueString()
	}

	lock := r.data.getIAMPrincipalLock("oidc", arn)
	lock.Lock()
	defer lock.Unlock()

	provider, err := r.client.GetOIDCProvider(ctx, arn)
	if err != nil {
		if isNoSuchEntityError(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError("Failed to read IAM OIDC provider", err.Error())
		return
	}
	state.ID = types.StringValue(arn)
	state.ARN = types.StringValue(arn)
	state.URL = types.StringValue(provider.URL)
	clientIDs, diags := types.SetValueFrom(ctx, types.StringType, nonNilStrings(provider.ClientIDs))
	resp.Diagnostics.Append(diags...)
	state.ClientIDs = clientIDs
	thumbprints, thumbDiags := types.SetValueFrom(ctx, types.StringType, nonNilStrings(provider.Thumbprints))
	resp.Diagnostics.Append(thumbDiags...)
	state.Thumbprints = thumbprints
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *iamOIDCProviderResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan iamOIDCProviderResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	desiredClientIDs, diags := stringSetElements(ctx, plan.ClientIDs)
	resp.Diagnostics.Append(diags...)
	desiredThumbprints, thumbDiags := stringSetElements(ctx, plan.Thumbprints)
	resp.Diagnostics.Append(thumbDiags...)
	if resp.Diagnostics.HasError() {
		return
	}
	if err := validateOIDCProviderSettings(plan.URL.ValueString(), desiredClientIDs, desiredThumbprints); err != nil {
		resp.Diagnostics.AddError("Invalid OIDC provider settings", err.Error())
		return
	}
	sort.Strings(desiredClientIDs)
	sort.Strings(desiredThumbprints)

	arn := plan.ARN.ValueString()
	if plan.ARN.IsUnknown() || arn == "" {
		var state iamOIDCProviderResourceModel
		resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
		if resp.Diagnostics.HasError() {
			return
		}
		arn = state.ARN.ValueString()
		if arn == "" {
			arn = state.ID.ValueString()
		}
	}
	if arn == "" {
		resp.Diagnostics.AddError("Missing OIDC provider ARN", "Terraform state and plan do not contain the provider ARN.")
		return
	}
	lock := r.data.getIAMPrincipalLock("oidc", arn)
	lock.Lock()
	defer lock.Unlock()

	current, err := r.client.GetOIDCProvider(ctx, arn)
	if err != nil {
		resp.Diagnostics.AddError("Failed to read IAM OIDC provider before update", err.Error())
		return
	}
	currentClientIDs := make(map[string]struct{}, len(current.ClientIDs))
	desiredClientSet := make(map[string]struct{}, len(desiredClientIDs))
	for _, id := range current.ClientIDs {
		currentClientIDs[id] = struct{}{}
	}
	for _, id := range desiredClientIDs {
		desiredClientSet[id] = struct{}{}
		if _, exists := currentClientIDs[id]; !exists {
			if err := r.client.AddOIDCClientID(ctx, arn, id); err != nil {
				resp.Diagnostics.AddError("Failed to add OIDC client ID", err.Error())
				return
			}
		}
	}
	for _, id := range current.ClientIDs {
		if _, exists := desiredClientSet[id]; !exists {
			if err := r.client.RemoveOIDCClientID(ctx, arn, id); err != nil {
				resp.Diagnostics.AddError("Failed to remove OIDC client ID", err.Error())
				return
			}
		}
	}
	if !sameStringSet(current.Thumbprints, desiredThumbprints) {
		if err := r.client.UpdateOIDCThumbprints(ctx, arn, desiredThumbprints); err != nil {
			resp.Diagnostics.AddError("Failed to update OIDC thumbprints", err.Error())
			return
		}
	}
	provider, err := r.client.GetOIDCProvider(ctx, arn)
	if err != nil {
		resp.Diagnostics.AddError("Failed to read updated IAM OIDC provider", err.Error())
		return
	}
	plan.ID = types.StringValue(arn)
	plan.ARN = types.StringValue(arn)
	plan.URL = types.StringValue(provider.URL)
	clientIDs, diags := types.SetValueFrom(ctx, types.StringType, nonNilStrings(provider.ClientIDs))
	resp.Diagnostics.Append(diags...)
	plan.ClientIDs = clientIDs
	thumbprints, thumbDiags := types.SetValueFrom(ctx, types.StringType, nonNilStrings(provider.Thumbprints))
	resp.Diagnostics.Append(thumbDiags...)
	plan.Thumbprints = thumbprints
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *iamOIDCProviderResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state iamOIDCProviderResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	arn := state.ARN.ValueString()
	if arn == "" {
		arn = state.ID.ValueString()
	}

	lock := r.data.getIAMPrincipalLock("oidc", arn)
	lock.Lock()
	defer lock.Unlock()

	if err := r.client.DeleteOIDCProvider(ctx, arn); err != nil && !isNoSuchEntityError(err) {
		resp.Diagnostics.AddError("Failed to delete IAM OIDC provider", err.Error())
	}
}

func (r *iamOIDCProviderResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	arn, err := parseIAMImportID(req.ID)
	if err != nil || !strings.HasPrefix(arn, "arn:") {
		if err == nil {
			err = fmt.Errorf("expected an OIDC provider ARN")
		}
		resp.Diagnostics.AddError("Invalid import ID", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), arn)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("arn"), arn)...)
}

func nonNilStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

func validateOIDCProviderSettings(url string, clientIDs, thumbprints []string) error {
	if strings.TrimSpace(url) != url {
		return fmt.Errorf("url must not have leading or trailing whitespace")
	}
	if len(thumbprints) == 0 {
		return fmt.Errorf("at least one TLS certificate thumbprint must be configured")
	}
	for _, list := range []struct {
		name   string
		values []string
	}{{"client_ids", clientIDs}, {"thumbprints", thumbprints}} {
		for _, value := range list.values {
			if value == "" || strings.TrimSpace(value) != value {
				return fmt.Errorf("%s entries must be non-empty and have no leading or trailing whitespace, got %q", list.name, value)
			}
		}
	}
	return nil
}

func sameStringSet(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	leftSorted := append([]string(nil), left...)
	rightSorted := append([]string(nil), right...)
	sort.Strings(leftSorted)
	sort.Strings(rightSorted)
	for i := range leftSorted {
		if leftSorted[i] != rightSorted[i] {
			return false
		}
	}
	return true
}
