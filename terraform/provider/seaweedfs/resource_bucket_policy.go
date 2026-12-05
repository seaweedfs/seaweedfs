package seaweedfs

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var (
	_ resource.Resource                = &bucketPolicyResource{}
	_ resource.ResourceWithConfigure   = &bucketPolicyResource{}
	_ resource.ResourceWithImportState = &bucketPolicyResource{}
)

type bucketPolicyResource struct {
	client *iamClient
	data   *providerData
}

type bucketPolicyResourceModel struct {
	ID     types.String `tfsdk:"id"`
	Bucket types.String `tfsdk:"bucket"`
	Policy types.String `tfsdk:"policy"`
}

func NewBucketPolicyResource() resource.Resource {
	return &bucketPolicyResource{}
}

func (r *bucketPolicyResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_bucket_policy"
}

func (r *bucketPolicyResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages the S3 bucket policy in SeaweedFS. Import using the bucket name.",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{Computed: true},
			"bucket": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
				Description: "S3 bucket name.",
			},
			"policy": schema.StringAttribute{
				Required:    true,
				Description: "JSON bucket policy document.",
			},
		},
	}
}

func (r *bucketPolicyResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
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

func (r *bucketPolicyResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan bucketPolicyResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getBucketLock(plan.Bucket.ValueString())
	lock.Lock()
	defer lock.Unlock()

	normalized, err := normalizeJSONString(plan.Policy.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Invalid bucket policy", err.Error())
		return
	}
	_, err = r.client.s3.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{
		Bucket: aws.String(plan.Bucket.ValueString()),
		Policy: aws.String(normalized),
	})
	if err != nil {
		resp.Diagnostics.AddError("Failed to create bucket policy", err.Error())
		return
	}

	plan.ID = types.StringValue(plan.Bucket.ValueString())
	plan.Policy = types.StringValue(normalized)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *bucketPolicyResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state bucketPolicyResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getBucketLock(state.Bucket.ValueString())
	lock.Lock()
	defer lock.Unlock()

	output, err := r.client.s3.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(state.Bucket.ValueString())})
	if err != nil {
		if isMissingBucketPolicy(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError("Failed to read bucket policy", err.Error())
		return
	}

	state.ID = types.StringValue(state.Bucket.ValueString())
	remotePolicy := aws.ToString(output.Policy)
	if !policiesSemanticallyEqual(state.Policy.ValueString(), remotePolicy) {
		state.Policy = types.StringValue(remotePolicy)
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *bucketPolicyResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan bucketPolicyResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getBucketLock(plan.Bucket.ValueString())
	lock.Lock()
	defer lock.Unlock()

	normalized, err := normalizeJSONString(plan.Policy.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Invalid bucket policy", err.Error())
		return
	}
	_, err = r.client.s3.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{
		Bucket: aws.String(plan.Bucket.ValueString()),
		Policy: aws.String(normalized),
	})
	if err != nil {
		resp.Diagnostics.AddError("Failed to update bucket policy", err.Error())
		return
	}

	plan.ID = types.StringValue(plan.Bucket.ValueString())
	plan.Policy = types.StringValue(normalized)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *bucketPolicyResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state bucketPolicyResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getBucketLock(state.Bucket.ValueString())
	lock.Lock()
	defer lock.Unlock()

	_, err := r.client.s3.DeleteBucketPolicy(ctx, &s3.DeleteBucketPolicyInput{Bucket: aws.String(state.Bucket.ValueString())})
	if err != nil && !isMissingBucketPolicy(err) {
		resp.Diagnostics.AddError("Failed to delete bucket policy", err.Error())
	}
}

func (r *bucketPolicyResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	bucket, err := parseBucketImportID(req.ID)
	if err != nil {
		resp.Diagnostics.AddError("Invalid import ID", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), bucket)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("bucket"), bucket)...)
}

func isMissingBucketPolicy(err error) bool {
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	switch apiErr.ErrorCode() {
	case "NoSuchBucket", "NoSuchBucketPolicy":
		return true
	default:
		return false
	}
}
