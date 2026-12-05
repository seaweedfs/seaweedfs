package seaweedfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

type bucketConfigurationModel struct {
	ID            types.String `tfsdk:"id"`
	Bucket        types.String `tfsdk:"bucket"`
	Configuration types.String `tfsdk:"configuration"`
}

type bucketConfigurationOperations struct {
	suffix      string
	description string
	normalize   func(string) (string, error)
	get         func(context.Context, *iamClient, string) (string, error)
	put         func(context.Context, *iamClient, string, string) error
	delete      func(context.Context, *iamClient, string) error
}

type bucketConfigurationResource struct {
	client *iamClient
	data   *providerData
	ops    bucketConfigurationOperations
}

var (
	_ resource.Resource                = &bucketConfigurationResource{}
	_ resource.ResourceWithConfigure   = &bucketConfigurationResource{}
	_ resource.ResourceWithImportState = &bucketConfigurationResource{}
)

func NewBucketCORSConfigurationResource() resource.Resource {
	return newBucketConfigurationResource(bucketConfigurationOperations{
		suffix:      "bucket_cors_configuration",
		description: "Manages a SeaweedFS S3 bucket CORS configuration. Configuration is JSON encoded.",
		normalize:   normalizeBucketConfiguration[s3types.CORSConfiguration],
		get:         getBucketCORSConfiguration,
		put:         putBucketCORSConfiguration,
		delete:      deleteBucketCORSConfiguration,
	})
}

func NewBucketLifecycleConfigurationResource() resource.Resource {
	return newBucketConfigurationResource(bucketConfigurationOperations{
		suffix:      "bucket_lifecycle_configuration",
		description: "Manages a SeaweedFS S3 bucket lifecycle configuration. Configuration is JSON encoded.",
		normalize:   normalizeBucketConfiguration[s3types.BucketLifecycleConfiguration],
		get:         getBucketLifecycleConfiguration,
		put:         putBucketLifecycleConfiguration,
		delete:      deleteBucketLifecycleConfiguration,
	})
}

func NewBucketVersioningResource() resource.Resource {
	return newBucketConfigurationResource(bucketConfigurationOperations{
		suffix:      "bucket_versioning",
		description: "Manages SeaweedFS S3 bucket versioning. Configuration is JSON encoded; destroy suspends versioning because S3 cannot unset it. On a bucket with object lock, SeaweedFS rejects the suspension with InvalidBucketState, so remove the resource with `terraform state rm` instead of destroying it.",
		normalize:   normalizeBucketConfiguration[s3types.VersioningConfiguration],
		get:         getBucketVersioning,
		put:         putBucketVersioning,
		delete:      suspendBucketVersioning,
	})
}

func NewBucketEncryptionResource() resource.Resource {
	return newBucketConfigurationResource(bucketConfigurationOperations{
		suffix:      "bucket_encryption",
		description: "Manages a SeaweedFS S3 bucket default encryption configuration. Configuration is JSON encoded.",
		normalize:   normalizeBucketEncryptionConfiguration,
		get:         getBucketEncryption,
		put:         putBucketEncryption,
		delete:      deleteBucketEncryption,
	})
}

func NewBucketPublicAccessBlockResource() resource.Resource {
	return newBucketConfigurationResource(bucketConfigurationOperations{
		suffix:      "bucket_public_access_block",
		description: "Manages a SeaweedFS S3 bucket public access block configuration where supported. SeaweedFS 4.51.0 returns NotImplemented for this API.",
		normalize:   normalizeBucketPublicAccessBlockConfiguration,
		get:         getBucketPublicAccessBlock,
		put:         putBucketPublicAccessBlock,
		delete:      deleteBucketPublicAccessBlock,
	})
}

func NewBucketOwnershipControlsResource() resource.Resource {
	return newBucketConfigurationResource(bucketConfigurationOperations{
		suffix:      "bucket_ownership_controls",
		description: "Manages SeaweedFS S3 bucket ownership controls. Configuration is JSON encoded.",
		normalize:   normalizeBucketConfiguration[s3types.OwnershipControls],
		get:         getBucketOwnershipControls,
		put:         putBucketOwnershipControls,
		delete:      deleteBucketOwnershipControls,
	})
}

func NewBucketRequestPaymentResource() resource.Resource {
	return newBucketConfigurationResource(bucketConfigurationOperations{
		suffix:      "bucket_request_payment",
		description: "Manages a SeaweedFS S3 bucket request payment configuration. Destroy resets the payer to BucketOwner. SeaweedFS accepts only `BucketOwner`; it rejects `Requester` with `MalformedXML`.",
		normalize:   normalizeBucketConfiguration[s3types.RequestPaymentConfiguration],
		get:         getBucketRequestPayment,
		put:         putBucketRequestPayment,
		delete:      resetBucketRequestPayment,
	})
}

func newBucketConfigurationResource(ops bucketConfigurationOperations) resource.Resource {
	return &bucketConfigurationResource{ops: ops}
}

func (r *bucketConfigurationResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_" + r.ops.suffix
}

func (r *bucketConfigurationResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: r.ops.description + " Import using the bucket name.",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{Computed: true},
			"bucket": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
				Description: "S3 bucket name.",
			},
			"configuration": schema.StringAttribute{
				Required:    true,
				Description: "JSON encoded configuration document.",
			},
		},
	}
}

func (r *bucketConfigurationResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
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

func (r *bucketConfigurationResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan bucketConfigurationModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getBucketLock(plan.Bucket.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.ops.put(ctx, r.client, plan.Bucket.ValueString(), plan.Configuration.ValueString()); err != nil {
		resp.Diagnostics.AddError("Failed to create bucket configuration", err.Error())
		return
	}

	state := plan
	if !r.refresh(ctx, &state, &resp.Diagnostics) {
		if !resp.Diagnostics.HasError() {
			resp.Diagnostics.AddError("Bucket configuration not found after create", "SeaweedFS accepted the write but did not return the configuration on read.")
		}
		return
	}
	if state.Configuration.ValueString() != plan.Configuration.ValueString() {
		resp.Diagnostics.AddError("Bucket configuration not fully applied", fmt.Sprintf("SeaweedFS stored %s, which differs from the configured document.", state.Configuration.ValueString()))
		resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *bucketConfigurationResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state bucketConfigurationModel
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

func (r *bucketConfigurationResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan bucketConfigurationModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getBucketLock(plan.Bucket.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.ops.put(ctx, r.client, plan.Bucket.ValueString(), plan.Configuration.ValueString()); err != nil {
		resp.Diagnostics.AddError("Failed to update bucket configuration", err.Error())
		return
	}

	state := plan
	if !r.refresh(ctx, &state, &resp.Diagnostics) {
		if !resp.Diagnostics.HasError() {
			resp.Diagnostics.AddError("Bucket configuration not found after update", "SeaweedFS accepted the write but did not return the configuration on read.")
		}
		return
	}
	if state.Configuration.ValueString() != plan.Configuration.ValueString() {
		resp.Diagnostics.AddError("Bucket configuration not fully applied", fmt.Sprintf("SeaweedFS stored %s, which differs from the configured document.", state.Configuration.ValueString()))
		resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *bucketConfigurationResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state bucketConfigurationModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	lock := r.data.getBucketLock(state.Bucket.ValueString())
	lock.Lock()
	defer lock.Unlock()

	if err := r.ops.delete(ctx, r.client, state.Bucket.ValueString()); err != nil && !isMissingBucketConfiguration(err) {
		resp.Diagnostics.AddError("Failed to delete bucket configuration", err.Error())
	}
}

func (r *bucketConfigurationResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	bucket, err := parseBucketImportID(req.ID)
	if err != nil {
		resp.Diagnostics.AddError("Invalid import ID", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), bucket)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("bucket"), bucket)...)
}

func parseBucketImportID(id string) (string, error) {
	if id == "" || strings.TrimSpace(id) != id || strings.Contains(id, ",") {
		return "", errors.New("expected import ID in the format `bucket_name`")
	}
	return id, nil
}

func (r *bucketConfigurationResource) refresh(ctx context.Context, state *bucketConfigurationModel, diags *diag.Diagnostics) bool {
	raw, err := r.ops.get(ctx, r.client, state.Bucket.ValueString())
	if err != nil {
		if isMissingBucketConfiguration(err) {
			return false
		}
		diags.AddError("Failed to read bucket configuration", err.Error())
		return false
	}

	normalized, err := normalizeBucketConfigurationForComparison(r.ops.normalize, raw)
	if err != nil {
		diags.AddError("Failed to normalize bucket configuration", err.Error())
		return false
	}

	if state.Configuration.IsNull() || state.Configuration.IsUnknown() {
		state.Configuration = types.StringValue(normalized)
	} else {
		desired, err := normalizeBucketConfigurationForComparison(r.ops.normalize, state.Configuration.ValueString())
		if err != nil {
			diags.AddError("Failed to normalize configured bucket configuration", err.Error())
			return false
		}
		if desired != normalized {
			state.Configuration = types.StringValue(normalized)
		}
	}

	state.ID = types.StringValue(state.Bucket.ValueString())
	return true
}

func decodeBucketConfiguration(raw string, value any) error {
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return fmt.Errorf("decode JSON configuration: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("configuration must contain exactly one JSON value")
	}
	return nil
}

func encodeBucketConfiguration(value any) (string, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("encode bucket configuration: %w", err)
	}
	return string(encoded), nil
}

func normalizeBucketConfiguration[T any](raw string) (string, error) {
	var configuration T
	if err := decodeBucketConfiguration(raw, &configuration); err != nil {
		return "", err
	}
	return encodeBucketConfiguration(configuration)
}

func normalizeBucketEncryptionConfiguration(raw string) (string, error) {
	var configuration s3types.ServerSideEncryptionConfiguration
	if err := decodeBucketConfiguration(raw, &configuration); err != nil {
		return "", err
	}
	for i := range configuration.Rules {
		if configuration.Rules[i].BucketKeyEnabled != nil && !*configuration.Rules[i].BucketKeyEnabled {
			configuration.Rules[i].BucketKeyEnabled = nil
		}
	}
	return encodeBucketConfiguration(configuration)
}

func normalizeBucketPublicAccessBlockConfiguration(raw string) (string, error) {
	var configuration s3types.PublicAccessBlockConfiguration
	if err := decodeBucketConfiguration(raw, &configuration); err != nil {
		return "", err
	}
	for _, flag := range []**bool{&configuration.BlockPublicAcls, &configuration.IgnorePublicAcls, &configuration.BlockPublicPolicy, &configuration.RestrictPublicBuckets} {
		if *flag == nil {
			*flag = aws.Bool(false)
		}
	}
	return encodeBucketConfiguration(configuration)
}

func normalizeBucketConfigurationForComparison(normalize func(string) (string, error), raw string) (string, error) {
	typed, err := normalize(raw)
	if err != nil {
		return "", err
	}
	value, err := decodeJSONValue(typed)
	if err != nil {
		return "", err
	}
	normalized, err := json.Marshal(omitEmptyJSONLists(omitNullJSONValues(value)))
	if err != nil {
		return "", err
	}
	return string(normalized), nil
}

func omitEmptyJSONLists(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		for key, child := range typed {
			if list, ok := child.([]any); ok && len(list) == 0 {
				delete(typed, key)
				continue
			}
			typed[key] = omitEmptyJSONLists(child)
		}
	case []any:
		for i, child := range typed {
			typed[i] = omitEmptyJSONLists(child)
		}
	}
	return value
}

func isMissingBucketConfiguration(err error) bool {
	var iamErr iamError
	if errors.As(err, &iamErr) && (iamErr.Code == "NoSuchBucket" || iamErr.Code == "HTTP404") {
		return true
	}

	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	switch apiErr.ErrorCode() {
	case "NoSuchBucket", "NotFound", "NoSuchBucketPolicy", "NoSuchCORSConfiguration", "NoSuchLifecycleConfiguration",
		"ServerSideEncryptionConfigurationNotFoundError", "NoSuchPublicAccessBlockConfiguration",
		"NoSuchOwnershipControls", "OwnershipControlsNotFoundError", "NoSuchConfiguration":
		return true
	default:
		return false
	}
}

func putBucketCORSConfiguration(ctx context.Context, client *iamClient, bucket, raw string) error {
	var configuration s3types.CORSConfiguration
	if err := decodeBucketConfiguration(raw, &configuration); err != nil {
		return err
	}
	_, err := client.s3.PutBucketCors(ctx, &s3.PutBucketCorsInput{
		Bucket:            aws.String(bucket),
		CORSConfiguration: &configuration,
	})
	return err
}

func getBucketCORSConfiguration(ctx context.Context, client *iamClient, bucket string) (string, error) {
	output, err := client.s3.GetBucketCors(ctx, &s3.GetBucketCorsInput{Bucket: aws.String(bucket)})
	if err != nil {
		return "", err
	}
	return encodeBucketConfiguration(s3types.CORSConfiguration{CORSRules: output.CORSRules})
}

func deleteBucketCORSConfiguration(ctx context.Context, client *iamClient, bucket string) error {
	_, err := client.s3.DeleteBucketCors(ctx, &s3.DeleteBucketCorsInput{Bucket: aws.String(bucket)})
	return err
}

func putBucketLifecycleConfiguration(ctx context.Context, client *iamClient, bucket, raw string) error {
	var configuration s3types.BucketLifecycleConfiguration
	if err := decodeBucketConfiguration(raw, &configuration); err != nil {
		return err
	}
	_, err := client.s3.PutBucketLifecycleConfiguration(ctx, &s3.PutBucketLifecycleConfigurationInput{
		Bucket:                 aws.String(bucket),
		LifecycleConfiguration: &configuration,
	})
	return err
}

func getBucketLifecycleConfiguration(ctx context.Context, client *iamClient, bucket string) (string, error) {
	output, err := client.s3.GetBucketLifecycleConfiguration(ctx, &s3.GetBucketLifecycleConfigurationInput{Bucket: aws.String(bucket)})
	if err != nil {
		return "", err
	}
	return encodeBucketConfiguration(s3types.BucketLifecycleConfiguration{Rules: output.Rules})
}

func deleteBucketLifecycleConfiguration(ctx context.Context, client *iamClient, bucket string) error {
	_, err := client.s3.DeleteBucketLifecycle(ctx, &s3.DeleteBucketLifecycleInput{Bucket: aws.String(bucket)})
	return err
}

func putBucketVersioning(ctx context.Context, client *iamClient, bucket, raw string) error {
	var configuration s3types.VersioningConfiguration
	if err := decodeBucketConfiguration(raw, &configuration); err != nil {
		return err
	}
	_, err := client.s3.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket:                  aws.String(bucket),
		VersioningConfiguration: &configuration,
	})
	return err
}

func getBucketVersioning(ctx context.Context, client *iamClient, bucket string) (string, error) {
	output, err := client.s3.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: aws.String(bucket)})
	if err != nil {
		return "", err
	}
	return encodeBucketConfiguration(s3types.VersioningConfiguration{Status: output.Status, MFADelete: s3types.MFADelete(output.MFADelete)})
}

func suspendBucketVersioning(ctx context.Context, client *iamClient, bucket string) error {
	return putBucketVersioning(ctx, client, bucket, `{"Status":"Suspended"}`)
}

func putBucketEncryption(ctx context.Context, client *iamClient, bucket, raw string) error {
	var configuration s3types.ServerSideEncryptionConfiguration
	if err := decodeBucketConfiguration(raw, &configuration); err != nil {
		return err
	}
	_, err := client.s3.PutBucketEncryption(ctx, &s3.PutBucketEncryptionInput{
		Bucket:                            aws.String(bucket),
		ServerSideEncryptionConfiguration: &configuration,
	})
	return err
}

func getBucketEncryption(ctx context.Context, client *iamClient, bucket string) (string, error) {
	output, err := client.s3.GetBucketEncryption(ctx, &s3.GetBucketEncryptionInput{Bucket: aws.String(bucket)})
	if err != nil {
		return "", err
	}
	return encodeBucketConfiguration(output.ServerSideEncryptionConfiguration)
}

func deleteBucketEncryption(ctx context.Context, client *iamClient, bucket string) error {
	_, err := client.s3.DeleteBucketEncryption(ctx, &s3.DeleteBucketEncryptionInput{Bucket: aws.String(bucket)})
	return err
}

func putBucketPublicAccessBlock(ctx context.Context, client *iamClient, bucket, raw string) error {
	var configuration s3types.PublicAccessBlockConfiguration
	if err := decodeBucketConfiguration(raw, &configuration); err != nil {
		return err
	}
	_, err := client.s3.PutPublicAccessBlock(ctx, &s3.PutPublicAccessBlockInput{
		Bucket:                         aws.String(bucket),
		PublicAccessBlockConfiguration: &configuration,
	})
	return err
}

func getBucketPublicAccessBlock(ctx context.Context, client *iamClient, bucket string) (string, error) {
	output, err := client.s3.GetPublicAccessBlock(ctx, &s3.GetPublicAccessBlockInput{Bucket: aws.String(bucket)})
	if err != nil {
		return "", err
	}
	return encodeBucketConfiguration(output.PublicAccessBlockConfiguration)
}

func deleteBucketPublicAccessBlock(ctx context.Context, client *iamClient, bucket string) error {
	_, err := client.s3.DeletePublicAccessBlock(ctx, &s3.DeletePublicAccessBlockInput{Bucket: aws.String(bucket)})
	return err
}

func putBucketOwnershipControls(ctx context.Context, client *iamClient, bucket, raw string) error {
	var configuration s3types.OwnershipControls
	if err := decodeBucketConfiguration(raw, &configuration); err != nil {
		return err
	}
	_, err := client.s3.PutBucketOwnershipControls(ctx, &s3.PutBucketOwnershipControlsInput{
		Bucket:            aws.String(bucket),
		OwnershipControls: &configuration,
	})
	return err
}

func getBucketOwnershipControls(ctx context.Context, client *iamClient, bucket string) (string, error) {
	output, err := client.s3.GetBucketOwnershipControls(ctx, &s3.GetBucketOwnershipControlsInput{Bucket: aws.String(bucket)})
	if err != nil {
		return "", err
	}
	return encodeBucketConfiguration(output.OwnershipControls)
}

func deleteBucketOwnershipControls(ctx context.Context, client *iamClient, bucket string) error {
	_, err := client.s3.DeleteBucketOwnershipControls(ctx, &s3.DeleteBucketOwnershipControlsInput{Bucket: aws.String(bucket)})
	return err
}

func putBucketRequestPayment(ctx context.Context, client *iamClient, bucket, raw string) error {
	var configuration s3types.RequestPaymentConfiguration
	if err := decodeBucketConfiguration(raw, &configuration); err != nil {
		return err
	}
	_, err := client.s3.PutBucketRequestPayment(ctx, &s3.PutBucketRequestPaymentInput{
		Bucket:                      aws.String(bucket),
		RequestPaymentConfiguration: &configuration,
	})
	return err
}

func getBucketRequestPayment(ctx context.Context, client *iamClient, bucket string) (string, error) {
	output, err := client.s3.GetBucketRequestPayment(ctx, &s3.GetBucketRequestPaymentInput{Bucket: aws.String(bucket)})
	if err != nil {
		return "", err
	}
	return encodeBucketConfiguration(s3types.RequestPaymentConfiguration{Payer: output.Payer})
}

func resetBucketRequestPayment(ctx context.Context, client *iamClient, bucket string) error {
	return putBucketRequestPayment(ctx, client, bucket, `{"Payer":"BucketOwner"}`)
}
