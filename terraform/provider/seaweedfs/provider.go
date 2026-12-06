package seaweedfs

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"

	"github.com/hashicorp/terraform-plugin-framework/datasource"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/provider"
	"github.com/hashicorp/terraform-plugin-framework/provider/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var _ provider.Provider = &seaweedfsProvider{}

func NewProvider() provider.Provider {
	return &seaweedfsProvider{}
}

type seaweedfsProvider struct{}

type seaweedfsProviderModel struct {
	Endpoint  types.String `tfsdk:"endpoint"`
	Region    types.String `tfsdk:"region"`
	AccessKey types.String `tfsdk:"access_key"`
	SecretKey types.String `tfsdk:"secret_key"`
	Insecure  types.Bool   `tfsdk:"insecure"`
}

type providerData struct {
	client      *iamClient
	lockMu      sync.Mutex
	userLocks   map[string]*sync.Mutex
	iamLocks    map[string]*sync.Mutex
	bucketLocks map[string]*sync.Mutex
}

func (d *providerData) withUserLock(userName string, fn func() error) error {
	lock := d.getUserLock(userName)
	lock.Lock()
	defer lock.Unlock()
	return fn()
}

func (d *providerData) getUserLock(userName string) *sync.Mutex {
	d.lockMu.Lock()
	defer d.lockMu.Unlock()

	if d.userLocks == nil {
		d.userLocks = map[string]*sync.Mutex{}
	}

	if lock, ok := d.userLocks[userName]; ok {
		return lock
	}

	lock := &sync.Mutex{}
	d.userLocks[userName] = lock
	return lock
}

func (d *providerData) getBucketLock(bucket string) *sync.Mutex {
	d.lockMu.Lock()
	defer d.lockMu.Unlock()

	if d.bucketLocks == nil {
		d.bucketLocks = map[string]*sync.Mutex{}
	}

	if lock, ok := d.bucketLocks[bucket]; ok {
		return lock
	}

	lock := &sync.Mutex{}
	d.bucketLocks[bucket] = lock
	return lock
}

func (d *providerData) getIAMPrincipalLock(kind, name string) *sync.Mutex {
	key := kind + "/" + name
	d.lockMu.Lock()
	defer d.lockMu.Unlock()

	if d.iamLocks == nil {
		d.iamLocks = map[string]*sync.Mutex{}
	}

	if lock, ok := d.iamLocks[key]; ok {
		return lock
	}

	lock := &sync.Mutex{}
	d.iamLocks[key] = lock
	return lock
}

func (p *seaweedfsProvider) Metadata(_ context.Context, _ provider.MetadataRequest, resp *provider.MetadataResponse) {
	resp.TypeName = "seaweedfs"
}

func (p *seaweedfsProvider) Schema(_ context.Context, _ provider.SchemaRequest, resp *provider.SchemaResponse) {
	resp.Schema = schema.Schema{
		Attributes: map[string]schema.Attribute{
			"endpoint": schema.StringAttribute{
				Optional:    true,
				Description: "SeaweedFS S3/IAM endpoint. Falls back to SEAWEEDFS_ENDPOINT.",
			},
			"region": schema.StringAttribute{
				Optional:    true,
				Description: "Signing region. Falls back to SEAWEEDFS_REGION. Default: us-east-1.",
			},
			"access_key": schema.StringAttribute{
				Optional:    true,
				Sensitive:   true,
				Description: "Admin access key. Falls back to SEAWEEDFS_ACCESS_KEY.",
			},
			"secret_key": schema.StringAttribute{
				Optional:    true,
				Sensitive:   true,
				Description: "Admin secret key. Falls back to SEAWEEDFS_SECRET_KEY.",
			},
			"insecure": schema.BoolAttribute{
				Optional:    true,
				Description: "Skip TLS verification. Falls back to SEAWEEDFS_INSECURE.",
			},
		},
	}
}

func (p *seaweedfsProvider) Configure(ctx context.Context, req provider.ConfigureRequest, resp *provider.ConfigureResponse) {
	var config seaweedfsProviderModel

	resp.Diagnostics.Append(req.Config.Get(ctx, &config)...)
	if resp.Diagnostics.HasError() {
		return
	}
	for _, setting := range []struct {
		name    string
		unknown bool
	}{
		{"endpoint", config.Endpoint.IsUnknown()},
		{"region", config.Region.IsUnknown()},
		{"access_key", config.AccessKey.IsUnknown()},
		{"secret_key", config.SecretKey.IsUnknown()},
		{"insecure", config.Insecure.IsUnknown()},
	} {
		if setting.unknown {
			resp.Diagnostics.AddAttributeError(
				path.Root(setting.name),
				"Unknown SeaweedFS provider setting",
				fmt.Sprintf("The provider cannot be configured while %q is unknown. Set it to a value known at plan time, or leave it unset to use the environment variable.", setting.name),
			)
		}
	}
	if resp.Diagnostics.HasError() {
		return
	}

	region := stringConfigValue(config.Region, "SEAWEEDFS_REGION", os.Getenv)
	if region == "" {
		region = "us-east-1"
	}

	insecure, err := boolConfigValue(config.Insecure, "SEAWEEDFS_INSECURE", os.Getenv)
	if err != nil {
		resp.Diagnostics.AddError(
			"Invalid SeaweedFS provider configuration",
			fmt.Sprintf("SEAWEEDFS_INSECURE must be a boolean: %s", err),
		)
		return
	}

	endpoint := stringConfigValue(config.Endpoint, "SEAWEEDFS_ENDPOINT", os.Getenv)
	accessKey := stringConfigValue(config.AccessKey, "SEAWEEDFS_ACCESS_KEY", os.Getenv)
	secretKey := stringConfigValue(config.SecretKey, "SEAWEEDFS_SECRET_KEY", os.Getenv)

	client, err := newIAMClient(iamClientConfig{
		Endpoint:  endpoint,
		Region:    region,
		AccessKey: accessKey,
		SecretKey: secretKey,
		Insecure:  insecure,
	})
	if err != nil {
		resp.Diagnostics.AddError(
			"Unable to configure SeaweedFS IAM client",
			fmt.Sprintf("Failed to build client: %s", err),
		)
		return
	}

	data := &providerData{
		client:      client,
		userLocks:   map[string]*sync.Mutex{},
		iamLocks:    map[string]*sync.Mutex{},
		bucketLocks: map[string]*sync.Mutex{},
	}
	resp.ResourceData = data
	resp.DataSourceData = data
}

func stringConfigValue(value types.String, envName string, getenv func(string) string) string {
	if !value.IsNull() && !value.IsUnknown() && value.ValueString() != "" {
		return value.ValueString()
	}
	return getenv(envName)
}

func boolConfigValue(value types.Bool, envName string, getenv func(string) string) (bool, error) {
	if !value.IsNull() && !value.IsUnknown() {
		return value.ValueBool(), nil
	}

	raw := getenv(envName)
	if raw == "" {
		return false, nil
	}
	return strconv.ParseBool(raw)
}

func (p *seaweedfsProvider) Resources(_ context.Context) []func() resource.Resource {
	return []func() resource.Resource{
		NewBucketResource,
		NewBucketCORSConfigurationResource,
		NewBucketLifecycleConfigurationResource,
		NewBucketVersioningResource,
		NewBucketPolicyResource,
		NewBucketEncryptionResource,
		NewBucketPublicAccessBlockResource,
		NewBucketOwnershipControlsResource,
		NewBucketRequestPaymentResource,
		NewBucketQuotaResource,
		NewS3TableBucketResource,
		NewS3TableBucketPolicyResource,
		NewS3TableBucketMaintenanceConfigurationResource,
		NewS3TableNamespaceResource,
		NewS3TableResource,
		NewS3TablePolicyResource,
		NewS3TableMaintenanceConfigurationResource,
		NewIAMUserResource,
		NewIAMGroupResource,
		NewIAMGroupMembershipResource,
		NewIAMGroupPolicyResource,
		NewIAMRoleResource,
		NewIAMPolicyResource,
		NewIAMOIDCProviderResource,
		NewIAMServiceAccountResource,
		NewIAMUserPolicyAttachmentResource,
		NewIAMGroupPolicyAttachmentResource,
		NewIAMRolePolicyAttachmentResource,
		NewIAMAccessKeyResource,
		NewIAMUserPolicyResource,
	}
}

func (p *seaweedfsProvider) DataSources(_ context.Context) []func() datasource.DataSource {
	return nil
}
