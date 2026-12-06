package seaweedfs

import (
	"context"
	"net/url"
	"testing"

	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/tfsdk"
	"github.com/hashicorp/terraform-plugin-go/tftypes"
)

func TestDecodeBucketConfiguration(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		wantErr bool
	}{
		{
			name: "valid CORS document",
			raw:  `{"CORSRules":[{"AllowedMethods":["GET"],"AllowedOrigins":["https://example.com"]}]}`,
		},
		{
			name:    "malformed JSON",
			raw:     `{"CORSRules":`,
			wantErr: true,
		},
		{
			name:    "unknown field",
			raw:     `{"CORSRules":[],"unexpected":true}`,
			wantErr: true,
		},
		{
			name:    "multiple JSON values",
			raw:     `{"CORSRules":[]} {}`,
			wantErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var configuration s3types.CORSConfiguration
			err := decodeBucketConfiguration(test.raw, &configuration)
			if (err != nil) != test.wantErr {
				t.Fatalf("decodeBucketConfiguration() error = %v, wantErr %v", err, test.wantErr)
			}
		})
	}
}

func TestNormalizeBucketConfiguration(t *testing.T) {
	raw := `{"CORSRules":[{"AllowedOrigins":["https://example.com"],"AllowedMethods":["GET"]}]}`

	got, err := normalizeBucketConfiguration[s3types.CORSConfiguration](raw)
	if err != nil {
		t.Fatalf("normalizeBucketConfiguration() error = %v", err)
	}

	var configuration s3types.CORSConfiguration
	if err := decodeBucketConfiguration(got, &configuration); err != nil {
		t.Fatalf("normalized configuration did not decode: %v", err)
	}
	if len(configuration.CORSRules) != 1 ||
		len(configuration.CORSRules[0].AllowedMethods) != 1 ||
		configuration.CORSRules[0].AllowedMethods[0] != "GET" ||
		len(configuration.CORSRules[0].AllowedOrigins) != 1 ||
		configuration.CORSRules[0].AllowedOrigins[0] != "https://example.com" {
		t.Fatalf("normalized configuration lost values: %s", got)
	}

	again, err := normalizeBucketConfiguration[s3types.CORSConfiguration](got)
	if err != nil {
		t.Fatalf("normalizing the canonical configuration again: %v", err)
	}
	if again != got {
		t.Fatalf("normalization is not stable: first %s, then %s", got, again)
	}
}

func TestBucketConfigurationComparisonUsesTypedValues(t *testing.T) {
	desired := `{"corsRules":[{"allowedOrigins":["https://example.com"],"allowedMethods":["GET"]}]}`
	remote := `{"CORSRules":[{"AllowedMethods":["GET"],"AllowedOrigins":["https://example.com"],"ExposeHeaders":null,"ID":null,"MaxAgeSeconds":null,"AllowedHeaders":null}]}`

	desiredNormalized, err := normalizeBucketConfigurationForComparison(normalizeBucketConfiguration[s3types.CORSConfiguration], desired)
	if err != nil {
		t.Fatalf("normalize desired configuration: %v", err)
	}
	remoteNormalized, err := normalizeBucketConfigurationForComparison(normalizeBucketConfiguration[s3types.CORSConfiguration], remote)
	if err != nil {
		t.Fatalf("normalize remote configuration: %v", err)
	}
	if desiredNormalized != remoteNormalized {
		t.Fatalf("typed configurations differ:\nwant %s\ngot  %s", desiredNormalized, remoteNormalized)
	}
}

func TestBucketConfigurationComparisonTreatsEmptyListsAsAbsent(t *testing.T) {
	desired := `{"CORSRules":[{"AllowedHeaders":[],"AllowedMethods":["GET"],"AllowedOrigins":["*"]}]}`
	remote := `{"CORSRules":[{"AllowedMethods":["GET"],"AllowedOrigins":["*"]}]}`
	normalize := normalizeBucketConfiguration[s3types.CORSConfiguration]
	desiredNormalized, err := normalizeBucketConfigurationForComparison(normalize, desired)
	if err != nil {
		t.Fatalf("normalize desired configuration: %v", err)
	}
	remoteNormalized, err := normalizeBucketConfigurationForComparison(normalize, remote)
	if err != nil {
		t.Fatalf("normalize remote configuration: %v", err)
	}
	if desiredNormalized != remoteNormalized {
		t.Fatalf("configurations differ:\nwant %s\ngot  %s", desiredNormalized, remoteNormalized)
	}
}

func TestIsMissingBucketConfigurationWhenBucketIsGone(t *testing.T) {
	for _, code := range []string{"NoSuchBucket", "HTTP404"} {
		if !isMissingBucketConfiguration(iamError{Code: code}) {
			t.Errorf("isMissingBucketConfiguration(%q) = false, want true", code)
		}
	}
}

func TestParseBucketImportID(t *testing.T) {
	tests := []struct {
		name    string
		id      string
		want    string
		wantErr bool
	}{
		{name: "bucket name", id: "media-bucket", want: "media-bucket"},
		{name: "empty", id: "", wantErr: true},
		{name: "whitespace", id: " media-bucket ", wantErr: true},
		{name: "composite", id: "media-bucket,extra", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := parseBucketImportID(test.id)
			if (err != nil) != test.wantErr {
				t.Fatalf("parseBucketImportID() error = %v, wantErr %v", err, test.wantErr)
			}
			if got != test.want {
				t.Fatalf("parseBucketImportID() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestBucketQuotaURL(t *testing.T) {
	endpoint := "http://localhost:8333"
	parsed, err := url.Parse(bucketQuotaURL(endpoint, "media-bucket"))
	if err != nil {
		t.Fatalf("url.Parse() error = %v", err)
	}
	if parsed.Path != "/media-bucket" {
		t.Errorf("path = %q, want %q", parsed.Path, "/media-bucket")
	}
	if parsed.Query().Get("seaweedfs-quota") != "" || !parsed.Query().Has("seaweedfs-quota") {
		t.Errorf("query = %q, want seaweedfs-quota selector", parsed.RawQuery)
	}
}

func TestBucketConfigurationCreateReportsUnappliedSettings(t *testing.T) {
	ctx := context.Background()
	stored := ""
	r := &bucketConfigurationResource{
		data: &providerData{},
		ops: bucketConfigurationOperations{
			normalize: normalizeBucketConfiguration[s3types.VersioningConfiguration],
			put: func(_ context.Context, _ *iamClient, _ string, configuration string) error {
				stored = `{"Status":"Enabled"}`
				return nil
			},
			get: func(context.Context, *iamClient, string) (string, error) { return stored, nil },
		},
	}
	var schemaResp resource.SchemaResponse
	r.Schema(ctx, resource.SchemaRequest{}, &schemaResp)
	objectType := schemaResp.Schema.Type().TerraformType(ctx).(tftypes.Object)
	plan := tfsdk.Plan{Schema: schemaResp.Schema, Raw: tftypes.NewValue(objectType, map[string]tftypes.Value{
		"id":            tftypes.NewValue(tftypes.String, tftypes.UnknownValue),
		"bucket":        tftypes.NewValue(tftypes.String, "b1"),
		"configuration": tftypes.NewValue(tftypes.String, `{"Status":"Enabled","MFADelete":"Enabled"}`),
	})}
	resp := resource.CreateResponse{State: tfsdk.State{Schema: schemaResp.Schema, Raw: tftypes.NewValue(objectType, nil)}}
	r.Create(ctx, resource.CreateRequest{Plan: plan}, &resp)
	if !resp.Diagnostics.HasError() {
		t.Fatal("expected a diagnostic for the setting SeaweedFS did not store")
	}
	var state bucketConfigurationModel
	resp.Diagnostics.Append(resp.State.Get(ctx, &state)...)
	if got := state.Configuration.ValueString(); got != `{"MFADelete":"","Status":"Enabled"}` {
		t.Fatalf("state configuration = %s, want the stored document", got)
	}
}

func TestPublicAccessBlockComparisonTreatsOmittedFlagsAsFalse(t *testing.T) {
	normalize := func(raw string) string {
		t.Helper()
		got, err := normalizeBucketConfigurationForComparison(normalizeBucketPublicAccessBlockConfiguration, raw)
		if err != nil {
			t.Fatalf("normalize %s: %v", raw, err)
		}
		return got
	}
	configured := normalize(`{"BlockPublicAcls":true}`)
	stored := normalize(`{"BlockPublicAcls":true,"IgnorePublicAcls":false,"BlockPublicPolicy":false,"RestrictPublicBuckets":false}`)
	if configured != stored {
		t.Fatalf("omitted flags compare different: %s vs %s", configured, stored)
	}
	if normalize(`{"BlockPublicAcls":false}`) == configured {
		t.Fatal("true and false flags compare equal")
	}
}
