package seaweedfs

import (
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

func TestStringConfigValue(t *testing.T) {
	t.Parallel()

	getenv := func(key string) string {
		if key == "SEAWEEDFS_ENDPOINT" {
			return "http://localhost:8333"
		}
		return ""
	}

	if got := stringConfigValue(types.StringNull(), "SEAWEEDFS_ENDPOINT", getenv); got != "http://localhost:8333" {
		t.Fatalf("environment fallback = %q", got)
	}
	if got := stringConfigValue(types.StringValue("https://s3.example.test"), "SEAWEEDFS_ENDPOINT", getenv); got != "https://s3.example.test" {
		t.Fatalf("explicit value = %q", got)
	}
}

func TestBoolConfigValue(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		value   types.Bool
		env     string
		want    bool
		wantErr bool
	}{
		{name: "default false", value: types.BoolNull(), want: false},
		{name: "environment true", value: types.BoolNull(), env: "true", want: true},
		{name: "explicit false overrides environment", value: types.BoolValue(false), env: "true", want: false},
		{name: "invalid environment value", value: types.BoolNull(), env: "yes", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := boolConfigValue(tt.value, "SEAWEEDFS_INSECURE", func(string) string {
				return tt.env
			})
			if (err != nil) != tt.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, tt.wantErr)
			}
			if err == nil && got != tt.want {
				t.Fatalf("value = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestRegisteredResourcesHaveSchemasAndImport(t *testing.T) {
	t.Parallel()

	provider := &seaweedfsProvider{}
	constructors := provider.Resources(t.Context())
	if len(constructors) == 0 {
		t.Fatal("provider registered no resources")
	}
	for _, construct := range constructors {
		r := construct()
		if _, ok := r.(resource.ResourceWithImportState); !ok {
			t.Errorf("%T does not support import", r)
		}

		var metadata resource.MetadataResponse
		r.Metadata(t.Context(), resource.MetadataRequest{ProviderTypeName: "seaweedfs"}, &metadata)
		if metadata.TypeName == "" {
			t.Errorf("%T returned an empty resource type name", r)
		}

		var schemaResponse resource.SchemaResponse
		r.Schema(t.Context(), resource.SchemaRequest{}, &schemaResponse)
		if schemaResponse.Diagnostics.HasError() {
			t.Errorf("%s schema diagnostics: %v", metadata.TypeName, schemaResponse.Diagnostics)
		}
		if len(schemaResponse.Schema.Attributes) == 0 {
			t.Errorf("%s schema has no attributes", metadata.TypeName)
		}
	}
}
