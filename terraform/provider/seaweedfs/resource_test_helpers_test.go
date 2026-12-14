package seaweedfs

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/tfsdk"
	"github.com/hashicorp/terraform-plugin-go/tftypes"
)

func testResourcePlan(ctx context.Context, r resource.Resource, values map[string]tftypes.Value) (tfsdk.Plan, tfsdk.State) {
	var schemaResp resource.SchemaResponse
	r.Schema(ctx, resource.SchemaRequest{}, &schemaResp)
	objectType := schemaResp.Schema.Type().TerraformType(ctx).(tftypes.Object)
	all := map[string]tftypes.Value{}
	for name, attrType := range objectType.AttributeTypes {
		if value, ok := values[name]; ok {
			all[name] = value
			continue
		}
		all[name] = tftypes.NewValue(attrType, tftypes.UnknownValue)
	}
	return tfsdk.Plan{Schema: schemaResp.Schema, Raw: tftypes.NewValue(objectType, all)},
		tfsdk.State{Schema: schemaResp.Schema, Raw: tftypes.NewValue(objectType, nil)}
}

func testResourceState(ctx context.Context, r resource.Resource, values map[string]tftypes.Value) tfsdk.State {
	var schemaResp resource.SchemaResponse
	r.Schema(ctx, resource.SchemaRequest{}, &schemaResp)
	objectType := schemaResp.Schema.Type().TerraformType(ctx).(tftypes.Object)
	all := map[string]tftypes.Value{}
	for name, attrType := range objectType.AttributeTypes {
		if value, ok := values[name]; ok {
			all[name] = value
			continue
		}
		all[name] = tftypes.NewValue(attrType, nil)
	}
	return tfsdk.State{Schema: schemaResp.Schema, Raw: tftypes.NewValue(objectType, all)}
}

func testIAMClient(t *testing.T, handler http.HandlerFunc) *iamClient {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	client, err := newIAMClient(iamClientConfig{
		Endpoint:  srv.URL,
		Region:    "us-east-1",
		AccessKey: "test-key",
		SecretKey: "test-secret",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return client
}
