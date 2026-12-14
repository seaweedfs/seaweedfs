package seaweedfs

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/hashicorp/terraform-plugin-go/tftypes"
)

func TestS3TableMaintenanceClientRequests(t *testing.T) {
	t.Parallel()

	const bucketARN = "arn:aws:s3tables:us-east-1:123456789012:bucket/lake"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if got := req.Header.Get("Authorization"); got == "" {
			t.Error("request has no SigV4 authorization")
		}
		switch req.URL.Path {
		case "/buckets/" + bucketARN + "/maintenance/icebergUnreferencedFileRemoval":
			if req.Method != http.MethodPut {
				t.Errorf("bucket maintenance method = %s, want PUT", req.Method)
			}
			var body struct {
				Value s3TableMaintenanceValue `json:"value"`
			}
			if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
				t.Errorf("decode bucket maintenance body: %v", err)
			}
			if body.Value.Status != "enabled" || body.Value.Settings == nil ||
				body.Value.Settings.IcebergUnreferencedFileRemoval == nil ||
				body.Value.Settings.IcebergUnreferencedFileRemoval.UnreferencedDays == nil ||
				*body.Value.Settings.IcebergUnreferencedFileRemoval.UnreferencedDays != 30 {
				t.Errorf("unexpected bucket maintenance body: %#v", body)
			}
		case "/buckets/" + bucketARN + "/maintenance":
			if req.Method != http.MethodGet {
				t.Errorf("bucket maintenance method = %s, want GET", req.Method)
			}
			_, _ = fmt.Fprint(w, `{"configuration":{"icebergUnreferencedFileRemoval":{"status":"enabled","settings":{"icebergUnreferencedFileRemoval":{"unreferencedDays":30}}}}}`)
		case "/tables/" + bucketARN + "/sales/orders/maintenance/icebergCompaction":
			if req.Method != http.MethodPut {
				t.Errorf("table maintenance method = %s, want PUT", req.Method)
			}
			var body struct {
				Value s3TableMaintenanceValue `json:"value"`
			}
			if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
				t.Errorf("decode table maintenance body: %v", err)
			}
			settings := body.Value.Settings
			if body.Value.Status != "enabled" || settings == nil || settings.IcebergCompaction == nil ||
				settings.IcebergCompaction.Strategy != "sort" ||
				settings.IcebergCompaction.TargetFileSizeMB == nil ||
				*settings.IcebergCompaction.TargetFileSizeMB != 512 {
				t.Errorf("unexpected table maintenance body: %#v", body)
			}
		case "/tables/" + bucketARN + "/sales/orders/maintenance":
			if req.Method != http.MethodGet {
				t.Errorf("table maintenance method = %s, want GET", req.Method)
			}
			_, _ = fmt.Fprint(w, `{"configuration":{"icebergCompaction":{"status":"enabled","settings":{"icebergCompaction":{"strategy":"sort","targetFileSizeMB":512}}}}}`)
		default:
			t.Errorf("unexpected request: %s %s", req.Method, req.URL.Path)
		}
	}))
	defer server.Close()

	client, err := newIAMClient(iamClientConfig{
		Endpoint:  server.URL,
		Region:    "us-east-1",
		AccessKey: "test-key",
		SecretKey: "test-secret",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	days := int64(30)
	bucketValue := s3TableMaintenanceValue{
		Status: "enabled",
		Settings: &s3TableMaintenanceSettings{
			IcebergUnreferencedFileRemoval: &s3TableUnreferencedFileRemovalSettings{UnreferencedDays: &days},
		},
	}
	if err := client.PutS3TableBucketMaintenanceConfiguration(context.Background(), bucketARN, bucketValue); err != nil {
		t.Fatalf("put bucket maintenance configuration: %v", err)
	}
	bucketConfiguration, err := client.GetS3TableBucketMaintenanceConfiguration(context.Background(), bucketARN)
	if err != nil {
		t.Fatalf("get bucket maintenance configuration: %v", err)
	}
	if bucketConfiguration[s3TableMaintenanceUnreferencedFiles].Settings.IcebergUnreferencedFileRemoval.UnreferencedDays == nil {
		t.Fatal("bucket maintenance configuration was not decoded")
	}

	targetSize := int64(512)
	tableValue := s3TableMaintenanceValue{
		Status: "enabled",
		Settings: &s3TableMaintenanceSettings{
			IcebergCompaction: &s3TableCompactionSettings{Strategy: "sort", TargetFileSizeMB: &targetSize},
		},
	}
	if err := client.PutS3TableMaintenanceConfiguration(context.Background(), bucketARN, "sales", "orders", s3TableMaintenanceCompaction, tableValue); err != nil {
		t.Fatalf("put table maintenance configuration: %v", err)
	}
	tableConfiguration, err := client.GetS3TableMaintenanceConfiguration(context.Background(), bucketARN, "sales", "orders")
	if err != nil {
		t.Fatalf("get table maintenance configuration: %v", err)
	}
	if got := tableConfiguration[s3TableMaintenanceCompaction].Settings.IcebergCompaction.Strategy; got != "sort" {
		t.Fatalf("compaction strategy = %q, want sort", got)
	}
}

func TestS3TableMaintenanceResourceValue(t *testing.T) {
	t.Parallel()

	targetSize := types.Int64Value(512)
	compaction := s3TableMaintenanceResource{table: true}
	value, err := compaction.value(s3TableMaintenanceResourceModel{
		Type:             types.StringValue(s3TableMaintenanceCompaction),
		Status:           types.StringValue("enabled"),
		Strategy:         types.StringValue("sort"),
		TargetFileSizeMB: targetSize,
	})
	if err != nil {
		t.Fatalf("valid compaction configuration: %v", err)
	}
	if value.Settings.IcebergCompaction == nil || value.Settings.IcebergCompaction.TargetFileSizeMB == nil {
		t.Fatalf("compaction settings not populated: %#v", value)
	}

	_, err = compaction.value(s3TableMaintenanceResourceModel{
		Type:               types.StringValue(s3TableMaintenanceCompaction),
		Status:             types.StringValue("enabled"),
		MinSnapshotsToKeep: types.Int64Value(3),
	})
	if err == nil {
		t.Fatal("expected mixed maintenance settings to be rejected")
	}
	_, err = compaction.value(s3TableMaintenanceResourceModel{
		Type:     types.StringValue(s3TableMaintenanceCompaction),
		Status:   types.StringValue("enabled"),
		Strategy: types.StringValue("z-order"),
	})
	if err == nil {
		t.Fatal("expected unsupported compaction strategy to be rejected")
	}
	_, err = compaction.value(s3TableMaintenanceResourceModel{
		Type:     types.StringValue(s3TableMaintenanceCompaction),
		Status:   types.StringValue("enabled"),
		Strategy: types.StringValue(""),
	})
	if err == nil {
		t.Fatal("expected an explicitly empty compaction strategy to be rejected")
	}
}

func TestParseTableMaintenanceImportID(t *testing.T) {
	t.Parallel()

	const arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/lake"
	gotARN, namespace, name, maintenanceType, err := parseTableMaintenanceImportID(
		arn + ",sales.daily,orders," + s3TableMaintenanceCompaction,
	)
	if err != nil {
		t.Fatalf("parse maintenance import ID: %v", err)
	}
	if gotARN != arn || namespace != "sales.daily" || name != "orders" || maintenanceType != s3TableMaintenanceCompaction {
		t.Fatalf("parsed import ID = %q, %q, %q, %q", gotARN, namespace, name, maintenanceType)
	}
	if _, _, _, _, err := parseTableMaintenanceImportID(arn + ",sales,orders,unknown"); err == nil {
		t.Fatal("expected unsupported maintenance type to be rejected")
	}
}

func TestS3TableSetStateRestoresImportedRequiredAttributes(t *testing.T) {
	t.Parallel()

	const bucketARN = "arn:aws:s3tables:us-east-1:123456789012:bucket/lake"
	state := &s3TableResourceModel{TableBucketARN: types.StringValue(bucketARN)}
	var diagnostics diag.Diagnostics
	resource := &s3TableResource{}
	resource.setState(context.Background(), state, s3Table{
		Name:      "orders",
		TableARN:  bucketARN + "/table/sales/orders",
		Namespace: []string{"sales", "daily"},
		Format:    "ICEBERG",
	}, &diagnostics)
	if diagnostics.HasError() {
		t.Fatalf("set table state diagnostics: %v", diagnostics)
	}
	if state.Name.ValueString() != "orders" ||
		state.Namespace.ValueString() != "sales.daily" ||
		state.Format.ValueString() != "ICEBERG" {
		t.Fatalf("required imported attributes were not restored: %#v", state)
	}
}

func TestS3TableSetStateKeepsConfiguredMetadataFormatting(t *testing.T) {
	t.Parallel()

	const configured = "{\n  \"iceberg\": {\n    \"schema\": {\"fields\": []}\n  }\n}\n"
	state := &s3TableResourceModel{Metadata: types.StringValue(configured)}
	var diagnostics diag.Diagnostics
	resource := &s3TableResource{}
	resource.setState(context.Background(), state, s3Table{
		Metadata: json.RawMessage(`{"iceberg":{"schema":{"fields":[]}}}`),
	}, &diagnostics)
	if diagnostics.HasError() {
		t.Fatalf("set table state diagnostics: %v", diagnostics)
	}
	if state.Metadata.ValueString() != configured {
		t.Fatalf("metadata = %q, want the configured string", state.Metadata.ValueString())
	}

	resource.setState(context.Background(), state, s3Table{
		Metadata: json.RawMessage(`{"iceberg":{"schema":{"fields":[{"id":1}]}}}`),
	}, &diagnostics)
	if state.Metadata.ValueString() != `{"iceberg":{"schema":{"fields":[{"id":1}]}}}` {
		t.Fatalf("metadata = %q, want the changed remote document", state.Metadata.ValueString())
	}
}

func TestS3TablePolicyRejectsEmptyNamespace(t *testing.T) {
	ctx := context.Background()
	puts := 0
	client := testIAMClient(t, func(http.ResponseWriter, *http.Request) {
		puts++
	})
	r := &s3TablePolicyResource{client: client, data: &providerData{}, ops: s3TablePolicyOperations{suffix: "table_policy", table: true}}
	plan, state := testResourcePlan(ctx, r, map[string]tftypes.Value{
		"table_bucket_arn": tftypes.NewValue(tftypes.String, "arn:aws:s3tables:us-east-1:000000000000:bucket/tb"),
		"namespace":        tftypes.NewValue(tftypes.String, ""),
		"name":             tftypes.NewValue(tftypes.String, "t1"),
		"policy":           tftypes.NewValue(tftypes.String, `{"Version":"2012-10-17","Statement":[]}`),
	})
	resp := resource.CreateResponse{State: state}
	r.Create(ctx, resource.CreateRequest{Plan: plan}, &resp)
	if !resp.Diagnostics.HasError() {
		t.Fatal("expected an empty namespace to be rejected")
	}
	if puts != 0 {
		t.Fatalf("sent %d requests, want none", puts)
	}
}

func TestTableMetadataEqualIgnoresOmittedRequiredFalse(t *testing.T) {
	t.Parallel()

	configured := `{"iceberg":{"schema":{"fields":[{"name":"id","type":"long","required":false},{"name":"ts","type":"timestamp","required":true}]}}}`
	remote := `{"iceberg":{"schema":{"fields":[{"name":"id","type":"long"},{"name":"ts","type":"timestamp","required":true}]}}}`
	if !tableMetadataEqual(configured, remote) {
		t.Fatal("expected an omitted required=false to compare equal")
	}
	changed := `{"iceberg":{"schema":{"fields":[{"name":"id","type":"long"},{"name":"ts","type":"timestamp"}]}}}`
	if tableMetadataEqual(configured, changed) {
		t.Fatal("expected a required flag change to compare different")
	}
}

func TestEquivalentTableMetadataKeepsImportedState(t *testing.T) {
	t.Parallel()

	stored := `{"iceberg":{"schema":{"fields":[{"name":"id","type":"long"}]}}}`
	for _, tc := range []struct {
		configured string
		want       string
	}{
		{configured: "{\n  \"iceberg\": {\"schema\": {\"fields\": [{\"type\": \"long\", \"name\": \"id\", \"required\": false}]}}\n}", want: stored},
		{configured: `{"iceberg":{"schema":{"fields":[{"name":"id","type":"string"}]}}}`, want: `{"iceberg":{"schema":{"fields":[{"name":"id","type":"string"}]}}}`},
	} {
		req := planmodifier.StringRequest{StateValue: types.StringValue(stored), PlanValue: types.StringValue(tc.configured)}
		resp := planmodifier.StringResponse{PlanValue: req.PlanValue}
		equivalentTableMetadata{}.PlanModifyString(context.Background(), req, &resp)
		if resp.PlanValue.ValueString() != tc.want {
			t.Errorf("planned %q, want %q", resp.PlanValue.ValueString(), tc.want)
		}
	}
}

func TestS3TableNamespaceCreateKeepsStateWhenCleanupFails(t *testing.T) {
	ctx := context.Background()
	client := testIAMClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			_, _ = w.Write([]byte(`{"namespace":["ns"],"tableBucketARN":"arn:aws:s3tables:us-east-1:000000000000:bucket/tb"}`))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"__type":"InternalServerErrorException","message":"unavailable"}`))
	})
	r := &s3TableNamespaceResource{client: client, data: &providerData{}}
	plan, state := testResourcePlan(ctx, r, map[string]tftypes.Value{
		"table_bucket_arn": tftypes.NewValue(tftypes.String, "arn:aws:s3tables:us-east-1:000000000000:bucket/tb"),
		"namespace":        tftypes.NewValue(tftypes.String, "ns"),
	})
	resp := resource.CreateResponse{State: state}
	r.Create(ctx, resource.CreateRequest{Plan: plan}, &resp)
	if !resp.Diagnostics.HasError() {
		t.Fatal("expected create to report the failed read and cleanup")
	}
	var got s3TableNamespaceResourceModel
	resp.Diagnostics.Append(resp.State.Get(ctx, &got)...)
	if got.ID.ValueString() != "arn:aws:s3tables:us-east-1:000000000000:bucket/tb,ns" {
		t.Fatalf("state id = %q, want the created namespace", got.ID.ValueString())
	}
	if !got.CreatedAt.IsNull() {
		t.Fatalf("created_at = %v, want null", got.CreatedAt)
	}
}
