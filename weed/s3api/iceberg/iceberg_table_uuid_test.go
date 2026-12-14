package iceberg

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

func startUUIDTestCatalog(t *testing.T) (*s3tablestest.MemFiler, *Server, *s3tables.Manager, string) {
	t.Helper()
	filer := s3tablestest.Start(t)
	server := NewServer(s3tables.NewManagerClient(filer.Client), nil)
	admin := s3tables.NewManager()
	admin.SetTrusted(true)
	arn, err := s3tables.BuildBucketARN(s3tables.DefaultRegion, s3tables.DefaultAccountID, "whouse")
	if err != nil {
		t.Fatal(err)
	}
	mgrClient := s3tables.NewManagerClient(filer.Client)
	if err := admin.Execute(t.Context(), mgrClient, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: "whouse", Format: s3tables.FormatIceberg}, nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := admin.Execute(t.Context(), mgrClient, "CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: arn, Namespace: []string{"ns"}}, nil, ""); err != nil {
		t.Fatal(err)
	}
	return filer, server, admin, arn
}

// assertStableUUIDAndCommit loads table twice, expects one UUID, and commits
// to it the way pyiceberg does, asserting that UUID.
func assertStableUUIDAndCommit(t *testing.T, server *Server, tableName string) string {
	t.Helper()
	_, first, err := server.LoadTable(t.Context(), "whouse", []string{"ns"}, tableName, "")
	if err != nil {
		t.Fatal(err)
	}
	_, second, err := server.LoadTable(t.Context(), "whouse", []string{"ns"}, tableName, "")
	if err != nil {
		t.Fatal(err)
	}
	if first.TableUUID() != second.TableUUID() {
		t.Fatalf("table uuid changed between loads: %s then %s", first.TableUUID(), second.TableUUID())
	}

	body := `{"requirements":[{"type":"assert-table-uuid","uuid":"` + first.TableUUID().String() + `"}],` +
		`"updates":[{"action":"set-properties","updates":{"owner":"test"}}]}`
	r := httptest.NewRequest(http.MethodPost, "/v1/whouse/namespaces/ns/tables/"+tableName, strings.NewReader(body))
	r = mux.SetURLVars(r, map[string]string{"prefix": "whouse", "namespace": "ns", "table": tableName})
	r = r.WithContext(s3_constants.SetIdentityNameInContext(r.Context(), s3_constants.AccountAdminId))
	w := httptest.NewRecorder()
	server.handleUpdateTable(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("commit status %d: %s", w.Code, w.Body.String())
	}

	_, committed, err := server.LoadTable(t.Context(), "whouse", []string{"ns"}, tableName, "")
	if err != nil {
		t.Fatal(err)
	}
	if committed.TableUUID() != first.TableUUID() || committed.Properties()["owner"] != "test" {
		t.Fatalf("after commit uuid %s properties %v, want uuid %s with owner=test", committed.TableUUID(), committed.Properties(), first.TableUUID())
	}
	return first.TableUUID().String()
}

// A table created through the S3 Tables API without a schema loaded with a
// new random UUID every time, so a client asserting the UUID it loaded could
// never commit.
func TestSchemalessS3TablesTableKeepsItsUUID(t *testing.T) {
	filer, server, admin, arn := startUUIDTestCatalog(t)
	filerClient := s3tables.NewManagerClient(filer.Client)
	if err := admin.Execute(t.Context(), filerClient, "CreateTable", &s3tables.CreateTableRequest{
		TableBucketARN: arn, Namespace: []string{"ns"}, Name: "bare", Format: s3tables.FormatIceberg,
	}, nil, ""); err != nil {
		t.Fatal(err)
	}
	var got s3tables.GetTableResponse
	if err := admin.Execute(t.Context(), filerClient, "GetTable", &s3tables.GetTableRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "bare"}, &got, ""); err != nil {
		t.Fatal(err)
	}
	if got.Metadata == nil || got.Metadata.Iceberg == nil || got.Metadata.Iceberg.TableUUID == "" {
		t.Fatalf("created table has no uuid: %+v", got.Metadata)
	}
	if loaded := assertStableUUIDAndCommit(t, server, "bare"); loaded != got.Metadata.Iceberg.TableUUID {
		t.Fatalf("loaded uuid %s, record holds %s", loaded, got.Metadata.Iceberg.TableUUID)
	}
}

// A record written before tables got a UUID at create carries none; it still
// loads as one table, and its first commit stores the UUID it loaded with.
func TestRecordWithoutUUIDKeepsOneUUID(t *testing.T) {
	filer, server, admin, arn := startUUIDTestCatalog(t)
	record, _ := json.Marshal(map[string]any{
		"name": "legacy", "namespace": "ns", "format": "ICEBERG",
		"ownerAccountId": s3tables.DefaultAccountID, "versionToken": "v1", "metadataVersion": 1,
		"warehouseLocation": "s3://whouse/ns/legacy-0001",
	})
	filer.Put(s3tables.GetNamespacePath("whouse", "ns"), "legacy", map[string][]byte{
		s3tables.ExtendedKeyMetadata: record,
	})

	loaded := assertStableUUIDAndCommit(t, server, "legacy")
	var got s3tables.GetTableResponse
	if err := admin.Execute(t.Context(), s3tables.NewManagerClient(filer.Client), "GetTable", &s3tables.GetTableRequest{
		TableBucketARN: arn, Namespace: []string{"ns"}, Name: "legacy",
	}, &got, ""); err != nil {
		t.Fatal(err)
	}
	if got.Metadata == nil || got.Metadata.Iceberg == nil || got.Metadata.Iceberg.TableUUID != loaded {
		t.Fatalf("record after commit holds %+v, want uuid %s", got.Metadata, loaded)
	}
}

// A record written before CreateTable built metadata kept the schema it was
// given and nothing else; it loads, and commits, with that schema.
func TestRecordWithoutMetadataKeepsItsSchema(t *testing.T) {
	filer, server, _, _ := startUUIDTestCatalog(t)
	record, _ := json.Marshal(map[string]any{
		"name": "declared", "namespace": "ns", "format": "ICEBERG",
		"ownerAccountId": s3tables.DefaultAccountID, "versionToken": "v1", "metadataVersion": 1,
		"warehouseLocation": "s3://whouse/ns/declared-0001",
		"metadata": map[string]any{"iceberg": map[string]any{"schema": map[string]any{"fields": []map[string]any{
			{"name": "id", "type": "long", "required": true},
			{"name": "name", "type": "string"},
		}}}},
	})
	filer.Put(s3tables.GetNamespacePath("whouse", "ns"), "declared", map[string][]byte{
		s3tables.ExtendedKeyMetadata: record,
	})

	want := []iceberg.NestedField{
		{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
	}
	_, loaded, err := server.LoadTable(t.Context(), "whouse", []string{"ns"}, "declared", "")
	if err != nil {
		t.Fatal(err)
	}
	if got := loaded.CurrentSchema().Fields(); !reflect.DeepEqual(got, want) || loaded.LastColumnID() != 2 {
		t.Fatalf("loaded fields %v last-column-id %d, want %v and 2", got, loaded.LastColumnID(), want)
	}

	assertStableUUIDAndCommit(t, server, "declared")
	_, committed, err := server.LoadTable(t.Context(), "whouse", []string{"ns"}, "declared", "")
	if err != nil {
		t.Fatal(err)
	}
	if got := committed.CurrentSchema().Fields(); !reflect.DeepEqual(got, want) {
		t.Fatalf("committed fields %v, want %v", got, want)
	}
}
