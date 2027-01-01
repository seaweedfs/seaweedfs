package lance

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// openAuthenticator stands in for a gateway with no IAM configured, which is the
// mode the namespace falls open in.
type openAuthenticator struct{}

func (openAuthenticator) AuthenticateRequest(*http.Request) (string, interface{}, s3err.ErrorCode) {
	return s3tables.DefaultAccountID, nil, s3err.ErrNone
}

func (openAuthenticator) DefaultAllow() bool { return true }

func (openAuthenticator) AuthEnabled() bool { return false }

// signedAuthenticator admits the same caller on a gateway that checks
// credentials.
type signedAuthenticator struct{ openAuthenticator }

func (signedAuthenticator) AuthEnabled() bool { return true }

type testHarness struct {
	router *mux.Router
	filer  *s3tablestest.MemFiler
	admin  *s3tables.Manager
	server *Server
}

func newTestHarness(t *testing.T) *testHarness {
	t.Helper()
	filer := s3tablestest.Start(t)
	server := NewServer(s3tables.NewManagerClient(filer.Client), openAuthenticator{})
	server.SetS3Endpoint("http://127.0.0.1:8333")
	server.SetS3Region(s3tables.DefaultRegion)
	router := mux.NewRouter().SkipClean(true)
	server.RegisterRoutes(router)

	// Table buckets are created by an operator, not by a namespace client, so
	// the harness seeds them the way the shell and admin console would.
	admin := s3tables.NewManager()
	admin.SetTrusted(true)
	return &testHarness{router: router, filer: filer, admin: admin, server: server}
}

// createBucket seeds a table bucket the Lance namespace can then be pointed at.
// An empty format strips the declaration afterwards, which is the only way to
// get the shape a bucket made before formats existed has: one that still
// accepts either format.
func (h *testHarness) createBucket(t *testing.T, name, format string) {
	t.Helper()
	var resp s3tables.CreateTableBucketResponse
	declared := format
	if declared == "" {
		declared = s3tables.FormatIceberg
	}
	err := h.admin.Execute(t.Context(), s3tables.NewManagerClient(h.filer.Client), "CreateTableBucket",
		&s3tables.CreateTableBucketRequest{Name: name, Format: declared}, &resp, "")
	if err != nil {
		t.Fatalf("create table bucket %s: %v", name, err)
	}
	if format == "" {
		h.undeclareBucket(t, name)
	}
}

// undeclareBucket removes a bucket's format from its metadata, ageing it back to
// what the filer holds for a bucket created before the field existed.
func (h *testHarness) undeclareBucket(t *testing.T, name string) {
	t.Helper()
	entry := h.filer.Get(s3tables.TablesPath, name)
	if entry == nil {
		t.Fatalf("table bucket %s is not in the filer", name)
	}
	var metadata map[string]any
	if err := json.Unmarshal(entry.Extended[s3tables.ExtendedKeyMetadata], &metadata); err != nil {
		t.Fatalf("read bucket metadata: %v", err)
	}
	delete(metadata, "format")
	updated, err := json.Marshal(metadata)
	if err != nil {
		t.Fatalf("write bucket metadata: %v", err)
	}
	extended := map[string][]byte{}
	for key, value := range entry.Extended {
		extended[key] = value
	}
	extended[s3tables.ExtendedKeyMetadata] = updated
	h.filer.Put(s3tables.TablesPath, name, extended)
}

func (h *testHarness) bucketARN(t *testing.T, name string) string {
	t.Helper()
	arn, err := s3tables.BuildBucketARN(s3tables.DefaultRegion, s3tables.DefaultAccountID, name)
	if err != nil {
		t.Fatalf("build arn: %v", err)
	}
	return arn
}

func (h *testHarness) do(t *testing.T, method, target, body string) *httptest.ResponseRecorder {
	t.Helper()
	var reader *strings.Reader
	if body == "" {
		reader = strings.NewReader("")
	} else {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, reader)
	recorder := httptest.NewRecorder()
	h.router.ServeHTTP(recorder, req)
	return recorder
}

func (h *testHarness) mustDo(t *testing.T, method, target, body string, want int) *httptest.ResponseRecorder {
	t.Helper()
	recorder := h.do(t, method, target, body)
	if recorder.Code != want {
		t.Fatalf("%s %s = %d (%s), want %d", method, target, recorder.Code, recorder.Body.String(), want)
	}
	return recorder
}

func decode[T any](t *testing.T, recorder *httptest.ResponseRecorder) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode %s: %v", recorder.Body.String(), err)
	}
	return out
}

// While the S3 port takes unsigned requests the catalog says so, and a client
// with no credentials of its own still reaches the data. Once auth is on it
// has to sign again.
func TestStorageOptionsSkipSignatureOnlyWhileS3AuthIsOff(t *testing.T) {
	h := newTestHarness(t)
	h.createBucket(t, "open", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/open$ns/create", `{}`, http.StatusOK)

	declared := decode[DeclareTableResponse](t,
		h.mustDo(t, http.MethodPost, "/v1/table/open$ns$t/declare", `{}`, http.StatusOK))
	if declared.StorageOptions["aws_skip_signature"] != "true" {
		t.Fatalf("auth off: storage options = %v, want aws_skip_signature", declared.StorageOptions)
	}

	h.server.authenticator = signedAuthenticator{}
	described := decode[DescribeTableResponse](t,
		h.mustDo(t, http.MethodPost, "/v1/table/open$ns$t/describe", `{}`, http.StatusOK))
	if _, ok := described.StorageOptions["aws_skip_signature"]; ok {
		t.Fatalf("auth on: storage options = %v, want no aws_skip_signature", described.StorageOptions)
	}
}

// The lifecycle a Lance client drives: create the namespace, declare the table
// before any data exists, resolve it to a location, then deregister and bring it
// back by registering the same location.
func TestTableLifecycle(t *testing.T) {
	h := newTestHarness(t)

	h.createBucket(t, "analytics", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{}`, http.StatusOK)

	declared := decode[DeclareTableResponse](t,
		h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/declare", `{}`, http.StatusOK))
	if declared.Location != "s3://analytics/sales/orders" {
		t.Fatalf("declared location = %q", declared.Location)
	}
	// The endpoint is plaintext, so a client that does not get allow_http fails
	// with what looks like a credential error.
	if declared.StorageOptions["aws_endpoint"] != "http://127.0.0.1:8333" ||
		declared.StorageOptions["allow_http"] != "true" {
		t.Fatalf("storage options = %v", declared.StorageOptions)
	}

	described := decode[DescribeTableResponse](t,
		h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/describe?check_declared=true", `{}`, http.StatusOK))
	if described.Location != declared.Location {
		t.Fatalf("described location = %q, want %q", described.Location, declared.Location)
	}
	if described.IsOnlyDeclared == nil || !*described.IsOnlyDeclared {
		t.Fatalf("is_only_declared = %v, want true for a table with no data", described.IsOnlyDeclared)
	}

	listed := decode[ListTablesResponse](t,
		h.mustDo(t, http.MethodGet, "/v1/namespace/analytics$sales/table/list", "", http.StatusOK))
	if len(listed.Tables) != 1 || listed.Tables[0] != "analytics$sales$orders" {
		t.Fatalf("listed tables = %v, want the full identifier", listed.Tables)
	}

	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/exists", `{}`, http.StatusOK)

	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/deregister", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/exists", `{}`, http.StatusNotFound)
	afterDrop := decode[ListTablesResponse](t,
		h.mustDo(t, http.MethodGet, "/v1/namespace/analytics$sales/table/list", "", http.StatusOK))
	if len(afterDrop.Tables) != 0 {
		t.Fatalf("deregistered table still listed: %v", afterDrop.Tables)
	}
	// Deregistering preserves the data. The catalog entry is the dataset
	// directory, so dropping it would take the dataset with it.
	if h.filer.Get(s3tables.GetNamespacePath("analytics", "sales"), "orders") == nil {
		t.Fatal("deregister deleted the dataset directory")
	}

	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/register",
		`{"location":"s3://analytics/sales/orders"}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/exists", `{}`, http.StatusOK)

	// Dropping is the operation that does remove the data.
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/drop", `{}`, http.StatusOK)
	if h.filer.Get(s3tables.GetNamespacePath("analytics", "sales"), "orders") != nil {
		t.Fatal("drop left the dataset directory behind")
	}
}

// Repointing a registered name at another dataset (Overwrite) would move its
// root: the dataset it named would be left to no catalog record, and the next
// table placed there could take it. The catalog refuses the move (400) and keeps
// the old dataset where it is; an Overwrite at the table's own location works.
func TestRegisterOverwriteKeepsTheOldDataset(t *testing.T) {
	h := newTestHarness(t)
	h.createBucket(t, "analytics", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{}`, http.StatusOK)
	declared := decode[DeclareTableResponse](t,
		h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/declare", `{}`, http.StatusOK))
	current := decode[DeclareTableResponse](t,
		h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$current/declare", `{}`, http.StatusOK))

	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/register",
		`{"location":"`+current.Location+`","mode":"Overwrite"}`, http.StatusBadRequest)
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/register",
		`{"location":"s3://analytics/sales/archive","mode":"Overwrite"}`, http.StatusBadRequest)

	described := decode[DescribeTableResponse](t,
		h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/describe", `{}`, http.StatusOK))
	if described.Location != declared.Location {
		t.Fatalf("location after a refused repoint = %q, want %q", described.Location, declared.Location)
	}
	if h.filer.Get(s3tables.GetNamespacePath("analytics", "sales"), "orders") == nil {
		t.Fatal("a refused repoint deleted the dataset the name holds")
	}
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/register",
		`{"location":"`+declared.Location+`","mode":"Overwrite"}`, http.StatusOK)
}

// A namespace or a bucket named metadata puts /metadata/ into every dataset
// location below it, and the location is still the dataset's root: a table
// there cannot be repointed at, or registered on, a sibling's dataset or the
// namespace directory, and its markers are kept beside its own dataset.
func TestLocationUnderANameOfMetadata(t *testing.T) {
	for _, tc := range []struct{ bucket, ns string }{{"analytics", "metadata"}, {"metadata", "sales"}} {
		t.Run(tc.bucket+"/"+tc.ns, func(t *testing.T) {
			h := newTestHarness(t)
			h.createBucket(t, tc.bucket, s3tables.FormatLance)
			h.mustDo(t, http.MethodPost, "/v1/namespace/"+tc.bucket+"$"+tc.ns+"/create", `{}`, http.StatusOK)
			table := "/v1/table/" + tc.bucket + "$" + tc.ns + "$"
			nsLocation := "s3://" + tc.bucket + "/" + tc.ns

			addVersions(h, s3tables.GetNamespacePath(tc.bucket, tc.ns))
			h.mustDo(t, http.MethodPost, table+"other/register", `{"location":"`+nsLocation+`///"}`, http.StatusBadRequest)

			addVersions(h, declareLanceTable(t, h, tc.bucket+"$"+tc.ns+"$payroll"))
			declareLanceTable(t, h, tc.bucket+"$"+tc.ns+"$mine")
			for _, location := range []string{nsLocation + "/payroll", nsLocation + "///"} {
				h.mustDo(t, http.MethodPost, table+"mine/register", `{"location":"`+location+`","mode":"Overwrite"}`, http.StatusBadRequest)
			}
			h.mustDo(t, http.MethodPost, table+"other/register", `{"location":"`+nsLocation+`/payroll"}`, http.StatusConflict)

			h.mustDo(t, http.MethodPost, table+"mine/deregister", `{}`, http.StatusOK)
			h.mustDo(t, http.MethodPost, table+"payroll/describe", `{}`, http.StatusOK)

			// the dataset stays claimed by its table after the table is renamed
			h.mustDo(t, http.MethodPost, table+"payroll/rename", `{"new_table_name":"salaries"}`, http.StatusOK)
			h.mustDo(t, http.MethodPost, table+"other/register", `{"location":"`+nsLocation+`/payroll"}`, http.StatusConflict)
		})
	}
}

// A required list field answers empty rather than null, which a generated
// client may decode differently.
func TestListAllTablesIsNeverNull(t *testing.T) {
	h := newTestHarness(t)
	h.createBucket(t, "analytics", s3tables.FormatLance)

	body := h.mustDo(t, http.MethodGet, "/v1/table", "", http.StatusOK).Body.String()
	if strings.Contains(body, `"tables":null`) {
		t.Fatalf("ListAllTables returned null for a required field: %s", body)
	}
}

func TestNamespaceListing(t *testing.T) {
	h := newTestHarness(t)
	h.createBucket(t, "analytics", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$finance/create", `{}`, http.StatusOK)

	roots := decode[ListNamespacesResponse](t,
		h.mustDo(t, http.MethodGet, "/v1/namespace/$/list", "", http.StatusOK))
	if len(roots.Namespaces) != 1 || roots.Namespaces[0] != "analytics" {
		t.Fatalf("root listing = %v, want the table buckets", roots.Namespaces)
	}

	children := decode[ListNamespacesResponse](t,
		h.mustDo(t, http.MethodGet, "/v1/namespace/analytics/list", "", http.StatusOK))
	if len(children.Namespaces) != 2 {
		t.Fatalf("bucket listing = %v, want two namespaces", children.Namespaces)
	}

	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/exists", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$nope/exists", `{}`, http.StatusNotFound)

	// Fail mode reports a missing namespace as 400 on this operation, which is
	// what the spec asks for; Skip reports success.
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$nope/drop", `{}`, http.StatusBadRequest)
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$nope/drop", `{"mode":"Skip"}`, http.StatusNoContent)
}

// Storage flattens a namespace's parts, so creating a$b without a would leave
// an intermediate that listing derives from the name and describe denies
// exists. The spec asks for NamespaceNotFound, which keeps them consistent.
func TestCreateNamespaceRequiresItsParent(t *testing.T) {
	h := newTestHarness(t)
	h.createBucket(t, "analytics", s3tables.FormatLance)

	recorder := h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$missing$child/create", `{}`, http.StatusNotFound)
	if got := decode[errorResponse](t, recorder); got.Code != codeNamespaceNotFound {
		t.Fatalf("error code = %d, want %d", got.Code, codeNamespaceNotFound)
	}

	// With the parent in place the child is fine, and both are then listed and
	// describable.
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$parent/create", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$parent$child/create", `{}`, http.StatusOK)

	listed := decode[ListNamespacesResponse](t,
		h.mustDo(t, http.MethodGet, "/v1/namespace/analytics/list", "", http.StatusOK))
	for _, name := range listed.Namespaces {
		path := "/v1/namespace/analytics$" + name
		h.mustDo(t, http.MethodPost, path+"/exists", `{}`, http.StatusOK)
	}
}

func TestCreateNamespaceModes(t *testing.T) {
	h := newTestHarness(t)
	h.createBucket(t, "analytics", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{}`, http.StatusOK)

	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{}`, http.StatusConflict)
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{"mode":"ExistOk"}`, http.StatusOK)
	// snake_case is the other spelling the spec accepts.
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{"mode":"exist_ok"}`, http.StatusOK)

	h.mustDo(t, http.MethodPost, "/v1/namespace/$/create", `{}`, http.StatusBadRequest)
}

// A Lance client must never resolve an Iceberg table's location, or it would
// write a dataset over a table another engine owns.
func TestIcebergTablesAreInvisible(t *testing.T) {
	h := newTestHarness(t)
	// Undeclared, because a bucket that declares one format cannot hold the
	// other - and mixing is exactly what this test needs to prove is hidden.
	h.createBucket(t, "analytics", "")
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$vectors/declare", `{}`, http.StatusOK)

	manager := h.admin
	var created s3tables.CreateTableResponse
	err := manager.Execute(s3tables.WithCatalogAssignedLocation(t.Context()), s3tables.NewManagerClient(h.filer.Client), "CreateTable", &s3tables.CreateTableRequest{
		TableBucketARN:   h.bucketARN(t, "analytics"),
		Namespace:        []string{"sales"},
		Name:             "ledger",
		Format:           s3tables.FormatIceberg,
		MetadataLocation: "s3://analytics/sales/ledger/metadata/v1.metadata.json",
	}, &created, "")
	if err != nil {
		t.Fatalf("create iceberg table: %v", err)
	}

	listed := decode[ListTablesResponse](t,
		h.mustDo(t, http.MethodGet, "/v1/namespace/analytics$sales/table/list", "", http.StatusOK))
	if len(listed.Tables) != 1 || listed.Tables[0] != "analytics$sales$vectors" {
		t.Fatalf("listing = %v, want only the lance table", listed.Tables)
	}

	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$ledger/describe", `{}`, http.StatusNotFound)
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$ledger/exists", `{}`, http.StatusNotFound)

	// Declaring over the Iceberg table must not quietly succeed and hand the
	// Lance client a directory another format owns.
	recorder := h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$ledger/declare", `{}`, http.StatusConflict)
	if got := decode[errorResponse](t, recorder); got.Code != codeTableAlreadyExists {
		t.Fatalf("error code = %d, want %d", got.Code, codeTableAlreadyExists)
	}
}

// The route and the body naming different objects is a bad request, not a silent
// preference for one of them.
func TestRouteAndBodyMustAgree(t *testing.T) {
	h := newTestHarness(t)
	h.createBucket(t, "analytics", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{}`, http.StatusOK)

	recorder := h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/declare",
		`{"id":["analytics","sales","other"]}`, http.StatusBadRequest)
	if got := decode[errorResponse](t, recorder); got.Code != codeInvalidInput {
		t.Fatalf("error code = %d, want %d", got.Code, codeInvalidInput)
	}
}

// A client-supplied location must resolve inside its own bucket. Without this,
// a "../"-laden or cross-bucket location escapes when the marker path is joined
// under /buckets, letting the request reach another tenant's namespace, or
// outside /buckets entirely, and auto-create the parent directories on the way.
func TestLocationOutsideBucketIsRejected(t *testing.T) {
	cases := []struct {
		name     string
		location string
	}{
		{"another bucket", "s3://victim/secret"},
		{"traversal into another bucket", "s3://analytics/../victim/secret"},
		{"traversal above the buckets root", "s3://analytics/../../etc/cron.d"},
		{"not an s3 uri", "../../etc/cron.d"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := datasetDir(tc.location)
			body := `{"location":"` + tc.location + `"}`

			// declare writes .lance-reserved at the location: rejection must leave
			// nothing behind at the escaped directory.
			t.Run("declare", func(t *testing.T) {
				h := newTestHarness(t)
				h.createBucket(t, "analytics", s3tables.FormatLance)
				h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{}`, http.StatusOK)

				recorder := h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/declare", body, http.StatusBadRequest)
				if got := decode[errorResponse](t, recorder); got.Code != codeInvalidInput {
					t.Fatalf("error code = %d, want %d", got.Code, codeInvalidInput)
				}
				if dir != "" && h.filer.Get(dir, reservedMarker) != nil {
					t.Fatalf("declare wrote %s into %s despite rejection", reservedMarker, dir)
				}
			})

			// register removes .lance-deregistered at the location: rejection must
			// leave a victim's marker in place rather than un-hiding their table.
			t.Run("register", func(t *testing.T) {
				h := newTestHarness(t)
				h.createBucket(t, "analytics", s3tables.FormatLance)
				h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{}`, http.StatusOK)
				if dir != "" {
					h.filer.PutFile(dir, deregisteredMarker, time.Unix(1, 0))
				}

				recorder := h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/register", body, http.StatusBadRequest)
				if got := decode[errorResponse](t, recorder); got.Code != codeInvalidInput {
					t.Fatalf("error code = %d, want %d", got.Code, codeInvalidInput)
				}
				if dir != "" && h.filer.Get(dir, deregisteredMarker) == nil {
					t.Fatalf("register removed %s from %s despite rejection", deregisteredMarker, dir)
				}
			})
		})
	}
}

// The data plane needs Lance format support that does not exist in Go, so it
// answers with the spec's own Unsupported code rather than a bare 404.
func TestDataPlaneIsUnsupported(t *testing.T) {
	h := newTestHarness(t)
	recorder := h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/query", `{}`, http.StatusNotImplemented)
	if got := decode[errorResponse](t, recorder); got.Code != codeUnsupported {
		t.Fatalf("error code = %d, want %d", got.Code, codeUnsupported)
	}
}

// createOnlyAuthenticator signs in an identity that may create and read tables
// but not update them; noRead also takes away reading.
type createOnlyAuthenticator struct{ noRead bool }

func (a createOnlyAuthenticator) AuthenticateRequest(*http.Request) (string, interface{}, s3err.ErrorCode) {
	actions := []string{"s3tables:CreateTable", "s3tables:GetTable"}
	if a.noRead {
		actions = actions[:1]
	}
	return "creator", &struct {
		Name    string
		Actions []string
	}{Name: "creator", Actions: actions}, s3err.ErrNone
}

func (createOnlyAuthenticator) DefaultAllow() bool { return false }

func (createOnlyAuthenticator) AuthEnabled() bool { return true }

// The right to create a name is the write evidence for a table the declare
// creates, but not for one it only finds.
func TestDeclareVendsWriteOnlyForATableItCreates(t *testing.T) {
	h := newTestHarness(t)
	h.createBucket(t, "lnc", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/lnc$ns/create", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$theirs/declare", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$theirs/deregister", `{}`, http.StatusOK)

	server := NewServer(s3tables.NewManagerClient(h.filer.Client), createOnlyAuthenticator{})
	server.SetCredentialVendor(recordingVendor{})
	router := mux.NewRouter().SkipClean(true)
	server.RegisterRoutes(router)
	creator := &testHarness{router: router, filer: h.filer, admin: h.admin, server: server}

	for _, tc := range []struct{ name, want string }{
		{"theirs", "read-only"},
		{"mine", "read-write"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := creator.vendedKey(t, "/v1/table/lnc$ns$"+tc.name+"/declare", ""); got != tc.want {
				t.Errorf("vended %q, want %q", got, tc.want)
			}
		})
	}
	if h.filer.Get("/buckets/lnc/ns/theirs", deregisteredMarker) == nil {
		t.Error("a declare that may not write the table brought it back")
	}
}

// Deregistering hides a table and registering over one brings it back, so
// both change its catalog state and need UpdateTable, not just GetTable.
func TestDeregisterAndReregisterNeedUpdateTable(t *testing.T) {
	h := newTestHarness(t)
	h.createBucket(t, "lnc", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/lnc$ns/create", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$theirs/declare", `{}`, http.StatusOK)

	server := NewServer(s3tables.NewManagerClient(h.filer.Client), createOnlyAuthenticator{})
	router := mux.NewRouter().SkipClean(true)
	server.RegisterRoutes(router)
	reader := &testHarness{router: router, filer: h.filer, admin: h.admin, server: server}

	reader.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$theirs/describe", `{}`, http.StatusOK)
	reader.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$theirs/deregister", `{}`, http.StatusForbidden)
	if h.filer.Get("/buckets/lnc/ns/theirs", deregisteredMarker) != nil {
		t.Fatal("a refused deregister left its marker")
	}

	h.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$theirs/deregister", `{}`, http.StatusOK)
	reader.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$theirs/register", `{"location":"s3://lnc/ns/theirs"}`, http.StatusForbidden)
	if h.filer.Get("/buckets/lnc/ns/theirs", deregisteredMarker) == nil {
		t.Fatal("a refused register brought the table back")
	}

	// Without GetTable the table looks absent; CreateTable of a name that exists
	// answers 409 to a caller who may not read it (it returns nothing about the
	// table), so the register stops there and the table stays deregistered.
	blindServer := NewServer(s3tables.NewManagerClient(h.filer.Client), createOnlyAuthenticator{noRead: true})
	blindServer.SetCredentialVendor(recordingVendor{})
	blindRouter := mux.NewRouter().SkipClean(true)
	blindServer.RegisterRoutes(blindRouter)
	blind := &testHarness{router: blindRouter, filer: h.filer, admin: h.admin, server: blindServer}

	blind.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$theirs/register", `{"location":"s3://lnc/ns/theirs"}`, http.StatusConflict)
	// a declare that finds an unreadable table vends nothing: 409, no credentials
	blind.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$theirs/declare", `{}`, http.StatusConflict)
	if h.filer.Get("/buckets/lnc/ns/theirs", deregisteredMarker) == nil {
		t.Fatal("a caller without GetTable brought the table back")
	}
}

// An in-process describe for a trusted caller resolves the table without the
// caller's catalog grants, and still refuses a deregistered one.
func TestDescribeTableInternalIgnoresCatalogGrants(t *testing.T) {
	h := newTestHarness(t)
	h.createBucket(t, "lnc", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/lnc$ns/create", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$t/declare", `{}`, http.StatusOK)

	server := NewServer(s3tables.NewManagerClient(h.filer.Client), createOnlyAuthenticator{})
	server.SetS3Endpoint("http://127.0.0.1:8333")
	anonymous := httptest.NewRequest(http.MethodPost, "/", nil)
	anonymous = anonymous.WithContext(s3_constants.SetIdentityNameInContext(anonymous.Context(), "stranger"))
	if _, _, err := server.DescribeTable(anonymous, []string{"lnc", "ns", "t"}); err == nil {
		t.Fatal("DescribeTable without grants resolved the table")
	}
	location, options, err := server.DescribeTableInternal(anonymous, []string{"lnc", "ns", "t"})
	if err != nil {
		t.Fatalf("DescribeTableInternal: %v", err)
	}
	if location != "s3://lnc/ns/t" || options["aws_endpoint"] != "http://127.0.0.1:8333" {
		t.Fatalf("resolved %q %v", location, options)
	}

	h.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$t/deregister", `{}`, http.StatusOK)
	_, _, err = server.DescribeTableInternal(anonymous, []string{"lnc", "ns", "t"})
	var apiErr *s3tables.S3TablesError
	if !errors.As(err, &apiErr) || apiErr.Type != s3tables.ErrCodeNoSuchTable {
		t.Fatalf("a deregistered table resolved: %v, want %s", err, s3tables.ErrCodeNoSuchTable)
	}
}

// An internal describe resolves the location without vending, so a vend the
// trust policy would refuse does not fail it.
func TestDescribeTableInternalVendsNothing(t *testing.T) {
	h := newTestHarness(t)
	h.seedVectorIndex(t, "vec", s3tables.FormatLance)
	h.createBucket(t, "lnc", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/lnc$ns/create", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$t/declare", `{}`, http.StatusOK)

	server := NewServer(s3tables.NewManagerClient(h.filer.Client), createOnlyAuthenticator{})
	server.SetCredentialVendor(refusingVendor{})
	stranger := httptest.NewRequest(http.MethodPost, "/", nil)
	stranger = stranger.WithContext(s3_constants.SetIdentityNameInContext(stranger.Context(), "stranger"))
	for _, id := range [][]string{{"vec", "vector", "idx"}, {"lnc", "ns", "t"}} {
		location, options, err := server.DescribeTableInternal(stranger, id)
		if err != nil {
			t.Fatalf("%v: %v", id, err)
		}
		if want := "s3://" + strings.Join(id, "/"); location != want {
			t.Errorf("%v: location %q, want %q", id, location, want)
		}
		if got, ok := options["aws_access_key_id"]; ok {
			t.Errorf("%v: vended %q", id, got)
		}
	}
}

// A declare whose vend is refused still answers for the table it declared,
// without credentials.
func TestDeclareAnswersWithoutCredentialsWhenTheVendIsRefused(t *testing.T) {
	h := newTestHarness(t)
	h.server.SetCredentialVendor(refusingVendor{})
	h.createBucket(t, "lnc", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/lnc$ns/create", `{}`, http.StatusOK)

	resp := decode[DeclareTableResponse](t,
		h.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$t/declare", `{"vend_credentials":true}`, http.StatusOK))
	if resp.Location != "s3://lnc/ns/t" || resp.StorageOptions["aws_endpoint"] != "http://127.0.0.1:8333" {
		t.Fatalf("declared %q %v", resp.Location, resp.StorageOptions)
	}
	if got, ok := resp.StorageOptions["aws_access_key_id"]; ok {
		t.Errorf("vended %q", got)
	}
	if h.filer.Get("/buckets/lnc/ns/t", reservedMarker) == nil {
		t.Error("the declare did not reserve the table")
	}
}

// A registered table whose location gets no credentials can still be described.
func TestDescribeAnswersWithoutCredentialsWhenNothingIsVended(t *testing.T) {
	h := newTestHarness(t)
	h.server.SetCredentialVendor(emptyVendor{})
	h.createBucket(t, "lnc", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/lnc$ns/create", `{}`, http.StatusOK)
	h.filer.Put("/buckets/lnc/ns", "events-${name}", nil)
	h.filer.Put("/buckets/lnc/ns/events-${name}", versionsDir, nil)
	h.filer.PutFile("/buckets/lnc/ns/events-${name}/"+versionsDir, "1.manifest", time.Now())
	h.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$t/register", `{"location":"s3://lnc/ns/events-${name}"}`, http.StatusOK)

	resp := decode[DescribeTableResponse](t,
		h.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$t/describe", `{"vend_credentials":true}`, http.StatusOK))
	if resp.Location != "s3://lnc/ns/events-${name}" || resp.StorageOptions["aws_endpoint"] != "http://127.0.0.1:8333" {
		t.Fatalf("described %q %v", resp.Location, resp.StorageOptions)
	}
	if got, ok := resp.StorageOptions["aws_access_key_id"]; ok {
		t.Errorf("vended %q", got)
	}
}

// A declare may restate the dataset's own name path; any other location is refused.
func TestDeclareTakesOnlyItsNamePath(t *testing.T) {
	h := newTestHarness(t)
	h.createBucket(t, "analytics", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$other/declare", `{"location":"s3://analytics/sales/elsewhere"}`, http.StatusBadRequest)
	declared := decode[DeclareTableResponse](t,
		h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/declare", `{"location":"s3://analytics/sales/orders/"}`, http.StatusOK))
	if declared.Location != "s3://analytics/sales/orders" {
		t.Fatalf("declared location = %q", declared.Location)
	}
}

// actionsAuthenticator authenticates every request as name, holding actions.
type actionsAuthenticator struct {
	name    string
	actions []string
}

func (a actionsAuthenticator) AuthenticateRequest(*http.Request) (string, interface{}, s3err.ErrorCode) {
	return a.name, &struct {
		Name    string
		Actions []string
	}{Name: a.name, Actions: a.actions}, s3err.ErrNone
}

func (actionsAuthenticator) DefaultAllow() bool { return false }

func (actionsAuthenticator) AuthEnabled() bool { return true }

// A register points a name at a dataset that exists: a location holding no
// Lance dataset (nothing there, or a dropped table's root, which its drop
// emptied) is refused, so a register never claims a location in the
// catalog's stead; a location holding one (_versions/) registers.
func TestRegisterNeedsALanceDataset(t *testing.T) {
	h := newTestHarness(t)
	h.createBucket(t, "analytics", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{}`, http.StatusOK)

	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$empty/register", `{"location":"s3://analytics/sales/a"}`, http.StatusBadRequest)
	// a caller who may not create there learns nothing about the location
	server := NewServer(s3tables.NewManagerClient(h.filer.Client), actionsAuthenticator{name: "nobody", actions: []string{"s3tables:GetTable"}})
	router := mux.NewRouter().SkipClean(true)
	server.RegisterRoutes(router)
	nobody := &testHarness{router: router, filer: h.filer, admin: h.admin, server: server}
	if r := nobody.do(t, http.MethodPost, "/v1/table/analytics$sales$empty/register", `{"location":"s3://analytics/sales/a"}`); r.Code != http.StatusForbidden {
		t.Errorf("register by a caller who may not create: %d (%s), want 403", r.Code, r.Body.String())
	}

	declared := decode[DeclareTableResponse](t,
		h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/declare", `{}`, http.StatusOK))
	dir := "/buckets/" + strings.TrimPrefix(declared.Location, "s3://")
	if h.filer.Get(path.Dir(dir), path.Base(dir)) == nil { // a declare at the name path made it already
		h.filer.Put(path.Dir(dir), path.Base(dir), nil)
	}
	h.filer.Put(dir, versionsDir, nil)
	h.filer.PutFile(dir+"/"+versionsDir, "1.manifest", time.Now())
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/drop", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$dropped/register", `{"location":"`+declared.Location+`"}`, http.StatusBadRequest)

	// a location in another namespace is refused alike whether a dataset is
	// there or not: the register is no probe of other namespaces
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$secret/create", `{}`, http.StatusOK)
	h.filer.Put("/buckets/analytics/secret", "ledger", nil)
	h.filer.Put("/buckets/analytics/secret/ledger", versionsDir, nil)
	h.filer.PutFile("/buckets/analytics/secret/ledger/"+versionsDir, "1.manifest", time.Now())
	existing := h.do(t, http.MethodPost, "/v1/table/analytics$sales$probe/register", `{"location":"s3://analytics/secret/ledger"}`)
	absent := h.do(t, http.MethodPost, "/v1/table/analytics$sales$probe/register", `{"location":"s3://analytics/secret/nothing"}`)
	if existing.Code < 400 || existing.Code != absent.Code || existing.Body.String() != absent.Body.String() {
		t.Errorf("register at another namespace's dataset: %d %s; at an absent path there: %d %s; want one refusal",
			existing.Code, existing.Body.String(), absent.Code, absent.Body.String())
	}

	// a file named _versions is no dataset
	h.filer.Put("/buckets/analytics/sales", "flat", nil)
	h.filer.PutFile("/buckets/analytics/sales/flat", versionsDir, time.Now())
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$flat/register", `{"location":"s3://analytics/sales/flat"}`, http.StatusBadRequest)

	// positive control: a dataset written there registers
	h.filer.Put("/buckets/analytics/sales", "imported", nil)
	h.filer.Put("/buckets/analytics/sales/imported", versionsDir, nil)
	h.filer.PutFile("/buckets/analytics/sales/imported/"+versionsDir, "1.manifest", time.Now())
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$imported/register", `{"location":"s3://analytics/sales/imported"}`, http.StatusOK)
}

// A register of a name that already has a record answers for that record,
// whatever the location it names holds.
func TestRegisterOfAnExistingName(t *testing.T) {
	h := newTestHarness(t)
	h.createBucket(t, "analytics", "")
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{}`, http.StatusOK)
	if err := h.admin.Execute(s3tables.WithCatalogAssignedLocation(t.Context()), s3tables.NewManagerClient(h.filer.Client), "CreateTable", &s3tables.CreateTableRequest{
		TableBucketARN:   h.bucketARN(t, "analytics"),
		Namespace:        []string{"sales"},
		Name:             "ledger",
		Format:           s3tables.FormatIceberg,
		MetadataLocation: "s3://analytics/sales/ledger/metadata/v1.metadata.json",
	}, &s3tables.CreateTableResponse{}, ""); err != nil {
		t.Fatalf("create iceberg table: %v", err)
	}
	declared := decode[DeclareTableResponse](t,
		h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/declare", `{}`, http.StatusOK))

	t.Run("another format", func(t *testing.T) {
		recorder := h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$ledger/register", `{"location":"s3://analytics/sales/nothing"}`, http.StatusConflict)
		if got := decode[errorResponse](t, recorder); got.Code != codeTableAlreadyExists {
			t.Fatalf("error code = %d, want %d", got.Code, codeTableAlreadyExists)
		}
	})
	t.Run("a caller who may only create", func(t *testing.T) {
		server := NewServer(s3tables.NewManagerClient(h.filer.Client), actionsAuthenticator{name: "creator", actions: []string{"s3tables:CreateTable"}})
		router := mux.NewRouter().SkipClean(true)
		server.RegisterRoutes(router)
		creator := &testHarness{router: router, filer: h.filer, admin: h.admin, server: server}
		for _, location := range []string{"s3://analytics/sales/ledger", "s3://analytics/sales/nothing", declared.Location} {
			recorder := creator.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/register", `{"location":"`+location+`"}`, http.StatusConflict)
			if got := decode[errorResponse](t, recorder); got.Code != codeTableAlreadyExists {
				t.Fatalf("%s: error code = %d, want %d", location, got.Code, codeTableAlreadyExists)
			}
		}
	})
}

// renameRefused asserts a rename is refused with the given status, error code
// and message, and that the table it named is still where it was.
func (h *testHarness) renameRefused(t *testing.T, table, body string, status, code int, message string) {
	t.Helper()
	before := h.mustDo(t, http.MethodPost, "/v1/table/"+table+"/describe", `{}`, http.StatusOK).Body.String()
	got := decode[errorResponse](t, h.mustDo(t, http.MethodPost, "/v1/table/"+table+"/rename", body, status))
	if got.Code != code || !strings.Contains(got.Error, message) {
		t.Fatalf("rename %s with %s = code %d %q, want code %d containing %q", table, body, got.Code, got.Error, code, message)
	}
	after := h.mustDo(t, http.MethodPost, "/v1/table/"+table+"/describe", `{}`, http.StatusOK).Body.String()
	if after != before {
		t.Fatalf("a refused rename changed %s: %s, was %s", table, after, before)
	}
}

// A rename names its destination the way the Lance Namespace spec does:
// new_table_name, plus new_namespace_id when the table also moves. It is what
// every spec client sends, Spark's ALTER TABLE ... RENAME TO among them.
func TestRenameTableFollowsTheSpec(t *testing.T) {
	h := newTestHarness(t)
	h.createBucket(t, "analytics", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$archive/create", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/declare", `{}`, http.StatusOK)
	location := decode[DescribeTableResponse](t,
		h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/describe", `{}`, http.StatusOK)).Location

	// Without new_namespace_id the table stays in its namespace.
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/rename",
		`{"new_table_name":"orders_v2"}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/exists", `{}`, http.StatusNotFound)
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders_v2/exists", `{}`, http.StatusOK)

	// new_namespace_id is named from the root, so the bucket leads it.
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders_v2/rename",
		`{"new_table_name":"orders_2024","new_namespace_id":["analytics","archive"]}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders_v2/exists", `{}`, http.StatusNotFound)
	moved := decode[DescribeTableResponse](t,
		h.mustDo(t, http.MethodPost, "/v1/table/analytics$archive$orders_2024/describe", `{}`, http.StatusOK))

	// Only the catalog entry moves; the dataset stays where it was written.
	if moved.Location != location {
		t.Fatalf("renamed table's location = %q, want %q", moved.Location, location)
	}

	for _, tc := range []struct{ name, body, message string }{
		{"no destination", `{}`, "new_table_name is required"},
		{"another bucket", `{"new_table_name":"x","new_namespace_id":["elsewhere","sales"]}`, "a table cannot move between table buckets"},
		{"a bucket with no namespace", `{"new_table_name":"x","new_namespace_id":["analytics"]}`, "rename destination: table identifier needs a bucket, a namespace and a name"},
		// [] is given, so it is not "stay put": it names the root, where no table lives.
		{"the root namespace", `{"new_table_name":"x","new_namespace_id":[]}`, "rename destination: table identifier needs a bucket, a namespace and a name"},
		// new_id is not in the spec, and no longer read.
		{"new_id", `{"new_id":["analytics","archive","x"]}`, "new_table_name is required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.renameRefused(t, "analytics$archive$orders_2024", tc.body, http.StatusBadRequest, codeInvalidInput, tc.message)
		})
	}
}

// The refusals a rename had before it followed the spec, kept as they were.
func TestRenameTableRefusals(t *testing.T) {
	h := newTestHarness(t)
	// Undeclared, so the bucket can hold an Iceberg table next to Lance ones.
	h.createBucket(t, "analytics", "")
	h.mustDo(t, http.MethodPost, "/v1/namespace/analytics$sales/create", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$orders/declare", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$taken/declare", `{}`, http.StatusOK)
	var created s3tables.CreateTableResponse
	err := h.admin.Execute(s3tables.WithCatalogAssignedLocation(t.Context()), s3tables.NewManagerClient(h.filer.Client), "CreateTable", &s3tables.CreateTableRequest{
		TableBucketARN:   h.bucketARN(t, "analytics"),
		Namespace:        []string{"sales"},
		Name:             "ledger",
		Format:           s3tables.FormatIceberg,
		MetadataLocation: "s3://analytics/sales/ledger/metadata/v1.metadata.json",
	}, &created, "")
	if err != nil {
		t.Fatalf("create iceberg table: %v", err)
	}

	t.Run("a missing table", func(t *testing.T) {
		got := decode[errorResponse](t, h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$nope/rename",
			`{"new_table_name":"x"}`, http.StatusNotFound))
		if got.Code != codeTableNotFound {
			t.Fatalf("error code = %d, want %d", got.Code, codeTableNotFound)
		}
	})
	t.Run("onto a taken name", func(t *testing.T) {
		h.renameRefused(t, "analytics$sales$orders", `{"new_table_name":"taken"}`,
			http.StatusConflict, codeTableAlreadyExists, "already exists")
		h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$taken/exists", `{}`, http.StatusOK)
	})
	t.Run("an iceberg table", func(t *testing.T) {
		got := decode[errorResponse](t, h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales$ledger/rename",
			`{"new_table_name":"y"}`, http.StatusNotFound))
		if got.Code != codeTableNotFound {
			t.Fatalf("error code = %d, want %d", got.Code, codeTableNotFound)
		}
		var loaded s3tables.GetTableResponse
		if err := h.admin.Execute(t.Context(), s3tables.NewManagerClient(h.filer.Client), "GetTable", &s3tables.GetTableRequest{
			TableBucketARN: h.bucketARN(t, "analytics"), Namespace: []string{"sales"}, Name: "ledger",
		}, &loaded, ""); err != nil {
			t.Fatalf("the iceberg table is gone after a refused rename: %v", err)
		}
	})
	t.Run("a body naming another table", func(t *testing.T) {
		h.renameRefused(t, "analytics$sales$orders", `{"id":["analytics","sales","other"],"new_table_name":"z"}`,
			http.StatusBadRequest, codeInvalidInput, "does not match")
	})
	t.Run("a route naming no table", func(t *testing.T) {
		got := decode[errorResponse](t, h.mustDo(t, http.MethodPost, "/v1/table/analytics$sales/rename",
			`{"new_table_name":"x"}`, http.StatusBadRequest))
		if got.Code != codeInvalidInput {
			t.Fatalf("error code = %d, want %d", got.Code, codeInvalidInput)
		}
	})
}
