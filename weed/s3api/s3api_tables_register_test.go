package s3api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/credentials"
	v4 "github.com/aws/aws-sdk-go/aws/signer/v4"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/lance"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

const (
	registerTestLanceBucket = "lance-files"
	registerTestMetadata    = `{"format-version":2,"table-uuid":"5d5f9ba2-6a1f-4d2c-9a86-3f0b6e0f5f11","location":"s3://` + rowsTestBucket + `/ns/files",` +
		`"last-sequence-number":0,"last-updated-ms":1700000000000,"last-column-id":1,"current-schema-id":0,` +
		`"schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"int"}]}],` +
		`"default-spec-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"last-partition-id":999,` +
		`"default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}]}`
)

// startRegisterGateway is a gateway with files that no table has: an Iceberg
// table's in ns/files, and a Lance dataset in a bucket of its own.
func startRegisterGateway(t *testing.T) (s3a *S3ApiServer, tables, icebergCatalog, lanceCatalog *mux.Router, fs *s3tablestest.MemFiler) {
	t.Helper()
	s3a, tables, fs = newRowsTestServerOnFiler(t)
	manager := s3tables.NewManager()
	manager.SetTrusted(true)
	client := s3tables.NewManagerClient(fs.Client)
	var bucket s3tables.CreateTableBucketResponse
	require.NoError(t, manager.Execute(t.Context(), client, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: registerTestLanceBucket, Format: s3tables.FormatLance}, &bucket, "owner"))
	require.NoError(t, manager.Execute(t.Context(), client, "CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: bucket.ARN, Namespace: []string{"ns"}}, nil, "owner"))

	put := func(dir, name, content string) {
		_, err := fs.Client.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: dir, Entry: &filer_pb.Entry{
			Name: name, Content: []byte(content), Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(content)), Mtime: time.Now().Unix()},
		}})
		require.NoError(t, err)
	}
	for _, dir := range []struct{ parent, name string }{
		{"/buckets/" + rowsTestBucket + "/ns", "files"}, {"/buckets/" + rowsTestBucket + "/ns/files", "metadata"},
		{"/buckets/" + registerTestLanceBucket + "/ns", "files"}, {"/buckets/" + registerTestLanceBucket + "/ns/files", "_versions"},
	} {
		fs.Put(dir.parent, dir.name, nil)
	}
	put("/buckets/"+rowsTestBucket+"/ns/files/metadata", "v1.metadata.json", registerTestMetadata)
	put("/buckets/"+registerTestLanceBucket+"/ns/files/_versions", "1.manifest", "1")

	icebergCatalog, lanceCatalog = mux.NewRouter().SkipClean(true), mux.NewRouter().SkipClean(true)
	iceberg.NewServer(s3a, s3a).RegisterRoutes(icebergCatalog)
	lance.NewServer(s3a, s3a).RegisterRoutes(lanceCatalog)
	return s3a, tables, icebergCatalog, lanceCatalog, fs
}

// A table over files that are there already needs the permission to read them,
// next to the one to create the table.
func TestTableOverExistingFilesNeedsReadPermission(t *testing.T) {
	const (
		metadataLocation = "s3://" + rowsTestBucket + "/ns/files/metadata/v1.metadata.json"
		bucketARN        = "arn:aws:s3tables:us-east-1:000000000000:bucket/"
	)
	statement := func(effect, action, resource string) string {
		return `{"Effect":"` + effect + `","Action":"` + action + `","Resource":"` + resource + `"}`
	}
	create := statement("Allow", "s3tables:CreateTable", "*")
	callers := map[string]struct {
		statements string
		lance      int
		iceberg    int
	}{
		"no S3 permission":   {create, http.StatusForbidden, http.StatusForbidden},
		"may read the files": {create + "," + statement("Allow", "s3:GetObject", "arn:aws:s3:::*/ns/files/*"), http.StatusOK, http.StatusOK},
		"may read the metadata alone": {create + "," + statement("Allow", "s3:GetObject", "arn:aws:s3:::*/ns/files/metadata/*"),
			http.StatusForbidden, http.StatusForbidden},
		"may read the directory and the files by name": {create + "," + statement("Allow", "s3:GetObject", "arn:aws:s3:::*/ns/files/") + "," +
			statement("Allow", "s3:GetObject", "arn:aws:s3:::*/ns/files/metadata/*") + "," + statement("Allow", "s3:GetObject", "arn:aws:s3:::*/ns/files/_versions/*"),
			http.StatusForbidden, http.StatusForbidden},
		"may read all but the metadata": {create + "," + statement("Allow", "s3:GetObject", "*") + "," + statement("Deny", "s3:GetObject", "arn:aws:s3:::*/ns/files/metadata/*"),
			http.StatusOK, http.StatusForbidden},
		"may write the files":     {create + "," + statement("Allow", "s3:PutObject", "*"), http.StatusForbidden, http.StatusForbidden},
		"may read but not create": {statement("Allow", "s3:GetObject", "*"), http.StatusForbidden, http.StatusForbidden},
	}
	for name, tc := range callers {
		for operation, op := range map[string]struct {
			catalog, target, body string
			want                  int
		}{
			"Iceberg register": {"iceberg", "/v1/" + rowsTestBucket + "/namespaces/ns/register", `{"name":"mine","metadata-location":"` + metadataLocation + `"}`, tc.iceberg},
			"RegisterTable": {"tables", "S3Tables.RegisterTable",
				`{"tableBucketARN":"` + bucketARN + rowsTestBucket + `","namespace":["ns"],"name":"mine","metadataLocation":"` + metadataLocation + `"}`, tc.iceberg},
			"Lance register": {"lance", "/v1/table/" + registerTestLanceBucket + "$ns$mine/register", `{"location":"s3://` + registerTestLanceBucket + `/ns/files"}`, tc.lance},
			"Lance declare":  {"lance", "/v1/table/" + registerTestLanceBucket + "$ns$files/declare", `{}`, tc.lance},
			"CreateTable": {"tables", "S3Tables.CreateTable",
				`{"tableBucketARN":"` + bucketARN + registerTestLanceBucket + `","namespace":["ns"],"name":"files","format":"LANCE"}`, tc.lance},
		} {
			t.Run(name+"/"+operation, func(t *testing.T) {
				s3a, tables, icebergCatalog, lanceCatalog, fs := startRegisterGateway(t)
				require.NoError(t, s3a.iam.PutPolicy("limits", `{"Version":"2012-10-17","Statement":[`+tc.statements+`]}`))
				require.NoError(t, s3a.iam.UpsertIdentity(&iam_pb.Identity{
					Name: "caller", Credentials: []*iam_pb.Credential{{AccessKey: "caller", SecretKey: "caller-secret"}}, PolicyNames: []string{"limits"},
				}))
				router, target := map[string]*mux.Router{"tables": tables, "iceberg": icebergCatalog, "lance": lanceCatalog}[op.catalog], op.target
				if op.catalog == "tables" {
					target = "/"
				}
				r := httptest.NewRequest(http.MethodPost, "http://localhost:8333"+target, strings.NewReader(op.body))
				if op.catalog == "tables" {
					r.Header.Set("X-Amz-Target", op.target)
				}
				signRowsRequest(t, r, "caller", strings.NewReader(op.body))
				w := httptest.NewRecorder()
				router.ServeHTTP(w, r)
				require.Equal(t, op.want, w.Code, w.Body.String())
				if op.want != http.StatusOK {
					require.NotContains(t, w.Body.String(), "table-uuid")
					for _, entry := range []*filer_pb.Entry{
						fs.Get("/buckets/"+rowsTestBucket+"/ns", "mine"), fs.Get("/buckets/"+registerTestLanceBucket+"/ns", "mine"), fs.Get("/buckets/"+registerTestLanceBucket+"/ns", "files"),
					} {
						require.NotContains(t, entry.GetExtended(), s3tables.ExtendedKeyMetadata)
					}
				}
			})
		}
	}
}

// A Deny of the bucket policy on an object tag holds for the metadata file that
// a table is registered with.
func TestRegisterDecidesOnTheTagsOfTheMetadataFile(t *testing.T) {
	const metadataLocation = "s3://" + rowsTestBucket + "/ns/files/metadata/v1.metadata.json"
	for denied, want := range map[string]int{"secret": http.StatusForbidden, "other": http.StatusOK} {
		for operation, body := range map[string]string{
			"Iceberg register": `{"name":"mine","metadata-location":"` + metadataLocation + `"}`,
			"RegisterTable": `{"tableBucketARN":"arn:aws:s3tables:us-east-1:000000000000:bucket/` + rowsTestBucket +
				`","namespace":["ns"],"name":"mine","metadataLocation":"` + metadataLocation + `"}`,
		} {
			t.Run(denied+"/"+operation, func(t *testing.T) {
				s3a, tables, icebergCatalog, _, fs := startRegisterGateway(t)
				_, err := fs.Client.UpdateEntry(t.Context(), &filer_pb.UpdateEntryRequest{Directory: "/buckets/" + rowsTestBucket + "/ns/files/metadata", Entry: &filer_pb.Entry{
					Name: "v1.metadata.json", Content: []byte(registerTestMetadata), Extended: map[string][]byte{S3TAG_PREFIX + "class": []byte("secret")},
					Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(registerTestMetadata)), Mtime: time.Now().Unix()},
				}})
				require.NoError(t, err)
				s3a.policyEngine = NewBucketPolicyEngine()
				s3a.iam.policyEngine = s3a.policyEngine
				s3a.iam.objectEntryForPolicy = s3a.objectEntryForPolicy
				s3a.iam.primeBucketForIAM = func(bucket string) s3err.ErrorCode {
					_, code := s3a.getBucketConfig(bucket)
					return code
				}
				bucket := proto.Clone(fs.Get("/buckets", rowsTestBucket)).(*filer_pb.Entry)
				bucket.Extended[BUCKET_POLICY_METADATA_KEY] = []byte(`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::` + rowsTestBucket +
					`/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/class":"` + denied + `"}}}]}`)
				_, err = fs.Client.UpdateEntry(t.Context(), &filer_pb.UpdateEntryRequest{Directory: "/buckets", Entry: bucket})
				require.NoError(t, err)
				require.NoError(t, s3a.iam.PutPolicy("limits", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3tables:CreateTable","s3:GetObject"],"Resource":"*"}]}`))
				require.NoError(t, s3a.iam.UpsertIdentity(&iam_pb.Identity{
					Name: "caller", Credentials: []*iam_pb.Credential{{AccessKey: "caller", SecretKey: "caller-secret"}}, PolicyNames: []string{"limits"},
				}))

				router, target := icebergCatalog, "/v1/"+rowsTestBucket+"/namespaces/ns/register"
				if operation == "RegisterTable" {
					router, target = tables, "/"
				}
				r := httptest.NewRequest(http.MethodPost, "http://localhost:8333"+target, strings.NewReader(body))
				if router == tables {
					r.Header.Set("X-Amz-Target", "S3Tables.RegisterTable")
				}
				signRowsRequest(t, r, "caller", strings.NewReader(body))
				w := httptest.NewRecorder()
				router.ServeHTTP(w, r)
				require.Equal(t, want, w.Code, w.Body.String())
			})
		}
	}
}

// A Deny on RegisterTable holds for every way to register a table, and for
// nothing else.
func TestRegisterFollowsADenyOfRegisterTable(t *testing.T) {
	const arns = "arn:aws:s3tables:us-east-1:owner:bucket/"
	deny := func(bucket, resource string) string {
		return `{"Effect":"Deny","Principal":"*","Action":"s3tables:RegisterTable","Resource":"` + arns + bucket + resource + `"}`
	}
	for name, tc := range map[string]struct {
		identity string
		bucket   func(bucket string) string
		want     int
	}{
		"no Deny":                  {want: http.StatusOK},
		"attached policy":          {identity: `,{"Effect":"Deny","Action":"s3tables:RegisterTable","Resource":"*"}`, want: http.StatusForbidden},
		"bucket policy, bucket":    {bucket: func(bucket string) string { return deny(bucket, "") }, want: http.StatusForbidden},
		"bucket policy, table":     {bucket: func(bucket string) string { return deny(bucket, "/table/ns/mine") }, want: http.StatusForbidden},
		"bucket policy, another":   {bucket: func(bucket string) string { return deny(bucket, "/table/ns/other") }, want: http.StatusOK},
		"attached policy, another": {identity: `,{"Effect":"Deny","Action":"s3tables:RegisterTable","Resource":"` + arns + `other"}`, want: http.StatusOK},
	} {
		for operation, op := range map[string]struct {
			bucket, catalog, target, body string
			registers                     bool
		}{
			"Iceberg register": {rowsTestBucket, "iceberg", "/v1/" + rowsTestBucket + "/namespaces/ns/register",
				`{"name":"mine","metadata-location":"s3://` + rowsTestBucket + `/ns/files/metadata/v1.metadata.json"}`, true},
			"RegisterTable": {rowsTestBucket, "tables", "S3Tables.RegisterTable",
				`{"tableBucketARN":"` + arns + rowsTestBucket + `","namespace":["ns"],"name":"mine","metadataLocation":"s3://` + rowsTestBucket + `/ns/files/metadata/v1.metadata.json"}`, true},
			"Lance register": {registerTestLanceBucket, "lance", "/v1/table/" + registerTestLanceBucket + "$ns$mine/register", `{"location":"s3://` + registerTestLanceBucket + `/ns/files"}`, true},
			"CreateTable": {rowsTestBucket, "tables", "S3Tables.CreateTable",
				`{"tableBucketARN":"` + arns + rowsTestBucket + `","namespace":["ns"],"name":"mine","format":"ICEBERG"}`, false},
		} {
			t.Run(name+"/"+operation, func(t *testing.T) {
				s3a, tables, icebergCatalog, lanceCatalog, fs := startRegisterGateway(t)
				require.NoError(t, s3a.iam.PutPolicy("limits", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3tables:CreateTable","s3:GetObject"],"Resource":"*"}`+tc.identity+`]}`))
				require.NoError(t, s3a.iam.UpsertIdentity(&iam_pb.Identity{
					Name: "caller", Credentials: []*iam_pb.Credential{{AccessKey: "caller", SecretKey: "caller-secret"}}, PolicyNames: []string{"limits"},
				}))
				if tc.bucket != nil {
					manager := s3tables.NewManager()
					manager.SetTrusted(true)
					require.NoError(t, manager.Execute(t.Context(), s3tables.NewManagerClient(fs.Client), "PutTableBucketPolicy", &s3tables.PutTableBucketPolicyRequest{
						TableBucketARN: arns + op.bucket, ResourcePolicy: `{"Version":"2012-10-17","Statement":[` + tc.bucket(op.bucket) + `]}`,
					}, nil, "owner"))
				}
				router, target := map[string]*mux.Router{"tables": tables, "iceberg": icebergCatalog, "lance": lanceCatalog}[op.catalog], op.target
				if op.catalog == "tables" {
					target = "/"
				}
				r := httptest.NewRequest(http.MethodPost, "http://localhost:8333"+target, strings.NewReader(op.body))
				if op.catalog == "tables" {
					r.Header.Set("X-Amz-Target", op.target)
				}
				signRowsRequest(t, r, "caller", strings.NewReader(op.body))
				w := httptest.NewRecorder()
				router.ServeHTTP(w, r)
				want := tc.want
				if !op.registers {
					want = http.StatusOK
				}
				require.Equal(t, want, w.Code, w.Body.String())
				if want != http.StatusOK {
					require.NotContains(t, w.Body.String(), "table-uuid")
				}
			})
		}
	}
}

// A session policy that leaves RegisterTable out does not deny it.
func TestSessionRegistersUnlessDenied(t *testing.T) {
	const files = "s3://" + rowsTestBucket + "/ns/files/metadata/v1.metadata.json"
	const create = `{"Effect":"Allow","Action":["s3tables:CreateTable","s3:GetObject"],"Resource":"*"}`
	for statements, want := range map[string]int{
		create: http.StatusOK,
		create + `,{"Effect":"Deny","Action":"s3tables:RegisterTable","Resource":"*"}`: http.StatusForbidden,
	} {
		s3a, tables, _, _, fs := startRegisterGateway(t)
		tableManager := s3tables.NewManager()
		tableManager.SetTrusted(true)
		require.NoError(t, tableManager.Execute(t.Context(), s3tables.NewManagerClient(fs.Client), "PutTableBucketPolicy", &s3tables.PutTableBucketPolicyRequest{
			TableBucketARN: "arn:aws:s3tables:us-east-1:owner:bucket/" + rowsTestBucket,
			ResourcePolicy: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:CreateTable","Resource":"*"}]}`,
		}, nil, "owner"))
		manager := newTestSTSIntegrationManager(t)
		require.NoError(t, manager.CreatePolicy(t.Context(), "", "all", &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
			Effect: "Allow", Action: []string{"s3:*", "s3tables:*"}, Resource: []string{"*"},
		}}}))
		require.NoError(t, manager.CreateRole(t.Context(), "", "engineer", &integration.RoleDefinition{RoleName: "engineer", AttachedPolicies: []string{"all"}}))
		s3a.iam.SetIAMIntegration(NewS3IAMIntegration(manager, ""))
		session, _, err := NewSTSHandlers(manager.GetSTSService(), s3a.iam).prepareSTSCredentials(t.Context(),
			"arn:aws:iam::"+defaultAccountID+":role/engineer", "", "job", nil, `{"Version":"2012-10-17","Statement":[`+statements+`]}`, nil)
		require.NoError(t, err)
		body := `{"tableBucketARN":"arn:aws:s3tables:us-east-1:owner:bucket/` + rowsTestBucket + `","namespace":["ns"],"name":"mine","metadataLocation":"` + files + `"}`
		r := httptest.NewRequest(http.MethodPost, "http://localhost:8333/", strings.NewReader(body))
		r.Header.Set("X-Amz-Target", "S3Tables.RegisterTable")
		_, err = v4.NewSigner(credentials.NewStaticCredentials(session.AccessKeyId, session.SecretAccessKey, session.SessionToken)).Sign(r, strings.NewReader(body), "s3tables", rowsTestRegion, time.Now())
		require.NoError(t, err)
		w := httptest.NewRecorder()
		tables.ServeHTTP(w, r)
		require.Equal(t, want, w.Code, w.Body.String())
	}
}

// A new Lance table needs no S3 permission where no files are.
func TestDeclareWithoutFilesNeedsNoReadPermission(t *testing.T) {
	s3a, _, _, lanceCatalog, _ := startRegisterGateway(t)
	addRowsIdentity(s3a, "caller", "s3tables:CreateTable")
	r := httptest.NewRequest(http.MethodPost, "http://localhost:8333/v1/table/"+registerTestLanceBucket+"$ns$new/declare", strings.NewReader(`{}`))
	signRowsRequest(t, r, "caller", strings.NewReader(`{}`))
	w := httptest.NewRecorder()
	lanceCatalog.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
}

// The answer is the one the S3 API gives the same caller.
func TestMayReadObjectIsJudgedOnTheCallersRequest(t *testing.T) {
	manager := newTestSTSIntegrationManager(t)
	require.NoError(t, manager.CreatePolicy(t.Context(), "", "all", &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
		Effect: "Allow", Action: []string{"s3:*"}, Resource: []string{"*"},
	}}}))
	require.NoError(t, manager.CreateRole(t.Context(), "", "TableFiles", &integration.RoleDefinition{
		RoleName: "TableFiles", AttachedPolicies: []string{"all"},
		TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
			Effect: "Allow", Principal: map[string]interface{}{"Federated": icebergVendedCredentialsProvider}, Action: []string{"sts:AssumeRoleWithCredentials"},
		}}},
	}))
	s3a := vendingServer(t)
	s3a.iam.isAuthEnabled = true
	s3a.iam.SetIAMIntegration(NewS3IAMIntegration(manager, ""))
	authenticated := func(r *http.Request) *http.Request {
		r = s3_constants.EnsureIdentityHolder(r)
		_, identity, errCode := s3a.AuthenticateRequest(r)
		require.Equal(t, s3err.ErrNone, errCode)
		return r.WithContext(s3_constants.SetIdentityInContext(r.Context(), identity))
	}

	oneTable, err := tablePrefixSessionPolicy("bkt", "ns/mine", true)
	require.NoError(t, err)
	assumed, err := s3a.stsService().AssumeRoleForPrincipal(t.Context(), &sts.AssumeRoleForPrincipalRequest{
		RoleArn: "arn:aws:iam::role/TableFiles", Principal: "writer", RoleSessionName: "session", ProviderName: icebergVendedCredentialsProvider, Policy: &oneTable,
	})
	require.NoError(t, err)
	session := assumed.Credentials
	signed := httptest.NewRequest(http.MethodPost, "http://localhost:8333/", nil)
	_, err = v4.NewSigner(credentials.NewStaticCredentials(session.AccessKeyId, session.SecretAccessKey, session.SessionToken)).Sign(signed, nil, "s3", rowsTestRegion, time.Now())
	require.NoError(t, err)
	signed = authenticated(signed)
	require.True(t, s3a.MayReadObject(signed, "bkt", "ns/mine/"))
	require.False(t, s3a.MayReadObject(signed, "bkt", "ns/other/"))

	// A catalog's own bearer token leaves the headers of the request as they came.
	identity := &Identity{Name: "plain", Actions: []Action{"s3tables:CreateTable"}}
	bearer := httptest.NewRequest(http.MethodPost, "http://localhost:8333/", nil)
	bearer.Header.Set("X-Amz-Security-Token", session.SessionToken)
	bearer.Header.Set(s3_constants.SeaweedFSPrincipalHeader, "arn:aws:sts::x:assumed-role/TableFiles/session")
	ctx := s3_constants.SetStoredAccessKeyIdInContext(bearer.Context(), "plain", "secret")
	bearer = bearer.WithContext(s3_constants.SetIdentityInContext(ctx, identity))
	require.False(t, s3a.MayReadObject(bearer, "bkt", "ns/mine/"))
	require.NotEmpty(t, bearer.Header.Get(s3_constants.SeaweedFSPrincipalHeader), "the caller's request stays as it is")
}
