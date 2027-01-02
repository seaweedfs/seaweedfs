package s3api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// A commit repairs the manifests that its caller may read, with permissions of
// its own or the credentials of the catalog, and the copies can be read by the
// same callers. Any other commit is recorded as the client sent it.
func TestManifestRepairReadsWhatTheCallerMayRead(t *testing.T) {
	statement := func(effect, action, resource, condition string) string {
		return `{"Effect":"` + effect + `","Action":"` + action + `","Resource":"` + resource + `"` + condition + `}`
	}
	commit := statement("Allow", "s3tables:*", "*", "")
	read := commit + "," + statement("Allow", "s3:GetObject", "arn:aws:s3:::"+rowsTestBucket+"/*", "")
	const files = "arn:aws:s3:::" + rowsTestBucket + "/*/metadata/"
	secret := `,"Condition":{"StringEquals":{"s3:ExistingObjectTag/class":"secret"}}`
	manifest, err := os.ReadFile("iceberg/testdata/clickhouse_abs/b317f0e5-10f3-41d6-86bc-8b42f01f3e86.avro")
	require.NoError(t, err)

	for name, tc := range map[string]struct {
		statements  string
		bucketDeny  string // the rest of a Deny in the bucket policy
		own, vended bool   // repaired without and with credentials of the catalog
	}{
		"may read the files":          {read, "", true, true},
		"no permission of its own":    {commit, "", false, true},
		"denied the list":             {read + "," + statement("Deny", "s3:GetObject", files+"list.avro", ""), "", false, false},
		"denied a manifest":           {read + "," + statement("Deny", "s3:GetObject", files+"m.avro", ""), "", false, false},
		"denied a tag":                {read + "," + statement("Deny", "s3:GetObject", "*", secret), "", false, false},
		"denied the data":             {commit + "," + statement("Deny", "s3tables:GetTableData", "*", ""), "", false, false},
		"denied a manifest, no allow": {commit + "," + statement("Deny", "s3:GetObject", files+"m.avro", ""), "", false, false},
		"bucket denies the caller":    {read, `"Principal":{"AWS":"arn:aws:iam::*:user/caller"}`, false, false},
		"bucket denies a tag":         {read, `"Principal":"*"` + secret, false, false},
		"bucket denies another tag":   {read, `"Principal":"*"` + strings.Replace(secret, `"secret"`, `"other"`, 1), true, true},
	} {
		for _, vending := range []bool{false, true} {
			t.Run(name+map[bool]string{false: "", true: ", vending"}[vending], func(t *testing.T) {
				s3a, _, fs := newRowsTestServerOnFiler(t)
				roles := newTestSTSIntegrationManager(t)
				require.NoError(t, roles.CreatePolicy(t.Context(), "", "all", &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
					Effect: "Allow", Action: []string{"s3:*"}, Resource: []string{"*"},
				}}}))
				require.NoError(t, roles.CreateRole(t.Context(), "", "TableFiles", &integration.RoleDefinition{
					RoleName: "TableFiles", AttachedPolicies: []string{"all"},
					TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
						Effect: "Allow", Principal: map[string]interface{}{"Federated": icebergVendedCredentialsProvider}, Action: []string{"sts:AssumeRoleWithCredentials"},
					}}},
				}))
				s3a.iam.SetIAMIntegration(NewS3IAMIntegration(roles, ""))
				s3a.iam.objectEntryForPolicy = s3a.objectEntryForPolicy
				s3a.iam.vendedRecordLive = newVendedRecordCheck(s3a.withFilerClient)
				s3a.SetIcebergCredentialRole("arn:aws:iam::role/TableFiles", 3600)
				if tc.bucketDeny != "" {
					s3a.policyEngine = NewBucketPolicyEngine()
					s3a.iam.policyEngine = s3a.policyEngine
					// On the bucket: loading its configuration replaces what the engine has.
					bucket := proto.Clone(fs.Get("/buckets", rowsTestBucket)).(*filer_pb.Entry)
					bucket.Extended[BUCKET_POLICY_METADATA_KEY] = []byte(`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::` + rowsTestBucket + `/*",` + tc.bucketDeny + `}]}`)
					_, err := fs.Client.UpdateEntry(t.Context(), &filer_pb.UpdateEntryRequest{Directory: "/buckets", Entry: bucket})
					require.NoError(t, err)
					s3a.iam.primeBucketForIAM = func(bucket string) s3err.ErrorCode {
						_, code := s3a.getBucketConfig(bucket)
						return code
					}
				}
				require.NoError(t, s3a.iam.PutPolicy("limits", `{"Version":"2012-10-17","Statement":[`+tc.statements+`]}`))
				require.NoError(t, s3a.iam.UpsertIdentity(&iam_pb.Identity{
					Name: "caller", Credentials: []*iam_pb.Credential{{AccessKey: "caller", SecretKey: "caller-secret"}}, PolicyNames: []string{"limits"},
				}))

				server := iceberg.NewServer(s3a, s3a)
				server.SetS3Endpoint("http://localhost:8333")
				if vending {
					server.SetCredentialVendor(stsIcebergVendor{s3a})
				}
				catalog := mux.NewRouter().SkipClean(true)
				server.RegisterRoutes(catalog)
				post := func(target, body string) map[string]any {
					r := httptest.NewRequest(http.MethodPost, "http://localhost:8333/v1/"+rowsTestBucket+"/namespaces/ns/tables"+target, strings.NewReader(body))
					signRowsRequest(t, r, "caller", strings.NewReader(body))
					w := httptest.NewRecorder()
					catalog.ServeHTTP(w, r)
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())
					var answer struct {
						Metadata map[string]any `json:"metadata"`
					}
					require.NoError(t, json.Unmarshal(w.Body.Bytes(), &answer))
					return answer.Metadata
				}
				location := post("", `{"name":"t","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}}`)["location"].(string)
				metadata := "/buckets/" + strings.TrimPrefix(location, "s3://") + "/metadata"
				put := func(name string, content []byte, extended map[string][]byte) {
					_, err := fs.Client.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: metadata, Entry: &filer_pb.Entry{
						Name: name, Content: content, Extended: extended,
						Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(content)), Mtime: time.Now().Unix()},
					}})
					require.NoError(t, err)
				}
				access := map[string][]byte{
					S3TAG_PREFIX + "class": []byte("secret"), s3_constants.ExtAmzOwnerKey: []byte("owner"), s3_constants.ExtAmzAclKey: []byte("[]"),
				}
				put("m.avro", manifest, map[string][]byte{
					S3TAG_PREFIX + "class": []byte("secret"), s3_constants.ExtAmzOwnerKey: []byte("owner"), s3_constants.ExtAmzAclKey: []byte("[]"), s3_constants.ExtETagKey: []byte("old"),
				})
				list := location + "/metadata/list.avro"
				put("list.avro", manifestListOf(t, location+"/metadata/m.avro"), nil)

				snapshot := `{"snapshot-id":1,"sequence-number":1,"timestamp-ms":4070908800000,"manifest-list":"` + list + `","summary":{"operation":"append"},"schema-id":0}`
				recorded := post("/t", `{"updates":[{"action":"add-snapshot","snapshot":`+snapshot+`}]}`)["snapshots"].([]any)[0].(map[string]any)["manifest-list"].(string)

				var copies []*filer_pb.Entry
				require.NoError(t, filer_pb.SeaweedList(t.Context(), fs.Client, metadata, "", func(entry *filer_pb.Entry, _ bool) error {
					if strings.HasSuffix(entry.Name, "-m.avro") || strings.HasSuffix(entry.Name, "-list.avro") {
						copies = append(copies, entry)
					}
					return nil
				}, "", false, 0))
				if want := tc.own || vending && tc.vended; !want {
					require.Equal(t, list, recorded)
					require.Empty(t, copies)
					return
				}
				require.NotEqual(t, list, recorded)
				require.Len(t, copies, 2)
				require.NotNil(t, fs.Get(metadata, path.Base(recorded)))
				for _, entry := range copies {
					require.NotContains(t, entry.Extended, s3_constants.ExtETagKey)
					for key, value := range access {
						if strings.HasSuffix(entry.Name, "-m.avro") {
							require.Equal(t, value, entry.Extended[key], key)
						} else {
							require.NotContains(t, entry.Extended, key)
						}
					}
				}
			})
		}
	}
}

func manifestListOf(t *testing.T, manifest string) []byte {
	t.Helper()
	schema, err := avro.Parse(`{"type":"record","name":"manifest_file","fields":[{"name":"manifest_path","type":"string"},{"name":"manifest_length","type":"long"}]}`)
	require.NoError(t, err)
	var file bytes.Buffer
	writer, err := ocf.NewWriter(&file, schema)
	require.NoError(t, err)
	require.NoError(t, writer.Encode(map[string]any{"manifest_path": manifest, "manifest_length": int64(1)}))
	require.NoError(t, writer.Close())
	return file.Bytes()
}
