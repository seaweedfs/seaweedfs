package s3api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// A Deny on a table's data in the caller's own policies, or those of its groups,
// holds for the credentials that come with a loaded table, for administrators too.
func TestVendedCredentialsFollowTheCallersPolicies(t *testing.T) {
	statement := func(effect, action, resource string) string {
		return `{"Effect":"` + effect + `","Action":` + action + `,"Resource":"` + resource + `"}`
	}
	allow := statement("Allow", `["s3tables:GetTable","s3tables:UpdateTable"]`, "*")
	const table = "arn:aws:s3tables:*:*:bucket/" + rowsTestBucket + "/table/ns/events"
	none, readOnly, readWrite := []bool(nil), []bool{true}, []bool{false}
	for name, tc := range map[string]struct {
		statements string
		want       []bool
	}{
		"no Deny":                {allow, readWrite},
		"reads denied":           {allow + "," + statement("Deny", `"s3tables:GetTableData"`, table), none},
		"writes denied":          {allow + "," + statement("Deny", `"s3tables:PutTableData"`, table), readOnly},
		"denied for the bucket":  {allow + "," + statement("Deny", `"s3tables:GetTableData"`, "arn:aws:s3tables:*:*:bucket/"+rowsTestBucket), none},
		"denied for other names": {allow + "," + statement("Deny", `"s3tables:*Data"`, table+"2"), readWrite},
	} {
		for _, caller := range []string{"user", "group", "admin"} {
			t.Run(name+" "+caller, func(t *testing.T) {
				s3a, _, _ := newRowsTestServerOnFiler(t)
				require.NoError(t, s3a.iam.PutPolicy("limits", `{"Version":"2012-10-17","Statement":[`+tc.statements+`]}`))
				identity := &iam_pb.Identity{Name: "reader", Credentials: []*iam_pb.Credential{{AccessKey: "reader", SecretKey: "reader-secret"}}}
				if caller == "group" {
					require.NoError(t, storeAndPutGroup(s3a.iam, &iam_pb.Group{Name: "readers", Members: []string{"reader"}, PolicyNames: []string{"limits"}}))
				} else {
					identity.PolicyNames = []string{"limits"}
				}
				if caller == "admin" {
					identity.Actions, identity.Account = []string{"Admin"}, &iam_pb.Account{Id: "admin"}
				}
				require.NoError(t, storeAndUpsertIdentity(s3a.iam, identity))

				vendor := &recordingIcebergVendor{}
				server := iceberg.NewServer(s3a, s3a)
				server.SetS3Endpoint("http://localhost:8333")
				server.SetCredentialVendor(vendor)
				catalog := mux.NewRouter().SkipClean(true)
				server.RegisterRoutes(catalog)
				r := httptest.NewRequest(http.MethodGet, "http://localhost:8333/v1/"+rowsTestBucket+"/namespaces/ns/tables/events", nil)
				r.Header.Set(s3_constants.IcebergAccessDelegation, "vended-credentials")
				signRowsRequest(t, r, "reader", strings.NewReader(""))
				w := httptest.NewRecorder()
				catalog.ServeHTTP(w, r)
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				require.Contains(t, w.Body.String(), `"metadata"`)
				require.Equal(t, tc.want, vendor.readOnly)
			})
		}
	}
}
