package s3api

import (
	"bytes"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// longQuery has many parameters that no operation knows, and long ones of a signature.
func longQuery() string {
	query := strings.Builder{}
	for i := range 9000 {
		query.WriteString("&" + strconv.Itoa(i))
	}
	return query.String() + "&Expires=" + strings.Repeat("1", 200<<10)
}

func allocatedBy(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// The query of the request is read once, not for each key that is checked.
func TestKeyChecksDoNotReadTheWholeRequest(t *testing.T) {
	const keys = 1000
	t.Run("DeleteObjects", func(t *testing.T) {
		s3a, _ := batchDeleteServer(t)
		s3a.iam.isAuthEnabled = true
		s3a.policyEngine = NewBucketPolicyEngine()
		s3a.iam.policyEngine = s3a.policyEngine
		require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::b/mine/*"}]}`))
		var request DeleteObjectsRequest
		for i := range keys {
			request.Objects = append(request.Objects, ObjectIdentifier{Key: "k" + strconv.Itoa(i)})
		}
		body, err := xml.Marshal(request)
		require.NoError(t, err)
		allocated := func(query string) uint64 {
			r := mux.SetURLVars(httptest.NewRequest(http.MethodPost, "/b?delete"+query, bytes.NewReader(body)), map[string]string{"bucket": "b"})
			r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), &Identity{Name: "bob", Account: &AccountAdmin}))
			w := httptest.NewRecorder()
			n := allocatedBy(func() { s3a.DeleteMultipleObjectsHandler(w, r) })
			require.Equal(t, keys, strings.Count(w.Body.String(), "<Code>AccessDenied</Code>"))
			return n
		}
		short, long := allocated(""), allocated(longQuery())
		require.Less(t, long, short+32<<20)
	})
	t.Run("metadata=true", func(t *testing.T) {
		s3a := &S3ApiServer{iam: &IdentityAccessManagement{isAuthEnabled: true}}
		allocated := func(query string) uint64 {
			r := mux.SetURLVars(httptest.NewRequest(http.MethodGet, "/b?metadata=true"+query, nil), map[string]string{"bucket": "b"})
			r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), &Identity{Name: "bob", Account: &AccountAdmin, Actions: []Action{"Read:b"}}))
			return allocatedBy(func() {
				metadataOf := s3a.listMetadataFor(r, "b")
				for i := range keys {
					require.NotNil(t, metadataOf("k"+strconv.Itoa(i), &filer_pb.Entry{}))
				}
			})
		}
		short, long := allocated(""), allocated(longQuery())
		require.Less(t, long, short+32<<20)
	})
}
