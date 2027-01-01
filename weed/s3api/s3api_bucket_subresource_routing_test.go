package s3api

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/credentials"
	v4 "github.com/aws/aws-sdk-go/aws/signer/v4"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// TestUnroutedBucketSubresource guards the rule that keeps a bucket GET carrying an
// unimplemented subresource from being answered with a bucket listing: everything
// SeaweedFS implements is matched by its own route before the ListObjects catch-all,
// so anything left over that is not a listing parameter is a subresource.
func TestUnroutedBucketSubresource(t *testing.T) {
	for _, query := range []string{
		"",
		"prefix=a&max-keys=10",
		"list-type=2&continuation-token=x",
		"delimiter=/&encoding-type=url",
		"x-id=ListObjectsV2",
		"prefix=tests-a/&x-purpose=SnapshotMetadata",
		"list-type=2&x-custom-tag=1",
		"prefix=a&X-Purpose=SnapshotMetadata",
		// The listing handlers read allow-unordered and validate it against
		// delimiter, so the guard has to let it through to them.
		"allow-unordered=true",
		"allow-unordered=true&max-keys=1000",
		"list-type=2&allow-unordered=true",
		"prefix=a.zip/&extract=zip",
		"prefix=a&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=deadbeef&X-Amz-Expires=900",
		"AWSAccessKeyId=key&Signature=sig&Expires=1700000000",
	} {
		req, _ := http.NewRequest("GET", "http://localhost/bucket?"+query, nil)
		name, found := unroutedBucketSubresource(req)
		assert.False(t, found, "%q is a listing request, got %q", query, name)
	}

	for _, query := range []string{"torrent=", "replication=", "prefix=a&torrent=", "purpose=x"} {
		req, _ := http.NewRequest("GET", "http://localhost/bucket?"+query, nil)
		_, found := unroutedBucketSubresource(req)
		assert.True(t, found, "%q should be reported as a subresource", query)
	}
}

// newSubresourceTestRouter serves "bucket" to the admin KEY/secret. It also
// returns the routers that a Walk of the first one does not reach.
func newSubresourceTestRouter(t *testing.T) (*mux.Router, []*mux.Router) {
	configFile := filepath.Join(t.TempDir(), "s3.json")
	require.NoError(t, os.WriteFile(configFile, []byte(`{"identities":[{"name":"a","credentials":[{"accessKey":"KEY","secretKey":"secret"}],"actions":["Admin"]}]}`), 0600))
	filer := startFakeFiler(t, &filer_pb.UnimplementedSeaweedFilerServer{})
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	s3a := setupRoutingTestServer(t)
	s3a.option.GrpcDialOption = dialOption
	s3a.option.Filers = []pb.ServerAddress{filer}
	s3a.filerClient = wdclient.NewFilerClient(s3a.option.Filers, dialOption, "")
	s3a.iam = NewIdentityAccessManagementWithStore(&S3ApiServerOption{Config: configFile}, nil, "memory")
	s3a.cb = &CircuitBreaker{s3a: s3a}
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("bucket", &BucketConfig{Name: "bucket"})
	router := mux.NewRouter().SkipClean(true)
	return router, s3a.registerRouter(router)
}

// An object request naming a subresource with no route for its method must not
// run as GetObject, PutObject, CopyObject or DeleteObject.
func TestRouting_UnroutedObjectSubresource(t *testing.T) {
	router, _ := newSubresourceTestRouter(t)
	send := func(method, query, copySource string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "http://localhost:8333/bucket/key?"+query, strings.NewReader(""))
		if copySource != "" {
			req.Header.Set("X-Amz-Copy-Source", copySource)
		}
		_, err := v4.NewSigner(credentials.NewStaticCredentials("KEY", "secret", "")).Sign(req, strings.NewReader(""), "s3", "us-east-1", time.Now())
		require.NoError(t, err)
		rr := httptest.NewRecorder()
		router.ServeHTTP(rr, req)
		return rr
	}

	for _, tc := range []struct {
		method, query, copySource string
		refused                   bool
	}{
		{method: http.MethodGet, query: "annotation&annotationName=a", refused: true},
		{method: http.MethodGet, query: "torrent", refused: true},
		{method: http.MethodGet, query: "encryption", refused: true},
		{method: http.MethodPut, query: "annotation&annotationName=a", refused: true},
		{method: http.MethodPut, query: "encryption", refused: true},
		{method: http.MethodPut, query: "attributes", refused: true},
		{method: http.MethodPut, query: "restore", refused: true},
		{method: http.MethodPut, query: "annotation", copySource: "bucket/other", refused: true},
		{method: http.MethodDelete, query: "annotation&annotationName=a", refused: true},
		{method: http.MethodDelete, query: "acl", refused: true},
		{method: http.MethodDelete, query: "retention", refused: true},
		{method: http.MethodDelete, query: "legal-hold", refused: true},
		{method: http.MethodGet, query: "x-id=GetObject&_=123&response-content-type=text/plain"},
		{method: http.MethodPut, query: "x-id=PutObject&nocache=1"},
		{method: http.MethodDelete, query: "x-id=DeleteObject"},
	} {
		rr := send(tc.method, tc.query, tc.copySource)
		assert.Equal(t, tc.refused, rr.Code == http.StatusNotImplemented, "%s ?%s: %d %s", tc.method, tc.query, rr.Code, rr.Body.String())
	}

	// a part copy without its part number or its upload is not a copy of the object
	for _, query := range []string{"uploadId=u", "partNumber=1"} {
		rr := send(http.MethodPut, query, "bucket/other")
		assert.Equal(t, http.StatusBadRequest, rr.Code, "copy ?%s: %s", query, rr.Body.String())
	}
}
