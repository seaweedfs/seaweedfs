package s3vectors

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// A request the handler denies must not charge the request limits of the
// bucket its body names; only a caller authorized on the bucket does. The
// global limits are still charged for every request.
func TestVectorLimitsChargeBucketOnlyAfterAuthorization(t *testing.T) {
	fs := s3tablestest.Start(t)
	s := NewServer(s3tables.NewManagerClient(fs.Client), allowAllAuth{}, newFakeVectors(0))
	if w := postJSONAs(t, "", s.handleCreateVectorBucket, &CreateVectorBucketRequest{VectorBucketName: "vec-bucket"}); w.Code != http.StatusOK {
		t.Fatalf("create bucket: %d %s", w.Code, w.Body.String())
	}
	if w := postJSONAs(t, "", s.handleCreateIndex, &CreateIndexRequest{
		VectorBucketName: "vec-bucket", IndexName: "idx", DataType: "float32", Dimension: 3, DistanceMetric: "euclidean",
	}); w.Code != http.StatusOK {
		t.Fatalf("create index: %d %s", w.Code, w.Body.String())
	}

	var mu sync.Mutex
	var global, charged []string
	s.SetLimiter(func(next http.HandlerFunc, action string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			global = append(global, mux.Vars(r)["bucket"])
			charged = append(charged, mux.Vars(r)["bucket"])
			mu.Unlock()
			next(w, r)
		}
	})
	s.SetBucketLimiter(func(r *http.Request, bucket, action string) (func(), s3err.ErrorCode) {
		mu.Lock()
		charged = append(charged, bucket)
		mu.Unlock()
		return func() {}, s3err.ErrNone
	})
	sendCtx := func(withIdentity func(context.Context) context.Context, op string, payload interface{}) (*httptest.ResponseRecorder, []string, []string) {
		t.Helper()
		body, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		global, charged = nil, nil
		mu.Unlock()
		r := httptest.NewRequest(http.MethodPost, "/"+op, bytes.NewReader(body))
		w := httptest.NewRecorder()
		s.instrument(s.dispatch)(w, r.WithContext(withIdentity(r.Context())))
		mu.Lock()
		defer mu.Unlock()
		return w, append([]string(nil), global...), append([]string(nil), charged...)
	}
	send := func(identity, op string, payload interface{}) (*httptest.ResponseRecorder, []string, []string) {
		return sendCtx(func(ctx context.Context) context.Context { return contextWithIdentity(ctx, identity) }, op, payload)
	}
	sendAs := func(id *s3api.Identity, op string, payload interface{}) (*httptest.ResponseRecorder, []string, []string) {
		return sendCtx(func(ctx context.Context) context.Context {
			return s3_constants.SetIdentityInContext(s3_constants.SetIdentityNameInContext(ctx, id.Name), id)
		}, op, payload)
	}
	countBucket := func(buckets []string) (n int) {
		for _, b := range buckets {
			if b == "vec-bucket" {
				n++
			}
		}
		return n
	}
	query := func(metadata bool) *QueryVectorsRequest {
		return &QueryVectorsRequest{VectorBucketName: "vec-bucket", IndexName: "idx", TopK: 1,
			QueryVector: &QueryVector{Float32: []float32{1, 2, 3}}, ReturnMetadata: metadata}
	}
	denied := []struct {
		name, op string
		payload  interface{}
	}{
		{"GetVectorBucket", "GetVectorBucket", &GetVectorBucketRequest{VectorBucketName: "vec-bucket"}},
		{"QueryVectors", "QueryVectors", query(false)},
		{"PutVectors", "PutVectors", &PutVectorsRequest{VectorBucketName: "vec-bucket", IndexName: "idx",
			Vectors: []*PutInputVector{{Key: "a", Data: &VectorData{Float32: []float32{1, 2, 3}}}}}},
		{"ListTagsForResource", "ListTagsForResource", &ListTagsForResourceRequest{ResourceArn: s.vectorBucketArn("vec-bucket")}},
	}
	check := func(t *testing.T, name, op string, payload interface{}) {
		w, globalSeen, chargedSeen := send("someone-else", op, payload)
		if w.Code != http.StatusForbidden {
			t.Fatalf("non-owner %s: %d %s", name, w.Code, w.Body.String())
		}
		if n := countBucket(chargedSeen); n != 0 {
			t.Fatalf("denied %s charged the limits of vec-bucket", name)
		}
		if len(globalSeen) != 1 {
			t.Fatalf("denied %s charged the global limits %d times, want 1", name, len(globalSeen))
		}
	}
	for _, tc := range denied {
		t.Run(tc.name, func(t *testing.T) { check(t, tc.name, tc.op, tc.payload) })
	}

	// A grant for the first of two permission checks is not enough: the
	// request is denied by the second and charges nothing.
	if w := postJSONAs(t, "", s.handlePutVectorBucketPolicy, &PutVectorBucketPolicyRequest{
		VectorBucketName: "vec-bucket",
		Policy: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*",` +
			`"Action":["s3vectors:QueryVectors","s3vectors:ListVectors","s3vectors:CreateIndex","s3vectors:GetIndex"],"Resource":"` + s.indexArn("vec-bucket", "*") + `"}]}`,
	}); w.Code != http.StatusOK {
		t.Fatalf("put policy: %d %s", w.Code, w.Body.String())
	}
	t.Run("QueryVectorsWithMetadata", func(t *testing.T) { check(t, "QueryVectors with metadata", "QueryVectors", query(true)) })
	t.Run("ListVectorsWithData", func(t *testing.T) {
		check(t, "ListVectors with data", "ListVectors", &ListVectorsRequest{VectorBucketName: "vec-bucket", IndexName: "idx", ReturnData: true})
	})
	t.Run("CreateIndexWithTags", func(t *testing.T) {
		check(t, "CreateIndex with tags", "CreateIndex", &CreateIndexRequest{VectorBucketName: "vec-bucket", IndexName: "idx2",
			DataType: "float32", Dimension: 3, DistanceMetric: "euclidean", Tags: map[string]string{"team": "x"}})
	})

	// The create grant is not scoped to the name, so creating a bucket that
	// already exists must not charge that bucket either.
	t.Run("CreateVectorBucketExisting", func(t *testing.T) {
		creator := &s3api.Identity{Name: "creator", Actions: []s3api.Action{"s3vectors:CreateVectorBucket"}}
		if w, _, _ := sendAs(creator, "GetVectorBucket", &GetVectorBucketRequest{VectorBucketName: "vec-bucket"}); w.Code != http.StatusForbidden {
			t.Fatalf("creator GetVectorBucket: %d %s, want 403", w.Code, w.Body.String())
		}
		w, globalSeen, chargedSeen := sendAs(creator, "CreateVectorBucket", &CreateVectorBucketRequest{VectorBucketName: "vec-bucket"})
		if w.Code != http.StatusConflict {
			t.Fatalf("create over an existing bucket: %d %s", w.Code, w.Body.String())
		}
		if n := countBucket(chargedSeen); n != 0 || len(globalSeen) != 1 {
			t.Fatalf("create over an existing bucket charged vec-bucket %d times, global %d times", n, len(globalSeen))
		}
	})

	for _, tc := range []struct {
		identity, op string
		payload      interface{}
	}{
		{"", "GetVectorBucket", &GetVectorBucketRequest{VectorBucketName: "vec-bucket"}},
		{"someone-else", "GetIndex", &GetIndexRequest{VectorBucketName: "vec-bucket", IndexName: "idx"}},
		{"someone-else", "ListVectors", &ListVectorsRequest{VectorBucketName: "vec-bucket", IndexName: "idx"}},
		{"", "ListVectors", &ListVectorsRequest{VectorBucketName: "vec-bucket", IndexName: "idx", ReturnData: true, ReturnMetadata: true}},
	} {
		w, _, chargedSeen := send(tc.identity, tc.op, tc.payload)
		if w.Code != http.StatusOK {
			t.Fatalf("authorized %s: %d %s", tc.op, w.Code, w.Body.String())
		}
		if n := countBucket(chargedSeen); n != 1 {
			t.Fatalf("authorized %s charged vec-bucket %d times, want 1", tc.op, n)
		}
	}
}
