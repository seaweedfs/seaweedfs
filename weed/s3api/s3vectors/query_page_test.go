package s3vectors

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/vector_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type pagedFake struct {
	*fakeVectors
	hits    int
	version uint64
	err     error
	seen    []*vector_pb.QueryVectorsRequest
}

func (f *pagedFake) QueryVectors(ctx context.Context, req *vector_pb.QueryVectorsRequest, opts ...grpc.CallOption) (*vector_pb.QueryVectorsResponse, error) {
	f.seen = append(f.seen, req)
	if f.err != nil {
		return nil, f.err
	}
	resp := &vector_pb.QueryVectorsResponse{Version: f.version, TotalHits: uint32(f.hits)}
	start, end := 0, f.hits
	if req.PageSize > 0 && f.version > 0 {
		start = min(int(req.PageOffset), f.hits)
		end = min(start+int(req.PageSize), f.hits)
	}
	if req.PageLeaseSeconds > 0 && f.version > 0 && end < f.hits {
		resp.PageLease = "weed-vector-page-9-" + req.RequestDigest + "-x"
	}
	for i := start; i < end; i++ {
		resp.Vectors = append(resp.Vectors, &vector_pb.QueryResult{Key: fmt.Sprintf("k%03d", i), Distance: float32(i)})
	}
	return resp, nil
}

func pagedServer(t *testing.T, engine *pagedFake) *Server {
	return pagedServerWith(t, engine, allowAllAuth{})
}

func pagedServerWith(t *testing.T, engine *pagedFake, auth S3Authenticator) *Server {
	t.Helper()
	fs := s3tablestest.Start(t)
	s := NewServer(s3tables.NewManagerClient(fs.Client), auth, engine)
	if w := postJSON(t, s.handleCreateVectorBucket, &CreateVectorBucketRequest{VectorBucketName: "vec-bucket"}); w.Code != http.StatusOK {
		t.Fatalf("create bucket: %d %s", w.Code, w.Body.String())
	}
	if w := postJSON(t, s.handleCreateIndex, &CreateIndexRequest{
		VectorBucketName: "vec-bucket", IndexName: "idx", DataType: "float32", Dimension: 2, DistanceMetric: "cosine",
	}); w.Code != http.StatusOK {
		t.Fatalf("create index: %d %s", w.Code, w.Body.String())
	}
	return s
}

func pagedQuery(token string) *QueryVectorsRequest {
	return &QueryVectorsRequest{
		VectorBucketName: "vec-bucket", IndexName: "idx",
		QueryVector: &QueryVector{Float32: []float32{1, 0}}, TopK: 250, NextToken: token,
	}
}

func queryPageKeys(t *testing.T, w interface{ Bytes() []byte }) ([]string, string) {
	t.Helper()
	var out QueryVectorsResponse
	if err := json.Unmarshal(w.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, v := range out.Vectors {
		keys = append(keys, v.Key)
	}
	return keys, out.NextToken
}

func TestQueryVectorsServesPageTokens(t *testing.T) {
	engine := &pagedFake{fakeVectors: newFakeVectors(0), hits: 250, version: 7}
	s := pagedServer(t, engine)

	w := postJSON(t, s.handleQueryVectors, pagedQuery(""))
	keys, next := queryPageKeys(t, w.Body)
	if w.Code != http.StatusOK || len(keys) != 100 || keys[0] != "k000" || next == "" {
		t.Fatalf("first page: %d %v nextToken %q", w.Code, keys, next)
	}
	first := engine.seen[0]
	if first.PageLeaseSeconds != uint32(queryPageLease/time.Second) || !regexp.MustCompile(`^[0-9a-f]{32}$`).MatchString(first.RequestDigest) {
		t.Fatalf("first page engine request: lease seconds %d digest %q", first.PageLeaseSeconds, first.RequestDigest)
	}

	w = postJSON(t, s.handleQueryVectors, pagedQuery(next))
	keys, next = queryPageKeys(t, w.Body)
	if w.Code != http.StatusOK || len(keys) != 100 || keys[0] != "k100" || keys[99] != "k199" || next == "" {
		t.Fatalf("second page: %d %v nextToken %q", w.Code, keys, next)
	}
	sent := engine.seen[len(engine.seen)-1]
	if sent.PageOffset != 100 || sent.PageSize != queryPageSize {
		t.Fatalf("engine page: offset %d size %d", sent.PageOffset, sent.PageSize)
	}
	if sent.Table.Version != 7 || sent.PageLease != "weed-vector-page-9-"+first.RequestDigest+"-x" || sent.RequestDigest != first.RequestDigest || sent.PageLeaseSeconds != 0 {
		t.Fatalf("engine request: version %d lease %q digest %q", sent.Table.Version, sent.PageLease, sent.RequestDigest)
	}

	w = postJSON(t, s.handleQueryVectors, pagedQuery(next))
	keys, next = queryPageKeys(t, w.Body)
	if w.Code != http.StatusOK || len(keys) != 50 || keys[0] != "k200" || next != "" {
		t.Fatalf("last page: %d %v nextToken %q", w.Code, keys, next)
	}
	if got := engine.seen[len(engine.seen)-1].RequestDigest; got != sent.RequestDigest {
		t.Fatalf("digest changed between pages: %q then %q", sent.RequestDigest, got)
	}
}

func TestQueryVectorsRejectsUnservablePageTokens(t *testing.T) {
	token := queryPage{Lease: "weed-vector-page-1-ab-c", Version: 7, Offset: 100}.token()
	for _, tc := range []struct {
		name    string
		token   string
		engine  *pagedFake
		code    int
		errCode string
	}{
		{"garbage", "not-a-token", &pagedFake{version: 7}, http.StatusBadRequest, "ValidationException"},
		{"no lease", queryPage{Version: 7, Offset: 100}.token(), &pagedFake{version: 7}, http.StatusBadRequest, "ValidationException"},
		{"expired", token, &pagedFake{err: status.Error(codes.FailedPrecondition, "the page lease has expired")}, http.StatusBadRequest, "ValidationException"},
		{"other request", token, &pagedFake{err: status.Error(codes.InvalidArgument, "the page lease does not match this request")}, http.StatusBadRequest, "ValidationException"},
		{"other engine error", token, &pagedFake{err: status.Error(codes.InvalidArgument, "index coverage is unknown for vector")}, http.StatusBadRequest, "coverage is unknown"},
		{"version gone", token, &pagedFake{err: status.Error(codes.NotFound, "version not found")}, http.StatusBadRequest, "ValidationException"},
		{"older engine", token, &pagedFake{hits: 250}, http.StatusServiceUnavailable, "ServiceUnavailableException"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.engine.fakeVectors = newFakeVectors(0)
			s := pagedServer(t, tc.engine)
			w := postJSON(t, s.handleQueryVectors, pagedQuery(tc.token))
			if w.Code != tc.code || !regexp.MustCompile(tc.errCode).MatchString(w.Body.String()) {
				t.Fatalf("%d %s, want %d %s", w.Code, w.Body.String(), tc.code, tc.errCode)
			}
		})
	}
}

func TestQueryDigestCoversThePagedRequest(t *testing.T) {
	created := time.Unix(1, 0)
	base := func() *QueryVectorsRequest {
		return &QueryVectorsRequest{
			QueryVector: &QueryVector{Float32: []float32{1, 0}}, TopK: 250,
			Filter: map[string]interface{}{"a": map[string]interface{}{"$eq": "x"}},
		}
	}
	want := queryDigest("alice", "b/i", created, base(), false)
	if got := queryDigest("alice", "b/i", created, base(), false); got != want {
		t.Fatalf("digest not stable: %q vs %q", got, want)
	}
	if queryDigest("alice", "b/i", created, func() *QueryVectorsRequest { r := base(); r.QueryMode = "ENHANCED"; return r }(), false) != want {
		t.Fatal("an absent queryMode and ENHANCED must share a digest")
	}
	unchanged := base()
	unchanged.ReturnMetadata, unchanged.NextToken = true, "t"
	if queryDigest("alice", "b/i", created, unchanged, false) != want {
		t.Fatal("return flags and the token must not change the digest")
	}
	for name, digest := range map[string]string{
		"identity": queryDigest("bob", "b/i", created, base(), false),
		"index":    queryDigest("alice", "b/j", created, base(), false),
		"created":  queryDigest("alice", "b/i", created.Add(time.Second), base(), false),
		"mode":     queryDigest("alice", "b/i", created, base(), true),
		"topK":     queryDigest("alice", "b/i", created, func() *QueryVectorsRequest { r := base(); r.TopK = 251; return r }(), false),
		"vector":   queryDigest("alice", "b/i", created, func() *QueryVectorsRequest { r := base(); r.QueryVector.Float32[1] = 1; return r }(), false),
		"filter":   queryDigest("alice", "b/i", created, func() *QueryVectorsRequest { r := base(); r.Filter = nil; return r }(), false),
	} {
		if digest == want {
			t.Errorf("%s does not change the digest", name)
		}
	}
}

func TestQueryVectorsFitsOnePageWithoutToken(t *testing.T) {
	engine := &pagedFake{fakeVectors: newFakeVectors(0), hits: 100, version: 7}
	s := pagedServer(t, engine)
	q := pagedQuery("")
	q.TopK = 100
	w := postJSON(t, s.handleQueryVectors, q)
	keys, next := queryPageKeys(t, w.Body)
	if w.Code != http.StatusOK || len(keys) != 100 || next != "" || engine.seen[0].PageLeaseSeconds != 0 {
		t.Fatalf("%d, %d hits, nextToken %q, lease seconds %d", w.Code, len(keys), next, engine.seen[0].PageLeaseSeconds)
	}
}

func TestQueryVectorsFewHitsNeedNoToken(t *testing.T) {
	engine := &pagedFake{fakeVectors: newFakeVectors(0), hits: 60, version: 7}
	s := pagedServer(t, engine)
	w := postJSON(t, s.handleQueryVectors, pagedQuery(""))
	keys, next := queryPageKeys(t, w.Body)
	if w.Code != http.StatusOK || len(keys) != 60 || next != "" {
		t.Fatalf("%d, %d hits, nextToken %q", w.Code, len(keys), next)
	}
}

func TestQueryVectorsQueryMode(t *testing.T) {
	for mode, code := range map[string]int{"": http.StatusOK, "ENHANCED": http.StatusOK, "CLASSIC": http.StatusBadRequest, "classic": http.StatusBadRequest} {
		s := pagedServer(t, &pagedFake{fakeVectors: newFakeVectors(0), hits: 1, version: 7})
		q := pagedQuery("")
		q.QueryMode = mode
		if w := postJSON(t, s.handleQueryVectors, q); w.Code != code {
			t.Errorf("queryMode %q: %d %s, want %d", mode, w.Code, w.Body.String(), code)
		}
	}
}

// denyAction denies one IAM action and allows the rest.
type denyAction struct {
	allowAllAuth
	action string
}

func (a denyAction) EvaluateIAMPolicy(r *http.Request, action, resource string, _ *s3tables.PolicyContext) (bool, bool) {
	return action != a.action, action == a.action
}

func TestQueryVectorsNeedsGetVectorsToFilterOrReadMetadata(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(*QueryVectorsRequest)
		code int
	}{
		"keys and distances": {func(*QueryVectorsRequest) {}, http.StatusOK},
		"filter":             {func(q *QueryVectorsRequest) { q.Filter = map[string]interface{}{"a": "x"} }, http.StatusForbidden},
		"metadata":           {func(q *QueryVectorsRequest) { q.ReturnMetadata = true }, http.StatusForbidden},
	} {
		t.Run(name, func(t *testing.T) {
			s := pagedServerWith(t, &pagedFake{fakeVectors: newFakeVectors(0), hits: 1, version: 7}, denyAction{action: "s3vectors:GetVectors"})
			q := pagedQuery("")
			tc.edit(q)
			if w := postJSON(t, s.handleQueryVectors, q); w.Code != tc.code {
				t.Fatalf("%d %s, want %d", w.Code, w.Body.String(), tc.code)
			}
		})
	}
}

func TestQueryVectorsLaterPageNeedsGetVectorsToFilterOrReadMetadata(t *testing.T) {
	token := queryPage{Lease: "weed-vector-page-1-ab-c", Version: 7, Offset: 100}.token()
	for name, tc := range map[string]struct {
		edit  func(*QueryVectorsRequest)
		code  int
		calls int
	}{
		"keys and distances": {func(*QueryVectorsRequest) {}, http.StatusOK, 1},
		"filter":             {func(q *QueryVectorsRequest) { q.Filter = map[string]interface{}{"a": "x"} }, http.StatusForbidden, 0},
		"metadata":           {func(q *QueryVectorsRequest) { q.ReturnMetadata = true }, http.StatusForbidden, 0},
	} {
		t.Run(name, func(t *testing.T) {
			fs := s3tablestest.Start(t)
			engine := &pagedFake{fakeVectors: newFakeVectors(0), hits: 250, version: 7}
			s := NewServer(s3tables.NewManagerClient(fs.Client), denyAction{action: "s3vectors:GetVectors"}, engine)
			if w := postJSON(t, s.handleCreateVectorBucket, &CreateVectorBucketRequest{VectorBucketName: "vec-bucket"}); w.Code != http.StatusOK {
				t.Fatalf("create bucket: %d %s", w.Code, w.Body.String())
			}
			if w := postJSON(t, s.handleCreateIndex, &CreateIndexRequest{
				VectorBucketName: "vec-bucket", IndexName: "idx", DataType: "float32", Dimension: 2, DistanceMetric: "cosine",
			}); w.Code != http.StatusOK {
				t.Fatalf("create index: %d %s", w.Code, w.Body.String())
			}
			q := pagedQuery(token)
			tc.edit(q)
			if w := postJSON(t, s.handleQueryVectors, q); w.Code != tc.code || len(engine.seen) != tc.calls {
				t.Fatalf("%d %s, %d engine calls; want %d, %d calls", w.Code, w.Body.String(), len(engine.seen), tc.code, tc.calls)
			}
		})
	}
}

func TestQueryVectorsOlderEngineAnswersInFull(t *testing.T) {
	engine := &pagedFake{fakeVectors: newFakeVectors(0), hits: 250}
	s := pagedServer(t, engine)
	w := postJSON(t, s.handleQueryVectors, pagedQuery(""))
	keys, next := queryPageKeys(t, w.Body)
	if w.Code != http.StatusOK || len(keys) != 250 || next != "" {
		t.Fatalf("%d, %d hits, nextToken %q", w.Code, len(keys), next)
	}
}
