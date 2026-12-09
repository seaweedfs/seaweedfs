package s3vectors

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/vector_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type hybridFake struct {
	*textFake
	resp *vector_pb.QueryTextVectorsResponse
	err  error
	seen []*vector_pb.QueryTextVectorsRequest
}

func (f *hybridFake) QueryTextVectors(ctx context.Context, req *vector_pb.QueryTextVectorsRequest, opts ...grpc.CallOption) (*vector_pb.QueryTextVectorsResponse, error) {
	f.seen = append(f.seen, req)
	if f.err != nil {
		return nil, f.err
	}
	if f.resp != nil {
		return f.resp, nil
	}
	return &vector_pb.QueryTextVectorsResponse{Version: 7}, nil
}

func (f *hybridFake) QueryVectors(ctx context.Context, req *vector_pb.QueryVectorsRequest, opts ...grpc.CallOption) (*vector_pb.QueryVectorsResponse, error) {
	return &vector_pb.QueryVectorsResponse{Version: 7}, nil
}

func hybridServer(t *testing.T, engine *hybridFake, auth S3Authenticator, metric string, text bool) *Server {
	t.Helper()
	s := textServer(t, engine.textFake, auth)
	s.vectors = engine
	req := &CreateIndexRequest{VectorBucketName: "vec-bucket", IndexName: "idx", DataType: "float32", Dimension: 2, DistanceMetric: metric}
	if text {
		req.MetadataConfiguration = &MetadataConfiguration{TextSearchConfigurations: []TextSearchConfiguration{{MetadataKey: "title"}, {MetadataKey: "body"}}}
	}
	if w := postJSON(t, s.handleCreateIndex, req); w.Code != http.StatusOK {
		t.Fatalf("create index: %d %s", w.Code, w.Body.String())
	}
	return s
}

func newHybridFake() *hybridFake {
	return &hybridFake{textFake: &textFake{fakeVectors: newFakeVectors(0)}}
}

func textQuery(texts ...QueryText) map[string]interface{} {
	return map[string]interface{}{"vectorBucketName": "vec-bucket", "indexName": "idx", "topK": 3, "queryTexts": texts}
}

func TestQueryTextsValidation(t *testing.T) {
	long := strings.Repeat("x", 1025)
	key64 := strings.Repeat("k", 64)
	many := make([]QueryText, 11)
	for i := range many {
		many[i] = QueryText{MetadataKey: string(rune('a' + i)), Text: "t"}
	}
	for name, tc := range map[string]struct {
		body map[string]interface{}
		code int
	}{
		"text only":      {textQuery(QueryText{"title", "reset"}), http.StatusOK},
		"no inputs":      {map[string]interface{}{"vectorBucketName": "vec-bucket", "indexName": "idx", "topK": 3}, http.StatusBadRequest},
		"empty list":     {textQuery(), http.StatusBadRequest},
		"eleven entries": {textQuery(many...), http.StatusBadRequest},
		"duplicate key":  {textQuery(QueryText{"title", "a"}, QueryText{"title", "b"}), http.StatusBadRequest},
		"long key":       {textQuery(QueryText{key64, "a"}), http.StatusBadRequest},
		"empty text":     {textQuery(QueryText{"title", ""}), http.StatusBadRequest},
		"long text":      {textQuery(QueryText{"title", long}), http.StatusBadRequest},
		"wrong dimension": {func() map[string]interface{} {
			q := textQuery(QueryText{"title", "a"})
			q["queryVector"] = map[string]interface{}{"float32": []float32{1, 0, 0}}
			return q
		}(), http.StatusBadRequest},
		"hybrid": {func() map[string]interface{} {
			q := textQuery(QueryText{"title", "a"})
			q["queryVector"] = map[string]interface{}{"float32": []float32{1, 0}}
			return q
		}(), http.StatusOK},
		"1024 characters": {textQuery(QueryText{"title", strings.Repeat("é", 1024)}), http.StatusOK},
		"supplied empty vector": {func() map[string]interface{} {
			q := textQuery(QueryText{"title", "a"})
			q["queryVector"] = map[string]interface{}{"float32": []float32{}}
			return q
		}(), http.StatusBadRequest},
	} {
		t.Run(name, func(t *testing.T) {
			engine := newHybridFake()
			s := hybridServer(t, engine, allowAllAuth{}, "cosine", true)
			if w := postJSON(t, s.handleQueryVectors, tc.body); w.Code != tc.code {
				t.Fatalf("%d %s, want %d", w.Code, w.Body.String(), tc.code)
			}
		})
	}
}

func TestQueryTextsNeedATextSearchIndexAndAnUpdatedEngine(t *testing.T) {
	engine := newHybridFake()
	s := hybridServer(t, engine, allowAllAuth{}, "cosine", false)
	w := postJSON(t, s.handleQueryVectors, textQuery(QueryText{"title", "reset"}))
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "not searchable") || len(engine.seen) != 0 {
		t.Fatalf("plain index: %d %s, engine calls %d", w.Code, w.Body.String(), len(engine.seen))
	}

	engine = newHybridFake()
	engine.err = status.Error(codes.Unimplemented, "unknown method")
	s = hybridServer(t, engine, allowAllAuth{}, "cosine", true)
	w = postJSON(t, s.handleQueryVectors, textQuery(QueryText{"title", "reset"}))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("older engine: %d %s", w.Code, w.Body.String())
	}

	engine = newHybridFake()
	engine.err = status.Error(codes.FailedPrecondition, "text-search field title is BUILDING")
	s = hybridServer(t, engine, allowAllAuth{}, "cosine", true)
	w = postJSON(t, s.handleQueryVectors, textQuery(QueryText{"title", "reset"}))
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "BUILDING") {
		t.Fatalf("building field: %d %s", w.Code, w.Body.String())
	}

	engine = newHybridFake()
	s = hybridServer(t, engine, allowAllAuth{}, "cosine", true)
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"vectorBucketName":"vec-bucket","indexName":"idx","topK":1,"queryTexts":[{"metadataKey":"title","text":"a"}]}`))
	r.Header.Set(searchModeHeader, "indexed-only")
	rec := httptest.NewRecorder()
	s.handleQueryVectors(rec, r)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("indexed-only with text: %d %s", rec.Code, rec.Body.String())
	}
}

func TestQueryTextsNeedGetVectors(t *testing.T) {
	engine := newHybridFake()
	s := hybridServer(t, engine, &deniedAction{action: "s3vectors:GetVectors"}, "cosine", true)
	if w := postJSON(t, s.handleQueryVectors, textQuery(QueryText{"title", "reset"})); w.Code != http.StatusForbidden {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	q := textQuery()
	delete(q, "queryTexts")
	q["queryVector"] = map[string]interface{}{"float32": []float32{1, 0}}
	if w := postJSON(t, s.handleQueryVectors, q); w.Code != http.StatusOK {
		t.Fatalf("vector only: %d %s", w.Code, w.Body.String())
	}
}

func TestQueryTextsScoreShapes(t *testing.T) {
	engine := newHybridFake()
	engine.resp = &vector_pb.QueryTextVectorsResponse{Version: 7, Vectors: []*vector_pb.TextQueryResult{
		{Key: "both", Fused: proto.Float32(0.032), VectorDistance: proto.Float32(4),
			Bm25Scores: []*vector_pb.Bm25Score{{MetadataKey: "title", Score: 1.5}, {MetadataKey: "body", Score: 0.5}}},
		{Key: "lexical", Fused: proto.Float32(0.016), Bm25Scores: []*vector_pb.Bm25Score{{MetadataKey: "title", Score: 2}}},
		{Key: "semantic", Fused: proto.Float32(0.0161), VectorDistance: proto.Float32(0)},
	}}
	s := hybridServer(t, engine, allowAllAuth{}, "euclidean", true)
	q := textQuery(QueryText{"title", "reset"}, QueryText{"body", "E1234"})
	q["queryVector"] = map[string]interface{}{"float32": []float32{1, 0}}
	q["returnScores"], q["returnDistance"] = true, true
	w := postJSON(t, s.handleQueryVectors, q)
	var out struct {
		DistanceMetric string
		Vectors        []map[string]json.RawMessage
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || w.Code != http.StatusOK || out.DistanceMetric != "euclidean" {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	want := []string{
		`{"key":"both","distance":2,"scores":{"bm25Scores":[{"metadataKey":"title","score":1.5},{"metadataKey":"body","score":0.5}],"fused":0.032,"vectorDistance":2}}`,
		`{"key":"lexical","scores":{"bm25Scores":[{"metadataKey":"title","score":2}],"fused":0.016}}`,
		`{"key":"semantic","distance":0,"scores":{"fused":0.0161,"vectorDistance":0}}`,
	}
	if len(out.Vectors) != len(want) {
		t.Fatalf("%d hits, want %d: %s", len(out.Vectors), len(want), w.Body.String())
	}
	for i, v := range out.Vectors {
		var gotV, wantV interface{}
		got, _ := json.Marshal(v)
		_ = json.Unmarshal(got, &gotV)
		_ = json.Unmarshal([]byte(want[i]), &wantV)
		g, _ := json.Marshal(gotV)
		e, _ := json.Marshal(wantV)
		if string(g) != string(e) {
			t.Errorf("hit %d: %s, want %s", i, g, e)
		}
	}
	sent := engine.seen[0]
	if len(sent.Texts) != 2 || sent.Texts[1].MetadataKey != "body" || len(sent.Query.QueryVector) != 2 || sent.Query.TopK != 3 {
		t.Fatalf("engine request %v", sent)
	}

	delete(q, "returnScores")
	w = postJSON(t, s.handleQueryVectors, q)
	if strings.Contains(w.Body.String(), "scores") {
		t.Fatalf("scores without returnScores: %s", w.Body.String())
	}
}

func TestQueryTextsServePageTokens(t *testing.T) {
	engine := newHybridFake()
	engine.resp = &vector_pb.QueryTextVectorsResponse{Version: 7, TotalHits: 250}
	for i := 0; i < 100; i++ {
		engine.resp.Vectors = append(engine.resp.Vectors, &vector_pb.TextQueryResult{Key: "k"})
	}
	s := hybridServer(t, engine, allowAllAuth{}, "cosine", true)
	q := textQuery(QueryText{"title", "reset"})
	q["topK"] = 250
	q["nextToken"] = queryPage{Lease: "weed-vector-page-1-ab-c", Version: 7, Offset: 100}.token()
	w := postJSON(t, s.handleQueryVectors, q)
	var out QueryVectorsResponse
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || w.Code != http.StatusOK || out.NextToken == "" {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	sent := engine.seen[0].Query
	if sent.Table.Version != 7 || sent.PageLease != "weed-vector-page-1-ab-c" || sent.PageOffset != 100 || sent.PageSize != queryPageSize || len(sent.RequestDigest) != 32 {
		t.Fatalf("engine page request %v", sent)
	}

	engine.resp = nil
	engine.err = status.Error(codes.FailedPrecondition, "the page lease has expired")
	if w := postJSON(t, s.handleQueryVectors, q); w.Code != http.StatusBadRequest {
		t.Fatalf("expired token: %d %s", w.Code, w.Body.String())
	}
}

func TestQueryDigestCoversQueryTextsOnly(t *testing.T) {
	created := time.Unix(1, 0)
	vectorOnly := &QueryVectorsRequest{QueryVector: &QueryVector{Float32: []float32{1, 0}}, TopK: 3}
	before := queryDigest("alice", "b/i", created, vectorOnly, false)
	vectorOnly.QueryTexts = []QueryText{}
	if queryDigest("alice", "b/i", created, vectorOnly, false) != before {
		t.Fatal("an empty queryTexts changes a vector-only digest")
	}
	vectorOnly.QueryTexts = []QueryText{{"title", "reset"}}
	withText := queryDigest("alice", "b/i", created, vectorOnly, false)
	vectorOnly.QueryTexts = []QueryText{{"title", "resets"}}
	if withText == before || queryDigest("alice", "b/i", created, vectorOnly, false) == withText {
		t.Fatal("queryTexts do not change the digest")
	}
}

// spelledVector is the query vector whose little-endian bytes are s.
func spelledVector(s string) *QueryVector {
	vector := make([]float32, len(s)/4)
	for i := range vector {
		vector[i] = math.Float32frombits(binary.LittleEndian.Uint32([]byte(s[4*i:])))
	}
	return &QueryVector{Float32: vector}
}

func TestQueryDigestTellsTextOnlyFromHybrid(t *testing.T) {
	created := time.Unix(1, 0)
	hybrid := &QueryVectorsRequest{QueryVector: spelledVector("text2:ab2:xy"), QueryTexts: []QueryText{{"title", "reset"}}, TopK: 3}
	textOnly := &QueryVectorsRequest{QueryTexts: []QueryText{{"ab", "xy"}, {"title", "reset"}}, TopK: 3}
	if queryDigest("alice", "b/i", created, hybrid, false) == queryDigest("alice", "b/i", created, textOnly, false) {
		t.Fatal("a hybrid query whose vector spells a text entry shares the text-only digest")
	}
}

func TestQueryDigestTellsTextOnlyFromVectorOnly(t *testing.T) {
	created := time.Unix(1, 0)
	vectorOnly := &QueryVectorsRequest{QueryVector: spelledVector("texts0:text2:ab3:xyz"), TopK: 3}
	textOnly := &QueryVectorsRequest{QueryTexts: []QueryText{{"ab", "xyz"}}, TopK: 3}
	if queryDigest("alice", "b/i", created, vectorOnly, false) == queryDigest("alice", "b/i", created, textOnly, false) {
		t.Fatal("a vector-only query whose vector spells a text query shares its digest")
	}
}

func TestQueryTextsIssueTheFirstPageToken(t *testing.T) {
	engine := newHybridFake()
	engine.resp = &vector_pb.QueryTextVectorsResponse{Version: 7, PageLease: "weed-vector-page-1-ab-c", TotalHits: 250}
	for i := 0; i < queryPageSize; i++ {
		engine.resp.Vectors = append(engine.resp.Vectors, &vector_pb.TextQueryResult{Key: "k"})
	}
	s := hybridServer(t, engine, allowAllAuth{}, "cosine", true)
	q := textQuery(QueryText{"title", "reset"})
	q["topK"] = 250
	w := postJSON(t, s.handleQueryVectors, q)
	var out QueryVectorsResponse
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || w.Code != http.StatusOK {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	sent := engine.seen[0].Query
	if sent.PageLeaseSeconds == 0 || sent.PageSize != queryPageSize || len(sent.RequestDigest) != 32 || sent.PageLease != "" {
		t.Fatalf("engine first-page request %v", sent)
	}
	page, err := parseQueryPage(out.NextToken)
	if err != nil || page.Lease != "weed-vector-page-1-ab-c" || page.Version != 7 || page.Offset != queryPageSize {
		t.Fatalf("token %q: %+v %v", out.NextToken, page, err)
	}

	engine.resp.PageLease = ""
	if w := postJSON(t, s.handleQueryVectors, q); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("a short answer without a lease: %d %s", w.Code, w.Body.String())
	}
}
