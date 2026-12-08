package s3vectors

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/vector_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type textFake struct {
	*fakeVectors
	fields    []*vector_pb.TextSearchField
	fieldsErr error
	updateErr error
	lookups   int
	updates   []*vector_pb.UpdateTextSearchFieldsRequest
}

func (f *textFake) TextSearchFields(ctx context.Context, req *vector_pb.TextSearchFieldsRequest, opts ...grpc.CallOption) (*vector_pb.TextSearchFieldsResponse, error) {
	f.lookups++
	if f.fieldsErr != nil {
		return nil, f.fieldsErr
	}
	return &vector_pb.TextSearchFieldsResponse{Fields: f.fields}, nil
}

func (f *textFake) UpdateTextSearchFields(ctx context.Context, req *vector_pb.UpdateTextSearchFieldsRequest, opts ...grpc.CallOption) (*vector_pb.TextSearchFieldsResponse, error) {
	f.updates = append(f.updates, req)
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	return &vector_pb.TextSearchFieldsResponse{}, nil
}

func textServer(t *testing.T, engine *textFake, auth S3Authenticator) *Server {
	t.Helper()
	fs := s3tablestest.Start(t)
	s := NewServer(s3tables.NewManagerClient(fs.Client), auth, engine)
	if w := postJSON(t, s.handleCreateVectorBucket, &CreateVectorBucketRequest{VectorBucketName: "vec-bucket"}); w.Code != http.StatusOK {
		t.Fatalf("create bucket: %d %s", w.Code, w.Body.String())
	}
	return s
}

func textIndex(fields ...TextSearchConfiguration) *CreateIndexRequest {
	return &CreateIndexRequest{
		VectorBucketName: "vec-bucket", IndexName: "idx", DataType: "float32", Dimension: 2, DistanceMetric: "cosine",
		MetadataConfiguration: &MetadataConfiguration{TextSearchConfigurations: fields},
	}
}

func TestCreateIndexWithTextSearchFields(t *testing.T) {
	engine := &textFake{fakeVectors: newFakeVectors(0)}
	s := textServer(t, engine, allowAllAuth{})
	req := textIndex(TextSearchConfiguration{MetadataKey: "title", Language: "en"}, TextSearchConfiguration{MetadataKey: "body"})
	if w := postJSON(t, s.handleCreateIndex, req); w.Code != http.StatusOK {
		t.Fatalf("create index: %d %s", w.Code, w.Body.String())
	}
	got := engine.created[0].TextSearchFields
	if len(got) != 2 || got[0].Key != "title" || got[0].Language != "en" || got[1].Key != "body" {
		t.Fatalf("engine text fields %v", got)
	}
	record, err := s.indexRecord(context.Background(), "vec-bucket", "idx")
	if err != nil || !hasTextSearch(record) {
		t.Fatalf("record %v err %v", record, err)
	}

	engine.fields = []*vector_pb.TextSearchField{{Key: "title", Language: "en", Status: "ACTIVE"}, {Key: "body", Status: "BUILDING"}}
	w := postJSON(t, s.handleGetIndex, &GetIndexRequest{VectorBucketName: "vec-bucket", IndexName: "idx"})
	var index GetIndexResponse
	if err := json.Unmarshal(w.Body.Bytes(), &index); err != nil || index.Index.MetadataConfiguration == nil {
		t.Fatalf("GetIndex: %d %s", w.Code, w.Body.String())
	}
	want := []TextSearchConfiguration{{MetadataKey: "title", Language: "en", Status: "ACTIVE"}, {MetadataKey: "body", Status: "BUILDING"}}
	if gotFields := index.Index.MetadataConfiguration.TextSearchConfigurations; len(gotFields) != 2 || gotFields[0] != want[0] || gotFields[1] != want[1] {
		t.Fatalf("GetIndex text fields %+v", gotFields)
	}

	engine.fieldsErr = status.Error(codes.Unavailable, "down")
	if w := postJSON(t, s.handleGetIndex, &GetIndexRequest{VectorBucketName: "vec-bucket", IndexName: "idx"}); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("GetIndex with the engine down: %d %s", w.Code, w.Body.String())
	}
}

func TestGetIndexWithoutTextSearchSkipsTheEngine(t *testing.T) {
	engine := &textFake{fakeVectors: newFakeVectors(0), fieldsErr: status.Error(codes.Unavailable, "down")}
	s := textServer(t, engine, allowAllAuth{})
	if w := postJSON(t, s.handleCreateIndex, textIndex()); w.Code != http.StatusOK {
		t.Fatalf("create index: %d %s", w.Code, w.Body.String())
	}
	if w := postJSON(t, s.handleGetIndex, &GetIndexRequest{VectorBucketName: "vec-bucket", IndexName: "idx"}); w.Code != http.StatusOK || engine.lookups != 0 {
		t.Fatalf("GetIndex: %d %s after %d engine lookups", w.Code, w.Body.String(), engine.lookups)
	}
}

func TestCreateIndexTextSearchReplayAndValidation(t *testing.T) {
	engine := &textFake{fakeVectors: newFakeVectors(0)}
	s := textServer(t, engine, allowAllAuth{})
	for name, tc := range map[string]struct {
		fields []TextSearchConfiguration
		msg    string
	}{
		"cjk":       {[]TextSearchConfiguration{{MetadataKey: "a", Language: "zh"}}, "not supported yet"},
		"language":  {[]TextSearchConfiguration{{MetadataKey: "a", Language: "xx"}}, "unknown language"},
		"duplicate": {[]TextSearchConfiguration{{MetadataKey: "a"}, {MetadataKey: "a"}}, "more than once"},
		"empty key": {[]TextSearchConfiguration{{MetadataKey: ""}}, "1 to 63"},
		"long key":  {[]TextSearchConfiguration{{MetadataKey: strings.Repeat("k", 64)}}, "1 to 63"},
		"too many":  {make([]TextSearchConfiguration, 11), "maximum is 10"},
	} {
		w := postJSON(t, s.handleCreateIndex, textIndex(tc.fields...))
		if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), tc.msg) {
			t.Errorf("%s: %d %s", name, w.Code, w.Body.String())
		}
	}
	if len(engine.created) != 0 {
		t.Fatalf("an invalid create reached the engine: %v", engine.created)
	}
	title := TextSearchConfiguration{MetadataKey: "title"}
	if w := postJSON(t, s.handleCreateIndex, textIndex(title)); w.Code != http.StatusOK {
		t.Fatalf("create: %d %s", w.Code, w.Body.String())
	}
	if w := postJSON(t, s.handleCreateIndex, textIndex(TextSearchConfiguration{MetadataKey: "title", Language: "en"})); w.Code != http.StatusConflict {
		t.Fatalf("create again with another language: %d %s", w.Code, w.Body.String())
	}
}

func TestCreateIndexWithTextFieldsNeedsAnUpdatedEngine(t *testing.T) {
	engine := &textFake{fakeVectors: newFakeVectors(0), fieldsErr: status.Error(codes.Unimplemented, "unknown method")}
	s := textServer(t, engine, allowAllAuth{})
	if w := postJSON(t, s.handleCreateIndex, textIndex(TextSearchConfiguration{MetadataKey: "title"})); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("create: %d %s", w.Code, w.Body.String())
	}
	if _, err := s.indexRecord(context.Background(), "vec-bucket", "idx"); catalogErrCode(err) != s3tables.ErrCodeNoSuchTable {
		t.Fatalf("the refused create left an index: %v", err)
	}
	if w := postJSON(t, s.handleCreateIndex, textIndex()); w.Code != http.StatusOK {
		t.Fatalf("create without text fields: %d %s", w.Code, w.Body.String())
	}
}
