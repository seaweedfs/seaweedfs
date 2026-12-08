package s3vectors

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
	onUpdate  func()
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
	if f.onUpdate != nil {
		f.onUpdate()
	}
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	// The engine refuses a change while a field builds, and an add of a key
	// it holds.
	for _, field := range f.fields {
		if field.Status != "ACTIVE" {
			return nil, status.Error(codes.Aborted, field.Key+" is still building")
		}
	}
	for _, add := range req.Add {
		for _, field := range f.fields {
			if field.Key == add.Key {
				return nil, status.Error(codes.InvalidArgument, add.Key+" is already a text-search field")
			}
		}
	}
	for _, add := range req.Add {
		f.fields = append(f.fields, &vector_pb.TextSearchField{Key: add.Key, Language: add.Language, Status: "BUILDING"})
	}
	return &vector_pb.TextSearchFieldsResponse{Fields: f.fields}, nil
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
	lookups := engine.lookups
	if w := postJSON(t, s.handleGetIndex, &GetIndexRequest{VectorBucketName: "vec-bucket", IndexName: "idx"}); w.Code != http.StatusOK || engine.lookups != lookups {
		t.Fatalf("GetIndex: %d %s after %d engine lookups", w.Code, w.Body.String(), engine.lookups-lookups)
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
	for name, tc := range map[string]struct {
		probe error
		code  int
	}{
		"older engine":   {status.Error(codes.Unimplemented, "unknown method"), http.StatusServiceUnavailable},
		"engine down":    {status.Error(codes.Unavailable, "connection refused"), http.StatusServiceUnavailable},
		"probe timeout":  {status.Error(codes.DeadlineExceeded, "deadline"), http.StatusServiceUnavailable},
		"capable engine": {status.Error(codes.InvalidArgument, "the table names no location"), http.StatusOK},
	} {
		t.Run(name, func(t *testing.T) {
			engine := &textFake{fakeVectors: newFakeVectors(0), fieldsErr: tc.probe}
			s := textServer(t, engine, allowAllAuth{})
			if w := postJSON(t, s.handleCreateIndex, textIndex(TextSearchConfiguration{MetadataKey: "title"})); w.Code != tc.code {
				t.Fatalf("create: %d %s", w.Code, w.Body.String())
			}
			if tc.code == http.StatusOK {
				return
			}
			if _, err := s.indexRecord(context.Background(), "vec-bucket", "idx"); catalogErrCode(err) != s3tables.ErrCodeNoSuchTable {
				t.Fatalf("the refused create left an index: %v", err)
			}
			if w := postJSON(t, s.handleCreateIndex, textIndex()); w.Code != http.StatusOK {
				t.Fatalf("create without text fields: %d %s", w.Code, w.Body.String())
			}
		})
	}
}

func updateMetadataConfiguration(add []TextSearchConfiguration, del []string) *UpdateMetadataConfigurationRequest {
	req := &UpdateMetadataConfigurationRequest{VectorBucketName: "vec-bucket", IndexName: "idx"}
	if add != nil {
		req.Add = &struct {
			TextSearchConfigurations []TextSearchConfiguration `json:"textSearchConfigurations"`
		}{add}
	}
	if del != nil {
		req.Delete = &struct {
			TextSearchConfigurations []TextSearchConfigurationKey `json:"textSearchConfigurations"`
		}{}
		for _, k := range del {
			req.Delete.TextSearchConfigurations = append(req.Delete.TextSearchConfigurations, TextSearchConfigurationKey{MetadataKey: k})
		}
	}
	return req
}

func TestUpdateMetadataConfiguration(t *testing.T) {
	engine := &textFake{fakeVectors: newFakeVectors(0)}
	s := textServer(t, engine, allowAllAuth{})
	if w := postJSON(t, s.handleUpdateMetadataConfiguration, updateMetadataConfiguration([]TextSearchConfiguration{{MetadataKey: "title"}}, nil)); w.Code != http.StatusNotFound {
		t.Fatalf("missing index: %d %s", w.Code, w.Body.String())
	}
	if w := postJSON(t, s.handleCreateIndex, textIndex()); w.Code != http.StatusOK {
		t.Fatalf("create index: %d %s", w.Code, w.Body.String())
	}
	for name, req := range map[string]*UpdateMetadataConfigurationRequest{
		"neither":      updateMetadataConfiguration(nil, nil),
		"both":         updateMetadataConfiguration([]TextSearchConfiguration{{MetadataKey: "a"}}, []string{"b"}),
		"empty add":    updateMetadataConfiguration([]TextSearchConfiguration{}, nil),
		"empty delete": updateMetadataConfiguration(nil, []string{}),
		"cjk":          updateMetadataConfiguration([]TextSearchConfiguration{{MetadataKey: "a", Language: "ko"}}, nil),
		"duplicate":    updateMetadataConfiguration(nil, []string{"a", "a"}),
	} {
		if w := postJSON(t, s.handleUpdateMetadataConfiguration, req); w.Code != http.StatusBadRequest {
			t.Errorf("%s: %d %s", name, w.Code, w.Body.String())
		}
	}
	if len(engine.updates) != 0 {
		t.Fatalf("an invalid update reached the engine: %v", engine.updates)
	}

	w := postJSON(t, s.handleUpdateMetadataConfiguration, updateMetadataConfiguration([]TextSearchConfiguration{{MetadataKey: "title", Language: "de"}}, nil))
	var out UpdateMetadataConfigurationResponse
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || w.Code != http.StatusOK || out.IndexArn != s.indexArn("vec-bucket", "idx") {
		t.Fatalf("add: %d %s", w.Code, w.Body.String())
	}
	if u := engine.updates[0]; len(u.Add) != 1 || u.Add[0].Key != "title" || u.Add[0].Language != "de" || len(u.Delete) != 0 {
		t.Fatalf("engine update %v", u)
	}
	record, _ := s.indexRecord(context.Background(), "vec-bucket", "idx")
	if !hasTextSearch(record) {
		t.Fatal("the index is not marked as having text-search fields")
	}

	for code, want := range map[codes.Code]int{
		codes.Aborted:         http.StatusConflict,
		codes.InvalidArgument: http.StatusBadRequest,
		codes.Unimplemented:   http.StatusServiceUnavailable,
	} {
		engine.updateErr = status.Error(code, "refused")
		if w := postJSON(t, s.handleUpdateMetadataConfiguration, updateMetadataConfiguration(nil, []string{"title"})); w.Code != want {
			t.Errorf("engine %v: %d %s, want %d", code, w.Code, w.Body.String(), want)
		}
	}
	engine.updateErr = nil
	if u := engine.updates[len(engine.updates)-1]; len(u.Delete) != 1 || u.Delete[0] != "title" {
		t.Fatalf("engine delete %v", u)
	}
}

func TestUpdateMetadataConfigurationIsAuthorized(t *testing.T) {
	engine := &textFake{fakeVectors: newFakeVectors(0)}
	s := textServer(t, engine, &deniedAction{action: "s3vectors:UpdateMetadataConfiguration"})
	if w := postJSON(t, s.handleCreateIndex, textIndex()); w.Code != http.StatusOK {
		t.Fatalf("create index: %d %s", w.Code, w.Body.String())
	}
	if w := postJSON(t, s.handleUpdateMetadataConfiguration, updateMetadataConfiguration([]TextSearchConfiguration{{MetadataKey: "title"}}, nil)); w.Code != http.StatusForbidden || len(engine.updates) != 0 {
		t.Fatalf("%d %s, %d engine updates", w.Code, w.Body.String(), len(engine.updates))
	}
}

// deniedAction denies one IAM action and allows the rest.
type deniedAction struct {
	allowAllAuth
	action string
}

func (a *deniedAction) EvaluateIAMPolicy(_ *http.Request, action, _ string, _ *s3tables.PolicyContext) (bool, bool) {
	return action != a.action, action == a.action
}

func TestQueryVectorsRejectsQueryTextsForNow(t *testing.T) {
	engine := &textFake{fakeVectors: newFakeVectors(0)}
	s := textServer(t, engine, allowAllAuth{})
	w := postJSON(t, s.handleQueryVectors, map[string]interface{}{
		"vectorBucketName": "vec-bucket", "indexName": "idx", "topK": 1,
		"queryTexts": []map[string]string{{"metadataKey": "title", "text": "reset"}},
	})
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "full-text search is not available yet") {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
}

func TestDeletingFromAPlainIndexLeavesItPlain(t *testing.T) {
	engine := &textFake{fakeVectors: newFakeVectors(0), updateErr: status.Error(codes.Unimplemented, "unknown method")}
	s := textServer(t, engine, allowAllAuth{})
	if w := postJSON(t, s.handleCreateIndex, textIndex()); w.Code != http.StatusOK {
		t.Fatalf("create index: %d %s", w.Code, w.Body.String())
	}
	w := postJSON(t, s.handleUpdateMetadataConfiguration, updateMetadataConfiguration(nil, []string{"title"}))
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "title is not a text-search field") {
		t.Fatalf("delete: %d %s", w.Code, w.Body.String())
	}
	record, _ := s.indexRecord(context.Background(), "vec-bucket", "idx")
	if hasTextSearch(record) || len(engine.updates) != 0 {
		t.Fatalf("a refused delete marked the index or reached the engine: %v", engine.updates)
	}
	lookups := engine.lookups
	if w := postJSON(t, s.handleGetIndex, &GetIndexRequest{VectorBucketName: "vec-bucket", IndexName: "idx"}); w.Code != http.StatusOK || engine.lookups != lookups {
		t.Fatalf("GetIndex: %d %s after %d engine lookups", w.Code, w.Body.String(), engine.lookups-lookups)
	}
}

func TestAnAddLandingOnARecreatedIndexMarksIt(t *testing.T) {
	engine := &textFake{fakeVectors: newFakeVectors(0)}
	s := textServer(t, engine, allowAllAuth{})
	if w := postJSON(t, s.handleCreateIndex, textIndex()); w.Code != http.StatusOK {
		t.Fatalf("create index: %d %s", w.Code, w.Body.String())
	}
	engine.onUpdate = func() {
		engine.onUpdate = nil
		if w := postJSON(t, s.handleDeleteIndex, &DeleteIndexRequest{VectorBucketName: "vec-bucket", IndexName: "idx"}); w.Code != http.StatusOK {
			t.Fatalf("delete index: %d %s", w.Code, w.Body.String())
		}
		if w := postJSON(t, s.handleCreateIndex, textIndex()); w.Code != http.StatusOK {
			t.Fatalf("create index again: %d %s", w.Code, w.Body.String())
		}
	}
	if w := postJSON(t, s.handleUpdateMetadataConfiguration, updateMetadataConfiguration([]TextSearchConfiguration{{MetadataKey: "title"}}, nil)); w.Code != http.StatusOK {
		t.Fatalf("add: %d %s", w.Code, w.Body.String())
	}
	record, _ := s.indexRecord(context.Background(), "vec-bucket", "idx")
	if !hasTextSearch(record) {
		t.Fatal("the index that took the field is not marked")
	}
}

// When the record cannot be read after the engine took the add, the request
// fails rather than reporting success on an index that may be unmarked, and a
// retry marks it even though the engine refuses the field it already holds.
func TestAnAddWhoseRecordCannotBeReadAgainFails(t *testing.T) {
	engine := &textFake{fakeVectors: newFakeVectors(0)}
	s := textServer(t, engine, allowAllAuth{})
	if w := postJSON(t, s.handleCreateIndex, textIndex()); w.Code != http.StatusOK {
		t.Fatalf("create index: %d %s", w.Code, w.Body.String())
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	engine.onUpdate = func() {
		engine.onUpdate = nil
		if w := postJSON(t, s.handleDeleteIndex, &DeleteIndexRequest{VectorBucketName: "vec-bucket", IndexName: "idx"}); w.Code != http.StatusOK {
			t.Fatalf("delete index: %d %s", w.Code, w.Body.String())
		}
		if w := postJSON(t, s.handleCreateIndex, textIndex()); w.Code != http.StatusOK {
			t.Fatalf("create index again: %d %s", w.Code, w.Body.String())
		}
		cancel()
	}
	add := updateMetadataConfiguration([]TextSearchConfiguration{{MetadataKey: "title"}}, nil)
	body, _ := json.Marshal(add)
	w := httptest.NewRecorder()
	s.handleUpdateMetadataConfiguration(w, httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body)).WithContext(ctx))
	if w.Code == http.StatusOK {
		t.Fatal("an add whose record could not be read again reported success")
	}
	// The engine took the add: the retry finds it applied.
	if w := postJSON(t, s.handleUpdateMetadataConfiguration, add); w.Code != http.StatusOK {
		t.Fatalf("retry: %d %s", w.Code, w.Body.String())
	}
	other := updateMetadataConfiguration([]TextSearchConfiguration{{MetadataKey: "title", Language: "en"}}, nil)
	if w := postJSON(t, s.handleUpdateMetadataConfiguration, other); w.Code != http.StatusConflict {
		t.Fatalf("an add of the field in another language: %d %s", w.Code, w.Body.String())
	}
	record, _ := s.indexRecord(context.Background(), "vec-bucket", "idx")
	if !hasTextSearch(record) {
		t.Fatal("the retry left the index unmarked")
	}
}

func TestGetIndexOfATextSearchIndexBeingCreated(t *testing.T) {
	engine := &textFake{fakeVectors: newFakeVectors(0)}
	s := textServer(t, engine, allowAllAuth{})
	if w := postJSON(t, s.handleCreateIndex, textIndex(TextSearchConfiguration{MetadataKey: "title"})); w.Code != http.StatusOK {
		t.Fatalf("create index: %d %s", w.Code, w.Body.String())
	}
	editIndexRecord(t, s, func(full map[string]interface{}) { full["initializing"] = "true" })
	get := &GetIndexRequest{VectorBucketName: "vec-bucket", IndexName: "idx"}

	engine.fieldsErr = status.Error(codes.NotFound, "no table yet")
	if w := postJSON(t, s.handleGetIndex, get); w.Code != http.StatusOK {
		t.Fatalf("GetIndex while the engine makes the table: %d %s", w.Code, w.Body.String())
	}
	engine.fieldsErr = status.Error(codes.Unimplemented, "unknown method")
	if w := postJSON(t, s.handleGetIndex, get); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("GetIndex from an older engine: %d %s", w.Code, w.Body.String())
	}
}

// editIndexRecord rewrites the catalog record of vec-bucket/idx.
func editIndexRecord(t *testing.T, s *Server, edit func(full map[string]interface{})) {
	t.Helper()
	record, err := s.indexRecord(context.Background(), "vec-bucket", "idx")
	if err != nil {
		t.Fatal(err)
	}
	full := record["metadata"].(map[string]interface{})["fullMetadata"].(map[string]interface{})
	edit(full)
	metadataJSON, _ := json.Marshal(full)
	if err := s.internalCatalog(context.Background(), "UpdateTable", &s3tables.UpdateTableRequest{
		TableBucketARN: s.s3tablesArn("vec-bucket"), Namespace: []string{indexNamespace}, Name: "idx",
		VersionToken: recordVersionToken(record), Metadata: &s3tables.TableMetadata{FullMetadata: metadataJSON},
	}, nil); err != nil {
		t.Fatal(err)
	}
}

func TestUpdateMetadataConfigurationWaitsForCreateIndex(t *testing.T) {
	engine := &textFake{fakeVectors: newFakeVectors(0)}
	s := textServer(t, engine, allowAllAuth{})
	if w := postJSON(t, s.handleCreateIndex, textIndex()); w.Code != http.StatusOK {
		t.Fatalf("create index: %d %s", w.Code, w.Body.String())
	}
	add := updateMetadataConfiguration([]TextSearchConfiguration{{MetadataKey: "title"}}, nil)

	editIndexRecord(t, s, func(full map[string]interface{}) { full["initializing"] = "true" })
	if w := postJSON(t, s.handleUpdateMetadataConfiguration, add); w.Code != http.StatusConflict {
		t.Fatalf("update while the index is created: %d %s", w.Code, w.Body.String())
	}
	if len(engine.updates) != 0 {
		t.Fatal("the engine changed fields of an index being created")
	}
	record, _ := s.indexRecord(context.Background(), "vec-bucket", "idx")
	if hasTextSearch(record) {
		t.Fatal("an index being created was marked")
	}

	// The index is dropped and created again while the update reaches the
	// engine: the catalog read after it finds the new record unfinished.
	editIndexRecord(t, s, func(full map[string]interface{}) { delete(full, "initializing") })
	engine.onUpdate = func() {
		editIndexRecord(t, s, func(full map[string]interface{}) {
			delete(full, "textSearch")
			full["initializing"] = "true"
		})
	}
	if w := postJSON(t, s.handleUpdateMetadataConfiguration, add); w.Code != http.StatusConflict {
		t.Fatalf("update racing a create: %d %s", w.Code, w.Body.String())
	}
	record, _ = s.indexRecord(context.Background(), "vec-bucket", "idx")
	if hasTextSearch(record) {
		t.Fatal("the recreated index being created was marked")
	}

	// The create finishes after the add's 409 and marks the field the add
	// left in its engine table.
	if w := postJSON(t, s.handleCreateIndex, textIndex()); w.Code != http.StatusOK {
		t.Fatalf("create finishing after the add: %d %s", w.Code, w.Body.String())
	}
	record, _ = s.indexRecord(context.Background(), "vec-bucket", "idx")
	if !hasTextSearch(record) || indexInitializing(record) {
		t.Fatalf("the finished index hides the added field: %v", record["metadata"])
	}
}

func TestAnAddWhoseReplyIsLostStillMarksTheIndex(t *testing.T) {
	engine := &textFake{fakeVectors: newFakeVectors(0)}
	s := textServer(t, engine, allowAllAuth{})
	if w := postJSON(t, s.handleCreateIndex, textIndex()); w.Code != http.StatusOK {
		t.Fatalf("create index: %d %s", w.Code, w.Body.String())
	}
	// The index is dropped and created again while the add reaches the
	// engine, which commits it and loses the reply.
	engine.onUpdate = func() {
		editIndexRecord(t, s, func(full map[string]interface{}) { delete(full, "textSearch") })
		engine.updateErr = status.Error(codes.Unavailable, "reply lost")
	}
	add := updateMetadataConfiguration([]TextSearchConfiguration{{MetadataKey: "title"}}, nil)
	if w := postJSON(t, s.handleUpdateMetadataConfiguration, add); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("add with a lost reply: %d %s", w.Code, w.Body.String())
	}
	record, _ := s.indexRecord(context.Background(), "vec-bucket", "idx")
	if !hasTextSearch(record) {
		t.Fatal("the index the add may have reached is not marked")
	}
}
