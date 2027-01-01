package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_objectlock"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// memFiler is a minimal in-memory SeaweedFilerClient backing the view handlers
// end-to-end through the s3tables manager. Only the entry operations the create
// path touches are implemented; anything else panics so a missing dependency is
// loud rather than silently passing.
type memFiler struct {
	filer_pb.SeaweedFilerClient
	entries map[string]*filer_pb.Entry
	// failFileCreate, when set, makes CreateEntry fail for non-directory entries,
	// simulating a metadata-file write error.
	failFileCreate error
	// onLookup, when set, runs at the start of every LookupDirectoryEntry.
	onLookup func(p string)
	// onDelete, when set, runs at the start of every DeleteEntry.
	onDelete func(ctx context.Context, in *filer_pb.DeleteEntryRequest)
}

func newMemFiler() *memFiler {
	return &memFiler{entries: map[string]*filer_pb.Entry{}}
}

func (m *memFiler) WithFilerClient(_ bool, fn func(client filer_pb.SeaweedFilerClient) error) error {
	return fn(m)
}

func (m *memFiler) AdjustedUrl(location *filer_pb.Location) string { return location.Url }

func (m *memFiler) GetDataCenter() string { return "" }

// serveVolumes gives the filer a volume server for files that are too large to
// stay inline.
func (m *memFiler) serveVolumes(t *testing.T) (*s3tablestest.Volume, string) {
	cluster := s3tablestest.Start(t)
	m.SeaweedFilerClient = cluster.Client
	volume := cluster.ServeVolumes(t)
	return volume, cluster.VolumeURL
}

func (m *memFiler) seed(p string, entry *filer_pb.Entry) {
	m.entries[p] = entry
}

func (m *memFiler) LookupDirectoryEntry(_ context.Context, in *filer_pb.LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if hook := m.onLookup; hook != nil {
		hook(path.Join(in.Directory, in.Name))
	}
	entry, ok := m.entries[path.Join(in.Directory, in.Name)]
	if !ok {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: proto.Clone(entry).(*filer_pb.Entry)}, nil
}

func (m *memFiler) CreateEntry(_ context.Context, in *filer_pb.CreateEntryRequest, _ ...grpc.CallOption) (*filer_pb.CreateEntryResponse, error) {
	if m.failFileCreate != nil && !in.Entry.IsDirectory {
		return nil, m.failFileCreate
	}
	if _, taken := m.entries[path.Join(in.Directory, in.Entry.Name)]; taken && in.OExcl {
		return &filer_pb.CreateEntryResponse{ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS}, nil
	}
	m.entries[path.Join(in.Directory, in.Entry.Name)] = in.Entry
	return &filer_pb.CreateEntryResponse{}, nil
}

func (m *memFiler) DeleteEntry(ctx context.Context, in *filer_pb.DeleteEntryRequest, _ ...grpc.CallOption) (*filer_pb.DeleteEntryResponse, error) {
	if hook := m.onDelete; hook != nil {
		hook(ctx, in)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prefix := path.Join(in.Directory, in.Name)
	if entry, ok := m.entries[prefix]; ok {
		for key, want := range in.ExpectedExtended {
			if string(entry.Extended[key]) != string(want) {
				return nil, status.Errorf(codes.FailedPrecondition, "%s: %s changed", prefix, key)
			}
		}
	}
	for p, entry := range m.entries {
		if in.RefuseObjectLocked && (p == prefix || strings.HasPrefix(p, prefix+"/")) && s3_objectlock.EntryHasActiveLock(entry, time.Now()) {
			return nil, status.Error(codes.FailedPrecondition, "under Object Lock")
		}
	}
	for p := range m.entries {
		if p == prefix || strings.HasPrefix(p, prefix+"/") {
			delete(m.entries, p)
		}
	}
	return &filer_pb.DeleteEntryResponse{}, nil
}

func (m *memFiler) UpdateEntry(_ context.Context, in *filer_pb.UpdateEntryRequest, _ ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	if entry, ok := m.entries[path.Join(in.Directory, in.Entry.Name)]; ok {
		for key, want := range in.ExpectedExtended {
			if string(entry.Extended[key]) != string(want) {
				return nil, status.Errorf(codes.FailedPrecondition, "%s: %s changed", path.Join(in.Directory, in.Entry.Name), key)
			}
		}
	}
	m.entries[path.Join(in.Directory, in.Entry.Name)] = in.Entry
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (m *memFiler) ListEntries(_ context.Context, in *filer_pb.ListEntriesRequest, _ ...grpc.CallOption) (filer_pb.SeaweedFiler_ListEntriesClient, error) {
	var names []string
	for p := range m.entries {
		if path.Dir(p) != in.Directory {
			continue
		}
		if name := path.Base(p); in.StartFromFileName != "" && (name < in.StartFromFileName || name == in.StartFromFileName && !in.InclusiveStartFrom) {
			continue
		}
		names = append(names, p)
	}
	sort.Strings(names)
	stream := &memListEntries{}
	for _, name := range names {
		if in.Limit > 0 && uint32(len(stream.entries)) >= in.Limit {
			break
		}
		stream.entries = append(stream.entries, m.entries[name])
	}
	return stream, nil
}

type memListEntries struct {
	grpc.ClientStream
	entries []*filer_pb.Entry
}

func (m *memListEntries) Recv() (*filer_pb.ListEntriesResponse, error) {
	if len(m.entries) == 0 {
		return nil, io.EOF
	}
	entry := m.entries[0]
	m.entries = m.entries[1:]
	return &filer_pb.ListEntriesResponse{Entry: entry}, nil
}

func newCreateViewRequest(t *testing.T, namespace, name, sql string) *http.Request {
	t.Helper()
	schema := iceberg.NewSchemaWithIdentifiers(0, nil,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	ver, err := view.NewVersionFromSQL(1, schema.ID, view.Representation{SQL: sql, Dialect: "default"}, table.Identifier{namespace})
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(CreateViewRequest{Name: name, Schema: schema, ViewVersion: ver})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, "/v1/namespaces/"+namespace+"/views", bytes.NewReader(body))
	r = mux.SetURLVars(r, map[string]string{"namespace": namespace})
	r = r.WithContext(s3_constants.SetIdentityNameInContext(r.Context(), s3_constants.AccountAdminId))
	return r
}

// seedNamespace registers a bucket and namespace owned by owner so the s3tables
// existence and auth-context lookups pass.
func seedNamespace(fc *memFiler, bucket, namespace, owner string) {
	fc.seed(s3tables.GetTableBucketPath(bucket), &filer_pb.Entry{Name: bucket, IsDirectory: true})
	meta, _ := json.Marshal(map[string]any{"namespace": []string{namespace}, "ownerAccountId": owner})
	fc.seed(s3tables.GetNamespacePath(bucket, namespace), &filer_pb.Entry{
		Name:        namespace,
		IsDirectory: true,
		Extended:    map[string][]byte{s3tables.ExtendedKeyMetadata: meta},
	})
}

func TestCreateViewMissingNamespaceReturns404(t *testing.T) {
	fc := newMemFiler()
	s := NewServer(fc, nil)

	w := httptest.NewRecorder()
	s.handleCreateView(w, newCreateViewRequest(t, "ns", "v", "SELECT 1"))

	if w.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d (body: %s)", w.Code, http.StatusNotFound, w.Body.String())
	}
	var errResp ErrorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("unmarshal error body: %v", err)
	}
	if errResp.Error.Type != "NoSuchNamespaceException" {
		t.Fatalf("error type = %q, want NoSuchNamespaceException", errResp.Error.Type)
	}
	if len(fc.entries) != 0 {
		t.Fatalf("create in a missing namespace wrote %d entries", len(fc.entries))
	}
}

func TestCreateViewTagsEntryAsView(t *testing.T) {
	const bucket = "warehouse"
	fc := newMemFiler()
	seedNamespace(fc, bucket, "ns", s3_constants.AccountAdminId)
	s := NewServer(fc, nil)

	w := httptest.NewRecorder()
	s.handleCreateView(w, newCreateViewRequest(t, "ns", "v", "SELECT 1"))
	if w.Code != http.StatusOK {
		t.Fatalf("create status = %d, want 200 (body: %s)", w.Code, w.Body.String())
	}

	entry, ok := fc.entries[s3tables.GetTablePath(bucket, "ns", "v")]
	if !ok {
		t.Fatalf("view entry not created")
	}
	if got := string(entry.Extended[s3tables.ExtendedKeyEntryType]); got != s3tables.EntryTypeView {
		t.Fatalf("entryType = %q, want %q", got, s3tables.EntryTypeView)
	}
	if _, ok := entry.Extended[s3tables.ExtendedKeyMetadata]; !ok {
		t.Fatalf("view entry missing metadata attribute")
	}
}

func TestCreateViewDuplicateDoesNotClobberMetadata(t *testing.T) {
	const bucket = "warehouse"
	fc := newMemFiler()
	seedNamespace(fc, bucket, "ns", s3_constants.AccountAdminId)
	s := NewServer(fc, nil)

	w := httptest.NewRecorder()
	s.handleCreateView(w, newCreateViewRequest(t, "ns", "v", "SELECT 1"))
	if w.Code != http.StatusOK {
		t.Fatalf("first create status = %d, want 200 (body: %s)", w.Code, w.Body.String())
	}

	var created struct {
		MetadataLocation string `json:"metadata-location"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	if !strings.HasPrefix(created.MetadataLocation, "s3://"+bucket+"/ns/v-") {
		t.Fatalf("metadata-location = %q, want one under a directory of the view's own", created.MetadataLocation)
	}
	metadataKey := path.Join(s3tables.TablesPath, strings.TrimPrefix(created.MetadataLocation, "s3://"))
	first, ok := fc.entries[metadataKey]
	if !ok {
		t.Fatalf("metadata file not written at %s", metadataKey)
	}
	original := append([]byte(nil), first.Content...)

	// Re-create the same view with different SQL: the existence pre-check must
	// short-circuit so the persisted v1.metadata.json stays byte-for-byte intact.
	w = httptest.NewRecorder()
	s.handleCreateView(w, newCreateViewRequest(t, "ns", "v", "SELECT 2"))
	requireViewAlreadyExists(t, w)
	if got := fc.entries[metadataKey].Content; !bytes.Equal(got, original) {
		t.Fatalf("duplicate create clobbered stored metadata:\n got %s\nwant %s", got, original)
	}
}

func requireViewAlreadyExists(t *testing.T, w *httptest.ResponseRecorder) {
	t.Helper()
	if w.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d (body: %s)", w.Code, http.StatusConflict, w.Body.String())
	}
	if got := decodeIcebergError(t, w); got.Type != "AlreadyExistsException" || got.Code != http.StatusConflict {
		t.Errorf("error = %+v, want AlreadyExistsException/409", got)
	}
}

// A view create that loses the race for its name is told the name is taken,
// leaves no metadata of its own, and keeps the registered view.
func TestCreateViewThatLosesTheRaceIsRefused(t *testing.T) {
	const bucket = "warehouse"
	fc := newMemFiler()
	seedNamespace(fc, bucket, "ns", s3_constants.AccountAdminId)
	s := NewServer(fc, nil)
	first := httptest.NewRecorder()
	raceAtSecondLookup(fc, s3tables.GetTablePath(bucket, "ns", "v"), func() {
		s.handleCreateView(first, newCreateViewRequest(t, "ns", "v", "SELECT 1"))
	})
	second := httptest.NewRecorder()
	s.handleCreateView(second, newCreateViewRequest(t, "ns", "v", "SELECT 2"))

	won := decodeCreated(t, first)
	requireViewAlreadyExists(t, second)
	if _, ok := fc.entries[path.Join(s3tables.TablesPath, strings.TrimPrefix(won.MetadataLocation, "s3://"))]; !ok {
		t.Error("losing create removed the registered view's metadata")
	}
	for p, entry := range fc.entries {
		if !entry.IsDirectory && strings.HasSuffix(p, ".metadata.json") && p != path.Join(s3tables.TablesPath, strings.TrimPrefix(won.MetadataLocation, "s3://")) {
			t.Errorf("losing create left %s", p)
		}
	}
}

func TestCreateViewRegistersNothingWhenMetadataWriteFails(t *testing.T) {
	const bucket = "warehouse"
	fc := newMemFiler()
	seedNamespace(fc, bucket, "ns", s3_constants.AccountAdminId)
	fc.failFileCreate = errors.New("disk full")
	s := NewServer(fc, nil)

	w := httptest.NewRecorder()
	s.handleCreateView(w, newCreateViewRequest(t, "ns", "v", "SELECT 1"))
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d (body: %s)", w.Code, http.StatusInternalServerError, w.Body.String())
	}

	if _, ok := fc.entries[s3tables.GetTablePath(bucket, "ns", "v")]; ok {
		t.Fatalf("view entry left behind after metadata write failure")
	}
}

// metadataWriteFiler runs onMetadataWrite before each metadata file it stores,
// and fails the write with the error that returns.
type metadataWriteFiler struct {
	*memFiler
	onMetadataWrite func() error
}

func (f *metadataWriteFiler) WithFilerClient(_ bool, fn func(client filer_pb.SeaweedFilerClient) error) error {
	return fn(f)
}

func (f *metadataWriteFiler) CreateEntry(ctx context.Context, in *filer_pb.CreateEntryRequest, opts ...grpc.CallOption) (*filer_pb.CreateEntryResponse, error) {
	if strings.HasSuffix(in.Entry.Name, ".metadata.json") {
		if err := f.onMetadataWrite(); err != nil {
			return nil, err
		}
	}
	return f.memFiler.CreateEntry(ctx, in, opts...)
}

// A create that stops before its metadata file is stored must leave no view
// behind: its metadata-location would hold nothing.
func TestCreateViewStoresTheMetadataFileBeforeTheViewIsVisible(t *testing.T) {
	const bucket = "warehouse"
	fc := newMemFiler()
	seedNamespace(fc, bucket, "ns", s3_constants.AccountAdminId)
	writes := 0
	s := NewServer(&metadataWriteFiler{fc, func() error {
		writes++
		if _, ok := fc.entries[s3tables.GetTablePath(bucket, "ns", "v")]; ok {
			t.Error("view registered before its metadata file was stored")
		}
		return nil
	}}, nil)

	w := httptest.NewRecorder()
	s.handleCreateView(w, newCreateViewRequest(t, "ns", "v", "SELECT 1"))
	created := decodeCreated(t, w)
	if writes != 1 {
		t.Fatalf("metadata writes = %d, want 1", writes)
	}
	if _, ok := fc.entries[path.Join(s3tables.TablesPath, strings.TrimPrefix(created.MetadataLocation, "s3://"))]; !ok {
		t.Fatalf("no file at metadata-location %s", created.MetadataLocation)
	}
}

// A failed create must not take down the view another request has under the name.
func TestCreateViewThatFailsKeepsAnotherRequestsView(t *testing.T) {
	const bucket = "warehouse"
	fc := newMemFiler()
	seedNamespace(fc, bucket, "ns", s3_constants.AccountAdminId)
	viewPath := s3tables.GetTablePath(bucket, "ns", "v")
	s := NewServer(&metadataWriteFiler{fc, func() error {
		delete(fc.entries, viewPath)
		other := httptest.NewRecorder()
		NewServer(fc, nil).handleCreateView(other, newCreateViewRequest(t, "ns", "v", "SELECT 2"))
		decodeCreated(t, other)
		return errors.New("disk full")
	}}, nil)

	w := httptest.NewRecorder()
	s.handleCreateView(w, newCreateViewRequest(t, "ns", "v", "SELECT 1"))
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d (body: %s)", w.Code, http.StatusInternalServerError, w.Body.String())
	}
	if _, ok := fc.entries[viewPath]; !ok {
		t.Fatal("the failed create removed another request's view")
	}
}

func TestCreateViewRefusedCallerWritesNothing(t *testing.T) {
	const bucket = "warehouse"
	fc := newMemFiler()
	seedNamespace(fc, bucket, "ns", "alice")
	s := NewServer(&metadataWriteFiler{fc, func() error {
		t.Error("metadata file written for a caller who may not create the view")
		return nil
	}}, nil)
	before := len(fc.entries)

	r := newCreateViewRequest(t, "ns", "v", "SELECT 1")
	r = r.WithContext(s3_constants.SetIdentityNameInContext(r.Context(), "mallory"))
	w := httptest.NewRecorder()
	s.handleCreateView(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d (body: %s)", w.Code, http.StatusForbidden, w.Body.String())
	}
	if len(fc.entries) != before {
		t.Fatalf("entries = %d, want %d", len(fc.entries), before)
	}
}

// A losing create removes what it wrote even when its client is gone, and does
// not wait on the filer for that without a limit.
func TestCreateThatLosesTheRaceCleansUpAfterADisconnect(t *testing.T) {
	const bucket = "warehouse"
	for name, tc := range map[string]struct {
		request func(comment string) *http.Request
		create  func(*Server, http.ResponseWriter, *http.Request)
	}{
		"view": {
			func(comment string) *http.Request {
				return newCreateViewRequest(t, "ns", "entry", "SELECT '"+comment+"'")
			},
			(*Server).handleCreateView,
		},
		"table": {
			func(comment string) *http.Request {
				return newCreateTableRequest(t, bucket, "ns", `{"name":"entry","properties":{"comment":"`+comment+`"}}`, s3_constants.AccountAdminId)
			},
			(*Server).handleCreateTable,
		},
	} {
		t.Run(name, func(t *testing.T) {
			fc := newMemFiler()
			seedNamespace(fc, bucket, "ns", s3_constants.AccountAdminId)
			r := tc.request("loser")
			ctx, disconnect := context.WithCancel(r.Context())
			var won createdResult
			purged := false
			s := NewServer(&metadataWriteFiler{fc, func() error {
				first := httptest.NewRecorder()
				tc.create(NewServer(fc, nil), first, tc.request("winner"))
				won = decodeCreated(t, first)
				disconnect()
				fc.onDelete = func(ctx context.Context, in *filer_pb.DeleteEntryRequest) {
					if _, bounded := ctx.Deadline(); !bounded {
						t.Errorf("delete of %s/%s has no deadline", in.Directory, in.Name)
					}
					purged = purged || in.IsRecursive && ctx.Err() == nil
				}
				return nil
			}}, nil)

			tc.create(s, httptest.NewRecorder(), r.WithContext(ctx))
			if !purged {
				t.Error("losing create did not purge its directory")
			}
			for p := range fc.entries {
				if strings.HasSuffix(p, ".metadata.json") && p != path.Join(s3tables.TablesPath, strings.TrimPrefix(won.MetadataLocation, "s3://")) {
					t.Errorf("losing create left %s", p)
				}
			}
		})
	}
}

// Deleting a namespace takes the metadata file staged in it along, so a create
// must not register that file in a namespace created again under the name.
func TestCreateIsRefusedWhenItsNamespaceWasReplaced(t *testing.T) {
	const bucket = "warehouse"
	for name, create := range map[string]func(*Server, http.ResponseWriter){
		"view": func(s *Server, w http.ResponseWriter) {
			s.handleCreateView(w, newCreateViewRequest(t, "ns", "entry", "SELECT 1"))
		},
		"table": func(s *Server, w http.ResponseWriter) {
			s.handleCreateTable(w, newCreateTableRequest(t, bucket, "ns", `{"name":"entry"}`, s3_constants.AccountAdminId))
		},
	} {
		t.Run(name, func(t *testing.T) {
			fc := newMemFiler()
			seedNamespace(fc, bucket, "ns", s3_constants.AccountAdminId)
			staged := false
			s := NewServer(&metadataWriteFiler{fc, func() error {
				staged = true
				namespacePath := s3tables.GetNamespacePath(bucket, "ns")
				if _, err := fc.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: path.Dir(namespacePath), Name: path.Base(namespacePath)}); err != nil {
					return err
				}
				meta, _ := json.Marshal(map[string]any{"namespace": []string{"ns"}, "ownerAccountId": s3_constants.AccountAdminId, "createdAt": time.Now()})
				fc.seed(namespacePath, &filer_pb.Entry{Name: "ns", IsDirectory: true, Extended: map[string][]byte{s3tables.ExtendedKeyMetadata: meta}})
				return nil
			}}, nil)

			w := httptest.NewRecorder()
			create(s, w)
			if !staged {
				t.Fatal("no metadata file was staged")
			}
			if w.Code != http.StatusNotFound {
				t.Errorf("status = %d, want %d (body: %s)", w.Code, http.StatusNotFound, w.Body.String())
			}
			if _, ok := fc.entries[s3tables.GetTablePath(bucket, "ns", "entry")]; ok {
				t.Error("registered in the namespace that replaced the one the create was authorized in")
			}
		})
	}
}
