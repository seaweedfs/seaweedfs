package iceberg

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// unansweredFiler applies the update of the record at path and then loses the
// reply and the next lostLookups lookups of it. Calls on a cancelled context
// fail.
type unansweredFiler struct {
	*memFiler
	path        string
	lostLookups int
	landed      bool
	onUpdate    func(path string)
	// unlimited are the updates that came without a deadline
	unlimited []string
}

func (f *unansweredFiler) WithFilerClient(_ bool, fn func(client filer_pb.SeaweedFilerClient) error) error {
	return fn(f)
}

func (f *unansweredFiler) UpdateEntry(ctx context.Context, in *filer_pb.UpdateEntryRequest, opts ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	p := path.Join(in.Directory, in.Entry.Name)
	if _, limited := ctx.Deadline(); !limited {
		f.unlimited = append(f.unlimited, p)
	}
	resp, err := f.memFiler.UpdateEntry(ctx, in, opts...)
	if f.onUpdate != nil {
		f.onUpdate(p)
	}
	if ctx.Err() != nil {
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	if err == nil && p == f.path {
		f.landed = true
		return nil, status.Error(codes.Unavailable, "reply lost")
	}
	return resp, err
}

func (f *unansweredFiler) LookupDirectoryEntry(ctx context.Context, in *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if ctx.Err() != nil {
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	if f.landed && f.lostLookups > 0 && path.Join(in.Directory, in.Name) == f.path {
		f.lostLookups--
		return nil, status.Error(codes.Unavailable, "connection lost")
	}
	return f.memFiler.LookupDirectoryEntry(ctx, in, opts...)
}

// requireRecordFile checks that the metadata file the record points at exists
// and returns its location.
func requireRecordFile(t *testing.T, fc *memFiler, name string) string {
	t.Helper()
	entry := fc.entries[s3tables.GetTablePath(registerTestBucket, "finance", name)]
	var stored struct {
		MetadataLocation string `json:"metadataLocation"`
	}
	if entry == nil || json.Unmarshal(entry.Extended[s3tables.ExtendedKeyMetadata], &stored) != nil {
		t.Fatalf("no record of %s", name)
	}
	file := path.Join(s3tables.TablesPath, strings.TrimPrefix(stored.MetadataLocation, "s3://"))
	if fc.entries[file] == nil {
		t.Errorf("%s points at %s, which is gone", name, stored.MetadataLocation)
	}
	return stored.MetadataLocation
}

func startUnansweredCatalog(t *testing.T, names ...string) (*unansweredFiler, *Server) {
	t.Helper()
	fc := &unansweredFiler{memFiler: newMemFiler()}
	seedNamespace(fc.memFiler, registerTestBucket, "finance", "alice")
	s := NewServer(fc, nil)
	for _, name := range names {
		location, _ := seedRegistrableMetadata(t, fc.memFiler, name)
		w := httptest.NewRecorder()
		s.handleRegisterTable(w, registerTableRequest(name, location))
		if w.Code != http.StatusOK {
			t.Fatalf("register %s: %d (%s)", name, w.Code, w.Body.String())
		}
	}
	return fc, s
}

func catalogRequest(target, body string, vars map[string]string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, target, strings.NewReader(body))
	vars["prefix"] = registerTestBucket
	r = mux.SetURLVars(r, vars)
	return r.WithContext(s3_constants.SetIdentityNameInContext(r.Context(), "alice"))
}

const setCommitted = `"requirements":[],"updates":[{"action":"set-properties","updates":{"committed":"true"}}]}`

func transactionRequest() *http.Request {
	change := func(name string) string {
		return `{"identifier":{"namespace":["finance"],"name":"` + name + `"},` + setCommitted
	}
	return catalogRequest("/v1/"+registerTestBucket+"/transactions/commit",
		`{"table-changes":[`+change("a")+`,`+change("b")+`]}`, map[string]string{})
}

// A commit whose outcome is not known leaves the metadata file it wrote: the
// record may point at it.
func TestUnansweredCommitKeepsItsMetadataFile(t *testing.T) {
	t.Run("table", func(t *testing.T) {
		fc, s := startUnansweredCatalog(t, "a")
		before := requireRecordFile(t, fc.memFiler, "a")
		fc.path, fc.lostLookups = s3tables.GetTablePath(registerTestBucket, "finance", "a"), 1
		w := httptest.NewRecorder()
		s.handleUpdateTable(w, catalogRequest("/v1/tables/a", `{`+setCommitted, map[string]string{"namespace": "finance", "table": "a"}))
		if w.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d (%s), want 500", w.Code, w.Body.String())
		}
		if requireRecordFile(t, fc.memFiler, "a") == before {
			t.Fatal("the commit did not land")
		}
	})
	t.Run("view", func(t *testing.T) {
		fc, s := startUnansweredCatalog(t)
		w := httptest.NewRecorder()
		s.handleCreateView(w, catalogRequest("/v1/views", `{"name":"v","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","type":"long","required":false}]},`+
			`"view-version":{"version-id":1,"schema-id":0,"timestamp-ms":1700000000000,"summary":{},"representations":[{"type":"sql","sql":"select 1","dialect":"spark"}],"default-namespace":["finance"]},"properties":{}}`,
			map[string]string{"namespace": "finance"}))
		if w.Code != http.StatusOK {
			t.Fatalf("create view: %d (%s)", w.Code, w.Body.String())
		}
		before := requireRecordFile(t, fc.memFiler, "v")
		fc.path, fc.lostLookups = s3tables.GetTablePath(registerTestBucket, "finance", "v"), 1
		w = httptest.NewRecorder()
		s.handleUpdateView(w, catalogRequest("/v1/views/v", `{`+setCommitted, map[string]string{"namespace": "finance", "view": "v"}))
		if w.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d (%s), want 500", w.Code, w.Body.String())
		}
		if requireRecordFile(t, fc.memFiler, "v") == before {
			t.Fatal("the commit did not land")
		}
	})
	t.Run("transaction", func(t *testing.T) {
		fc, s := startUnansweredCatalog(t, "a", "b")
		beforeA, beforeB := requireRecordFile(t, fc.memFiler, "a"), requireRecordFile(t, fc.memFiler, "b")
		fc.path, fc.lostLookups = s3tables.GetTablePath(registerTestBucket, "finance", "b"), 1<<30
		w := httptest.NewRecorder()
		s.handleCommitTransaction(w, transactionRequest())
		if w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), "CommitStateUnknownException") {
			t.Fatalf("status = %d (%s), want an unknown state", w.Code, w.Body.String())
		}
		if requireRecordFile(t, fc.memFiler, "a") != beforeA {
			t.Error("a was not rolled back")
		}
		if requireRecordFile(t, fc.memFiler, "b") == beforeB {
			t.Fatal("the commit of b did not land")
		}
	})
}

// A lost answer does not fail the transaction when its table is then found
// committed.
func TestTransactionFindsAnUnansweredUpdateCommitted(t *testing.T) {
	fc, s := startUnansweredCatalog(t, "a", "b")
	beforeA, beforeB := requireRecordFile(t, fc.memFiler, "a"), requireRecordFile(t, fc.memFiler, "b")
	fc.path, fc.lostLookups = s3tables.GetTablePath(registerTestBucket, "finance", "b"), 1
	w := httptest.NewRecorder()
	s.handleCommitTransaction(w, transactionRequest())
	if w.Code != http.StatusNoContent {
		t.Fatalf("status = %d (%s), want a committed transaction", w.Code, w.Body.String())
	}
	if requireRecordFile(t, fc.memFiler, "a") == beforeA || requireRecordFile(t, fc.memFiler, "b") == beforeB {
		t.Error("the transaction was committed for a part of its tables")
	}
	if len(fc.unlimited) != 0 {
		t.Errorf("updates without a deadline: %v", fc.unlimited)
	}
}

// A client that leaves while the first table is committed does not leave half
// of its transaction behind.
func TestTransactionFinishesWithoutItsClient(t *testing.T) {
	fc, s := startUnansweredCatalog(t, "a", "b")
	beforeA, beforeB := requireRecordFile(t, fc.memFiler, "a"), requireRecordFile(t, fc.memFiler, "b")
	r := transactionRequest()
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	fc.onUpdate = func(p string) {
		if p == s3tables.GetTablePath(registerTestBucket, "finance", "a") {
			cancel()
		}
	}
	s.handleCommitTransaction(httptest.NewRecorder(), r.WithContext(ctx))
	if ctx.Err() == nil {
		t.Fatal("the client never left")
	}
	if requireRecordFile(t, fc.memFiler, "a") == beforeA || requireRecordFile(t, fc.memFiler, "b") == beforeB {
		t.Error("the transaction was committed for a part of its tables")
	}
	if len(fc.unlimited) != 0 {
		t.Errorf("updates without a deadline: %v", fc.unlimited)
	}
}

// changeRecord changes the stored record of a table like another request would.
func changeRecord(t *testing.T, fc *memFiler, name string, change func(record map[string]any)) {
	t.Helper()
	entry := fc.entries[s3tables.GetTablePath(registerTestBucket, "finance", name)]
	var record map[string]any
	if err := json.Unmarshal(entry.Extended[s3tables.ExtendedKeyMetadata], &record); err != nil {
		t.Fatal(err)
	}
	change(record)
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	entry.Extended[s3tables.ExtendedKeyMetadata] = data
}

// A table whose update was not answered is rolled back only while it is as the
// transaction left it.
func TestRollbackKeepsALaterChangeOfAnUnansweredTable(t *testing.T) {
	for name, tc := range map[string]struct {
		change     func(record map[string]any)
		rolledBack bool
	}{
		"its own update": {nil, true},
		"another version": {func(record map[string]any) {
			record["versionToken"], record["metadataVersion"] = "later", 9
		}, false},
		"other metadata": {func(record map[string]any) {
			record["versionToken"] = "later"
			record["metadata"].(map[string]any)["fullMetadata"].(map[string]any)["properties"] = map[string]any{"later": "true"}
		}, false},
		"no stored metadata": {func(record map[string]any) {
			record["versionToken"] = "later"
			delete(record["metadata"].(map[string]any), "fullMetadata")
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			fc, s := startUnansweredCatalog(t, "a", "b")
			beforeA, beforeB := requireRecordFile(t, fc.memFiler, "a"), requireRecordFile(t, fc.memFiler, "b")
			fc.path, fc.lostLookups = s3tables.GetTablePath(registerTestBucket, "finance", "a"), 1
			var changed []byte
			fc.onUpdate = func(p string) {
				if p != fc.path {
					return
				}
				fc.onUpdate = nil
				if tc.change != nil {
					changeRecord(t, fc.memFiler, "a", tc.change)
				}
				changed = fc.entries[p].Extended[s3tables.ExtendedKeyMetadata]
				// so that the transaction fails at b
				changeRecord(t, fc.memFiler, "b", func(record map[string]any) { record["versionToken"] = "later" })
			}
			w := httptest.NewRecorder()
			s.handleCommitTransaction(w, transactionRequest())
			afterA := requireRecordFile(t, fc.memFiler, "a")
			if requireRecordFile(t, fc.memFiler, "b") != beforeB {
				t.Error("b was committed")
			}
			if tc.rolledBack {
				if w.Code != http.StatusConflict || afterA != beforeA {
					t.Errorf("status = %d (%s), a at %s, want a conflict and a rolled back", w.Code, w.Body.String(), afterA)
				}
				return
			}
			if w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), "CommitStateUnknownException") {
				t.Errorf("status = %d (%s), want an unknown state", w.Code, w.Body.String())
			}
			if string(fc.entries[fc.path].Extended[s3tables.ExtendedKeyMetadata]) != string(changed) {
				t.Error("the rollback undid the later change of a")
			}
		})
	}
}

// endingContext is a request whose deadline a test can let pass.
type endingContext struct {
	context.Context
	deadline time.Time
}

func (c *endingContext) Deadline() (time.Time, bool) { return c.deadline, true }

// A deadline that ends one table's update does not end the rollback.
func TestRollbackRunsPastTheDeadlineOfTheRequest(t *testing.T) {
	fc, s := startUnansweredCatalog(t, "a", "b")
	beforeA, beforeB := requireRecordFile(t, fc.memFiler, "a"), requireRecordFile(t, fc.memFiler, "b")
	r := transactionRequest()
	ctx := &endingContext{r.Context(), time.Now().Add(time.Hour)}
	landed := false
	fc.onUpdate = func(string) {
		landed = true
		ctx.deadline = time.Unix(1, 0)
	}
	w := httptest.NewRecorder()
	s.handleCommitTransaction(w, r.WithContext(ctx))
	if !landed || w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), "CommitStateUnknownException") {
		t.Fatalf("status = %d (%s), want an unknown state after a was updated", w.Code, w.Body.String())
	}
	if requireRecordFile(t, fc.memFiler, "a") != beforeA || requireRecordFile(t, fc.memFiler, "b") != beforeB {
		t.Error("the transaction was not rolled back")
	}
}
