package iceberg

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const setPropertyUpdate = `"updates":[{"action":"set-properties","updates":{"k":"v"}}]`

func (e *conflictEnv) post(target, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/"+conflictBucket+"/"+target, strings.NewReader(body)))
	return rec
}

func (e *conflictEnv) commitTransaction(names ...string) *httptest.ResponseRecorder {
	var changes []string
	for _, name := range names {
		changes = append(changes, `{"identifier":{"namespace":["`+conflictNamespace+`"],"name":"`+name+`"},`+setPropertyUpdate+`}`)
	}
	return e.post("transactions/commit", `{"table-changes":[`+strings.Join(changes, ",")+`]}`)
}

func (e *conflictEnv) createdTable() {
	e.t.Helper()
	if rec := e.createTable(conflictTableBody("col", "")); rec.Code != http.StatusOK {
		e.t.Fatalf("create table = %d (%s)", rec.Code, rec.Body.String())
	}
}

// placedAt runs create with new entries placed in a directory dir of the namespace.
func placedAt(dir string, create func()) {
	placed := placeNewEntry
	defer func() { placeNewEntry = placed }()
	placeNewEntry = func(string, string) string { return "s3://" + conflictBucket + "/" + conflictNamespace + "/" + dir }
	create()
}

func (e *conflictEnv) createdOtherTable(name string) {
	e.t.Helper()
	placedAt(name, func() {
		if rec := e.createTable(strings.Replace(conflictTableBody("col", ""), conflictTable, name, 1)); rec.Code != http.StatusOK {
			e.t.Fatalf("create table %s = %d (%s)", name, rec.Code, rec.Body.String())
		}
	})
}

func (e *conflictEnv) createdView() {
	e.t.Helper()
	body, err := io.ReadAll(newCreateViewRequest(e.t, conflictNamespace, conflictTable, "SELECT 1").Body)
	if err != nil {
		e.t.Fatal(err)
	}
	placedAt("view-files", func() {
		if rec := e.post("namespaces/"+conflictNamespace+"/views", string(body)); rec.Code != http.StatusOK {
			e.t.Fatalf("create view = %d (%s)", rec.Code, rec.Body.String())
		}
	})
}

// recordedFile is the name of the metadata file a table's or view's record points at.
func (e *conflictEnv) recordedFile(name string) string {
	e.t.Helper()
	entry := e.filer.Get(s3tables.GetNamespacePath(conflictBucket, conflictNamespace), name)
	var record struct {
		MetadataLocation string `json:"metadataLocation"`
	}
	if err := json.Unmarshal(entry.GetExtended()[s3tables.ExtendedKeyMetadata], &record); err != nil {
		e.t.Fatalf("record of %s: %v", name, err)
	}
	return path.Base(record.MetadataLocation)
}

func (e *conflictEnv) retain(dir, name string) {
	e.t.Helper()
	entry := e.filer.Get(dir, name)
	if entry == nil {
		e.t.Fatalf("no %s in %s to retain", name, dir)
	}
	entry.Extended[s3_constants.ExtObjectLockModeKey] = []byte(s3_constants.RetentionModeCompliance)
	entry.Extended[s3_constants.ExtRetentionUntilDateKey] = []byte(strconv.FormatInt(time.Now().Add(24*time.Hour).Unix(), 10))
	if _, err := e.filer.Client.UpdateEntry(e.t.Context(), &filer_pb.UpdateEntryRequest{Directory: dir, Entry: entry}); err != nil {
		e.t.Fatal(err)
	}
}

func onRecord(name string, fn func() error) func(*filer_pb.UpdateEntryRequest) error {
	return func(in *filer_pb.UpdateEntryRequest) error {
		if path.Join(in.Directory, in.Entry.Name) != s3tables.GetTablePath(conflictBucket, conflictNamespace, name) {
			return nil
		}
		return fn()
	}
}

// loseRecord loses the answer to the next update of a record, and the lookups
// after it that would find the update stored.
func (e *conflictEnv) loseRecord(name string) {
	lost := status.Error(codes.Unavailable, "connection lost")
	e.hooks.updateReply = onRecord(name, func() error {
		e.hooks.lookupErr = func(in *filer_pb.LookupDirectoryEntryRequest) error {
			if path.Join(in.Directory, in.Name) != s3tables.GetTablePath(conflictBucket, conflictNamespace, name) {
				return nil
			}
			return lost
		}
		return lost
	})
}

// A commit that fails removes the metadata file it staged, and only that one:
// not a file that took its path, one under Object Lock or one the record may
// point at.
func TestFailedCommitRemovesOnlyItsOwnMetadataFile(t *testing.T) {
	const v1, v2 = "v1.metadata.json", "v2.metadata.json"
	replacement := []byte(`{"replacement":true}`)
	gone := func() error { return status.Error(codes.NotFound, "not found") }

	commits := map[string]struct {
		dir    string
		create func(e *conflictEnv)
		commit func(e *conflictEnv) *httptest.ResponseRecorder
	}{
		"table": {conflictTable, (*conflictEnv).createdTable, func(e *conflictEnv) *httptest.ResponseRecorder {
			return e.post("namespaces/"+conflictNamespace+"/tables/"+conflictTable, `{`+setPropertyUpdate+`}`)
		}},
		"transaction": {conflictTable, (*conflictEnv).createdTable, func(e *conflictEnv) *httptest.ResponseRecorder {
			return e.commitTransaction(conflictTable)
		}},
		"view": {"view-files", (*conflictEnv).createdView, func(e *conflictEnv) *httptest.ResponseRecorder {
			return e.post("namespaces/"+conflictNamespace+"/views/"+conflictTable, `{`+setPropertyUpdate+`}`)
		}},
	}
	cases := map[string]struct {
		arm      func(e *conflictEnv, dir string)
		files    []string
		recorded string
	}{
		"refused": {func(e *conflictEnv, _ string) {
			e.hooks.updateErr = onRecord(conflictTable, gone)
		}, []string{v1}, v1},
		"conflict": {func(e *conflictEnv, _ string) {
			e.hooks.updateErr = onRecord(conflictTable, func() error { return status.Error(codes.FailedPrecondition, "changed") })
		}, []string{v1}, v1},
		"another file took the path": {func(e *conflictEnv, dir string) {
			e.hooks.updateErr = onRecord(conflictTable, func() error {
				e.filer.BeforeDelete = func() {
					if err := e.server.saveMetadataFile(e.t.Context(), conflictBucket, path.Join(conflictNamespace, dir), v2, replacement, false); err != nil {
						e.t.Errorf("replace staged file: %v", err)
					}
				}
				return gone()
			})
		}, []string{v1, v2}, v1},
		"locked": {func(e *conflictEnv, dir string) {
			e.hooks.updateErr = onRecord(conflictTable, func() error {
				e.retain(metadataDirPath(conflictBucket, path.Join(conflictNamespace, dir)), v2)
				return gone()
			})
		}, []string{v1, v2}, v1},
		"stored but the answer was lost": {func(e *conflictEnv, _ string) {
			e.loseRecord(conflictTable)
		}, []string{v1, v2}, v2},
		"stored but answered as refused": {func(e *conflictEnv, _ string) {
			e.hooks.updateReply = onRecord(conflictTable, gone)
		}, []string{v1, v2}, v2},
	}
	for commitName, commit := range commits {
		for caseName, tc := range cases {
			t.Run(commitName+"/"+caseName, func(t *testing.T) {
				e := newConflictEnv(t)
				commit.create(e)
				tc.arm(e, commit.dir)
				if rec := commit.commit(e); rec.Code < 400 {
					t.Fatalf("commit = %d (%s), want a failure", rec.Code, rec.Body.String())
				}
				dir := metadataDirPath(conflictBucket, path.Join(conflictNamespace, commit.dir))
				if files := e.metadataFilesIn(dir); !slices.Equal(files, tc.files) {
					t.Errorf("metadata files = %v, want %v", files, tc.files)
				}
				if got := e.recordedFile(conflictTable); got != tc.recorded {
					t.Errorf("the record points at %s, want %s", got, tc.recorded)
				}
				if caseName == "another file took the path" {
					if entry := e.filer.Get(dir, v2); string(entry.GetContent()) != string(replacement) {
						t.Errorf("%s = %s, want the replacement", v2, entry.GetContent())
					}
				}
			})
		}
	}
}

// A transaction that cannot store a metadata file wrote nothing under that
// name, so a file that is there already stays; the files it did store go.
func TestTransactionThatCannotStageKeepsExistingFiles(t *testing.T) {
	e := newConflictEnv(t)
	e.createdTable()
	e.createdOtherTable("other")
	if err := e.server.saveMetadataFile(t.Context(), conflictBucket, path.Join(conflictNamespace, conflictTable), "v2.metadata.json", []byte(`{"kept":true}`), true); err != nil {
		t.Fatal(err)
	}
	otherDir := metadataDirPath(conflictBucket, path.Join(conflictNamespace, "other"))
	stagedOther := false
	e.filer.OnCreate(func(in *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		if in.Directory == otherDir {
			stagedOther = true
		}
		if in.Directory == e.metadataDir() {
			return &filer_pb.CreateEntryResponse{Error: "read only", ErrorCode: filer_pb.FilerError_READ_ONLY}, nil
		}
		return nil, nil
	})

	if rec := e.commitTransaction("other", conflictTable); rec.Code != http.StatusInternalServerError {
		t.Fatalf("transaction = %d (%s), want 500", rec.Code, rec.Body.String())
	}
	if entry := e.filer.Get(e.metadataDir(), "v2.metadata.json"); string(entry.GetContent()) != `{"kept":true}` {
		t.Errorf("v2.metadata.json = %q, want the file that was there", entry.GetContent())
	}
	if !stagedOther || e.filer.Get(otherDir, "v2.metadata.json") != nil {
		t.Errorf("staged=%v, want the file of the other table staged and removed", stagedOther)
	}
}

// When the last flip of a transaction may have landed, the tables before it
// are rolled back and lose their new files, unless those were locked since.
func TestTransactionWithALostAnswerKeepsTheFileInUse(t *testing.T) {
	for _, locked := range []bool{false, true} {
		t.Run("locked="+strconv.FormatBool(locked), func(t *testing.T) {
			e := newConflictEnv(t)
			e.createdTable()
			e.createdOtherTable("other")
			otherDir := metadataDirPath(conflictBucket, path.Join(conflictNamespace, "other"))
			e.loseRecord(conflictTable)
			e.hooks.afterUpdate = func(*filer_pb.UpdateEntryRequest) {
				if locked && e.recordedFile(conflictTable) == "v2.metadata.json" {
					e.retain(otherDir, "v2.metadata.json")
				}
			}

			if rec := e.commitTransaction("other", conflictTable); rec.Code != http.StatusInternalServerError {
				t.Fatalf("transaction = %d (%s), want 500", rec.Code, rec.Body.String())
			}
			if got := e.recordedFile(conflictTable); got != "v2.metadata.json" || e.filer.Get(e.metadataDir(), got) == nil {
				t.Errorf("the record points at %s, want v2.metadata.json and the file kept", got)
			}
			if got := e.recordedFile("other"); got != "v1.metadata.json" {
				t.Errorf("the record of other points at %s, want v1.metadata.json", got)
			}
			if kept := e.filer.Get(otherDir, "v2.metadata.json") != nil; kept != locked {
				t.Errorf("the rolled-back file is kept: %v, want %v", kept, locked)
			}
		})
	}
}
