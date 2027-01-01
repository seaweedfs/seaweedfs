package iceberg

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"path"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_objectlock"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// newRetentionFiler holds a namespace "ns" in a bucket whose default retention
// is 30 days.
func newRetentionFiler(bucket string) *memFiler {
	fc := newMemFiler()
	seedNamespace(fc, bucket, "ns", s3_constants.AccountAdminId)
	fc.entries[s3tables.GetTableBucketPath(bucket)].Extended = map[string][]byte{
		s3_constants.ExtObjectLockEnabledKey:     []byte(s3_constants.ObjectLockEnabled),
		s3_constants.ExtObjectLockDefaultModeKey: []byte(s3_constants.RetentionModeCompliance),
		s3_constants.ExtObjectLockDefaultDaysKey: []byte("30"),
	}
	return fc
}

func retainedFor30Days(entry *filer_pb.Entry) bool {
	now := time.Now()
	return s3_objectlock.EntryHasActiveLock(entry, now.AddDate(0, 0, 29)) && !s3_objectlock.EntryHasActiveLock(entry, now.AddDate(0, 0, 31))
}

func TestCatalogFilesGetTheDefaultRetention(t *testing.T) {
	const bucket = "warehouse"
	fc := newRetentionFiler(bucket)
	s := NewServer(fc, nil)
	tableVars := map[string]string{"prefix": bucket, "namespace": "ns", "table": "t"}
	commit := httptest.NewRequest(http.MethodPost, "/v1/"+bucket+"/namespaces/ns/tables/t",
		strings.NewReader(`{"requirements":[],"updates":[{"action":"set-properties","updates":{"a":"b"}}]}`))
	commit = mux.SetURLVars(commit, tableVars)
	commit = commit.WithContext(s3_constants.SetIdentityNameInContext(commit.Context(), s3_constants.AccountAdminId))

	for _, step := range []struct {
		name   string
		handle http.HandlerFunc
		r      *http.Request
	}{
		{"create table", s.handleCreateTable, newCreateTableRequest(t, bucket, "ns", `{"name":"t"}`, s3_constants.AccountAdminId)},
		{"commit", s.handleUpdateTable, commit},
		{"create view", s.handleCreateView, newCreateViewRequest(t, "ns", "v", "SELECT 1")},
	} {
		before := len(metadataFilesOf(fc))
		w := httptest.NewRecorder()
		step.handle(w, step.r)
		if w.Code != http.StatusOK {
			t.Fatalf("%s: status = %d (body: %s)", step.name, w.Code, w.Body.String())
		}
		files := metadataFilesOf(fc)
		if len(files) != before+1 {
			t.Fatalf("%s: %d metadata files, want %d", step.name, len(files), before+1)
		}
		for p, entry := range files {
			if !retainedFor30Days(entry) {
				t.Errorf("%s: %s is not under the default retention: %v", step.name, p, entry.Extended)
			}
		}
	}

	// The files of a staged create are scratch, and DeleteTableBucket has to
	// be able to remove them.
	w := httptest.NewRecorder()
	s.handleCreateTable(w, newCreateTableRequest(t, bucket, "ns", `{"name":"staged","stage-create":true}`, s3_constants.AccountAdminId))
	if w.Code != http.StatusOK {
		t.Fatalf("stage-create: status = %d (body: %s)", w.Code, w.Body.String())
	}
	staged := 0
	for p, entry := range fc.entries {
		if !entry.IsDirectory && strings.Contains(p, stageCreateMarkerDirName) {
			staged++
			if s3_objectlock.EntryHasActiveLock(entry, time.Now()) {
				t.Errorf("staged file %s is under retention", p)
			}
		}
	}
	if staged != 2 {
		t.Errorf("staged files = %d, want the metadata file and its marker", staged)
	}
}

func metadataFilesOf(fc *memFiler) map[string]*filer_pb.Entry {
	files := map[string]*filer_pb.Entry{}
	for p, entry := range fc.entries {
		if strings.HasSuffix(p, ".metadata.json") {
			files[p] = entry
		}
	}
	return files
}

// The file of a create the catalog refused was never part of a table, so its
// retention does not keep it or its directory.
func TestLosingCreateRemovesItsFileUnderDefaultRetention(t *testing.T) {
	const bucket = "warehouse"
	fc := newRetentionFiler(bucket)
	request := func() *http.Request {
		return newCreateTableRequest(t, bucket, "ns", `{"name":"t"}`, s3_constants.AccountAdminId)
	}
	var won createdResult
	s := NewServer(&metadataWriteFiler{fc, func() error {
		first := httptest.NewRecorder()
		NewServer(fc, nil).handleCreateTable(first, request())
		won = decodeCreated(t, first)
		return nil
	}}, nil)

	w := httptest.NewRecorder()
	s.handleCreateTable(w, request())
	if w.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d (body: %s)", w.Code, http.StatusConflict, w.Body.String())
	}
	wonPath := path.Join(s3tables.TablesPath, strings.TrimPrefix(won.MetadataLocation, "s3://"))
	files := metadataFilesOf(fc)
	if len(files) != 1 || !retainedFor30Days(files[wonPath]) {
		t.Errorf("metadata files = %v, want only the retained %s", files, wonPath)
	}
	for p := range fc.entries {
		if path.Base(p) == "metadata" && p != path.Dir(wonPath) {
			t.Errorf("the losing create left %s", p)
		}
	}
}

// A lock put on a staged file after the catalog wrote it keeps the file, also in a
// bucket whose default retention it has.
func TestRefusedFileWithALaterLockIsKept(t *testing.T) {
	const bucket = "warehouse"
	later := strconv.FormatInt(time.Now().AddDate(1, 0, 0).Unix(), 10)
	for name, tc := range map[string]struct {
		set  map[string]string
		kept bool
	}{
		"default only":     {nil, false},
		"longer retention": {map[string]string{s3_constants.ExtRetentionUntilDateKey: later}, true},
		"legal hold":       {map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn}, true},
	} {
		t.Run(name, func(t *testing.T) {
			fc := newRetentionFiler(bucket)
			s := NewServer(fc, nil)
			file, _, token, err := s.stageOwnedMetadata(t.Context(), bucket, "ns/t", "s3://"+bucket+"/ns/t", "v2.metadata.json", []byte(`{}`))
			if err != nil {
				t.Fatal(err)
			}
			p := path.Join(metadataDirPath(bucket, "ns/t"), file)
			if !retainedFor30Days(fc.entries[p]) {
				t.Fatal("the staged file has no default retention")
			}
			for key, value := range tc.set {
				fc.entries[p].Extended[key] = []byte(value)
			}
			if err := s.deleteStagedMetadataFile(t.Context(), bucket, "ns/t", file, token); tc.kept != errors.Is(err, errStagedFileKept) || !tc.kept && err != nil {
				t.Errorf("deleteStagedMetadataFile: %v", err)
			}
			if kept := fc.entries[p] != nil; kept != tc.kept {
				t.Errorf("kept = %v, want %v", kept, tc.kept)
			}
		})
	}
}
