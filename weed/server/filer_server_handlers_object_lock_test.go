package weed_server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/constants"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const lockedVersionPath = "/test-buckets/b/k.versions/v_1"

func objectLockCases() []struct {
	name   string
	lock   map[string][]byte
	locked bool
} {
	until := func(d time.Duration) []byte {
		return []byte(strconv.FormatInt(time.Now().Add(d).Unix(), 10))
	}
	return []struct {
		name   string
		lock   map[string][]byte
		locked bool
	}{
		{name: "compliance", lock: map[string][]byte{s3_constants.ExtObjectLockModeKey: []byte(s3_constants.RetentionModeCompliance), s3_constants.ExtRetentionUntilDateKey: until(time.Hour)}, locked: true},
		{name: "governance", lock: map[string][]byte{s3_constants.ExtObjectLockModeKey: []byte(s3_constants.RetentionModeGovernance), s3_constants.ExtRetentionUntilDateKey: until(time.Hour)}, locked: true},
		{name: "legal hold", lock: map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)}, locked: true},
		{name: "retention over", lock: map[string][]byte{s3_constants.ExtObjectLockModeKey: []byte(s3_constants.RetentionModeCompliance), s3_constants.ExtRetentionUntilDateKey: until(-time.Hour)}},
		{name: "no lock"},
	}
}

// newObjectLockServer serves a bucket holding an unlocked object and a version
// carrying lock, and a file outside the buckets folder carrying the same keys.
func newObjectLockServer(t *testing.T, lock map[string][]byte) (*FilerServer, *renameTestStore) {
	t.Helper()
	store := newRenameTestStore()
	for i, dir := range []string{"/test-buckets", "/test-buckets/b", "/test-buckets/b/k.versions", "/out"} {
		store.entries[dir] = newDirectoryEntry(dir, uint64(i+1))
	}
	for i, file := range []string{"/test-buckets/b/open.txt", lockedVersionPath, "/out/k"} {
		store.entries[file] = newFileEntry(file, uint64(i+10))
		store.entries[file].Content = []byte("kept")
	}
	for _, file := range []string{lockedVersionPath, "/out/k"} {
		extended := make(map[string][]byte, len(lock))
		for k, v := range lock {
			extended[k] = v
		}
		store.entries[file].Extended = extended
	}
	server := &FilerServer{
		filer:          newRenameTestFiler(t, store),
		option:         &FilerOption{},
		entryLockTable: util.NewLockTable[util.FullPath](),
	}
	return server, store
}

func TestDeleteRefusesObjectLockedVersion(t *testing.T) {
	for _, tc := range objectLockCases() {
		for _, target := range []string{lockedVersionPath, "/test-buckets/b/k.versions?recursive=true", "/test-buckets?recursive=true"} {
			t.Run(tc.name+" "+target, func(t *testing.T) {
				server, store := newObjectLockServer(t, tc.lock)

				rec := httptest.NewRecorder()
				server.DeleteHandler(rec, httptest.NewRequest(http.MethodDelete, target, nil))
				want := http.StatusNoContent
				if tc.locked {
					want = http.StatusForbidden
				}
				if rec.Code != want {
					t.Fatalf("delete = %d, want %d; body=%q", rec.Code, want, rec.Body.String())
				}
				_, err := store.FindEntry(context.Background(), lockedVersionPath)
				if tc.locked != (err == nil) {
					t.Errorf("version after delete = %d: %v", rec.Code, err)
				}
			})
		}
	}
}

func TestDeleteIgnoresLockKeysOutsideBuckets(t *testing.T) {
	server, store := newObjectLockServer(t, objectLockCases()[0].lock)

	rec := httptest.NewRecorder()
	server.DeleteHandler(rec, httptest.NewRequest(http.MethodDelete, "/out/k", nil))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("delete = %d, want %d; body=%q", rec.Code, http.StatusNoContent, rec.Body.String())
	}
	if _, err := store.FindEntry(context.Background(), "/out/k"); err == nil {
		t.Errorf("/out/k kept after delete")
	}
}

func TestMoveRefusesObjectLockedVersion(t *testing.T) {
	for _, tc := range objectLockCases() {
		for _, move := range []struct{ name, target, source string }{
			{name: "version", target: "/test-buckets/b/moved", source: lockedVersionPath},
			{name: "directory", target: "/test-buckets/b/moved.versions", source: "/test-buckets/b/k.versions"},
			{name: "onto version", target: lockedVersionPath, source: "/test-buckets/b/open.txt"},
		} {
			t.Run(tc.name+" "+move.name, func(t *testing.T) {
				server, store := newObjectLockServer(t, tc.lock)

				rec := httptest.NewRecorder()
				server.PostHandler(rec, httptest.NewRequest(http.MethodPost, move.target+"?mv.from="+move.source, http.NoBody), 0)
				want := http.StatusNoContent
				if tc.locked {
					want = http.StatusForbidden
				}
				if rec.Code != want {
					t.Fatalf("move = %d, want %d; body=%q", rec.Code, want, rec.Body.String())
				}
				entry, err := store.FindEntry(context.Background(), lockedVersionPath)
				if tc.locked && (err != nil || string(entry.Content) != "kept") {
					t.Errorf("locked version after a refused move: %v", err)
				}
			})
		}
	}
}

func TestCopyRefusesObjectLockedDestination(t *testing.T) {
	for _, tc := range objectLockCases() {
		t.Run(tc.name, func(t *testing.T) {
			server, _ := newObjectLockServer(t, tc.lock)

			_, code, err := server.checkCopyDestination(context.Background(), lockedVersionPath, true, copyRequestPreconditions{})
			if tc.locked && code != http.StatusForbidden {
				t.Fatalf("copy over locked version = %d, %v; want %d", code, err, http.StatusForbidden)
			}
			if !tc.locked && err != nil {
				t.Fatalf("copy over unlocked version: %d, %v", code, err)
			}
		})
	}
}

func TestTaggingRefusesObjectLockedVersion(t *testing.T) {
	for _, tc := range objectLockCases() {
		for _, method := range []string{http.MethodPut, http.MethodDelete} {
			t.Run(tc.name+"/"+method, func(t *testing.T) {
				server, store := newObjectLockServer(t, tc.lock)

				r := httptest.NewRequest(method, lockedVersionPath+"?tagging", nil)
				rec := httptest.NewRecorder()
				if method == http.MethodPut {
					r.Header.Set(s3_constants.ExtRetentionUntilDateKey, "0")
					r.Header.Set(s3_constants.ExtLegalHoldKey, "OFF")
					server.PutTaggingHandler(rec, r)
				} else {
					server.DeleteTaggingHandler(rec, r)
				}
				if refused := rec.Code == http.StatusForbidden; refused != tc.locked || rec.Code >= http.StatusMultipleChoices && !refused {
					t.Fatalf("%s ?tagging = %d, locked %v; body=%q", method, rec.Code, tc.locked, rec.Body.String())
				}
				if !tc.locked {
					return
				}
				entry, err := store.FindEntry(context.Background(), lockedVersionPath)
				if err != nil {
					t.Fatalf("FindEntry: %v", err)
				}
				for k, v := range tc.lock {
					if string(entry.Extended[k]) != string(v) {
						t.Errorf("%s after a refused %s = %q, want %q", k, method, entry.Extended[k], v)
					}
				}
			})
		}
	}
}

func TestScopeWormRefusesObjectLockedVersion(t *testing.T) {
	for _, tc := range objectLockCases() {
		t.Run(tc.name, func(t *testing.T) {
			server, _ := newObjectLockServer(t, tc.lock)

			err := server.checkScopeWorm(withScopeKeepOnly(context.Background()), lockedVersionPath)
			if refused := status.Code(err) == codes.PermissionDenied; refused != tc.locked {
				t.Errorf("scoped check = %v, locked %v", err, tc.locked)
			}
			if err := server.checkScopeWorm(context.Background(), lockedVersionPath); err != nil {
				t.Errorf("unscoped check = %v", err)
			}
		})
	}
}

func TestScopeWormRefusesDirectoryHoldingObjectLockedVersion(t *testing.T) {
	for _, tc := range objectLockCases() {
		for _, op := range []struct {
			name string
			run  func(context.Context, *FilerServer) error
		}{
			{name: "recursive delete", run: func(ctx context.Context, fs *FilerServer) error {
				_, err := fs.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: "/test-buckets/b", Name: "k.versions", IsRecursive: true, IsDeleteData: true})
				return err
			}},
			{name: "rename", run: func(ctx context.Context, fs *FilerServer) error {
				_, err := fs.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: "/test-buckets/b", OldName: "k.versions", NewDirectory: "/test-buckets/b", NewName: "moved.versions"})
				return err
			}},
		} {
			t.Run(tc.name+" "+op.name, func(t *testing.T) {
				server, store := newObjectLockServer(t, tc.lock)

				err := op.run(withScopeKeepOnly(context.Background()), server)
				if refused := status.Code(err) == codes.PermissionDenied; refused != tc.locked || err != nil && !refused {
					t.Fatalf("scoped %s = %v, locked %v", op.name, err, tc.locked)
				}
				if _, err := store.FindEntry(context.Background(), lockedVersionPath); tc.locked != (err == nil) {
					t.Errorf("version after scoped %s: %v", op.name, err)
				}
			})
		}
	}
}

func TestUploadRechecksObjectLockUnderWriteLock(t *testing.T) {
	for _, tc := range objectLockCases() {
		for _, query := range []string{"", "?op=append"} {
			t.Run(tc.name+query, func(t *testing.T) {
				server, store := newObjectLockServer(t, tc.lock)
				server.option.SaveToFilerLimit = 1024

				r := httptest.NewRequest(http.MethodPut, lockedVersionPath+query, nil)
				_, err, _ := server.saveMetaData(context.Background(), r, "v_1", "", &operation.StorageOption{}, 1024, nil, nil, 3, []byte("new"))
				if refused := err != nil && err.Error() == constants.ErrMsgOperationNotPermitted; refused != tc.locked || err != nil && !refused {
					t.Fatalf("write = %v, locked %v", err, tc.locked)
				}
				entry, err := store.FindEntry(context.Background(), lockedVersionPath)
				if err != nil {
					t.Fatalf("FindEntry: %v", err)
				}
				if kept := string(entry.Content) == "kept"; kept != tc.locked {
					t.Errorf("version content after write = %q, locked %v", entry.Content, tc.locked)
				}
			})
		}
	}
}
