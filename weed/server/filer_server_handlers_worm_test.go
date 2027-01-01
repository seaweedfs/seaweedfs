package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// newWormTreeServer serves /b/open.txt and /b/keep/sub/locked.txt, with a WORM
// rule on /b/keep/ and locked.txt write-once since enforcedAt, if set.
func newWormTreeServer(t *testing.T, enforcedAt time.Time, retentionSeconds uint64) (*FilerServer, *renameTestStore) {
	t.Helper()
	store := newRenameTestStore()
	for i, dir := range []string{"/b", "/b/keep", "/b/keep/sub", "/out"} {
		store.entries[dir] = newDirectoryEntry(dir, uint64(i+1))
	}
	for i, file := range []string{"/b/open.txt", "/b/keep/sub/locked.txt"} {
		store.entries[file] = newFileEntry(file, uint64(i+10))
		store.entries[file].Content = []byte("kept")
	}
	if !enforcedAt.IsZero() {
		store.entries["/b/keep/sub/locked.txt"].WORMEnforcedAtTsNs = enforcedAt.UnixNano()
	}
	server := &FilerServer{
		filer:          newRenameTestFiler(t, store),
		option:         &FilerOption{},
		entryLockTable: util.NewLockTable[util.FullPath](),
	}
	if err := server.filer.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{
		LocationPrefix:           "/b/keep/",
		Worm:                     proto.Bool(true),
		WormRetentionTimeSeconds: retentionSeconds,
	}); err != nil {
		t.Fatalf("AddLocationConf: %v", err)
	}
	return server, store
}

func TestRecursiveDeleteRefusesWriteOnceDescendants(t *testing.T) {
	for _, tc := range []struct {
		name       string
		target     string
		option     bool
		enforcedAt time.Time
		retention  uint64
		want       int
	}{
		{name: "above the rule", target: "/b?recursive=true", enforcedAt: time.Now(), want: http.StatusForbidden},
		{name: "trailing slash", target: "/b/?recursive=true", enforcedAt: time.Now(), want: http.StatusForbidden},
		{name: "inside the rule", target: "/b/keep/sub?recursive=true", enforcedAt: time.Now(), want: http.StatusForbidden},
		{name: "ignoring errors", target: "/b?recursive=true&ignoreRecursiveError=true", enforcedAt: time.Now(), want: http.StatusForbidden},
		{name: "recursive by default", target: "/b", option: true, enforcedAt: time.Now(), want: http.StatusForbidden},
		{name: "within retention", target: "/b?recursive=true", enforcedAt: time.Now(), retention: 3600, want: http.StatusForbidden},
		{name: "retention over", target: "/b?recursive=true", enforcedAt: time.Now().Add(-2 * time.Hour), retention: 3600, want: http.StatusNoContent},
		{name: "never enforced", target: "/b?recursive=true", want: http.StatusNoContent},
		{name: "unprotected file", target: "/b/open.txt?recursive=true", enforcedAt: time.Now(), want: http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, store := newWormTreeServer(t, tc.enforcedAt, tc.retention)
			server.option.recursiveDelete = tc.option

			rec := httptest.NewRecorder()
			server.DeleteHandler(rec, httptest.NewRequest(http.MethodDelete, tc.target, nil))
			if rec.Code != tc.want {
				t.Fatalf("delete = %d, want %d; body=%q", rec.Code, tc.want, rec.Body.String())
			}
			if tc.want != http.StatusForbidden {
				return
			}
			for _, path := range []util.FullPath{"/b/open.txt", "/b/keep/sub/locked.txt"} {
				if _, err := store.FindEntry(context.Background(), path); err != nil {
					t.Errorf("%s after a refused delete: %v", path, err)
				}
			}
		})
	}
}

func TestMoveRefusesWriteOnceDescendants(t *testing.T) {
	for _, tc := range []struct {
		name       string
		source     string
		enforcedAt time.Time
		want       int
	}{
		{name: "above the rule", source: "/b", enforcedAt: time.Now(), want: http.StatusForbidden},
		{name: "inside the rule", source: "/b/keep/sub", enforcedAt: time.Now(), want: http.StatusForbidden},
		{name: "never enforced", source: "/b", want: http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, store := newWormTreeServer(t, tc.enforcedAt, 0)

			rec := httptest.NewRecorder()
			server.PostHandler(rec, httptest.NewRequest(http.MethodPost, "/out/moved?mv.from="+tc.source, http.NoBody), 0)
			if rec.Code != tc.want {
				t.Fatalf("move = %d, want %d; body=%q", rec.Code, tc.want, rec.Body.String())
			}
			_, err := store.FindEntry(context.Background(), "/b/keep/sub/locked.txt")
			if refused := tc.want == http.StatusForbidden; refused != (err == nil) {
				t.Errorf("source after move = %d: %v", rec.Code, err)
			}
		})
	}
}

func TestMoveRefusesWriteOnceTarget(t *testing.T) {
	for _, tc := range []struct {
		name       string
		source     string
		target     string
		enforcedAt time.Time
		want       int
	}{
		{name: "file", source: "/out/sub/locked.txt", target: "/b/keep/sub/locked.txt", enforcedAt: time.Now(), want: http.StatusForbidden},
		{name: "file into directory", source: "/out/sub/locked.txt", target: "/b/keep/sub/", enforcedAt: time.Now(), want: http.StatusForbidden},
		{name: "never enforced", source: "/out/sub/locked.txt", target: "/b/keep/sub/locked.txt", want: http.StatusNoContent},
		{name: "new name", source: "/out/sub/locked.txt", target: "/b/keep/sub/new.txt", enforcedAt: time.Now(), want: http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, store := newWormTreeServer(t, tc.enforcedAt, 0)
			store.entries["/out/sub"] = newDirectoryEntry("/out/sub", 20)
			store.entries["/out/sub/locked.txt"] = newFileEntry("/out/sub/locked.txt", 21)
			store.entries["/out/sub/locked.txt"].Content = []byte("replacement")

			rec := httptest.NewRecorder()
			server.PostHandler(rec, httptest.NewRequest(http.MethodPost, tc.target+"?mv.from="+tc.source, http.NoBody), 0)
			if rec.Code != tc.want {
				t.Errorf("move = %d, want %d; body=%q", rec.Code, tc.want, rec.Body.String())
			}
			entry, err := store.FindEntry(context.Background(), "/b/keep/sub/locked.txt")
			if err != nil {
				t.Fatalf("FindEntry: %v", err)
			}
			if !tc.enforcedAt.IsZero() && string(entry.Content) != "kept" {
				t.Errorf("write-once target replaced: content %q", entry.Content)
			}
		})
	}
}

// An entry becomes write-once under its path lock, so a delete or a move that
// waited for that lock has to see it.
func TestWriteOnceCheckRunsUnderThePathLocks(t *testing.T) {
	const locked = "/b/keep/sub/locked.txt"
	for _, tc := range []struct {
		name   string
		method string
		target string
		body   string
	}{
		{name: "delete file", method: http.MethodDelete, target: locked},
		{name: "delete directory", method: http.MethodDelete, target: "/b/keep?recursive=true"},
		{name: "move file", method: http.MethodPost, target: "/out/moved?mv.from=" + locked},
		{name: "move directory", method: http.MethodPost, target: "/out/moved?mv.from=/b/keep"},
		{name: "move over file", method: http.MethodPost, target: locked + "?mv.from=/b/open.txt"},
		{name: "upload", method: http.MethodPut, target: locked, body: "new"},
		{name: "append", method: http.MethodPut, target: locked + "?op=append", body: "new"},
		{name: "copy over file", method: http.MethodPost, target: locked + "?cp.from=/b/open.txt&overwrite=true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, store := newWormTreeServer(t, time.Time{}, 0)
			server.option.SaveToFilerLimit = 1024
			rec := httptest.NewRecorder()

			held := server.entryLockTable.AcquireLock("test", "/b", util.ExclusiveLock)
			var change racingCall
			change.start(t, func() error {
				req := httptest.NewRequest(tc.method, tc.target, strings.NewReader(tc.body))
				if tc.method == http.MethodDelete {
					server.DeleteHandler(rec, req)
				} else {
					server.PostHandler(rec, req, int64(len(tc.body)))
				}
				return nil
			})
			store.mu.Lock()
			entry := store.entries[locked].ShallowClone()
			entry.WORMEnforcedAtTsNs = time.Now().UnixNano()
			store.entries[locked] = entry
			store.mu.Unlock()
			server.entryLockTable.ReleaseLock("/b", held)
			change.finish(t)

			if rec.Code != http.StatusForbidden {
				t.Errorf("%s = %d, want %d; body=%q", tc.name, rec.Code, http.StatusForbidden, rec.Body.String())
			}
			if entry, err := store.FindEntry(context.Background(), locked); err != nil || string(entry.Content) != "kept" {
				t.Errorf("write-once entry after a refused %s: %v, %v", tc.name, entry, err)
			}
		})
	}
}

func TestWriteOnceCheckKeepsExpiredEntries(t *testing.T) {
	const dir = "/test-buckets/b/w"
	server, store := newWormTreeServer(t, time.Time{}, 0)
	for i, d := range []string{"/test-buckets", "/test-buckets/b", dir} {
		store.entries[d] = newDirectoryEntry(d, uint64(i+30))
	}
	store.entries[dir+"/old.txt"] = newFileEntry(dir+"/old.txt", 40)
	store.entries[dir+"/old.txt"].TtlSec = 1
	if err := server.filer.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{
		LocationPrefix: dir + "/locked/",
		Worm:           proto.Bool(true),
	}); err != nil {
		t.Fatalf("AddLocationConf: %v", err)
	}

	if enforced, err := server.wormEnforcedUnder(context.Background(), dir, keptWriteOnce); err != nil || enforced {
		t.Fatalf("wormEnforcedUnder = %v, %v", enforced, err)
	}
	for _, path := range []util.FullPath{dir, dir + "/old.txt"} {
		if _, err := store.FindEntry(context.Background(), path); err != nil {
			t.Errorf("%s after the check: %v", path, err)
		}
	}
}

func TestWormCheckKeepsRulesAcrossReload(t *testing.T) {
	server, store := newWormTreeServer(t, time.Now(), 0)
	ctx := context.Background()
	const path = "/b/keep/sub/locked.txt"
	store.afterList = func(util.FullPath) {
		server.filer.LoadFilerConf() // no filer.conf in the store
	}
	if enforced, err := server.wormEnforcedUnder(ctx, "/b/keep/sub", keptWriteOnce); err != nil || !enforced {
		t.Fatalf("wormEnforcedUnder = %v, %v", enforced, err)
	}
	if enforced, err := server.wormEnforcedForEntry(ctx, path, keptWriteOnce); err != nil || enforced {
		t.Fatalf("after reload, wormEnforcedForEntry = %v, %v", enforced, err)
	}
}

func TestNoEntryBelowWriteOnceFile(t *testing.T) {
	const locked = "/b/keep/sub/locked.txt"
	archive := buildTestZip(t, map[string]string{"child": "new"}, nil, nil)
	for _, tc := range []struct {
		name   string
		method string
		target string
		body   string
	}{
		{name: "upload", method: http.MethodPut, target: locked + "/child", body: "new"},
		{name: "upload deeper", method: http.MethodPut, target: locked + "/a/b/child", body: "new"},
		{name: "mkdir", method: http.MethodPost, target: locked + "/child/"},
		{name: "copy", method: http.MethodPost, target: locked + "/child?cp.from=/b/open.txt"},
		{name: "move", method: http.MethodPost, target: locked + "/child?mv.from=/b/open.txt"},
		{name: "extract", method: http.MethodPut, target: locked + "/a.zip?extract=zip", body: string(archive)},
	} {
		for _, test := range []struct{ enforced, offBelow bool }{{true, false}, {true, true}, {false, false}} {
			enforced := test.enforced
			t.Run(fmt.Sprintf("%s, write-once %v, no rule below %v", tc.name, enforced, test.offBelow), func(t *testing.T) {
				var since time.Time
				if enforced {
					since = time.Now()
				}
				server, store := newWormTreeServer(t, since, 0)
				if test.offBelow {
					if err := server.filer.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: locked + "/", Worm: proto.Bool(false)}); err != nil {
						t.Fatal(err)
					}
				}
				server.option.SaveToFilerLimit = 1024
				rec := httptest.NewRecorder()
				server.PostHandler(rec, httptest.NewRequest(tc.method, tc.target, strings.NewReader(tc.body)), int64(len(tc.body)))

				entry, err := store.FindEntry(context.Background(), locked)
				if err != nil || string(entry.Content) != "kept" || entry.IsDirectory() == enforced {
					t.Errorf("%s = %d %q, file after it: %+v, %v", tc.name, rec.Code, rec.Body.String(), entry, err)
				}
				// An extraction reports each member.
				if refused := rec.Code == http.StatusForbidden || tc.name == "extract" && strings.Contains(rec.Body.String(), ErrWormEnforced.Error()); refused != enforced {
					t.Errorf("%s = %d %q", tc.name, rec.Code, rec.Body.String())
				}
			})
		}
	}
}

// Mounts rename with StreamRenameEntry.
func TestStreamRenameKeepsWriteOnceFiles(t *testing.T) {
	const locked = "/b/keep/sub/locked.txt"
	for _, tc := range []struct {
		name   string
		source util.FullPath
		target util.FullPath
	}{
		{name: "file", source: locked, target: "/out/moved"},
		{name: "directory above it", source: "/b/keep/sub", target: "/b/keep/other"},
		{name: "directory above the rule", source: "/b", target: "/out/moved"},
		{name: "over it", source: "/b/open.txt", target: locked},
	} {
		for _, enforced := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, write-once %v", tc.name, enforced), func(t *testing.T) {
				var since time.Time
				if enforced {
					since = time.Now()
				}
				server, store := newWormTreeServer(t, since, 0)
				oldDir, oldName := tc.source.DirAndName()
				newDir, newName := tc.target.DirAndName()
				err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
					OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName,
				}, &renameTestStream{})
				if !enforced {
					if err != nil {
						t.Fatal(err)
					}
					return
				}
				if status.Code(err) != codes.PermissionDenied || !strings.Contains(err.Error(), string(tc.target)+": "+ErrWormEnforced.Error()) {
					t.Errorf("rename: %v, want PermissionDenied for %s", err, tc.target)
				}
				for _, path := range []util.FullPath{"/b/open.txt", locked} {
					if entry, err := store.FindEntry(context.Background(), path); err != nil || string(entry.Content) != "kept" {
						t.Errorf("%s after a refused rename: %v, %v", path, entry, err)
					}
				}
			})
		}
	}
}

func TestRefuseObjectLockedKeepsWriteOnceFiles(t *testing.T) {
	const locked = "/b/keep/sub/locked.txt"
	for name, call := range map[string]func(*FilerServer) error{
		"delete file":      func(server *FilerServer) error { return deleteRefusingLocked(server, locked) },
		"delete directory": func(server *FilerServer) error { return deleteRefusingLocked(server, "/b") },
		"rename file":      func(server *FilerServer) error { return renameRefusingLocked(server, locked, "/out/f") },
		"rename directory": func(server *FilerServer) error { return renameRefusingLocked(server, "/b", "/out/b") },
		"rename over file": func(server *FilerServer) error { return renameRefusingLocked(server, "/b/open.txt", locked) },
	} {
		t.Run(name, func(t *testing.T) {
			server, store := newWormTreeServer(t, time.Now(), 0)
			if err := call(server); status.Code(err) != codes.FailedPrecondition {
				t.Errorf("got %v, want FailedPrecondition", err)
			}
			if entry, err := store.FindEntry(context.Background(), locked); err != nil || string(entry.Content) != "kept" {
				t.Errorf("write-once file after it: %v, %v", entry, err)
			}
			server, _ = newWormTreeServer(t, time.Time{}, 0)
			if err := call(server); err != nil {
				t.Errorf("before the file is write-once: %v", err)
			}
		})
	}
}

// beforeCreateFiler calls before on each create that it gets.
type beforeCreateFiler struct {
	*FilerServer
	before func()
}

func (s *beforeCreateFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.before()
	return s.FilerServer.CreateEntry(s.withServedBucket(ctx, util.NewFullPath(req.Directory, req.Entry.Name)), req)
}

// The file changes at the owner of the bucket after the filer with the upload
// looked at it.
func TestCreateAtOwnerKeepsWriteOnceFile(t *testing.T) {
	const path = "/buckets/files/f"
	for _, tc := range []struct {
		name     string
		absent   bool
		change   func(entry *filer.Entry)
		kept     bool
		requests int
	}{
		{name: "nothing", requests: 1},
		{name: "first upload", absent: true, requests: 1},
		{name: "other content", change: func(entry *filer.Entry) { entry.Content = []byte("other") }, requests: 2},
		{name: "write-once", change: func(entry *filer.Entry) { entry.WORMEnforcedAtTsNs = time.Now().UnixNano() }, kept: true, requests: 1},
		{name: "created write-once", absent: true, change: func(entry *filer.Entry) { entry.WORMEnforcedAtTsNs = time.Now().UnixNano() }, kept: true, requests: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			store := newRenameTestStore()
			owner, sender := newShardTestFilerOn(t, "127.0.0.1:1", store), newShardTestFiler(t, "127.0.0.1:1")
			for _, fs := range []*FilerServer{owner, sender} {
				if err := fs.filer.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/files/", Worm: proto.Bool(true)}); err != nil {
					t.Fatal(err)
				}
			}
			ctx := context.Background()
			stored := func(content string) *filer.Entry {
				return &filer.Entry{FullPath: path, Attr: filer.Attr{Mode: 0644}, Content: []byte(content)}
			}
			if !tc.absent {
				if err := store.InsertEntry(ctx, stored("old")); err != nil {
					t.Fatal(err)
				}
			}
			requests := 0
			address := serveFiler(t, listener, &beforeCreateFiler{FilerServer: owner, before: func() {
				if requests++; requests > 1 || tc.change == nil {
					return
				}
				entry := stored("old")
				tc.change(entry)
				if err := store.InsertEntry(ctx, entry); err != nil {
					t.Error(err)
				}
			}})
			sender.bucketShards.version, sender.bucketShards.leaseEnd = 1, time.Now().Add(time.Hour)
			sender.bucketShards.shards = map[string]*master_pb.BucketShard{"files": {Bucket: "files", Version: 1, Owner: string(address)}}

			err = sender.createEntryAtOwner(ctx, stored("new"), 255)
			if errors.Is(err, ErrWormEnforced) != tc.kept || !tc.kept && err != nil {
				t.Errorf("create: %v", err)
			}
			want := map[bool]string{true: "old", false: "new"}[tc.kept]
			if entry, err := store.FindEntry(ctx, path); err != nil || string(entry.Content) != want {
				t.Errorf("stored %+v, %v, want %s", entry, err, want)
			}
			if requests != tc.requests {
				t.Errorf("%d creates, want %d", requests, tc.requests)
			}
		})
	}
}
