package weed_server

import (
	"bytes"
	"context"
	"maps"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const catalogRecordKey = s3_constants.ExtS3TablesPrefix + "metadata"

var gatewayAttributeSamples = []string{
	catalogRecordKey,
	s3_constants.ExtAmzOwnerKey,
	s3_constants.ExtAmzAclKey,
	s3_constants.ExtLegalHoldKey,
	s3_constants.ExtObjectLockDefaultModeKey,
	s3_constants.ExtLatestVersionFileNameKey,
	s3_constants.AmzObjectTaggingPrefix + "team",
	s3_constants.AmzIdentityId,
	"s3-bucket-policy",
	"s3vectors-policy",
}

func scopedWrites(fs *FilerServer) map[string]func(ctx context.Context, dir string, entry *filer_pb.Entry) error {
	return map[string]func(ctx context.Context, dir string, entry *filer_pb.Entry) error{
		"create": func(ctx context.Context, dir string, entry *filer_pb.Entry) error {
			_, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: dir, Entry: entry, SkipCheckParentDirectory: true})
			return err
		},
		"update": func(ctx context.Context, dir string, entry *filer_pb.Entry) error {
			_, err := fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: dir, Entry: entry})
			return err
		},
	}
}

func TestPathScopedWriteKeepsGatewayAttributes(t *testing.T) {
	const dir, name = "/buckets/b/ns", "orders"
	path := util.FullPath(dir).Child(name)
	for _, method := range []string{"create", "update"} {
		for _, key := range gatewayAttributeSamples {
			for _, tc := range []struct {
				name     string
				stored   string
				sent     string
				unscoped bool
				want     string
				wantCode codes.Code
			}{
				{name: "changed", stored: "a", sent: "b", want: "a", wantCode: codes.PermissionDenied},
				{name: "added", sent: "b", wantCode: codes.PermissionDenied},
				{name: "left out", stored: "a", want: "a"},
				{name: "sent as stored", stored: "a", sent: "a", want: "a"},
				{name: "changed by a gateway", stored: "a", sent: "b", unscoped: true, want: "b"},
				{name: "removed by a gateway", stored: "a", unscoped: true},
			} {
				t.Run(method+"/"+key+"/"+tc.name, func(t *testing.T) {
					store := newRenameTestStore()
					fs, _ := newScopeRetentionServer(t, store)
					stored := newDirectoryEntry(string(path), 1)
					if tc.stored != "" {
						stored.Extended = map[string][]byte{key: []byte(tc.stored)}
					}
					store.entries[string(path)] = stored

					sent := stored.ToProtoEntry()
					sent.Attributes.Gid = 77
					sent.Extended = map[string][]byte{"xattr-user.note": []byte("n")}
					if tc.sent != "" {
						sent.Extended[key] = []byte(tc.sent)
					}
					ctx := context.Background()
					if !tc.unscoped {
						ctx = withScopeKeepOnly(ctx)
					}
					err := scopedWrites(fs)[method](ctx, dir, sent)
					if status.Code(err) != tc.wantCode {
						t.Fatalf("err = %v, want %v", err, tc.wantCode)
					}
					got, err := store.FindEntry(context.Background(), path)
					if err != nil {
						t.Fatal(err)
					}
					if value := string(got.Extended[key]); value != tc.want {
						t.Errorf("%s = %q, want %q", key, value, tc.want)
					}
					if applied := got.Gid == 77 && string(got.Extended["xattr-user.note"]) == "n"; applied != (tc.wantCode == codes.OK) {
						t.Errorf("the rest of the write applied = %v", applied)
					}
				})
			}
		}
	}
}

func TestPathScopedExclusiveCreateAnswersThatTheEntryExists(t *testing.T) {
	store := newRenameTestStore()
	fs, _ := newScopeRetentionServer(t, store)
	store.entries["/buckets/b/ns"] = newDirectoryEntry("/buckets/b/ns", 1)
	store.entries["/buckets/b/ns"].Extended = map[string][]byte{catalogRecordKey: []byte("a")}
	resp, err := fs.CreateEntry(withScopeKeepOnly(context.Background()), &filer_pb.CreateEntryRequest{
		Directory: "/buckets/b", Entry: newDirectoryEntry("/buckets/b/ns", 2).ToProtoEntry(), OExcl: true, SkipCheckParentDirectory: true,
	})
	if err != nil || resp.ErrorCode != filer_pb.FilerError_ENTRY_ALREADY_EXISTS {
		t.Fatalf("create = %v, %v", resp, err)
	}
}

func TestPathScopedWriteKeepsBucketSettings(t *testing.T) {
	for _, method := range []string{"create", "update"} {
		for _, tc := range []struct {
			name     string
			change   func(*filer_pb.Entry)
			wantCode codes.Code
		}{
			{name: "quota", change: func(e *filer_pb.Entry) { e.Quota = 1 << 50 }, wantCode: codes.PermissionDenied},
			{name: "content", change: func(e *filer_pb.Entry) { e.Content = []byte("other") }, wantCode: codes.PermissionDenied},
			{name: "left out", change: func(e *filer_pb.Entry) { e.Quota, e.Content = 0, nil }},
			{name: "empty folders", change: func(e *filer_pb.Entry) {
				e.Extended = map[string][]byte{s3_constants.ExtAllowEmptyFolders: []byte("true")}
			}},
		} {
			t.Run(method+"/"+tc.name, func(t *testing.T) {
				store := newRenameTestStore()
				fs, _ := newScopeRetentionServer(t, store)
				fs.filer.DirBucketsPath = "/buckets"
				stored := newDirectoryEntry("/buckets/b", 1)
				stored.Quota, stored.Content = 1<<20, []byte("settings")
				store.entries["/buckets/b"] = stored
				sent := stored.ToProtoEntry()
				tc.change(sent)
				if err := scopedWrites(fs)[method](withScopeKeepOnly(context.Background()), "/buckets", sent); status.Code(err) != tc.wantCode {
					t.Fatalf("err = %v, want %v", err, tc.wantCode)
				}
				got := store.entries["/buckets/b"]
				if got.Quota != 1<<20 || string(got.Content) != "settings" {
					t.Errorf("quota = %d, content = %q", got.Quota, got.Content)
				}
			})
		}
	}
}

func TestPathScopedRenameLeavesCatalogRecords(t *testing.T) {
	for _, tc := range []struct {
		name     string
		from, to string
		unscoped bool
		want     codes.Code
	}{
		{name: "from", from: "table", to: "moved", want: codes.PermissionDenied},
		{name: "onto", from: "plain", to: "table", want: codes.PermissionDenied},
		{name: "plain directory", from: "plain", to: "moved"},
		{name: "a gateway's", from: "table", to: "moved", unscoped: true},
	} {
		for protocol, overHTTP := range map[string]bool{"grpc": false, "http": true} {
			t.Run(tc.name+"/"+protocol, func(t *testing.T) {
				fs, store := newPathScopeServer(t)
				store.entries["/buckets/b/table"] = newDirectoryEntry("/buckets/b/table", 2)
				store.entries["/buckets/b/table"].Extended = map[string][]byte{catalogRecordKey: []byte("a")}
				store.entries["/buckets/b/plain"] = newDirectoryEntry("/buckets/b/plain", 3)
				store.entries["/buckets/b/plain"].Extended = map[string][]byte{s3_constants.ExtAmzOwnerKey: []byte("o")}
				if overHTTP {
					want := http.StatusNoContent
					if tc.want != codes.OK {
						want = http.StatusForbidden
					}
					servePathScoped(t, fs, want, tc.unscoped, httptest.NewRequest(http.MethodPost, "/buckets/b/"+tc.to+"?mv.from=/buckets/b/"+tc.from, http.NoBody))
				} else {
					ctx := context.Background()
					if !tc.unscoped {
						ctx = withScopeKeepOnly(ctx)
					}
					_, err := fs.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: "/buckets/b", OldName: tc.from, NewDirectory: "/buckets/b", NewName: tc.to})
					if status.Code(err) != tc.want {
						t.Fatalf("rename: %v, want %v", err, tc.want)
					}
				}
				if _, found := store.entries["/buckets/b/"+tc.from]; found != (tc.want != codes.OK) {
					t.Errorf("source still there = %v", found)
				}
			})
		}
	}
}

func newPathScopeServer(t *testing.T) (*FilerServer, *renameTestStore) {
	fs, store := newTusTestServer(t, nil)
	fs.option.SaveToFilerLimit = 1 << 10
	fs.inFlightDataLimitCond = sync.NewCond(new(sync.Mutex))
	fs.filer.DirBucketsPath = "/buckets"
	store.entries["/buckets"] = newDirectoryEntry("/buckets", 1)
	store.entries["/buckets/b"] = newDirectoryEntry("/buckets/b", 2)
	return fs, store
}

func servePathScoped(t *testing.T, fs *FilerServer, want int, unscoped bool, r *http.Request) {
	t.Helper()
	prefixes := []string{"/buckets/b"}
	if unscoped {
		prefixes = nil
	}
	r.Header.Set("Authorization", "Bearer "+signFilerToken(t, tusTestWriteKey, prefixes, nil))
	rec := httptest.NewRecorder()
	if strings.HasPrefix(r.URL.Path, fs.option.TusBasePath+"/") {
		fs.tusHandler(rec, r)
	} else {
		fs.filerHandler(rec, r)
	}
	if rec.Code != want {
		t.Fatalf("%s %s = %d %s, want %d", r.Method, r.URL, rec.Code, rec.Body, want)
	}
}

func TestPathScopedHTTPWriteKeepsGatewayAttributes(t *testing.T) {
	const path = "/buckets/b/f.txt"
	owner := s3_constants.ExtAmzOwnerKey
	stored := map[string][]byte{owner: []byte("o"), s3_constants.ExtLegalHoldKey: []byte("ON"), s3_constants.ExtETagKey: []byte("e"), "Seaweed-Album": []byte("2026")}
	replaced := map[string][]byte{owner: []byte("o"), s3_constants.ExtLegalHoldKey: []byte("ON")}
	for _, tc := range []struct {
		name     string
		method   string
		target   string
		body     string
		header   map[string]string
		unscoped bool
		want     int
		left     map[string][]byte
	}{
		{name: "upload", method: http.MethodPut, target: path, body: "new", want: http.StatusCreated, left: replaced},
		{name: "upload with the owner as stored", method: http.MethodPut, target: path, body: "new", header: map[string]string{owner: "o"}, want: http.StatusCreated, left: replaced},
		{name: "upload with another owner", method: http.MethodPut, target: path, body: "new", header: map[string]string{owner: "x"}, want: http.StatusForbidden, left: stored},
		{name: "upload of a gateway", method: http.MethodPut, target: path, body: "new", header: map[string]string{owner: "x"}, unscoped: true, want: http.StatusCreated, left: map[string][]byte{owner: []byte("x")}},
		{name: "append", method: http.MethodPut, target: path + "?op=append", body: "new", want: http.StatusCreated, left: map[string][]byte{owner: []byte("o"), s3_constants.ExtLegalHoldKey: []byte("ON"), "Seaweed-Album": []byte("2026")}},
		{name: "append with another owner", method: http.MethodPut, target: path + "?op=append", body: "new", header: map[string]string{owner: "x"}, want: http.StatusForbidden, left: stored},
		{name: "tus", method: http.MethodPost, target: "/.tus" + path, header: map[string]string{"Tus-Resumable": TusVersion, "Upload-Length": "0"}, want: http.StatusCreated, left: replaced},
		{name: "tag", method: http.MethodPut, target: path + "?tagging", header: map[string]string{owner: "x"}, want: http.StatusForbidden, left: stored},
		{name: "remove the tags", method: http.MethodDelete, target: path + "?tagging", want: http.StatusAccepted, left: replaced},
		{name: "remove one", method: http.MethodDelete, target: path + "?tagging=X-Amz-Legal-Hold", want: http.StatusOK, left: stored},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, store := newPathScopeServer(t)
			store.entries[path] = newFileEntry(path, 3)
			store.entries[path].Content, store.entries[path].FileSize = []byte("old"), 3
			store.entries[path].Extended = maps.Clone(stored)
			r := httptest.NewRequest(tc.method, tc.target, strings.NewReader(tc.body))
			for k, v := range tc.header {
				r.Header.Set(k, v)
			}
			servePathScoped(t, fs, tc.want, tc.unscoped, r)
			got, err := store.FindEntry(context.Background(), path)
			if err != nil {
				t.Fatal(err)
			}
			if !maps.EqualFunc(got.Extended, tc.left, bytes.Equal) {
				t.Errorf("attributes = %q, want %q", got.Extended, tc.left)
			}
		})
	}
}

// A copy onto a file leaves that file's own; a new copy has those of its source.
func TestPathScopedCopyKeepsGatewayAttributes(t *testing.T) {
	for _, onto := range []bool{true, false} {
		fs, store := newPathScopeServer(t)
		for path, owner := range map[string]string{"/buckets/b/src": "s", "/buckets/b/dst": "d"} {
			if path == "/buckets/b/dst" && !onto {
				continue
			}
			store.entries[path] = newFileEntry(path, 3)
			store.entries[path].Content = []byte(owner)
			store.entries[path].Extended = map[string][]byte{s3_constants.ExtAmzOwnerKey: []byte(owner), "Seaweed-Album": []byte(owner)}
		}
		servePathScoped(t, fs, http.StatusNoContent, false, httptest.NewRequest(http.MethodPost, "/buckets/b/dst?overwrite=true&cp.from=/buckets/b/src", http.NoBody))
		want := "s"
		if onto {
			want = "d"
		}
		got := store.entries["/buckets/b/dst"]
		if string(got.Extended[s3_constants.ExtAmzOwnerKey]) != want || string(got.Extended["Seaweed-Album"]) != "s" || string(got.Content) != "s" {
			t.Errorf("onto a file = %v: %q with %q", onto, got.Content, got.Extended)
		}
	}
}

// The type of a file mode is not for the client of an upload to choose.
func TestUploadDoesNotReplaceDirectory(t *testing.T) {
	fs, store := newPathScopeServer(t)
	store.entries["/buckets/b"].Quota = 1 << 20
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	if _, err := form.CreateFormField("file"); err != nil {
		t.Fatal(err)
	}
	form.Close()
	r := httptest.NewRequest(http.MethodPost, "/buckets/b?mode=020000000777", &body)
	r.Header.Set("Content-Type", form.FormDataContentType())
	servePathScoped(t, fs, http.StatusInternalServerError, true, r)
	if got := store.entries["/buckets/b"]; got == nil || got.Quota != 1<<20 {
		t.Fatalf("bucket entry = %+v", got)
	}
}

// An upload that ends keeps the attributes of the file as they are then, also if
// the owner changes them while it is finished.
func TestPathScopedTusUploadKeepsAnACLSetMeanwhile(t *testing.T) {
	const path = "/buckets/b/f.txt"
	fs, store := newPathScopeServer(t)
	store.entries[path] = newFileEntry(path, 3)
	store.entries[path].Extended = map[string][]byte{s3_constants.ExtAmzAclKey: []byte("before")}
	store.afterOp = func(op string, p util.FullPath) {
		if _, name := p.DirAndName(); op == "insert" && name == TusConsumedFileName {
			store.mu.Lock()
			store.entries[path].Extended = map[string][]byte{s3_constants.ExtAmzAclKey: []byte("since")}
			store.mu.Unlock()
		}
	}
	r := httptest.NewRequest(http.MethodPost, "/.tus"+path, http.NoBody)
	r.Header.Set("Tus-Resumable", TusVersion)
	r.Header.Set("Upload-Length", "0")
	servePathScoped(t, fs, http.StatusCreated, false, r)
	got, err := store.FindEntry(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if acl := string(got.Extended[s3_constants.ExtAmzAclKey]); acl != "since" || got.FileSize != 0 {
		t.Errorf("acl = %q, size = %d, want the ACL set meanwhile on the new file", acl, got.FileSize)
	}
}
