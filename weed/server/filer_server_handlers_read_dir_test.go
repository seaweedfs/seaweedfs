package weed_server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestListDirectoryWriteControlsFollowPort(t *testing.T) {
	mtime := time.Unix(1700000000, 0)
	store := newRenameTestStore()
	store.entries["/docs"] = &filer.Entry{FullPath: "/docs", Attr: filer.Attr{Mtime: mtime, Mode: os.ModeDir | 0755}}
	store.entries["/docs/sub"] = &filer.Entry{FullPath: "/docs/sub", Attr: filer.Attr{Mtime: mtime, Mode: os.ModeDir | 0755}}
	store.entries["/docs/a.txt"] = &filer.Entry{FullPath: "/docs/a.txt", Attr: filer.Attr{Mtime: mtime, Mode: 0644}}
	store.entries["/empty"] = &filer.Entry{FullPath: "/empty", Attr: filer.Attr{Mtime: mtime, Mode: os.ModeDir | 0755}}
	fs := &FilerServer{
		filer:      newRenameTestFiler(t, store),
		option:     &FilerOption{ExposeDirectoryData: true, DirListingLimit: 100, ShowUIDirectoryDelete: true},
		filerGuard: security.NewGuard(nil, "", 0, "", 0, "", ""),
	}

	writeControls := []string{
		`onclick="handleCreateDir()"`,
		`for="fileElem"`,
		`for="dirElem"`,
		`onclick="handleRename(`,
		`onclick="handleDelete(`,
		`class="row add-files"`,
		"function uploadFile(",
	}

	render := func(t *testing.T, handler http.HandlerFunc, path string) string {
		t.Helper()
		rec := httptest.NewRecorder()
		handler(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: status %d, body %s", path, rec.Code, rec.Body.String())
		}
		return rec.Body.String()
	}

	for _, path := range []string{"/docs/", "/empty/"} {
		readOnly := render(t, fs.readonlyFilerHandler, path)
		if !strings.Contains(readOnly, "<ol class=\"breadcrumb\">") {
			t.Fatalf("read-only listing of %s is not the directory page:\n%s", path, readOnly)
		}
		for _, control := range writeControls {
			if strings.Contains(readOnly, control) {
				t.Errorf("read-only listing of %s offers %q", path, control)
			}
		}
	}
	if readOnly := render(t, fs.readonlyFilerHandler, "/docs/"); !strings.Contains(readOnly, "a.txt") || !strings.Contains(readOnly, "sub") {
		t.Errorf("read-only listing lost its entries:\n%s", readOnly)
	}

	writable := render(t, fs.GetOrHeadHandler, "/docs/") + render(t, fs.GetOrHeadHandler, "/empty/")
	for _, control := range writeControls {
		if !strings.Contains(writable, control) {
			t.Errorf("listing on the main port is missing %q", control)
		}
	}
}

// A listing that fails at a hard link record it could not read is a failure of
// the filer, not a directory that is not there.
func TestListDirectoryFailsWhereARecordWasNotRead(t *testing.T) {
	server, _, store, _ := hardLinkChunkServer(t, 2)
	server.option = &FilerOption{ExposeDirectoryData: true, DirListingLimit: 100}
	store.kvGetErrs = 2
	rec := httptest.NewRecorder()
	server.listDirectoryHandler(rec, httptest.NewRequest(http.MethodGet, "/dir/", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
}

func TestListDirectoryNonPositiveLimitUsesDefault(t *testing.T) {
	store := newRenameTestStore()
	for _, name := range []string{"/docs/a", "/docs/b", "/docs/c"} {
		store.entries[name] = &filer.Entry{FullPath: util.FullPath(name), Attr: filer.Attr{Mode: 0644}}
	}
	fs := &FilerServer{
		filer:  newRenameTestFiler(t, store),
		option: &FilerOption{ExposeDirectoryData: true, DirListingLimit: 2},
	}

	for _, limit := range []string{"0", "-1", "-5"} {
		req := httptest.NewRequest(http.MethodGet, "/docs/?limit="+limit, nil)
		req.Header.Set("Accept", "application/json")
		rec := httptest.NewRecorder()
		fs.listDirectoryHandler(rec, req)
		var got struct {
			Entries []struct{ FullPath string }
			Limit   int
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("limit=%s: status %d: %v", limit, rec.Code, err)
		}
		if got.Limit != 2 || len(got.Entries) != 2 {
			t.Errorf("limit=%s: Limit %d with %d entries, want the default of 2", limit, got.Limit, len(got.Entries))
		}
	}
}
