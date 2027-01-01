package weed_server

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func newPathTestServer(t *testing.T) (*FilerServer, *renameTestStore) {
	store := newRenameTestStore()
	for i, dir := range []string{"/a", "/a/sub"} {
		store.entries[dir] = newDirectoryEntry(dir, uint64(i+1))
	}
	store.entries["/a/file"] = newFileEntry("/a/file", 10)
	store.entries["/a/file"].Content = []byte("kept")
	return &FilerServer{
		filer:                 newRenameTestFiler(t, store),
		filerGuard:            security.NewGuard(nil, "", 0, "", 0, "", ""),
		option:                &FilerOption{},
		entryLockTable:        util.NewLockTable[util.FullPath](),
		inFlightDataLimitCond: sync.NewCond(new(sync.Mutex)),
	}, store
}

func serveFilerPath(fs *FilerServer, method, target string, body io.Reader, contentType string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, target, body)
	if contentType != "" {
		r.Header.Set("Content-Type", contentType)
	}
	rec := httptest.NewRecorder()
	CleanPathHandler(http.HandlerFunc(fs.filerHandler)).ServeHTTP(rec, r)
	return rec
}

func TestWritesKeepOneSpellingOfAPath(t *testing.T) {
	for _, tc := range []struct {
		name, method, target string
		want                 int
	}{
		{"encoded slash", http.MethodPut, "/a/%2Fnew?saveInside=true", http.StatusBadRequest},
		{"encoded slash at the front", http.MethodPut, "/%2Fa/new?saveInside=true", http.StatusBadRequest},
		{"encoded slash at the end", http.MethodPut, "/a/new/%2F?saveInside=true", http.StatusBadRequest},
		{"encoded parent", http.MethodPut, "/a/sub%2F..%2Fnew?saveInside=true", http.StatusBadRequest},
		{"encoded dot", http.MethodPut, "/a/.%2Fnew?saveInside=true", http.StatusBadRequest},
		{"not UTF-8", http.MethodPut, "/a/%ffnew?saveInside=true", http.StatusBadRequest},
		{"no name", http.MethodPut, "/?saveInside=true", http.StatusBadRequest},
		{"folder", http.MethodPost, "/a/%2Fnew/?saveInside=true", http.StatusBadRequest},
		{"tags", http.MethodPut, "/a/%2Ffile?tagging", http.StatusBadRequest},
		{"remove tags", http.MethodDelete, "/a/%2Ffile?tagging", http.StatusBadRequest},
		{"one separator", http.MethodPut, "/a%2Fnew?saveInside=true", http.StatusCreated},
		{"doubled slash", http.MethodPut, "/a//new?saveInside=true", http.StatusCreated},
		{"encoded percent", http.MethodPut, "/a/100%25%2Fnew?saveInside=true", http.StatusCreated},
		{"other characters", http.MethodPut, "/a/%E4%BD%A0%20%3F%23..?saveInside=true", http.StatusCreated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, store := newPathTestServer(t)
			before := len(store.entries)
			rec := serveFilerPath(fs, tc.method, tc.target, bytes.NewReader([]byte("new")), "")
			require.Equal(t, tc.want, rec.Code, rec.Body.String())
			if tc.want == http.StatusBadRequest {
				require.Len(t, store.entries, before)
			}
			for p := range store.entries {
				require.True(t, util.FullPath(p).IsClean(), "%q is stored", p)
			}
		})
	}
}

func TestFormUploadNeedsAName(t *testing.T) {
	for _, name := range []string{"", "..", "/"} {
		for _, target := range []string{"/a/", "/a", "/"} {
			fs, store := newPathTestServer(t)
			before := len(store.entries)
			var buf bytes.Buffer
			contentType := multipartWriter(t, &buf, name, []byte("new"))
			rec := serveFilerPath(fs, http.MethodPost, target+"?saveInside=true", &buf, contentType)
			require.GreaterOrEqual(t, rec.Code, 400, "%q to %q", name, target)
			if target != "/a" || name != "" { // "/a" is a folder
				require.Equal(t, http.StatusBadRequest, rec.Code, "%q to %q: %s", name, target, rec.Body.String())
			}
			require.Len(t, store.entries, before, "%q to %q", name, target)
		}
	}
}

// Earlier filers stored such names.
func TestStoredPathsWithEmptySegmentsStayUsable(t *testing.T) {
	fs, store := newPathTestServer(t)
	for i, p := range []string{"/a//file", "/a/./file", "//file", "/file"} {
		store.entries[p] = newFileEntry(p, uint64(i+20))
		store.entries[p].Content, store.entries[p].FileSize = []byte("old"), 3
	}

	for _, target := range []string{"/a/%2Ffile", "/a/.%2Ffile"} {
		rec := serveFilerPath(fs, http.MethodGet, target, nil, "")
		require.Equal(t, http.StatusOK, rec.Code, target)
		require.Equal(t, "old", rec.Body.String(), target)

		logged := fs.filer.LocalMetaLogBuffer.LastTsNs.Load()
		rec = serveFilerPath(fs, http.MethodDelete, target, nil, "")
		require.Equal(t, http.StatusNoContent, rec.Code, "%s: %s", target, rec.Body.String())
		require.Equal(t, logged, fs.filer.LocalMetaLogBuffer.LastTsNs.Load(), "an event for %s", target)
	}
	require.NotContains(t, store.entries, "/a//file")
	require.NotContains(t, store.entries, "/a/./file")
	require.Contains(t, store.entries, "/a/file")

	// A store has "//file" as the "file" of "/".
	require.Equal(t, http.StatusBadRequest, serveFilerPath(fs, http.MethodDelete, "/%2Ffile", nil, "").Code)
	require.Equal(t, http.StatusBadRequest, serveFilerPath(fs, http.MethodDelete, "/a/%ff", nil, "").Code)
	require.Contains(t, store.entries, "/file")

	require.Equal(t, http.StatusNoContent, serveFilerPath(fs, http.MethodDelete, "/a/file", nil, "").Code)
	_, err := store.FindEntry(context.Background(), "/a/file")
	require.Error(t, err)
}
