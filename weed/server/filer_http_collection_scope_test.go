package weed_server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// The quota of a bucket counts what is in its collection.
func TestPathScopedHTTPWriteStaysInTheCollectionOfItsPath(t *testing.T) {
	archive := string(buildTestZip(t, map[string]string{"one": "1", "sub/two": "2"}, nil, nil))
	for _, tc := range []struct {
		name, target, destination string
		method, body              string
		refused                   bool
	}{
		{name: "no collection", target: "/buckets/b/f"},
		{name: "its own", target: "/buckets/b/f?collection=b"},
		{name: "its own, by a rule", target: "/buckets/b/ruled/f?collection=archive"},
		{name: "another", target: "/buckets/b/f?collection=other", refused: true},
		{name: "another than that of the rule", target: "/buckets/b/ruled/f?collection=b", refused: true},
		{name: "another for a folder", target: "/buckets/b/d/?collection=other", method: http.MethodPost, refused: true},
		{name: "another for a copy", target: "/buckets/b/f?collection=other&cp.from=/buckets/b/src", method: http.MethodPost, refused: true},
		{name: "another for an archive", target: "/buckets/b/a.zip?extract=zip&collection=other", body: archive, refused: true},
		{name: "archive", target: "/buckets/b/a.zip?extract=zip&collection=b", body: archive},
		{name: "destination in the bucket", target: "/buckets/b/f", destination: "/buckets/b/g"},
		{name: "destination in another bucket", target: "/buckets/b/f", destination: "/buckets/other/g", refused: true},
		{name: "destination without a collection", target: "/buckets/b/f", destination: "/g", refused: true},
		{name: "destination with its collection", target: "/buckets/b/f?collection=other", destination: "/buckets/other/g", refused: true},
		{name: "destination of a copy", target: "/buckets/b/f?cp.from=/buckets/b/src", method: http.MethodPost, destination: "/buckets/other/g", refused: true},
		{name: "destination of an archive", target: "/buckets/b/a.zip?extract=zip", body: archive, destination: "/buckets/other", refused: true},
	} {
		for _, scoped := range []bool{true, false} {
			t.Run(tc.name+map[bool]string{true: ", scoped", false: ", not scoped"}[scoped], func(t *testing.T) {
				fs, store := newPathScopeServer(t)
				require.NoError(t, fs.filer.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b/ruled/", Collection: "archive"}))
				store.entries["/buckets/b/src"] = newFileEntry("/buckets/b/src", 3)
				store.entries["/buckets/b/src"].Content, store.entries["/buckets/b/src"].FileSize = []byte("source"), 6
				for i, dir := range []string{"/buckets/b/ruled", "/buckets/b/sub"} {
					store.entries[dir] = newDirectoryEntry(dir, uint64(i+4))
				}
				before := len(store.entries)

				method, body := http.MethodPut, "new"
				if tc.method != "" {
					method, body = tc.method, ""
				}
				if tc.body != "" {
					body = tc.body
				}
				r := httptest.NewRequest(method, tc.target, strings.NewReader(body))
				if tc.destination != "" {
					r.Header.Set(s3_constants.SeaweedStorageDestinationHeader, tc.destination)
				}
				var prefixes []string
				if scoped {
					prefixes = []string{"/buckets/b"}
				}
				r.Header.Set("Authorization", "Bearer "+signFilerToken(t, tusTestWriteKey, prefixes, nil))
				rec := httptest.NewRecorder()
				fs.filerHandler(rec, r)

				if scoped && tc.refused {
					require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
					require.Len(t, store.entries, before)
					return
				}
				require.Contains(t, []int{http.StatusCreated, http.StatusNoContent}, rec.Code, rec.Body.String())
				require.NotContains(t, rec.Body.String(), "errors")
				require.Greater(t, len(store.entries), before)
			})
		}
	}
}
