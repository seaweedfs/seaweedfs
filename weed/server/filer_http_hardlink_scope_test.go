package weed_server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// What is written through one name of a hard link is read at the others, which
// can be outside of the paths of the token.
func TestPathScopedHTTPWriteLeavesSharedHardLink(t *testing.T) {
	const link, other = "/buckets/b/link", "/buckets/other/file"
	ctx := context.Background()
	// The body of these is on a volume server already.
	save := func(target string, offset int64) func(t *testing.T, fs *FilerServer, scoped bool) int {
		return func(t *testing.T, fs *FilerServer, scoped bool) int {
			r := httptest.NewRequest(http.MethodPut, target, nil)
			if scoped {
				r = withPathScope(r, &security.SeaweedFilerClaims{AllowedPrefixes: []string{"/buckets/b"}})
			}
			chunk := &filer_pb.FileChunk{FileId: "3,0200000000", Offset: offset, Size: 3, ModifiedTsNs: 2}
			_, err, _ := fs.saveMetaData(r.Context(), r, "link", "", &operation.StorageOption{MaxFileNameLength: 255}, 1<<20, nil, []*filer_pb.FileChunk{chunk}, 3, nil)
			if status.Code(err) == codes.PermissionDenied {
				return http.StatusForbidden
			}
			require.NoError(t, err)
			return http.StatusCreated
		}
	}
	serve := func(method, target string, header string) func(t *testing.T, fs *FilerServer, scoped bool) int {
		return func(t *testing.T, fs *FilerServer, scoped bool) int {
			r := httptest.NewRequest(method, target, strings.NewReader(""))
			if header != "" {
				r.Header.Set(header, "new")
			}
			var prefixes []string
			if scoped {
				prefixes = []string{"/buckets/b"}
			}
			r.Header.Set("Authorization", "Bearer "+signFilerToken(t, tusTestWriteKey, prefixes, nil))
			rec := httptest.NewRecorder()
			fs.filerHandler(rec, r)
			return rec.Code
		}
	}
	for _, tc := range []struct {
		name   string
		write  func(t *testing.T, fs *FilerServer, scoped bool) int
		done   int
		leaves bool // the write gives the name a file of its own
	}{
		{name: "offset", write: save(link+"?offset=1", 1), done: http.StatusCreated},
		{name: "append", write: save(link+"?op=append", 0), done: http.StatusCreated},
		{name: "data copy", write: serve(http.MethodPost, link+"?overwrite=true&dataOnly=true&cp.from=/buckets/b/src", ""), done: http.StatusNoContent},
		{name: "tag", write: serve(http.MethodPut, link+"?tagging", "Seaweed-Album"), done: http.StatusAccepted},
		{name: "remove tags", write: serve(http.MethodDelete, link+"?tagging", ""), done: http.StatusAccepted},
		{name: "copy", write: serve(http.MethodPost, link+"?overwrite=true&cp.from=/buckets/b/src", ""), done: http.StatusNoContent, leaves: true},
		{name: "upload", write: serve(http.MethodPut, link, ""), done: http.StatusCreated, leaves: true},
		{name: "delete", write: serve(http.MethodDelete, link, ""), done: http.StatusNoContent, leaves: true},
	} {
		for _, caller := range []struct {
			name           string
			scoped, shared bool
		}{{"scoped", true, true}, {"scoped, one name left", true, false}, {"not scoped", false, true}} {
			t.Run(tc.name+", "+caller.name, func(t *testing.T) {
				fs, store := newPathScopeServer(t)
				store.kv = map[string][]byte{}
				store.entries["/buckets/other"] = newDirectoryEntry("/buckets/other", 3)
				store.entries["/buckets/b/src"] = newFileEntry("/buckets/b/src", 4)
				store.entries["/buckets/b/src"].Content, store.entries["/buckets/b/src"].FileSize = []byte("source"), 6
				names := []util.FullPath{link}
				if caller.shared {
					names = append(names, other)
				}
				id := filer.NewHardLinkId()
				for _, name := range names {
					entry := newFileEntry(string(name), 5)
					entry.HardLinkId, entry.HardLinkCounter = id, int32(len(names))
					entry.Chunks = []*filer_pb.FileChunk{{FileId: "3,0100000000", Size: 10, ModifiedTsNs: 1}}
					entry.Extended = map[string][]byte{"Seaweed-Album": []byte("old")}
					require.NoError(t, fs.filer.Store.InsertEntry(ctx, entry))
				}
				before, err := fs.filer.FindEntry(ctx, names[len(names)-1])
				require.NoError(t, err)

				want := tc.done
				if caller.scoped && caller.shared && !tc.leaves {
					want = http.StatusForbidden
				}
				require.Equal(t, want, tc.write(t, fs, caller.scoped))
				if !caller.shared {
					return
				}
				after, err := fs.filer.FindEntry(ctx, other)
				require.NoError(t, err)
				changed := string(after.Extended["Seaweed-Album"]) != "old" || len(after.Content) != 0 || len(after.GetChunks()) != len(before.GetChunks())
				require.Equal(t, !caller.scoped && !tc.leaves, changed, "%+v", after)
			})
		}
	}
}
