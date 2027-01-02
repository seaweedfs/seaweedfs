package weed_server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

func TestTaggingRefusesWriteOnceEntry(t *testing.T) {
	const path = "/b/keep/locked.txt"
	for _, tc := range []struct {
		name       string
		enforcedAt time.Time
		retention  uint64
		want       int
	}{
		{name: "enforced", enforcedAt: time.Now(), want: http.StatusForbidden},
		{name: "within retention", enforcedAt: time.Now(), retention: 3600, want: http.StatusForbidden},
		{name: "retention over", enforcedAt: time.Now().Add(-2 * time.Hour), retention: 3600, want: http.StatusAccepted},
		{name: "never enforced", want: http.StatusAccepted},
	} {
		for _, method := range []string{http.MethodPut, http.MethodDelete} {
			t.Run(tc.name+"/"+method, func(t *testing.T) {
				store := newRenameTestStore()
				store.entries["/b"] = newDirectoryEntry("/b", 1)
				store.entries["/b/keep"] = newDirectoryEntry("/b/keep", 2)
				store.entries[path] = newFileEntry(path, 3)
				store.entries[path].Extended = map[string][]byte{"Seaweed-Album": []byte("2026")}
				if !tc.enforcedAt.IsZero() {
					store.entries[path].WORMEnforcedAtTsNs = tc.enforcedAt.UnixNano()
				}
				server := &FilerServer{
					filer:          newRenameTestFiler(t, store),
					option:         &FilerOption{},
					entryLockTable: util.NewLockTable[util.FullPath](),
				}
				if err := server.filer.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{
					LocationPrefix:           "/b/keep/",
					Worm:                     proto.Bool(true),
					WormRetentionTimeSeconds: tc.retention,
				}); err != nil {
					t.Fatalf("AddLocationConf: %v", err)
				}

				r := httptest.NewRequest(method, path+"?tagging", nil)
				changed := ""
				if method == http.MethodPut {
					changed = "2027"
					r.Header.Set("Seaweed-Album", changed)
				}
				rec := httptest.NewRecorder()
				if method == http.MethodPut {
					server.PutTaggingHandler(rec, r)
				} else {
					server.DeleteTaggingHandler(rec, r)
				}
				if rec.Code != tc.want {
					t.Errorf("%s ?tagging = %d, want %d; body=%q", method, rec.Code, tc.want, rec.Body.String())
				}

				wantTag := changed
				if tc.want == http.StatusForbidden {
					wantTag = "2026"
				}
				entry, err := store.FindEntry(context.Background(), path)
				if err != nil {
					t.Fatalf("FindEntry: %v", err)
				}
				if got := string(entry.Extended["Seaweed-Album"]); got != wantTag {
					t.Errorf("tag after %s = %q, want %q", method, got, wantTag)
				}
			})
		}
	}
}

// /dir/dst.txt still holds the file as it was before a write through its other
// name. A tag set after the shared record could not be read must not write that
// version back, with the chunks of the newer one deleted as replaced.
func TestTaggingKeepsANewerVersionItCouldNotRead(t *testing.T) {
	for _, method := range []string{http.MethodPut, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			server, f, store, _ := hardLinkChunkServer(t, 2)
			store.entries["/dir/dst.txt"].Chunks = []*filer_pb.FileChunk{written(writtenChunk, 1)}
			tag := func(path string) int {
				r := httptest.NewRequest(method, path+"?tagging", nil)
				rec := httptest.NewRecorder()
				if method == http.MethodPut {
					r.Header.Set("Seaweed-Album", "2027")
					server.PutTaggingHandler(rec, r)
				} else {
					server.DeleteTaggingHandler(rec, r)
				}
				return rec.Code
			}

			store.kvGetErrs = 1
			if got := tag("/dir/dst.txt"); got != http.StatusInternalServerError {
				t.Errorf("status = %d after a failed read, want 500", got)
			}
			checkDeletions(t, f)
			checkOtherLink(t, f, replacedChunk, 2)

			if got := tag("/dir/missing.txt"); got != http.StatusNotFound {
				t.Errorf("status = %d for a missing file, want 404", got)
			}
		})
	}
}

// Names of headers have no case, and a tag is stored under the canonical one.
func TestDeleteTaggingFindsTheNameItWasPutUnder(t *testing.T) {
	const path = "/dir/photo.jpg"
	store := newRenameTestStore()
	store.entries["/dir"] = newDirectoryEntry("/dir", 1)
	store.entries[path] = newFileEntry(path, 2)
	store.entries[path].Extended = map[string][]byte{"Seaweed-Kept": []byte("1")}
	server := &FilerServer{
		filer:          newRenameTestFiler(t, store),
		option:         &FilerOption{},
		entryLockTable: util.NewLockTable[util.FullPath](),
	}

	put := httptest.NewRequest(http.MethodPut, path+"?tagging", nil)
	put.Header.Set("seaweed-my-tag", "1")
	server.PutTaggingHandler(httptest.NewRecorder(), put)

	rec := httptest.NewRecorder()
	server.DeleteTaggingHandler(rec, httptest.NewRequest(http.MethodDelete, path+"?tagging=my-tag", nil))
	if rec.Code != http.StatusAccepted {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusAccepted)
	}
	entry, err := store.FindEntry(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if _, found := entry.Extended["Seaweed-My-Tag"]; found || string(entry.Extended["Seaweed-Kept"]) != "1" {
		t.Errorf("tags left = %q, want only Seaweed-Kept", entry.Extended)
	}
}
