package weed_server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// httpRefusal is the answer of a write handler that did not do what it was
// asked.
type httpRefusal struct {
	code int
	body string
}

func (e *httpRefusal) Error() string { return fmt.Sprintf("%d %s", e.code, e.body) }

// raceTestCopy is a server-side copy to dst, as POST dst?cp.from=... sends it.
func raceTestCopy(ctx context.Context, server *FilerServer, dst string, query url.Values) func() error {
	return func() error {
		recorder := httptest.NewRecorder()
		server.PostHandler(recorder, httptest.NewRequest(http.MethodPost, dst+"?"+query.Encode(), http.NoBody).WithContext(ctx), 0)
		if recorder.Code != http.StatusNoContent {
			return &httpRefusal{recorder.Code, recorder.Body.String()}
		}
		return nil
	}
}

// mountCopyQuery is what a mount's copy_file_range sends for a whole file: an
// overwrite of the destination's data only, pinned to the entries it read.
func mountCopyQuery(requestID string, src, dst *filer.Entry) url.Values {
	return url.Values{
		filer.CopyQueryParamFrom:             {string(src.FullPath)},
		filer.CopyQueryParamOverwrite:        {"true"},
		filer.CopyQueryParamDataOnly:         {"true"},
		filer.CopyQueryParamRequestID:        {requestID},
		filer.CopyQueryParamSourceInode:      {strconv.FormatUint(src.Inode, 10)},
		filer.CopyQueryParamSourceMtime:      {strconv.FormatInt(src.Mtime.Unix(), 10)},
		filer.CopyQueryParamSourceSize:       {strconv.FormatUint(src.Size(), 10)},
		filer.CopyQueryParamDestinationInode: {strconv.FormatUint(dst.Inode, 10)},
		filer.CopyQueryParamDestinationMtime: {strconv.FormatInt(dst.Mtime.Unix(), 10)},
		filer.CopyQueryParamDestinationSize:  {strconv.FormatUint(dst.Size(), 10)},
	}
}

func renameDToDMoved(t *testing.T, server *FilerServer) {
	t.Helper()
	if err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/", OldName: "D", NewDirectory: "/", NewName: "D.moved",
	}, &renameTestStream{}); err != nil {
		t.Errorf("rename: %v", err)
	}
}

// A server-side copy stores its destination entry as a create does. Stored
// between a rename's listing of the directory above and the delete of the old
// directory, the entry failed the rename on the directory not being empty, or
// was left under a directory that is gone. The copy's commit waits for the
// rename now, and then makes the entry at its path as an upload would.
func TestCopyBelowADirectoryBeingRenamedWaitsForTheRename(t *testing.T) {
	tests := []struct {
		name string
		nth  int32 // the listing of /D the copy is sent after, as for a create
		// dst is the request's path, stored the entry the copy makes.
		dst, stored string
	}{
		{"after its children were moved", 1, "/D/f", "/D/f"},
		{"after it was found empty", 2, "/D/f", "/D/f"},
		{"into the directory, named by its path", 1, "/D", "/D/src"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newRenameTestStore()
			src := newFileEntry("/src", 100)
			src.Content = []byte("data")
			store.entries["/src"] = src
			store.entries["/D"] = newDirectoryEntry("/D", 101)
			store.entries["/D/sub"] = newDirectoryEntry("/D/sub", 102)
			server := newRaceTestServer(t, store)

			var call racingCall
			var listings atomic.Int32
			store.afterList = func(listed util.FullPath) {
				if listed == "/D" && raceTestHas(store, "/D.moved") && listings.Add(1) == tt.nth {
					call.start(t, raceTestCopy(context.Background(), server, tt.dst, url.Values{filer.CopyQueryParamFrom: {"/src"}}))
				}
			}

			renameDToDMoved(t, server)
			call.finish(t)
			if call.landed {
				t.Errorf("the copy to %s was stored while the rename was moving /D", tt.dst)
			}

			requireNoOrphans(t, store)
			if !raceTestHas(store, "/D.moved") || !raceTestHas(store, "/D.moved/sub") {
				t.Errorf("the renamed directory is incomplete")
			}
			// The copy waited, so it found its directory gone and made it again.
			if copied := raceTestStored(store, tt.stored); copied == nil || string(copied.Content) != "data" {
				t.Errorf("%s does not hold the copy", tt.stored)
			}
		})
	}
}

// A data-only copy updates the file it read at the destination: a mount's
// copy_file_range fills the file it has open. When a rename moved that file
// away with its directory while the chunks were copied, the copy stored a new
// file at the old path, or its chunks were lost with the entry the rename
// replaced. It fails now, and deletes the chunks it copied.
func TestDataOnlyCopyBelowADirectoryBeingRenamedFailsAfterTheRename(t *testing.T) {
	t.Run("pinned to the destination it read, as a mount sends it", func(t *testing.T) {
		testDataOnlyCopyBelowADirectoryBeingRenamed(t, true)
	})
	t.Run("without preconditions", func(t *testing.T) {
		testDataOnlyCopyBelowADirectoryBeingRenamed(t, false)
	})
}

func testDataOnlyCopyBelowADirectoryBeingRenamed(t *testing.T, pinned bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const srcFid = "1,0100000001"
	server, store, _ := startChunkCopyFixture(t, ctx, map[string][]byte{"/" + srcFid: []byte("data")})
	server.recentCopyRequests = make(map[string]recentCopyRequest)

	src := fileEntryWithChunk("/src", 100, srcFid)
	filer_pb.BeforeEntrySerialization(src.Chunks)
	filer_pb.AfterEntryDeserialization(src.Chunks)
	store.entries["/src"] = src
	store.entries["/D"] = newDirectoryEntry("/D", 101)
	store.entries["/D/f"] = newFileEntry("/D/f", 102) // empty, as the mount requires
	query := mountCopyQuery("copy-1", src, store.entries["/D/f"])
	if !pinned {
		for _, key := range []string{filer.CopyQueryParamDestinationInode, filer.CopyQueryParamDestinationMtime, filer.CopyQueryParamDestinationSize} {
			query.Del(key)
		}
	}

	// Sent after the rename listed /D: the chunks are copied, and the commit is
	// left to do, before the rename moves what it listed.
	var call racingCall
	var listings atomic.Int32
	store.afterList = func(listed util.FullPath) {
		if listed == "/D" && raceTestHas(store, "/D.moved") && listings.Add(1) == 1 {
			call.start(t, raceTestCopy(ctx, server, "/D/f", query))
		}
	}

	renameDToDMoved(t, server)
	call.wait(t)
	if call.landed {
		t.Error("the copy was stored while the rename was moving /D")
	}
	var refusal *httpRefusal
	if !errors.As(call.err, &refusal) || refusal.code != http.StatusPreconditionFailed {
		t.Errorf("the copy: %v, want status %d", call.err, http.StatusPreconditionFailed)
	}

	if raceTestHas(store, "/D") || raceTestHas(store, "/D/f") {
		t.Error("the copy stored an entry at the old path")
	}
	if moved := raceTestStored(store, "/D.moved/f"); moved == nil || moved.Inode != 102 || len(moved.GetChunks()) != 0 {
		t.Errorf("/D.moved/f is not the file the rename moved: it %s", raceTestDescribe(moved))
	}
	// The one chunk the copy wrote is held by no entry, so it is deleted.
	queued := queuedDeletions(server.filer)
	if len(queued) != 1 || queued[0] == srcFid {
		t.Errorf("queued for deletion: %v, want the chunk the copy wrote", queued)
	}
	requireNoDeletedChunkStored(t, store, queued)
	requireNoOrphans(t, store)

	// A request that failed is not answered as done when it is sent again.
	server.recentCopyRequestsMu.Lock()
	remembered := len(server.recentCopyRequests)
	server.recentCopyRequestsMu.Unlock()
	if remembered != 0 {
		t.Error("the failed copy is remembered as done")
	}
}

// The check under the lock passes a destination nothing changed: the copy
// keeps the file's identity and is remembered as done.
func TestDataOnlyCopyOntoAnUnchangedFileCommits(t *testing.T) {
	store := newRenameTestStore()
	src := newFileEntry("/src", 100)
	src.Content = []byte("data")
	store.entries["/src"] = src
	store.entries["/D"] = newDirectoryEntry("/D", 101)
	dst := newFileEntry("/D/f", 102)
	dst.Mode = 0600
	store.entries["/D/f"] = dst
	server := newRaceTestServer(t, store)
	server.recentCopyRequests = make(map[string]recentCopyRequest)

	query := mountCopyQuery("copy-1", src, dst)
	if err := raceTestCopy(context.Background(), server, "/D/f", query)(); err != nil {
		t.Fatalf("copy: %v", err)
	}
	copied := raceTestStored(store, "/D/f")
	if copied == nil || string(copied.Content) != "data" || copied.Inode != 102 || copied.Mode != 0600 {
		t.Fatalf("/D/f is not the destination with the source's data: %+v", copied)
	}
	// Sent again, the request is answered from memory: its preconditions no
	// longer hold for the file it changed.
	if err := raceTestCopy(context.Background(), server, "/D/f", query)(); err != nil {
		t.Fatalf("the copy sent again: %v", err)
	}
}

// A data-only copy keeps the destination's metadata. Taken from the read before
// the chunk copy, it undid a chmod or an xattr change made during the copy: a
// lost update. The commit takes it from its read under the lock now.
func TestDataOnlyCopyKeepsMetadataChangedWhileTheChunksWereCopied(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const srcFid = "1,0100000001"
	// The volume server holds the chunk upload until the metadata was changed.
	uploading, changed := make(chan struct{}), make(chan struct{})
	server, store, mc := startChunkCopyFixtureWithUploadHook(t, ctx, map[string][]byte{"/" + srcFid: []byte("data")}, func() {
		select {
		case uploading <- struct{}{}:
			<-changed
		case <-changed:
		}
	})
	// A failed test still releases the held upload: the volume server's
	// cleanup waits for it.
	var release sync.Once
	releaseUpload := func() { release.Do(func() { close(changed) }) }
	t.Cleanup(releaseUpload)
	server.recentCopyRequests = make(map[string]recentCopyRequest)

	src := fileEntryWithChunk("/src", 100, srcFid)
	filer_pb.BeforeEntrySerialization(src.Chunks)
	filer_pb.AfterEntryDeserialization(src.Chunks)
	store.entries["/src"] = src
	store.entries["/D"] = newDirectoryEntry("/D", 101)
	dst := newFileEntry("/D/f", 102) // empty, as the mount requires
	dst.Mode = 0600
	store.entries["/D/f"] = dst

	done := make(chan error, 1)
	go func() { done <- raceTestCopy(ctx, server, "/D/f", mountCopyQuery("copy-1", src, dst))() }()
	select {
	case <-uploading:
	case err := <-done:
		t.Fatalf("the copy ended before it uploaded a chunk: %v", err)
	}
	// A chmod and a setxattr: the size, mtime and inode the copy is pinned to stay.
	update := raceTestStored(store, "/D/f")
	update.Mode = 0640
	update.Extended = map[string][]byte{"user.tag": []byte("set during the copy")}
	if err := store.UpdateEntry(ctx, update); err != nil {
		t.Fatal(err)
	}
	releaseUpload()
	if err := <-done; err != nil {
		t.Fatalf("copy: %v", err)
	}

	copied := raceTestStored(store, "/D/f")
	if copied == nil || copied.Inode != 102 || !copied.Mtime.After(dst.Mtime) {
		t.Fatalf("/D/f is not the destination the copy wrote: %+v", copied)
	}
	if copied.Mode != 0640 || string(copied.Extended["user.tag"]) != "set during the copy" {
		t.Errorf("/D/f has mode %o and extended %q, want those set during the copy", copied.Mode, copied.Extended)
	}
	var data bytes.Buffer
	if err := filer.StreamContent(mc, &data, copied.GetChunks(), 0, int64(copied.Size())); err != nil {
		t.Fatal(err)
	}
	if ids := raceTestChunkIds(copied); len(ids) != 1 || ids[0] == srcFid || data.String() != "data" {
		t.Errorf("/D/f holds chunks %v reading %q, want a copy of the source's chunk reading \"data\"", ids, data.String())
	}
}

// A data-only copy places its chunks under the destination's TTL. A remote
// pointer the destination gained meanwhile would hold them past it, so the
// commit is refused and the destination is left as it is.
func TestDataOnlyCopyRefusesADestinationThatBecameRemoteBacked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const srcFid = "1,0100000001"
	uploading, changed := make(chan struct{}), make(chan struct{})
	server, store, _ := startChunkCopyFixtureWithUploadHook(t, ctx, map[string][]byte{"/" + srcFid: []byte("data")}, func() {
		select {
		case uploading <- struct{}{}:
			<-changed
		case <-changed:
		}
	})
	var release sync.Once
	releaseUpload := func() { release.Do(func() { close(changed) }) }
	t.Cleanup(releaseUpload)
	server.recentCopyRequests = make(map[string]recentCopyRequest)

	src := fileEntryWithChunk("/src", 100, srcFid)
	filer_pb.BeforeEntrySerialization(src.Chunks)
	filer_pb.AfterEntryDeserialization(src.Chunks)
	store.entries["/src"] = src
	store.entries["/D"] = newDirectoryEntry("/D", 101)
	dst := newFileEntry("/D/f", 102)
	store.entries["/D/f"] = dst

	query := mountCopyQuery("copy-1", src, dst)
	query.Set("ttl", "1h")
	done := make(chan error, 1)
	go func() { done <- raceTestCopy(ctx, server, "/D/f", query)() }()
	select {
	case <-uploading:
	case err := <-done:
		t.Fatalf("the copy ended before it uploaded a chunk: %v", err)
	}
	update := raceTestStored(store, "/D/f")
	update.Remote = &filer_pb.RemoteEntry{StorageName: "s3", RemoteSize: 4}
	if err := store.UpdateEntry(ctx, update); err != nil {
		t.Fatal(err)
	}
	releaseUpload()
	var refusal *httpRefusal
	if err := <-done; !errors.As(err, &refusal) || refusal.code != http.StatusPreconditionFailed {
		t.Fatalf("copy: %v, want 412", err)
	}
	if stored := raceTestStored(store, "/D/f"); stored == nil || stored.Remote == nil || len(stored.GetChunks()) != 0 || stored.TtlSec != 0 {
		t.Fatalf("/D/f changed: %+v", stored)
	}
}

// A zip extract stores one entry per member, each as a create. Stored while a
// rename was moving the directory above, they failed the rename or were left
// under a directory that is gone. Each member's commit waits for the rename
// now, and then makes its entry at its path as an upload would.
func TestExtractBelowADirectoryBeingRenamedWaitsForTheRename(t *testing.T) {
	// A directory member is stored first. Without one, a file is.
	tests := []struct {
		name  string
		query string
		dirs  []string
	}{
		{"a directory and files stored as uploads", "", []string{"dir/"}},
		{"a directory and files saved inside", "&saveInside=true", []string{"dir/"}},
		{"files stored as uploads", "", nil},
		{"files saved inside", "&saveInside=true", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newRenameTestStore()
			store.entries["/D"] = newDirectoryEntry("/D", 101)
			store.entries["/D/sub"] = newDirectoryEntry("/D/sub", 102)
			server := newRaceTestServer(t, store)
			server.option = &FilerOption{MaxMB: 1, SaveToFilerLimit: 1 << 20} // members need no volume server
			archive := buildTestZip(t, map[string]string{"a.txt": "alpha", "dir/b.txt": "beta"}, tt.dirs, nil)

			var call racingCall
			var listings atomic.Int32
			store.afterList = func(listed util.FullPath) {
				if listed != "/D" || !raceTestHas(store, "/D.moved") || listings.Add(1) != 1 {
					return
				}
				call.start(t, func() error {
					recorder := httptest.NewRecorder()
					server.PostHandler(recorder, httptest.NewRequest(http.MethodPut, "/D/archive.zip?extract=zip"+tt.query, bytes.NewReader(archive)), int64(len(archive)))
					var result FilerExtractResult
					if recorder.Code != http.StatusCreated || json.Unmarshal(recorder.Body.Bytes(), &result) != nil || len(result.Errors) != 0 {
						return &httpRefusal{recorder.Code, recorder.Body.String()}
					}
					return nil
				})
			}

			renameDToDMoved(t, server)
			call.finish(t)
			if call.landed {
				t.Error("the extract stored its members while the rename was moving /D")
			}

			requireNoOrphans(t, store)
			if !raceTestHas(store, "/D.moved") || !raceTestHas(store, "/D.moved/sub") {
				t.Errorf("the renamed directory is incomplete")
			}
			// The members waited, so they found their directory gone and made it again.
			if dir := raceTestStored(store, "/D/dir"); dir == nil || !dir.IsDirectory() {
				t.Errorf("/D/dir is not a stored directory")
			}
			for path, content := range map[string]string{"/D/a.txt": "alpha", "/D/dir/b.txt": "beta"} {
				if member := raceTestStored(store, path); member == nil || string(member.Content) != content {
					t.Errorf("%s does not hold its member", path)
				}
			}
		})
	}
}
