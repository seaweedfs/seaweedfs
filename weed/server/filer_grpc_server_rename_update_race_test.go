package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	raceStoredFid    = "3,0a01020304" // the chunk /D/f holds
	raceSubStoredFid = "3,0c01020304" // the chunk /D/sub/g holds
	raceNewFid       = "3,0b05060708" // the chunk an update or an append brings
)

// newUpdateRaceServer holds /D/f and /D/sub/g, a chunk each. ring: the filer is
// a one-filer lock ring, which AppendToEntry takes its cluster lock from.
func newUpdateRaceServer(t *testing.T, ring bool) (*FilerServer, *renameTestStore) {
	store := newRenameTestStore()
	server := newRaceTestServer(t, store)
	if ring {
		var hold *appendHoldStore
		server, hold = newAppendLockServer(t)
		hold.once.Do(func() {}) // no lookup is parked
		store = hold.renameTestStore
	}
	store.entries["/D"] = newDirectoryEntry("/D", 101)
	store.entries["/D/f"] = fileEntryWithChunk("/D/f", 102, raceStoredFid)
	store.entries["/D/sub"] = newDirectoryEntry("/D/sub", 103)
	store.entries["/D/sub/g"] = fileEntryWithChunk("/D/sub/g", 104, raceSubStoredFid)
	return server, store
}

func raceTestStored(store *renameTestStore, path string) *filer.Entry {
	store.mu.Lock()
	defer store.mu.Unlock()
	if entry, found := store.entries[path]; found {
		return entry.ShallowClone()
	}
	return nil
}

func raceTestChunkIds(entry *filer.Entry) (ids []string) {
	for _, chunk := range entry.GetChunks() {
		ids = append(ids, chunk.GetFileIdString())
	}
	return ids
}

func raceTestDescribe(entry *filer.Entry) string {
	if entry == nil {
		return "is not stored"
	}
	return fmt.Sprintf("has mode %o and chunks %v", entry.Mode&os.ModePerm, raceTestChunkIds(entry))
}

// requireNoDeletedChunkStored fails the test when a stored entry holds a chunk
// that is queued for deletion: the entry cannot be read once the chunk is gone.
func requireNoDeletedChunkStored(t *testing.T, store *renameTestStore, queued []string) {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()
	for path, entry := range store.entries {
		for _, id := range raceTestChunkIds(entry) {
			if slices.Contains(queued, id) {
				t.Errorf("%s holds chunk %s, which is queued for deletion", path, id)
			}
		}
	}
}

func raceTestUpdate(change func(*filer.Entry)) func(*FilerServer, *filer.Entry) error {
	return func(server *FilerServer, stored *filer.Entry) error {
		entry := stored.ShallowClone()
		change(entry)
		dir, _ := stored.FullPath.DirAndName()
		_, err := server.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: dir, Entry: entry.ToProtoEntry()})
		return err
	}
}

func raceTestAppend(mustExist bool) func(*FilerServer, *filer.Entry) error {
	return func(server *FilerServer, stored *filer.Entry) error {
		dir, name := stored.FullPath.DirAndName()
		_, err := server.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{
			Directory: dir, EntryName: name, MustExist: mustExist,
			Chunks: []*filer_pb.FileChunk{{FileId: raceNewFid, Size: 4}},
		})
		return err
	}
}

func raceTestDelete(server *FilerServer, stored *filer.Entry) error {
	dir, name := stored.FullPath.DirAndName()
	resp, err := server.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: dir, Name: name, IsDeleteData: true})
	if err == nil && resp.GetError() != "" {
		err = errors.New(resp.GetError())
	}
	return err
}

func raceTestHTTPDelete(server *FilerServer, stored *filer.Entry) error {
	recorder := httptest.NewRecorder()
	server.DeleteHandler(recorder, httptest.NewRequest(http.MethodDelete, string(stored.FullPath), nil))
	if recorder.Code != http.StatusNoContent {
		return fmt.Errorf("DELETE %s: %d %s", stored.FullPath, recorder.Code, recorder.Body)
	}
	return nil
}

func raceTestTagging(method string) func(*FilerServer, *filer.Entry) error {
	return func(server *FilerServer, stored *filer.Entry) error {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(method, string(stored.FullPath)+"?tagging", nil)
		request.Header.Set("Seaweed-Color", "red")
		if method == http.MethodPut {
			server.PutTaggingHandler(recorder, request)
		} else {
			server.DeleteTaggingHandler(recorder, request)
		}
		switch {
		case recorder.Code == http.StatusNotFound:
			return status.Error(codes.NotFound, recorder.Body.String())
		case recorder.Code >= http.StatusBadRequest:
			return fmt.Errorf("%s %s?tagging: %d %s", method, stored.FullPath, recorder.Code, recorder.Body)
		}
		return nil
	}
}

func raceTestObjectTransactionDelete(server *FilerServer, stored *filer.Entry) error {
	dir, name := stored.FullPath.DirAndName()
	resp, err := server.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: string(stored.FullPath),
		Mutations: []*filer_pb.ObjectMutation{{
			Type: filer_pb.ObjectMutation_DELETE, Directory: dir, Name: name, IsDeleteData: true,
		}},
	})
	if err == nil && resp.GetError() != "" {
		err = errors.New(resp.GetError())
	}
	return err
}

// Evicting a cached remote entry queues its chunks for deletion, so it waits
// for a write of a directory above the entry as the other changes do.
func TestUncacheRemoteEntryWaitsForAWriteOfItsDirectory(t *testing.T) {
	server, _ := newUpdateRaceServer(t, false)

	held := server.entryLockTable.AcquireLock("test", "/D", util.ExclusiveLock)
	var uncache racingCall
	uncache.start(t, func() error {
		_, err := server.uncacheRemoteEntry(context.Background(), "/D/f", 0, nil)
		return err
	})
	server.entryLockTable.ReleaseLock("/D", held)
	uncache.finish(t)
	if uncache.landed {
		t.Fatal("the eviction did not wait for its directory's lock")
	}
}

// A directory's rename moves each child as it listed it. A change of a child
// made in between was lost; when it dropped a chunk, or deleted the child, the
// moved file kept a chunk queued for deletion, and the delete failed the rename.
// The change waits for the rename now and then finds its path gone.
func TestChangeBelowADirectoryBeingRenamedWaitsForTheRename(t *testing.T) {
	modeChanged := func(entry *filer.Entry) bool { return entry.Mode&os.ModePerm == 0600 }
	chunkReplaced := func(entry *filer.Entry) bool { return slices.Equal(raceTestChunkIds(entry), []string{raceNewFid}) }
	chunkAppended := func(entry *filer.Entry) bool {
		return slices.Equal(raceTestChunkIds(entry), []string{raceStoredFid, raceNewFid})
	}
	tagged := func(entry *filer.Entry) bool { return string(entry.Extended["Seaweed-Color"]) == "red" }
	tests := []struct {
		name   string
		target string
		ring   bool
		call   func(*FilerServer, *filer.Entry) error
		// applied reports the call's change in an entry; nil for a delete.
		applied func(*filer.Entry) bool
		// creates: the call makes the entry it does not find, at the old path.
		creates bool
	}{
		{name: "update of attributes", target: "/D/f", applied: modeChanged,
			call: raceTestUpdate(func(entry *filer.Entry) { entry.Mode = 0600 })},
		{name: "update replacing the chunks", target: "/D/f", applied: chunkReplaced,
			call: raceTestUpdate(func(entry *filer.Entry) {
				entry.Chunks = []*filer_pb.FileChunk{{FileId: raceNewFid, Size: 4, ModifiedTsNs: 2}}
			})},
		{name: "update in a subdirectory", target: "/D/sub/g", applied: modeChanged,
			call: raceTestUpdate(func(entry *filer.Entry) { entry.Mode = 0600 })},
		{name: "append to an entry that must exist", target: "/D/f", ring: true, applied: chunkAppended,
			call: raceTestAppend(true)},
		{name: "append", target: "/D/f", ring: true, applied: chunkAppended, creates: true,
			call: raceTestAppend(false)},
		{name: "tagging by HTTP", target: "/D/f", applied: tagged,
			call: raceTestTagging(http.MethodPut)},
		{name: "tagging removed by HTTP", target: "/D/f", applied: func(entry *filer.Entry) bool { return !tagged(entry) },
			call: raceTestTagging(http.MethodDelete)},
		{name: "delete", target: "/D/f", call: raceTestDelete},
		{name: "delete in a subdirectory", target: "/D/sub/g", call: raceTestDelete},
		{name: "delete by HTTP", target: "/D/f", call: raceTestHTTPDelete},
		{name: "delete in an object transaction", target: "/D/f", call: raceTestObjectTransactionDelete},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server, store := newUpdateRaceServer(t, tt.ring)
			stored := raceTestStored(store, tt.target)
			dir, _ := util.FullPath(tt.target).DirAndName()
			movedDir := "/D.moved" + strings.TrimPrefix(dir, "/D")
			movedTarget := "/D.moved" + strings.TrimPrefix(tt.target, "/D")

			// Sent after the rename listed the target's directory, before it
			// moves what it listed.
			var call racingCall
			var listings atomic.Int32
			store.afterList = func(listed util.FullPath) {
				if string(listed) == dir && raceTestHas(store, movedDir) && listings.Add(1) == 1 {
					call.start(t, func() error { return tt.call(server, stored) })
				}
			}

			if err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
				OldDirectory: "/", OldName: "D", NewDirectory: "/", NewName: "D.moved",
			}, &renameTestStream{}); err != nil {
				t.Errorf("rename: %v", err)
			}
			call.wait(t)
			if call.landed {
				t.Errorf("the call ran while the rename was moving %s", dir)
			}

			moved, old := raceTestStored(store, movedTarget), raceTestStored(store, tt.target)
			queued := queuedDeletions(server.filer)
			switch {
			case tt.applied == nil:
				// A delete that waited finds nothing to delete: the file lives
				// on at its new path. One that came first took it and its chunk.
				if call.err != nil {
					t.Errorf("delete: %v", call.err)
				}
				if old != nil {
					t.Errorf("%s is still stored", tt.target)
				}
				if moved == nil && !slices.Contains(queued, raceTestChunkIds(stored)[0]) {
					t.Errorf("%s is gone, and its chunk is not queued for deletion", movedTarget)
				}
			case call.err == nil:
				// Acknowledged: the change is in the file the rename moved, or
				// in the entry the call made after it.
				if (moved == nil || !tt.applied(moved)) && (!tt.creates || old == nil || !slices.Contains(raceTestChunkIds(old), raceNewFid)) {
					t.Errorf("the call returned OK, and its change is lost: %s %s", movedTarget, raceTestDescribe(moved))
				}
			case status.Code(call.err) != codes.NotFound:
				t.Errorf("the call: %v, want OK or NotFound", call.err)
			}
			if tt.applied != nil && moved == nil {
				t.Errorf("%s is not stored", movedTarget)
			}
			requireNoDeletedChunkStored(t, store, queued)
			requireNoOrphans(t, store)
		})
	}
}

// Caching a remote object commits the chunks it downloaded to the entry it
// reads again. A rename of the directory above moves the entry as it listed
// it, uncached: a commit made in between was lost with the old entry, its
// chunks held by no entry and queued nowhere. The commit waits for the rename
// now, finds its path gone and drops what it downloaded.
func TestCacheRemoteObjectBelowADirectoryBeingRenamedWaitsForTheRename(t *testing.T) {
	const dir, movedDir = "/buckets/b/src", "/buckets/b/moved"
	const target, movedTarget = dir + "/obj.bin", movedDir + "/obj.bin"
	server, store := newRenameRemoteTestServer(t, copyingRenameRemoteClient{&renameRemoteClient{}})
	for _, confDir := range []string{"/etc", filer.DirectoryEtcRemote} { // the mount's configuration is stored below them
		store.entries[confDir] = newDirectoryEntry(confDir, 2)
	}
	store.entries[target] = remoteOnlyRenameEntry(target, 101)

	// downloaded: the object's chunks are written, and the call has its commit
	// left to do.
	var downloads atomic.Int32
	downloaded := make(chan struct{}, 1)
	startRemoteCacheCluster(t, server, remoteCacheVolumeHook{onFetch: func() {
		downloads.Add(1)
		select {
		case downloaded <- struct{}{}:
		default:
		}
	}})

	// Sent after the rename listed the object's directory, so that it commits
	// before the rename moves what it listed.
	var call racingCall
	var cached *filer_pb.CacheRemoteObjectToLocalClusterResponse
	var listings atomic.Int32
	store.afterList = func(listed util.FullPath) {
		if listed != dir || !raceTestHas(store, movedDir) || listings.Add(1) != 1 {
			return
		}
		returned := make(chan error, 1)
		go func() {
			resp, err := server.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{
				Directory: dir, Name: "obj.bin",
			})
			cached = resp
			returned <- err
		}()
		select {
		case <-downloaded:
		case err := <-returned: // without a download
			returned <- err
		case <-time.After(10 * time.Second):
			t.Error("the object was not downloaded")
		}
		call.start(t, func() error { return <-returned })
	}

	if err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/buckets/b", OldName: "src", NewDirectory: "/buckets/b", NewName: "moved",
	}, &renameTestStream{}); err != nil {
		t.Errorf("rename: %v", err)
	}
	call.wait(t)
	if call.landed {
		t.Errorf("the call committed while the rename was moving %s", dir)
	}

	moved, old := raceTestStored(store, movedTarget), raceTestStored(store, target)
	if moved == nil {
		t.Errorf("%s is not stored", movedTarget)
	}
	if old != nil {
		t.Errorf("%s is still stored: it %s", target, raceTestDescribe(old))
	}
	queued := queuedDeletions(server.filer)
	switch {
	case call.err == nil:
		// Acknowledged: the chunks are in the file the rename moved.
		ids := raceTestChunkIds(filer.FromPbEntry(dir, cached.GetEntry()))
		if len(ids) == 0 || moved == nil || !slices.Equal(raceTestChunkIds(moved), ids) {
			t.Errorf("the call returned OK with chunks %v, and they are lost: %s %s", ids, movedTarget, raceTestDescribe(moved))
		}
	case status.Code(call.err) != codes.NotFound:
		t.Errorf("the call: %v, want OK or NotFound", call.err)
	}
	// Each chunk downloaded is held by an entry, or queued for deletion.
	held := 0
	store.mu.Lock()
	for _, entry := range store.entries {
		held += len(entry.GetChunks())
	}
	store.mu.Unlock()
	if n := int(downloads.Load()); n == 0 || held+len(queued) != n {
		t.Errorf("%d chunks were downloaded: entries hold %d, and %d are queued for deletion", n, held, len(queued))
	}
	requireNoDeletedChunkStored(t, store, queued)
	requireNoOrphans(t, store)
}

// A lookup deletes the S3 object it finds expired and queues its chunks for
// deletion. Between a rename's listing of the directory above and its move of
// the object, that left the moved object holding chunks queued for deletion,
// and the rename failed on the old path being gone. The lookup's delete waits
// for the rename now and finds nothing at its path.
func TestLookupOfAnExpiredObjectBelowADirectoryBeingRenamedWaitsForTheRename(t *testing.T) {
	server, store := newUpdateRaceServer(t, false)
	// Each time an entry of its own: the test store's copies share their maps
	// and chunks, and the lookup reads what is stored while the rename writes
	// what it listed.
	s3Object := func(mtime time.Time) *filer.Entry {
		entry := fileEntryWithChunk("/D/f", 102, raceStoredFid)
		entry.TtlSec = 3600
		entry.Mtime = mtime
		entry.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
		return entry
	}
	store.entries["/D/f"] = s3Object(time.Now())

	// The object expires after the rename listed it, and is looked up before
	// the rename moves what it listed.
	var call racingCall
	var listings atomic.Int32
	store.afterList = func(listed util.FullPath) {
		if listed != "/D" || !raceTestHas(store, "/D.moved") || listings.Add(1) != 1 {
			return
		}
		expired := s3Object(time.Now().Add(-2 * time.Hour))
		store.mu.Lock()
		store.entries["/D/f"] = expired
		store.mu.Unlock()
		call.start(t, func() error {
			_, err := server.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/D", Name: "f"})
			return err
		})
	}

	if err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/", OldName: "D", NewDirectory: "/", NewName: "D.moved",
	}, &renameTestStream{}); err != nil {
		t.Errorf("rename: %v", err)
	}
	call.wait(t)
	if call.landed {
		t.Error("the lookup deleted the expired object while the rename was moving /D")
	}
	if !errors.Is(call.err, filer_pb.ErrNotFound) {
		t.Errorf("the lookup: %v, want not found", call.err)
	}

	// A lookup that waited finds nothing to delete: the object lives on at its
	// new path. One that came first took it and its chunk.
	moved, old := raceTestStored(store, "/D.moved/f"), raceTestStored(store, "/D/f")
	queued := queuedDeletions(server.filer)
	if old != nil {
		t.Error("/D/f is still stored")
	}
	if moved == nil && !slices.Contains(queued, raceStoredFid) {
		t.Error("/D.moved/f is gone, and its chunk is not queued for deletion")
	}
	requireNoDeletedChunkStored(t, store, queued)
	requireNoOrphans(t, store)
}
