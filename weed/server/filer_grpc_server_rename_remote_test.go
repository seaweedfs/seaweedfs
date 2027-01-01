package weed_server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// renameRemoteClient records the remote calls a rename makes. It cannot copy;
// copyingRenameRemoteClient adds CopyFile.
type renameRemoteClient struct {
	remote_storage.RemoteStorageClient
	mu      sync.Mutex
	calls   []string
	copyErr error
}

func (c *renameRemoteClient) record(call string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, call)
}

func (c *renameRemoteClient) recorded() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.calls...)
}

func (c *renameRemoteClient) StatFile(*remote_pb.RemoteStorageLocation) (*filer_pb.RemoteEntry, error) {
	return nil, remote_storage.ErrRemoteObjectNotFound
}

func (c *renameRemoteClient) ListDirectory(context.Context, *remote_pb.RemoteStorageLocation, remote_storage.VisitFunc) error {
	return nil
}

func (c *renameRemoteClient) DeleteFile(loc *remote_pb.RemoteStorageLocation) error {
	c.record("delete " + loc.Bucket + loc.Path)
	return nil
}

func (c *renameRemoteClient) RemoveDirectory(loc *remote_pb.RemoteStorageLocation) error {
	c.record("rmdir " + loc.Bucket + loc.Path)
	return nil
}

type copyingRenameRemoteClient struct {
	*renameRemoteClient
}

func (c copyingRenameRemoteClient) CopyFile(src, dst *remote_pb.RemoteStorageLocation) (*filer_pb.RemoteEntry, error) {
	if c.copyErr != nil {
		return nil, c.copyErr
	}
	c.record("copy " + src.Bucket + src.Path + " " + dst.Bucket + dst.Path)
	return &filer_pb.RemoteEntry{StorageName: "r1", RemoteSize: 10, RemoteMtime: 1800000000, RemoteETag: `"copy"`}, nil
}

// newRenameRemoteTestServer mounts /buckets/b, /buckets/c and /data/m on r1,
// through client.
func newRenameRemoteTestServer(t *testing.T, client remote_storage.RemoteStorageClient) (*FilerServer, *renameTestStore) {
	t.Helper()
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	mountTestRemote(t, f, store, client)
	return &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}, store
}

// mountTestRemote mounts /buckets/b, /buckets/c and /data/m of f, a filer on
// store, on r1, through client.
func mountTestRemote(t *testing.T, f *filer.Filer, store *renameTestStore, client remote_storage.RemoteStorageClient) {
	t.Helper()
	f.BuildGuardedRemoteClient = func(context.Context, *remote_pb.RemoteConf, bool) (remote_storage.RemoteStorageClient, error) {
		return client, nil
	}
	mapping, err := proto.Marshal(&remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{
		"/buckets/b": {Name: "r1", Bucket: "origin", Path: "/"},
		"/buckets/c": {Name: "r1", Bucket: "other", Path: "/"},
		"/data/m":    {Name: "r1", Bucket: "origin", Path: "/m"},
	}})
	require.NoError(t, err)
	conf, err := proto.Marshal(&remote_pb.RemoteConf{Name: "r1", Type: "s3"})
	require.NoError(t, err)
	for name, content := range map[string][]byte{filer.REMOTE_STORAGE_MOUNT_FILE: mapping, "r1" + filer.REMOTE_STORAGE_CONF_SUFFIX: conf} {
		entry := newFileEntry(filer.DirectoryEtcRemote+"/"+name, 1)
		entry.Content = content
		store.entries[string(entry.FullPath)] = entry
	}
	require.NoError(t, f.RemoteStorage.LoadRemoteStorageConfigurationsAndMapping(f))
	for _, dir := range []string{"/buckets", "/buckets/b", "/buckets/b/src", "/buckets/b/dst", "/buckets/c", "/data", "/data/m"} {
		store.entries[dir] = newDirectoryEntry(dir, 2)
	}
}

func remoteOnlyRenameEntry(path string, inode uint64) *filer.Entry {
	entry := newFileEntry(path, inode)
	entry.FileSize = 10
	entry.Remote = &filer_pb.RemoteEntry{StorageName: "r1", RemoteSize: 10, RemoteMtime: 1700000000, RemoteETag: `"orig"`}
	return entry
}

func renameFile(server *FilerServer, oldPath, newPath util.FullPath) error {
	oldDir, oldName := oldPath.DirAndName()
	newDir, newName := newPath.DirAndName()
	_, err := server.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: oldDir,
		OldName:      oldName,
		NewDirectory: newDir,
		NewName:      newName,
	})
	return err
}

func TestRenameRemoteOnlyEntryCopiesBeforeDeletingTheOldObject(t *testing.T) {
	client := copyingRenameRemoteClient{&renameRemoteClient{}}
	server, store := newRenameRemoteTestServer(t, client)
	store.entries["/buckets/b/src/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/src/a.jpg", 101)

	require.NoError(t, renameFile(server, "/buckets/b/src/a.jpg", "/buckets/b/dst/a.jpg"))

	assert.Equal(t, []string{"copy origin/src/a.jpg origin/dst/a.jpg", "delete origin/src/a.jpg"}, client.recorded())
	_, err := store.FindEntry(context.Background(), "/buckets/b/src/a.jpg")
	assert.ErrorIs(t, err, filer_pb.ErrNotFound)
	dst, err := store.FindEntry(context.Background(), "/buckets/b/dst/a.jpg")
	require.NoError(t, err)
	assert.Equal(t, `"copy"`, dst.Remote.RemoteETag)
	assert.Equal(t, uint64(101), dst.Attr.Inode)
}

func TestRenameRemoteOnlyEntryOverTargetKeepsTheCopy(t *testing.T) {
	client := copyingRenameRemoteClient{&renameRemoteClient{}}
	server, store := newRenameRemoteTestServer(t, client)
	store.entries["/buckets/b/src/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/src/a.jpg", 101)
	store.entries["/buckets/b/dst/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/dst/a.jpg", 202)
	queue := &captureQueue{}
	swapNotificationQueue(t, queue)

	require.NoError(t, renameFile(server, "/buckets/b/src/a.jpg", "/buckets/b/dst/a.jpg"))

	// the target's delete must not take the copy that replaced its object
	assert.Equal(t, []string{"copy origin/src/a.jpg origin/dst/a.jpg", "delete origin/src/a.jpg"}, client.recorded())
	events := queue.snapshot()
	require.Len(t, events, 2)
	assert.True(t, filer.IsMetadataOnlyDelete(events[0].notification.OldEntry), "the target's delete event must leave the remote object alone")
	assert.False(t, filer.IsMetadataOnlyDelete(events[1].notification.OldEntry))
	// the copy lands after the commit; the rename event still carries its stamp
	assert.Equal(t, `"copy"`, events[1].notification.NewEntry.RemoteEntry.GetRemoteETag())
	dst, err := store.FindEntry(context.Background(), "/buckets/b/dst/a.jpg")
	require.NoError(t, err)
	assert.Equal(t, uint64(101), dst.Attr.Inode)
	assert.Equal(t, `"copy"`, dst.Remote.RemoteETag)
	assert.Empty(t, dst.Extended[filer.ExtRemoteRenameSourceKey])
	// peers replay the post-copy state, not the source's stamp the entry
	// committed with
	newEvent := events[1].notification.NewEntry
	assert.Equal(t, `"copy"`, newEvent.RemoteEntry.RemoteETag)
	assert.Empty(t, newEvent.Extended[filer.ExtRemoteRenameSourceKey])
}

func TestRenameRemoteOnlyEntryCopyFailureKeepsTheOldObject(t *testing.T) {
	client := copyingRenameRemoteClient{&renameRemoteClient{copyErr: errors.New("copy refused")}}
	server, store := newRenameRemoteTestServer(t, client)
	store.entries["/buckets/b/src/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/src/a.jpg", 101)
	store.entries["/buckets/b/dst/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/dst/a.jpg", 202)

	require.NoError(t, renameFile(server, "/buckets/b/src/a.jpg", "/buckets/b/dst/a.jpg"))

	// the copy runs after the commit over a remote-only target, so its
	// failure cannot roll anything back: the entry still stamps the old
	// object, which is kept for remote.sync to finish the copy
	assert.Empty(t, client.recorded())
	_, err := store.FindEntry(context.Background(), "/buckets/b/src/a.jpg")
	assert.ErrorIs(t, err, filer_pb.ErrNotFound)
	dst, err := store.FindEntry(context.Background(), "/buckets/b/dst/a.jpg")
	require.NoError(t, err)
	assert.Equal(t, `"orig"`, dst.Remote.RemoteETag)
	// reads keep resolving the source's key until the copy stamps the entry:
	// its own key still holds the target's old object
	assert.Equal(t, "/buckets/b/src/a.jpg", string(dst.Extended[filer.ExtRemoteRenameSourceKey]))
	readDir, readName := server.filer.RemoteReadPath(dst, "/buckets/b/dst", "a.jpg")
	assert.Equal(t, "/buckets/b/src", readDir)
	assert.Equal(t, "a.jpg", readName)
}

func TestRenameRemoteOnlyEntryWithoutCopierIsRefused(t *testing.T) {
	client := &renameRemoteClient{}
	server, store := newRenameRemoteTestServer(t, client)
	store.entries["/buckets/b/src/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/src/a.jpg", 101)

	err := renameFile(server, "/buckets/b/src/a.jpg", "/buckets/b/dst/a.jpg")
	require.ErrorContains(t, err, "cannot copy")

	assert.Empty(t, client.recorded())
	_, err = store.FindEntry(context.Background(), "/buckets/b/src/a.jpg")
	require.NoError(t, err)
	_, err = store.FindEntry(context.Background(), "/buckets/b/dst/a.jpg")
	assert.ErrorIs(t, err, filer_pb.ErrNotFound)
}

func TestRenameRemoteOnlyEntryOutOfItsMountIsRefused(t *testing.T) {
	for _, paths := range [][2]util.FullPath{
		{"/buckets/b/src/a.jpg", "/buckets/c/a.jpg"},
		{"/data/m/a.jpg", "/data/a.jpg"},
	} {
		t.Run(string(paths[1]), func(t *testing.T) {
			client := copyingRenameRemoteClient{&renameRemoteClient{}}
			server, store := newRenameRemoteTestServer(t, client)
			store.entries[string(paths[0])] = remoteOnlyRenameEntry(string(paths[0]), 101)

			err := renameFile(server, paths[0], paths[1])
			require.ErrorContains(t, err, "cannot be renamed out of it")

			assert.Empty(t, client.recorded())
			_, err = store.FindEntry(context.Background(), paths[0])
			require.NoError(t, err)
			_, err = store.FindEntry(context.Background(), paths[1])
			assert.ErrorIs(t, err, filer_pb.ErrNotFound)
		})
	}
}

func TestRenameEmptyRemoteEntryDoesNotCopy(t *testing.T) {
	// nothing to lose: no copy, and no refusal even out of the mount or
	// without a copier; the sync writes an empty object at a new key
	client := &renameRemoteClient{}
	server, store := newRenameRemoteTestServer(t, client)
	for _, path := range []string{"/buckets/b/src/empty", "/data/m/empty"} {
		entry := remoteOnlyRenameEntry(path, 101)
		entry.FileSize = 0
		entry.Remote.RemoteSize = 0
		store.entries[path] = entry
	}

	require.NoError(t, renameFile(server, "/buckets/b/src/empty", "/buckets/b/dst/empty"))
	require.NoError(t, renameFile(server, "/data/m/empty", "/data/empty"))

	assert.Equal(t, []string{"delete origin/src/empty", "delete origin/m/empty"}, client.recorded())
}

func TestRenameRemoteOnlyEntryFailingAfterTheCopyKeepsTheSource(t *testing.T) {
	for _, src := range []util.FullPath{"/buckets/b/src/a.jpg", "/buckets/b/src"} {
		t.Run(string(src), func(t *testing.T) {
			client := copyingRenameRemoteClient{&renameRemoteClient{}}
			server, store := newRenameRemoteTestServer(t, client)
			store.entries["/buckets/b/src/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/src/a.jpg", 101)
			store.commitErr = errors.New("commit failed")

			err := renameFile(server, src, "/buckets/b/moved")
			require.ErrorContains(t, err, "commit failed")

			// the old object, and the old directory holding it, are deleted
			// only once the rename has committed
			dst := "origin/moved"
			if src == "/buckets/b/src" {
				dst = "origin/moved/a.jpg"
			}
			assert.Equal(t, []string{"copy origin/src/a.jpg " + dst}, client.recorded())
		})
	}
}

func TestRenameEntryWithLocalDataDoesNotCopy(t *testing.T) {
	client := copyingRenameRemoteClient{&renameRemoteClient{}}
	server, store := newRenameRemoteTestServer(t, client)
	entry := remoteOnlyRenameEntry("/data/m/a.jpg", 101)
	entry.Chunks = []*filer_pb.FileChunk{{FileId: "1,0123456789", Size: 10}}
	store.entries["/data/m/a.jpg"] = entry

	// even out of the mount: the old object goes, the content stays local
	require.NoError(t, renameFile(server, "/data/m/a.jpg", "/data/a.jpg"))

	assert.Equal(t, []string{"delete origin/m/a.jpg"}, client.recorded())
	dst, err := store.FindEntry(context.Background(), "/data/a.jpg")
	require.NoError(t, err)
	assert.Equal(t, `"orig"`, dst.Remote.RemoteETag)
	assert.Len(t, dst.GetChunks(), 1)
}

func TestRenameDirectoryCopiesRemoteOnlyChildren(t *testing.T) {
	client := copyingRenameRemoteClient{&renameRemoteClient{}}
	server, store := newRenameRemoteTestServer(t, client)
	store.entries["/buckets/b/src/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/src/a.jpg", 101)
	local := remoteOnlyRenameEntry("/buckets/b/src/b.jpg", 102)
	local.Content = []byte("0123456789")
	store.entries["/buckets/b/src/b.jpg"] = local

	require.NoError(t, renameFile(server, "/buckets/b/src", "/buckets/b/moved"))

	// b.jpg's old object goes with its entry, a.jpg's waits for the commit,
	// and the old prefix is not swept: it could hold a newer object by then
	assert.Equal(t, []string{
		"copy origin/src/a.jpg origin/moved/a.jpg",
		"delete origin/src/b.jpg",
		"delete origin/src/a.jpg",
	}, client.recorded())
	moved, err := store.FindEntry(context.Background(), "/buckets/b/moved/a.jpg")
	require.NoError(t, err)
	assert.Equal(t, `"copy"`, moved.Remote.RemoteETag)
	moved, err = store.FindEntry(context.Background(), "/buckets/b/moved/b.jpg")
	require.NoError(t, err)
	assert.Equal(t, `"orig"`, moved.Remote.RemoteETag)
}

func TestDeferredOldKeyDeleteKeepsAKeyRetakenSince(t *testing.T) {
	client := copyingRenameRemoteClient{&renameRemoteClient{}}
	server, store := newRenameRemoteTestServer(t, client)
	event := metadataEvent{
		oldEntry:        remoteOnlyRenameEntry("/buckets/b/src/a.jpg", 101),
		newEntry:        remoteOnlyRenameEntry("/buckets/b/moved/a.jpg", 101),
		deleteOldRemote: true,
	}

	// another rename put a remote-only entry at the old path after the commit
	store.entries["/buckets/b/src/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/src/a.jpg", 303)
	event.notify(server.filer, context.Background(), nil)
	assert.Empty(t, client.recorded())

	// a lookup that fails says nothing about the path
	delete(store.entries, "/buckets/b/src/a.jpg")
	store.findErr = errors.New("store unavailable")
	event.notify(server.filer, context.Background(), nil)
	assert.Empty(t, client.recorded())

	store.findErr = nil
	event.notify(server.filer, context.Background(), nil)
	assert.Equal(t, []string{"delete origin/src/a.jpg"}, client.recorded())
}

func TestRenameRemoteOnlyEntryFinishesAfterTheCommitOnASQLStore(t *testing.T) {
	// a SQL store keeps the transaction in the context and refuses calls
	// through it once committed, so the work after the commit must not use it
	for _, overTarget := range []bool{false, true} {
		t.Run(map[bool]string{false: "new path", true: "over a remote-only target"}[overTarget], func(t *testing.T) {
			client := copyingRenameRemoteClient{&renameRemoteClient{}}
			server, store := newRenameRemoteTestServer(t, client)
			store.strictTx = true
			store.entries["/buckets/b/src/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/src/a.jpg", 101)
			if overTarget {
				store.entries["/buckets/b/dst/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/dst/a.jpg", 202)
			}

			require.NoError(t, renameFile(server, "/buckets/b/src/a.jpg", "/buckets/b/dst/a.jpg"))

			// the copy is stamped and the old key deleted by the filer itself
			assert.Equal(t, []string{"copy origin/src/a.jpg origin/dst/a.jpg", "delete origin/src/a.jpg"}, client.recorded())
			dst, err := store.FindEntry(context.Background(), "/buckets/b/dst/a.jpg")
			require.NoError(t, err)
			assert.Equal(t, `"copy"`, dst.Remote.RemoteETag)
		})
	}
}

func TestRenamePendingEntryAgainCopiesFromItsSource(t *testing.T) {
	client := copyingRenameRemoteClient{&renameRemoteClient{copyErr: errors.New("copy refused")}}
	server, store := newRenameRemoteTestServer(t, client)
	store.entries["/buckets/b/src/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/src/a.jpg", 101)
	store.entries["/buckets/b/dst/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/dst/a.jpg", 202)
	store.entries["/buckets/b/dst/d.jpg"] = remoteOnlyRenameEntry("/buckets/b/dst/d.jpg", 303)

	// the deferred copy fails: dst/a.jpg reads src/a.jpg's object
	require.NoError(t, renameFile(server, "/buckets/b/src/a.jpg", "/buckets/b/dst/a.jpg"))

	// renamed again over another remote-only file, failing again: the marker
	// keeps naming the original source, not dst/a.jpg's old object
	require.NoError(t, renameFile(server, "/buckets/b/dst/a.jpg", "/buckets/b/dst/d.jpg"))
	d, err := store.FindEntry(context.Background(), "/buckets/b/dst/d.jpg")
	require.NoError(t, err)
	assert.Equal(t, "/buckets/b/src/a.jpg", string(d.Extended[filer.ExtRemoteRenameSourceKey]))

	// renamed to a new path, the copy comes from the source and clears the marker
	client.copyErr = nil
	require.NoError(t, renameFile(server, "/buckets/b/dst/d.jpg", "/buckets/b/dst/c.jpg"))
	assert.Contains(t, client.recorded(), "copy origin/src/a.jpg origin/dst/c.jpg")
	// the source is left to remote.sync: a concurrent rename may have copied
	// onto that key before its entry is visible
	assert.NotContains(t, client.recorded(), "delete origin/src/a.jpg")
	c, err := store.FindEntry(context.Background(), "/buckets/b/dst/c.jpg")
	require.NoError(t, err)
	assert.Empty(t, c.Extended[filer.ExtRemoteRenameSourceKey])
	assert.Equal(t, `"copy"`, c.Remote.RemoteETag)
}

func TestRenamePendingEntryCopyErrorOmitsItsSource(t *testing.T) {
	client := copyingRenameRemoteClient{&renameRemoteClient{copyErr: errors.New("copy s3 origin/src/a.jpg: access denied")}}
	server, store := newRenameRemoteTestServer(t, client)
	store.entries["/buckets/b/src/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/src/a.jpg", 101)
	store.entries["/buckets/b/dst/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/dst/a.jpg", 202)
	require.NoError(t, renameFile(server, "/buckets/b/src/a.jpg", "/buckets/b/dst/a.jpg"))

	err := renameFile(server, "/buckets/b/dst/a.jpg", "/buckets/b/dst/c.jpg")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "src/a.jpg")
	assert.Contains(t, err.Error(), "/buckets/b/dst/a.jpg")

	store.entries["/buckets/b/src/b.jpg"] = remoteOnlyRenameEntry("/buckets/b/src/b.jpg", 303)
	err = renameFile(server, "/buckets/b/src/b.jpg", "/buckets/b/dst/b.jpg")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "access denied", "an entry reading its own key keeps the backend error")
}

func TestRemoteSourcePathStaysInTheMount(t *testing.T) {
	server, _ := newRenameRemoteTestServer(t, &renameRemoteClient{})
	entry := remoteOnlyRenameEntry("/buckets/b/x.jpg", 101)
	for marker, want := range map[string]util.FullPath{
		"/buckets/b/src/y.jpg": "/buckets/b/src/y.jpg", // same mount: the pending source
		"/buckets/c/y.jpg":     "/buckets/b/x.jpg",     // another mount: ignored
		"/tmp/y.jpg":           "/buckets/b/x.jpg",     // no mount: ignored
	} {
		entry.Extended = map[string][]byte{filer.ExtRemoteRenameSourceKey: []byte(marker)}
		assert.Equal(t, want, server.filer.RemoteSourcePath(entry, "/buckets/b/x.jpg"), marker)
	}
}

func TestTaggingCannotSetThePendingSourceMarker(t *testing.T) {
	server, store := newRenameRemoteTestServer(t, &renameRemoteClient{})
	store.entries["/buckets/b/x.jpg"] = remoteOnlyRenameEntry("/buckets/b/x.jpg", 101)

	r := httptest.NewRequest(http.MethodPut, "/buckets/b/x.jpg?tagging", nil)
	r.Header.Set("Seaweed-X-Remote-Rename-Source", "/buckets/b/other.jpg")
	r.Header.Set("Seaweed-Album", "2026")
	server.PutTaggingHandler(httptest.NewRecorder(), r)

	x, err := store.FindEntry(context.Background(), "/buckets/b/x.jpg")
	require.NoError(t, err)
	assert.Equal(t, "2026", string(x.Extended["Seaweed-Album"]))
	assert.Empty(t, x.Extended[filer.ExtRemoteRenameSourceKey], "only the filer sets the pending source")
}

func TestDeletingTagsKeepsThePendingSourceMarker(t *testing.T) {
	server, store := newRenameRemoteTestServer(t, &renameRemoteClient{})
	entry := remoteOnlyRenameEntry("/buckets/b/x.jpg", 101)
	entry.Extended = map[string][]byte{"Seaweed-Album": []byte("2026"), filer.ExtRemoteRenameSourceKey: []byte("/buckets/b/src/x.jpg")}
	store.entries["/buckets/b/x.jpg"] = entry

	// no tag names: delete every tag
	server.DeleteTaggingHandler(httptest.NewRecorder(), httptest.NewRequest(http.MethodDelete, "/buckets/b/x.jpg?tagging", nil))

	x, err := store.FindEntry(context.Background(), "/buckets/b/x.jpg")
	require.NoError(t, err)
	assert.Empty(t, x.Extended["Seaweed-Album"])
	assert.Equal(t, "/buckets/b/src/x.jpg", string(x.Extended[filer.ExtRemoteRenameSourceKey]), "the marker is not a tag")
}

func TestRenameCachedEntryIsNoLongerSynced(t *testing.T) {
	// the old key goes with the rename and the new one holds nothing until
	// remote.sync uploads the local copy: remote.uncache must not drop it
	client := copyingRenameRemoteClient{&renameRemoteClient{}}
	server, store := newRenameRemoteTestServer(t, client)
	entry := remoteOnlyRenameEntry("/buckets/b/src/a.jpg", 101)
	entry.Chunks = []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 10}}
	entry.Remote.LastLocalSyncTsNs = entry.Mtime.UnixNano() + 1
	store.entries["/buckets/b/src/a.jpg"] = entry

	require.NoError(t, renameFile(server, "/buckets/b/src/a.jpg", "/buckets/b/dst/a.jpg"))

	dst, err := store.FindEntry(context.Background(), "/buckets/b/dst/a.jpg")
	require.NoError(t, err)
	require.NotNil(t, dst.Remote)
	assert.Zero(t, dst.Remote.LastLocalSyncTsNs)
	assert.Equal(t, `"orig"`, dst.Remote.RemoteETag)
	assert.Len(t, dst.GetChunks(), 1)
	assert.NotZero(t, entry.Remote.LastLocalSyncTsNs, "the source entry's stamp is not touched")
	assert.Equal(t, []string{"delete origin/src/a.jpg"}, client.recorded())
}

// Nothing writes the object of a folder to its new key, so a rename leaves what the
// remote has at the old key and at that of a folder it replaces.
func TestRenameKeepsTheRemoteObjectOfAFolder(t *testing.T) {
	folder := func(path string, inode uint64, stamped bool) *filer.Entry {
		entry := remoteOnlyRenameEntry(path, inode)
		entry.Mode |= os.ModeDir | 0111
		entry.Extended = map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")}
		entry.Chunks = []*filer_pb.FileChunk{{FileId: "1,ab", Size: 10}}
		if !stamped {
			entry.Remote = nil
		}
		return entry
	}
	for name, stamped := range map[string]bool{"uploaded": true, "written since": false} {
		t.Run(name, func(t *testing.T) {
			client := copyingRenameRemoteClient{&renameRemoteClient{}}
			server, store := newRenameRemoteTestServer(t, client)
			store.entries["/buckets/b/src/key"] = folder("/buckets/b/src/key", 101, stamped)
			store.entries["/buckets/b/src/key/a.jpg"] = remoteOnlyRenameEntry("/buckets/b/src/key/a.jpg", 102)
			store.entries["/buckets/b/dst/key"] = folder("/buckets/b/dst/key", 103, stamped)
			queue := &captureQueue{}
			swapNotificationQueue(t, queue)

			require.NoError(t, renameFile(server, "/buckets/b/src/key", "/buckets/b/dst/key"))

			assert.Equal(t, []string{
				"copy origin/src/key/a.jpg origin/dst/key/a.jpg",
				"delete origin/src/key/a.jpg",
			}, client.recorded())
			events := queue.snapshot()
			require.Len(t, events, 3)
			assert.True(t, filer.IsMetadataOnlyDelete(events[0].notification.OldEntry), "the sync must not remove the replaced folder")
		})
	}
}

// On a store that can refuse the commit, the remote object of a folder goes only once
// the change that takes it off is stored.
func TestRemovedPrefixObjectLeavesTheRemoteAfterTheCommit(t *testing.T) {
	const key = "/buckets/b/src/key"
	stripped := func() *filer_pb.Entry {
		return newDirectoryEntry(key, 101).ToProtoEntry()
	}
	for _, tc := range []struct {
		name    string
		lookups int // the commits before that of the change
		strip   func(*FilerServer) error
	}{
		{"update", 1, func(server *FilerServer) error {
			_, err := server.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: "/buckets/b/src", Entry: stripped()})
			return err
		}},
		{"transaction", 0, func(server *FilerServer) error {
			resp, err := server.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
				LockKey:   key,
				Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_EXISTS}}},
				Mutations: []*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_PUT, Directory: "/buckets/b/src", Entry: stripped()}},
			})
			if err == nil && resp.Error != "" {
				err = errors.New(resp.Error)
			}
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &renameRemoteClient{}
			server, base := newRenameRemoteTestServer(t, client)
			store := &txnRenameStore{renameTestStore: base}
			server.filer.Store = filer.NewFilerStoreWrapper(conflictRefusingStore{store})
			folder := remoteOnlyRenameEntry(key, 101)
			folder.Mode |= os.ModeDir | 0111
			folder.Extended = map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")}
			store.entries[key] = folder

			store.refuse = func(commit int) error {
				if commit <= tc.lookups {
					return nil
				}
				return writeConflict(commit)
			}
			require.Error(t, tc.strip(server))
			assert.Empty(t, client.recorded(), "the commit was refused")

			store.refuse = nil
			require.NoError(t, tc.strip(server))
			assert.Equal(t, []string{"delete origin/src/key"}, client.recorded())
			assert.Nil(t, store.entries[key].Remote)
		})
	}
}
