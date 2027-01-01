package filer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

// keyedRemoteClient holds objects by path, and deletes them as the S3 client does.
type keyedRemoteClient struct {
	stubRemoteClient
	objects map[string]*filer_pb.RemoteEntry
}

func (c *keyedRemoteClient) StatFile(loc *remote_pb.RemoteStorageLocation) (*filer_pb.RemoteEntry, error) {
	if object := c.objects[loc.Path]; object != nil {
		return object, nil
	}
	return nil, remote_storage.ErrRemoteObjectNotFound
}

func (c *keyedRemoteClient) DeleteFile(loc *remote_pb.RemoteStorageLocation) error {
	err := c.stubRemoteClient.DeleteFile(loc)
	if err == nil {
		delete(c.objects, loc.Path)
	}
	return err
}

func (c *keyedRemoteClient) RemoveDirectory(loc *remote_pb.RemoteStorageLocation) error {
	for path := range c.objects {
		if strings.HasPrefix(path, loc.Path+"/") {
			delete(c.objects, path)
		}
	}
	return c.stubRemoteClient.RemoveDirectory(loc)
}

const prefixObjectPath = util.FullPath("/buckets/mybucket/d/key")

// newPrefixObjectFiler mounts a remote with the objects "d/key" and "d/key/unread",
// which the filer has not read, and stores "d/key" with a tag and as shape leaves it,
// then a key below it, and deletes that again.
func newPrefixObjectFiler(t *testing.T, shape func(*Entry)) (*Filer, *stubFilerStore, *keyedRemoteClient) {
	t.Helper()
	object := &filer_pb.RemoteEntry{StorageName: "tombstonestore", RemoteMtime: 1700000000, RemoteSize: 11, RemoteETag: "a"}
	remote := &keyedRemoteClient{objects: map[string]*filer_pb.RemoteEntry{
		"/d/key": object, "/d/key/unread": {RemoteMtime: 1700000000, RemoteSize: 1},
	}}
	f, store := newMountedTestFiler(t, "stub_prefix_object", remote, 0)
	putDirEntry(store, "/buckets/mybucket")
	putDirEntry(store, "/buckets/mybucket/d")
	ctx := context.Background()
	entry := &Entry{
		FullPath: prefixObjectPath,
		Attr:     Attr{Mode: 0644, FileSize: 11, Mtime: time.Unix(1700000000, 0)},
		Extended: map[string][]byte{"X-Amz-Tagging-class": []byte("one")},
		Chunks:   []*filer_pb.FileChunk{{FileId: "1,ab", Size: 11}},
		Remote:   object,
	}
	if shape != nil {
		shape(entry)
	}
	require.NoError(t, f.CreateEntry(ctx, entry, nil, false, false, nil, false, 255))
	child := &Entry{FullPath: prefixObjectPath.Child("x"), Attr: Attr{Mode: 0644}}
	require.NoError(t, f.CreateEntry(ctx, child, nil, false, false, nil, false, 255))
	require.NoError(t, f.DeleteEntryMetaAndData(ctx, child.FullPath, false, false, false, false, nil, time.Time{}))
	require.True(t, store.getEntry(string(prefixObjectPath)).holdsPrefixObject())
	return f, store, remote
}

func requireObjectGone(t *testing.T, f *Filer) {
	t.Helper()
	_, err := f.FindEntry(context.Background(), prefixObjectPath)
	require.ErrorIs(t, err, filer_pb.ErrNotFound, "a deleted object must not be imported again")
}

func TestDeletedPrefixObjectIsDeletedOnTheRemote(t *testing.T) {
	shapes := map[string]func(*Entry){
		"cached":      nil,
		"remote only": func(e *Entry) { e.Chunks = nil },
		"rewritten":   func(e *Entry) { e.Remote = nil },
		"empty":       func(e *Entry) { e.Chunks, e.Remote, e.FileSize = nil, nil, 0 },
	}
	for name, shape := range shapes {
		for _, tt := range []struct {
			target    util.FullPath
			recursive bool
		}{{prefixObjectPath, false}, {prefixObjectPath, true}, {"/buckets/mybucket/d", true}, {"/buckets/mybucket", true}} {
			t.Run(fmt.Sprintf("%s %s %v", name, tt.target, tt.recursive), func(t *testing.T) {
				f, _, remote := newPrefixObjectFiler(t, shape)
				ctx, events := WithMetadataEventSink(context.Background())
				require.NoError(t, f.DeleteEntryMetaAndData(ctx, tt.target, tt.recursive, true, false, false, nil, time.Time{}))

				require.NotContains(t, remote.objects, "/d/key")
				if tt.recursive {
					require.False(t, KeepsRemoteFolder(events.Last().EventNotification.OldEntry))
					return
				}
				requireObjectGone(t, f)
				require.Empty(t, remote.removeCalls)
				require.False(t, IsMetadataOnlyDelete(events.Last().EventNotification.OldEntry))
				require.True(t, KeepsRemoteFolder(events.Last().EventNotification.OldEntry))

				// reading the key below makes the folder again, and not the object
				unread, err := f.FindEntry(context.Background(), prefixObjectPath.Child("unread"))
				require.NoError(t, err)
				require.EqualValues(t, 1, unread.Remote.RemoteSize)
				folder, err := f.FindEntry(context.Background(), prefixObjectPath)
				require.NoError(t, err)
				require.False(t, folder.holdsPrefixObject())
			})
		}
	}
}

func TestPrefixObjectStaysWhenTheRemoteDeleteFails(t *testing.T) {
	failed := errors.New("the remote is away")
	f, store, remote := newPrefixObjectFiler(t, nil)
	remote.deleteErr = failed
	for _, target := range []util.FullPath{prefixObjectPath, "/buckets/mybucket/d"} {
		ctx, events := WithMetadataEventSink(context.Background())
		err := f.DeleteEntryMetaAndData(ctx, target, target != prefixObjectPath, true, false, false, nil, time.Time{})
		require.ErrorIs(t, err, failed)
		require.Nil(t, events.Last(), "nobody is told of a delete that failed")
		require.NotNil(t, store.getEntry(string(prefixObjectPath)))
	}
	require.ErrorIs(t, f.UpdateEntry(context.Background(), store.getEntry(string(prefixObjectPath)), plainFolder(store), false), failed)
	require.True(t, store.getEntry(string(prefixObjectPath)).holdsPrefixObject())
}

// plainFolder is what the S3 gateway writes to take the object off a directory that
// has other keys below it.
func plainFolder(store *stubFilerStore) *Entry {
	stored := store.getEntry(string(prefixObjectPath))
	return &Entry{FullPath: stored.FullPath, Attr: Attr{Mode: stored.Mode, Mtime: stored.Mtime, Crtime: stored.Crtime}, Remote: stored.Remote}
}

func TestPrefixObjectTakenOffItsFolderIsDeletedOnTheRemote(t *testing.T) {
	for name, shape := range map[string]func(*Entry){
		"cached":      nil,
		"remote only": func(e *Entry) { e.Chunks = nil },
		"rewritten":   func(e *Entry) { e.Remote = nil },
	} {
		t.Run(name, func(t *testing.T) {
			f, store, remote := newPrefixObjectFiler(t, shape)
			ctx := context.Background()
			require.NoError(t, f.CreateEntry(ctx, plainFolder(store), nil, false, false, nil, false, 255))

			require.NotContains(t, remote.objects, "/d/key")
			require.Contains(t, remote.objects, "/d/key/unread")
			folder := store.getEntry(string(prefixObjectPath))
			require.False(t, folder.IsDirectoryKeyObject())
			require.Nil(t, folder.Remote)

			// an upload that was under way lands, and the folder goes as an empty one
			remote.objects["/d/key"] = &filer_pb.RemoteEntry{RemoteMtime: 1700000000, RemoteSize: 11}
			require.NoError(t, f.DeleteEntryMetaAndData(ctx, prefixObjectPath, false, false, false, false, nil, time.Time{}))
			requireObjectGone(t, f)
			require.Contains(t, remote.objects, "/d/key", "an empty folder deletes nothing on the remote")
		})
	}
}

func TestFolderUpdateKeepsThePrefixObjectOnTheRemote(t *testing.T) {
	f, store, remote := newPrefixObjectFiler(t, nil)
	stored := store.getEntry(string(prefixObjectPath))
	changed := stored.ShallowClone()
	changed.Mode = os.ModeDir | 0700
	require.NoError(t, f.UpdateEntry(context.Background(), stored, changed, false))
	require.NotNil(t, store.getEntry(string(prefixObjectPath)).Remote)
	require.Contains(t, remote.objects, "/d/key")
}

// What another cluster deleted is left to the write-back, which goes by the event.
func TestPrefixObjectDeletedElsewhereIsNotImported(t *testing.T) {
	f, _, remote := newPrefixObjectFiler(t, nil)
	ctx, events := WithMetadataEventSink(context.Background())
	require.NoError(t, f.DeleteEntryMetaAndData(ctx, prefixObjectPath, false, false, false, true, nil, time.Time{}))
	requireObjectGone(t, f)
	require.Contains(t, remote.objects, "/d/key")

	// a filer that learns of it from the event, and of the folder made again after it
	peer, store := newMountedTestFiler(t, "stub_prefix_object", remote, 60)
	putDirEntry(store, "/buckets/mybucket/d")
	peer.onMetadataChangeEvent(events.Last())
	requireObjectGone(t, peer)
	peer.onMetadataChangeEvent(&filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/mybucket/d", TsNs: time.Now().UnixNano(),
		EventNotification: &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "key", IsDirectory: true}},
	})
	requireObjectGone(t, peer)

	// the folder is there all the same for what is below it
	remote.listDirFn = func(_ *remote_pb.RemoteStorageLocation, visit remote_storage.VisitFunc) error {
		if err := visit("/d", "key", false, remote.objects["/d/key"]); err != nil {
			return err
		}
		return visit("/d", "key", true, nil)
	}
	peer.maybeLazyListFromRemote(context.Background(), "/buckets/mybucket/d")
	folder := store.getEntry(string(prefixObjectPath))
	require.NotNil(t, folder)
	require.True(t, folder.IsDirectory())
	require.False(t, folder.holdsPrefixObject())
}

func TestPeerTakesThePrefixObjectOffTheFolderEvent(t *testing.T) {
	_, store, remote := newPrefixObjectFiler(t, nil)
	stored := store.getEntry(string(prefixObjectPath))
	peer, peerStore := newMountedTestFiler(t, "stub_prefix_object", remote, 0)
	putDirEntry(peerStore, "/buckets/mybucket/d")
	peer.onMetadataChangeEvent(&filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/mybucket/d", TsNs: time.Now().UnixNano(),
		EventNotification: &filer_pb.EventNotification{
			OldEntry: stored.ToProtoEntry(), NewEntry: &filer_pb.Entry{Name: "key", IsDirectory: true}, NewParentPath: "/buckets/mybucket/d",
		},
	})
	requireObjectGone(t, peer)
}

func TestSweepDeletesAPrefixObjectOnTheRemote(t *testing.T) {
	f, store, remote := newPrefixObjectFiler(t, nil)
	f.EntryLockTable = util.NewLockTable[util.FullPath]()
	kept, err := f.deleteReplayedFolderChildren(context.Background(), "/buckets/mybucket/d",
		&filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: "d", IsDirectory: true}}, 0, 0, nil)
	require.NoError(t, err)
	require.False(t, kept)
	require.Nil(t, store.getEntry(string(prefixObjectPath)))
	require.NotContains(t, remote.objects, "/d/key")
}

// A folder that got a key while it was deleted is put back, without the object that
// is no longer on the remote.
func TestFolderPutBackHasNoPrefixObject(t *testing.T) {
	remote := &keyedRemoteClient{objects: map[string]*filer_pb.RemoteEntry{}}
	f, stub := newMountedTestFiler(t, "stub_prefix_object", remote, 0)
	store := &hookedStore{stubFilerStore: stub}
	f.Store = NewFilerStoreWrapper(store)
	for _, dir := range []string{"/buckets", "/buckets/mybucket", "/buckets/mybucket/d"} {
		putDirEntry(stub, dir)
	}
	ctx := context.Background()
	folder := &Entry{FullPath: prefixObjectPath, Attr: Attr{Mode: os.ModeDir | 0750, Uid: 1001, FileSize: 11},
		Remote: &filer_pb.RemoteEntry{StorageName: "tombstonestore", RemoteMtime: 1700000000, RemoteSize: 11}}
	require.NoError(t, stub.InsertEntry(ctx, folder))
	store.onDeleteEntry = func(util.FullPath) {
		require.NoError(t, stub.InsertEntry(ctx, &Entry{FullPath: prefixObjectPath.Child("x"), Attr: Attr{Mode: 0644}}))
	}

	require.ErrorIs(t, f.DeleteEntryMetaAndData(ctx, prefixObjectPath, false, false, false, false, nil, time.Time{}), ErrNonEmptyFolder)
	require.Len(t, remote.deleteCalls, 1)
	kept := stub.getEntry(string(prefixObjectPath))
	require.NotNil(t, kept)
	require.Equal(t, uint32(1001), kept.Uid)
	require.False(t, kept.holdsPrefixObject())
}
