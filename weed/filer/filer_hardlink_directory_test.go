package filer

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

// A directory can hold an object, as other keys are below its key. It is not
// counted as a name of a hard-linked file, and its delete takes nothing off one.

func linkCountingFiler(t *testing.T) (*Filer, *stubFilerStore) {
	store := newStubFilerStore()
	f := newTestFiler(t, store, NewFilerRemoteStorage())
	f.Store = countingWrapper(store)
	return f, store
}

func putEntry(f *Filer, entry *Entry) error {
	return f.CreateEntry(context.Background(), entry, nil, false, false, nil, false, f.MaxFilenameLength)
}

func deleteName(t *testing.T, f *Filer, p util.FullPath) {
	t.Helper()
	require.NoError(t, f.DeleteEntryMetaAndData(context.Background(), p, false, false, true, false, nil, time.Time{}))
}

func folderEntry(p util.FullPath) *Entry {
	return &Entry{FullPath: p, Attr: Attr{Mode: os.ModeDir | 0o755}}
}

// linkedFolder is a directory that holds an object and has the link's id.
func linkedFolder(id HardLinkId, p util.FullPath, count int32, fileId string) *Entry {
	entry := linkName(id, p, count)
	entry.Mode = os.ModeDir | 0o755
	entry.Chunks = []*filer_pb.FileChunk{{FileId: fileId, Size: 4}}
	entry.Extended = map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")}
	return entry
}

// requireOnlyName checks that the file has p as its last name and its data until
// that name is deleted.
func requireOnlyName(t *testing.T, f *Filer, store *stubFilerStore, id HardLinkId, p util.FullPath) {
	t.Helper()
	require.Equal(t, int32(1), linkCount(t, store, id))
	require.Zero(t, f.pendingDeletionCount(), "chunks deleted while %s still reads them", p)
	deleteName(t, f, p)
	require.Zero(t, linkCount(t, store, id))
	require.Equal(t, 1, f.pendingDeletionCount())
}

func TestObjectOnADirectoryIsNoNameOfALinkedFile(t *testing.T) {
	const copied = "3,0d04"
	ctx := context.Background()
	for _, write := range []struct {
		name string
		to   func(f *Filer, entry *Entry) error
	}{
		{"create", putEntry},
		{"update", func(f *Filer, entry *Entry) error {
			return f.UpdateEntry(ctx, folderEntry(entry.FullPath), entry, false)
		}},
	} {
		t.Run(write.name, func(t *testing.T) {
			f, store := linkCountingFiler(t)
			id := linkedFile(t, store, "/d/a", "/d/b")
			require.NoError(t, store.InsertEntry(ctx, folderEntry("/d/k")))

			require.Error(t, write.to(f, linkedFolder(id, "/d/k", 2, linkedChunk)), "the file's own chunks")
			require.Empty(t, store.getEntry("/d/k").GetChunks())

			require.NoError(t, write.to(f, linkedFolder(id, "/d/k", 2, copied)))
			stored, err := f.FindEntry(ctx, "/d/k")
			require.NoError(t, err)
			require.True(t, stored.IsDirectory())
			require.Empty(t, stored.HardLinkId)
			require.Zero(t, stored.HardLinkCounter)
			require.Equal(t, copied, stored.GetChunks()[0].GetFileIdString())

			deleteName(t, f, "/d/a")
			require.Equal(t, int32(1), linkCount(t, store, id))
			deleteName(t, f, "/d/k")
			require.Equal(t, 1, f.pendingDeletionCount(), "the copy")
			require.Equal(t, int32(1), linkCount(t, store, id))
			deleteName(t, f, "/d/b")
			require.Equal(t, 2, f.pendingDeletionCount())
		})
	}
}

// The file's chunks can be folded into a manifest of the directory's own.
func TestObjectOnADirectoryHasNoManifestOfALinkedFilesChunks(t *testing.T) {
	for _, tc := range []struct {
		listed  string
		refused bool
	}{{linkedChunk, true}, {"3,0d04", false}} {
		f, store := linkCountingFiler(t)
		reading, master := newManifestDeletionFiler(t, []*filer_pb.FileChunk{{FileId: tc.listed, Size: 4}})
		master.available.Store(true)
		f.MasterClient = reading.MasterClient
		id := linkedFile(t, store, "/d/a", "/d/b")
		entry := linkedFolder(id, "/d/k", 2, "9,0e05")
		entry.Chunks[0].IsChunkManifest = true
		require.NoError(t, store.InsertEntry(context.Background(), folderEntry("/d/k")))

		require.Equal(t, tc.refused, putEntry(f, entry) != nil, tc.listed)
		require.Equal(t, tc.refused, len(store.getEntry("/d/k").GetChunks()) == 0)
	}
}

// A linked file stays a file, and one of its names, when a key below it is written.
func TestKeyBelowALinkedFileLeavesItLinked(t *testing.T) {
	f, store := linkCountingFiler(t)
	id := linkedFile(t, store, "/d/a", "/d/b")
	require.NoError(t, putEntry(f, &Entry{FullPath: "/d/a/below", Attr: Attr{Mode: 0o644}}))
	require.NotNil(t, store.getEntry("/d/a/below"))

	row := store.getEntry("/d/a")
	require.False(t, row.IsDirectory())
	require.Equal(t, id, row.HardLinkId)
	deleteName(t, f, "/d/a")
	requireOnlyName(t, f, store, id, "/d/b")
}

// Directories stored with the id of a link by an older filer are not counted either,
// whatever takes them away. /d/k is one, and /d/b the only name that is counted.
func TestStoredDirectoryWithALinkIsNotCountedOff(t *testing.T) {
	const copied = "3,0d04"
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		gone func(t *testing.T, f *Filer, id HardLinkId)
	}{
		{"deleted", func(t *testing.T, f *Filer, id HardLinkId) { deleteName(t, f, "/d/k") }},
		{"deleted as listed", func(t *testing.T, f *Filer, id HardLinkId) {
			entry, err := f.Store.FindEntry(ctx, "/d/k")
			require.NoError(t, err)
			require.NoError(t, f.Store.DeleteOneEntry(ctx, entry))
		}},
		{"replaced", func(t *testing.T, f *Filer, id HardLinkId) {
			require.NoError(t, putEntry(f, &Entry{FullPath: "/d/k", Attr: Attr{Mode: 0o644}}))
		}},
		{"updated, then deleted", func(t *testing.T, f *Filer, id HardLinkId) {
			require.NoError(t, putEntry(f, linkName(id, "/d/k", 1)))
			checkNames(t, f.Store.(*FilerStoreWrapper), 2, "/d/k", "/d/b")
			deleteName(t, f, "/d/k")
		}},
		{"renamed, then deleted", func(t *testing.T, f *Filer, id HardLinkId) {
			require.NoError(t, f.Store.InsertEntry(WithMovedLink(ctx, "/d/k"), linkName(id, "/e/k", 1)))
			require.NoError(t, f.Store.DeleteEntry(context.WithValue(ctx, "OP", "MV"), "/d/k"))
			checkNames(t, f.Store.(*FilerStoreWrapper), 2, "/e/k", "/d/b")
			deleteName(t, f, "/e/k")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store := linkCountingFiler(t)
			id := linkedFile(t, store, "/d/b")
			require.NoError(t, store.InsertEntry(ctx, linkedFolder(id, "/d/k", 2, copied)))
			tc.gone(t, f, id)
			requireOnlyName(t, f, store, id, "/d/b")
		})
	}
}

// Where a counted name became such a directory, it is counted off as before.
func TestStoredDirectoryThatWasALinkedFileIsCountedOff(t *testing.T) {
	f, store := linkCountingFiler(t)
	id := linkedFile(t, store, "/d/a")
	require.NoError(t, putEntry(f, linkName(id, "/d/k", 2)))
	require.NoError(t, store.UpdateEntry(context.Background(), linkedFolder(id, "/d/k", 2, linkedChunk)))

	deleteName(t, f, "/d/k")
	requireOnlyName(t, f, store, id, "/d/a")
}
