package filer

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

// A link and a rename store a name and carry the file along as they read it.
// Another client can write the file through another name before the name lands.
// These tests make such a write, then store the name with the older file.

const newerChunk = "4,0d04"

var newerTime = time.Unix(1700000100, 0)

// newerFile is the file of linkedFile after a write through /d/x.
func newerFile(id HardLinkId, count int32) *Entry {
	entry := linkName(id, "/d/x", count)
	entry.Attr = Attr{Mode: 0o600, Mtime: newerTime, Ctime: newerTime, FileSize: 8, Inode: 77}
	entry.Chunks = []*filer_pb.FileChunk{{FileId: newerChunk, Size: 8}}
	entry.Extended = map[string][]byte{"xattr-user.k": []byte("v")}
	return entry
}

func requireNewerFile(t *testing.T, entry *Entry) {
	t.Helper()
	require.Len(t, entry.GetChunks(), 1)
	require.Equal(t, newerChunk, entry.GetChunks()[0].GetFileIdString())
	require.EqualValues(t, 8, entry.FileSize)
	require.EqualValues(t, 0o600, entry.Mode)
	require.True(t, newerTime.Equal(entry.Mtime), "mtime %v", entry.Mtime)
	require.Equal(t, []byte("v"), entry.Extended["xattr-user.k"])
	require.EqualValues(t, 77, entry.Inode)
}

func TestNameAddedOrMovedKeepsTheFile(t *testing.T) {
	added, moved := WithAddedLink(context.Background(), false), WithMovedLink(context.Background(), "/old")
	for _, test := range []struct {
		name  string
		ctx   context.Context
		store func(*FilerStoreWrapper, context.Context, *Entry) error
		count int32
	}{
		{"added", added, (*FilerStoreWrapper).InsertEntry, 3},
		{"moved", moved, (*FilerStoreWrapper).InsertEntry, 2},
		{"moved with its directory", moved, (*FilerStoreWrapper).InsertEntryKnownAbsent, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newStubFilerStore()
			id := linkedFile(t, store, "/d/x", "/d/y")
			wrapper := countingWrapper(store)
			require.NoError(t, wrapper.UpdateEntry(context.Background(), newerFile(id, 2)))

			name := linkName(id, "/e/z", 2)
			name.Attr.Ctime, name.CommitTsNs = newerTime.Add(-time.Minute), 9
			require.NoError(t, test.store(wrapper, test.ctx, name))

			// the event and the reply are made from the entry stored
			requireNewerFile(t, name)
			require.EqualValues(t, "/e/z", name.FullPath)
			require.EqualValues(t, 9, name.CommitTsNs)
			require.Equal(t, test.count, name.HardLinkCounter)
			require.True(t, newerTime.Equal(name.Ctime), "ctime %v went back", name.Ctime)
			for _, p := range []string{"/d/x", "/d/y", "/e/z"} {
				entry, err := wrapper.FindEntry(context.Background(), util.FullPath(p))
				require.NoError(t, err)
				requireNewerFile(t, entry)
				require.Equal(t, test.count, entry.HardLinkCounter)
			}
		})
	}
}

// A link changes the file's ctime; the later of the two is kept.
func TestNameAddedBringsItsCtime(t *testing.T) {
	store := newStubFilerStore()
	id := linkedFile(t, store, "/d/x", "/d/y")
	wrapper := countingWrapper(store)
	require.NoError(t, wrapper.UpdateEntry(context.Background(), newerFile(id, 3)))

	linked := newerTime.Add(time.Minute)
	name := linkName(id, "/d/z", 3)
	name.Attr.Ctime = linked
	require.NoError(t, wrapper.InsertEntry(WithAddedLink(context.Background(), false), name))
	requireNewerFile(t, name)
	entry, err := wrapper.FindEntry(context.Background(), "/d/x")
	require.NoError(t, err)
	require.True(t, linked.Equal(entry.Ctime), "ctime %v", entry.Ctime)
}

// A record stored without a ctime has its mtime as one, which a name moved
// with an older mtime does not take back.
func TestNameMovedOntoARecordWithoutCtime(t *testing.T) {
	store := newStubFilerStore()
	id := linkedFile(t, store, "/d/x", "/d/y")
	wrapper := countingWrapper(store)
	record := newerFile(id, 2)
	record.Ctime = time.Time{}
	value, err := record.EncodeAttributesAndChunks()
	require.NoError(t, err)
	store.kv[string(id)] = value

	name := linkName(id, "/e/z", 2)
	name.Attr.Mtime, name.Attr.Ctime = newerTime.Add(-time.Minute), time.Time{}
	require.NoError(t, wrapper.InsertEntry(WithMovedLink(context.Background(), "/old"), name))
	require.True(t, newerTime.Equal(name.Ctime), "ctime %v", name.Ctime)
}

// What the record does not have comes from the entry sent: everything where the
// record is lost, and the inode number of a file stored without one.
func TestNameAddedToAFileWithoutARecordOrInode(t *testing.T) {
	store := newStubFilerStore()
	id := linkedFile(t, store, "/d/x", "/d/y")
	wrapper := countingWrapper(store)
	name := newerFile(id, 3)
	name.FullPath = "/d/z"
	require.NoError(t, wrapper.InsertEntry(WithAddedLink(context.Background(), false), name))
	require.EqualValues(t, 77, name.Inode)
	require.Equal(t, linkedChunk, name.GetChunks()[0].GetFileIdString())

	delete(store.kv, string(id))
	name = newerFile(id, 3)
	name.FullPath = "/d/w"
	require.NoError(t, wrapper.InsertEntry(WithAddedLink(context.Background(), false), name))
	requireNewerFile(t, name)
	entry, err := wrapper.FindEntry(context.Background(), "/d/y")
	require.NoError(t, err)
	requireNewerFile(t, entry)
}

// A write of the file itself, which a mount may also send as a create, stores
// what it brings. So does a copy of a filer's entries, a mount's cache, whatever
// the name: the filer has worked out the file for it. And a rename decides
// what its entry says of a remote object.
func TestEntryStoredAsSent(t *testing.T) {
	remote := &filer_pb.RemoteEntry{StorageName: "r", RemoteSize: 4}
	for _, test := range []struct {
		name    string
		ctx     context.Context
		counts  bool
		remote  *filer_pb.RemoteEntry
		wantOld bool
	}{
		{"a write", context.Background(), true, nil, true},
		{"a copy", WithAddedLink(context.Background(), false), false, nil, true},
		{"moved, with a remote object", WithMovedLink(context.Background(), "/old"), true, remote, true},
		{"added, with a remote object", WithAddedLink(context.Background(), false), true, remote, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newStubFilerStore()
			id := linkedFile(t, store, "/d/x", "/d/y")
			wrapper := NewFilerStoreWrapper(store)
			wrapper.countsLinks = test.counts
			require.NoError(t, wrapper.UpdateEntry(context.Background(), newerFile(id, 2)))

			name := linkName(id, "/d/z", 3)
			name.Remote = test.remote
			require.NoError(t, wrapper.InsertEntry(test.ctx, name))
			entry, err := wrapper.FindEntry(context.Background(), "/d/x")
			require.NoError(t, err)
			if test.wantOld {
				require.Equal(t, linkedChunk, entry.GetChunks()[0].GetFileIdString())
				require.Equal(t, test.remote.GetStorageName(), entry.Remote.GetStorageName())
			} else {
				requireNewerFile(t, entry)
			}
		})
	}
}

// Another filer writes the file between this one's read of the record and its
// commit. The store refuses the commit, and the name is stored with the file
// as it is by then.
func TestNameAddedAgainAfterAnotherFilerWroteTheFile(t *testing.T) {
	store := newVersionedStore()
	id := linkedFile(t, store.stubFilerStore, "/d/x", "/d/y")
	here, other := countingWrapper(store), countingWrapper(store)
	written := store.once(t, "k"+string(id), func() error {
		return other.UpdateEntry(context.Background(), newerFile(id, 3))
	})

	name := linkName(id, "/d/z", 3)
	require.NoError(t, here.InsertEntry(WithAddedLink(context.Background(), false), name))
	require.True(t, *written)
	requireNewerFile(t, name)
	entry, err := here.FindEntry(context.Background(), "/d/x")
	require.NoError(t, err)
	requireNewerFile(t, entry)
	require.Equal(t, int32(3), entry.HardLinkCounter)
}

// The file's last name goes through another filer between this one's read of
// the record and its commit. The change runs again and finds no record: the
// name is stored as it was sent, without what the refused run had read.
func TestNameAddedAgainAfterAnotherFilerDeletedTheFile(t *testing.T) {
	store := newVersionedStore()
	id := linkedFile(t, store.stubFilerStore, "/d/x")
	here, other := countingWrapper(store), countingWrapper(store)
	require.NoError(t, other.UpdateEntry(context.Background(), newerFile(id, 1)))
	deleted := store.once(t, "k"+string(id), func() error {
		return other.DeleteEntry(context.Background(), "/d/x")
	})

	name := linkName(id, "/d/z", 2)
	require.NoError(t, here.InsertEntry(WithAddedLink(context.Background(), false), name))
	require.True(t, *deleted)
	stored, err := here.FindEntry(context.Background(), "/d/z")
	require.NoError(t, err)
	for _, entry := range []*Entry{name, stored} {
		require.Equal(t, linkedChunk, entry.GetChunks()[0].GetFileIdString())
		require.EqualValues(t, 0o644, entry.Mode)
		require.Empty(t, entry.Extended)
		require.Equal(t, int32(2), entry.HardLinkCounter)
	}
}
