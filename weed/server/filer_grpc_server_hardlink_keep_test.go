package weed_server

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A mount makes a hard link with two calls, the count at the name linked from
// and then the new name, and both bring the file as the mount read it. A rename
// stores the file as it read it, too. These tests have another mount write the
// file through a name of its own just before the name is stored: the write
// stays, under every name.

// linkedFileServer has one file in a filer's store under all names, with the
// chunk replacedChunk.
func linkedFileServer(t *testing.T, store filer.FilerStore, base *renameTestStore, names ...string) (*FilerServer, filer.HardLinkId) {
	t.Helper()
	id := filer.HardLinkId("hl-keep-test-0001")
	base.kv = map[string][]byte{}
	for _, name := range names {
		entry := fileEntryWithChunk(name, 303, replacedChunk)
		entry.HardLinkId, entry.HardLinkCounter = id, int32(len(names))
		base.entries[name] = entry
		blob, err := entry.EncodeAttributesAndChunks()
		if err != nil {
			t.Fatalf("encode hard link: %v", err)
		}
		base.kv[string(id)] = blob
		if dir, _ := util.FullPath(name).DirAndName(); base.entries[dir] == nil {
			base.entries[dir] = newDirectoryEntry(dir, 100)
		}
	}
	swapNotificationQueue(t, &captureQueue{})
	f := newRenameTestFiler(t, store)
	filer.CountLinksForTesting(f)
	return &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}, id
}

// writeThrough replaces the file's content with writtenChunk, by the name p.
func writeThrough(t *testing.T, server *FilerServer, p util.FullPath) {
	t.Helper()
	entry, err := server.filer.FindEntry(context.Background(), p)
	if err != nil {
		t.Errorf("find %s: %v", p, err)
		return
	}
	dir, _ := p.DirAndName()
	changed := entry.ToProtoEntry()
	changed.Chunks = []*filer_pb.FileChunk{written(writtenChunk, 2)}
	if _, err := server.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: dir, Entry: changed}); err != nil {
		t.Errorf("write through %s: %v", p, err)
	}
}

func checkWritten(t *testing.T, server *FilerServer, links int32, names ...util.FullPath) {
	t.Helper()
	for _, name := range names {
		entry, err := server.filer.FindEntry(context.Background(), name)
		if err != nil {
			t.Fatalf("find %s: %v", name, err)
		}
		if !readsChunk(entry, writtenChunk) {
			t.Errorf("%s reads %v, want the chunk written, %s", name, entry.GetChunks(), writtenChunk)
		}
		if entry.HardLinkCounter != links {
			t.Errorf("%s has link count %d, want %d", name, entry.HardLinkCounter, links)
		}
	}
}

// newNameOf is a link's second call, with the file as it was at first.
func newNameOf(id filer.HardLinkId, links int32) *filer_pb.CreateEntryRequest {
	return &filer_pb.CreateEntryRequest{
		Directory: "/dir",
		Entry: &filer_pb.Entry{
			Name:            "new.txt",
			Attributes:      &filer_pb.FuseAttributes{Mtime: 1700000000, FileMode: 0644, Inode: 303, FileSize: 4},
			Chunks:          []*filer_pb.FileChunk{written(replacedChunk, 1)},
			HardLinkId:      id,
			HardLinkCounter: links,
		},
		SkipCheckParentDirectory: true,
		OExcl:                    true,
	}
}

func TestLinkKeepsAWriteBetweenItsCalls(t *testing.T) {
	plain, versioned := newRenameTestStore(), newVersionedTxnStore()
	for _, test := range []struct {
		name  string
		store filer.FilerStore
		base  *renameTestStore
	}{
		{"any store", plain, plain},
		{"store that refuses conflicting commits", versioned, versioned.renameTestStore},
	} {
		t.Run(test.name, func(t *testing.T) {
			server, id := linkedFileServer(t, test.store, test.base, "/dir/a.txt", "/dir/b.txt")
			writeThrough(t, server, "/dir/b.txt")
			checkDeletions(t, server.filer, replacedChunk)

			resp, err := server.CreateEntry(context.Background(), newNameOf(id, 3))
			if err != nil || resp.Error != "" {
				t.Fatalf("CreateEntry: %v %q", err, resp.GetError())
			}
			checkWritten(t, server, 3, "/dir/a.txt", "/dir/b.txt", "/dir/new.txt")
			created := filer.FromPbEntry("/dir", resp.GetMetadataEvent().GetEventNotification().GetNewEntry())
			if !readsChunk(created, writtenChunk) || created.HardLinkCounter != 3 {
				t.Errorf("the event has %v with %d links, want %s with 3", created.GetChunks(), created.HardLinkCounter, writtenChunk)
			}
			checkDeletions(t, server.filer)
		})
	}
}

// The store refuses the link for good. The chunks a refused create clears
// away are those it made itself, not the file's.
func TestRefusedLinkDeletesNoChunk(t *testing.T) {
	store := newVersionedTxnStore()
	server, id := linkedFileServer(t, store, store.renameTestStore, "/dir/a.txt", "/dir/b.txt")
	writeThrough(t, server, "/dir/b.txt")
	checkDeletions(t, server.filer, replacedChunk)

	store.refuse = func(commit int) error { return writeConflict(commit) }
	resp, err := server.CreateEntry(context.Background(), newNameOf(id, 3))
	if err == nil && resp.GetError() == "" {
		t.Fatal("the create went through")
	}
	checkDeletions(t, server.filer)
}

func TestRenameKeepsAWriteThroughAnotherName(t *testing.T) {
	rename := func(oldDir, oldName, newDir, newName string) *filer_pb.AtomicRenameEntryRequest {
		return &filer_pb.AtomicRenameEntryRequest{OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName}
	}
	for _, test := range []struct {
		name    string
		request *filer_pb.AtomicRenameEntryRequest
		moved   util.FullPath
		inPlace bool // over a file, on a store that replaces an entry at once
		onList  util.FullPath
	}{
		{name: "to a new name", request: rename("/dir", "a.txt", "/dir", "c.txt"), moved: "/dir/c.txt"},
		{name: "over a file", request: rename("/dir", "a.txt", "/dir", "old.txt"), moved: "/dir/old.txt"},
		{name: "over a file in place", request: rename("/dir", "a.txt", "/dir", "old.txt"), moved: "/dir/old.txt", inPlace: true},
		{name: "with its directory", request: rename("/", "dir", "/", "dir2"), moved: "/dir2/a.txt", onList: "/dir"},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newRenameTestStore()
			store.overwritesAtOnce = test.inPlace
			server, _ := linkedFileServer(t, store, store, "/dir/a.txt", "/other/b.txt")
			store.entries["/dir/old.txt"] = fileEntryWithChunk("/dir/old.txt", 101, "1,0a01")

			// the rename has read the file by now
			done := false
			write := func() {
				if !done {
					done = true
					writeThrough(t, server, "/other/b.txt")
				}
			}
			store.afterFind = func(p util.FullPath) {
				if p == test.moved && test.onList == "" {
					write()
				}
			}
			store.afterList = func(dir util.FullPath) {
				if dir == test.onList {
					write()
				}
			}
			if _, err := server.AtomicRenameEntry(context.Background(), test.request); err != nil {
				t.Fatalf("AtomicRenameEntry: %v", err)
			}
			store.afterFind, store.afterList = nil, nil
			if !done {
				t.Fatal("no write came between the rename's read and its write")
			}
			checkWritten(t, server, 2, "/other/b.txt", test.moved)
		})
	}
}
