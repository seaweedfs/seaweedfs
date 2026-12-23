package weed_server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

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

// A caller that asks for a collection, or for no ttl, asks it of the entry it
// sends, and so that is what is checked and stored.
func TestLinkWithDemandsIsStoredAsSent(t *testing.T) {
	store := newRenameTestStore()
	server, id := linkedFileServer(t, store, store, "/dir/a.txt", "/dir/b.txt")
	expiring := entryAt(t, server, "/dir/b.txt")
	expiring.Attributes.TtlSec = 3600
	if _, err := server.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: "/dir", Entry: expiring}); err != nil {
		t.Fatalf("give the file a ttl: %v", err)
	}

	misplaced := newNameOf(id, 3)
	misplaced.ExpectedCollection = "another"
	if resp, err := server.CreateEntry(context.Background(), misplaced); err != nil || resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
		t.Fatalf("a link for another collection: %v %v", err, resp)
	}
	if _, err := server.filer.FindEntry(context.Background(), "/dir/new.txt"); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("the refused name: %v", err)
	}

	lasting := newNameOf(id, 3)
	lasting.RequireNoTtl = true
	if resp, err := server.CreateEntry(context.Background(), lasting); err != nil || resp.Error != "" {
		t.Fatalf("a link that is to have no ttl: %v %q", err, resp.GetError())
	}
	if entry := entryAt(t, server, "/dir/new.txt"); entry.Attributes.TtlSec != 0 {
		t.Fatalf("the name got a ttl of %d s", entry.Attributes.TtlSec)
	}
}

// markLinkRecord gives the file's record the lock-required mark of lock.
func markLinkRecord(t *testing.T, store *renameTestStore, id filer.HardLinkId, lock string) {
	t.Helper()
	value, err := store.KvGet(context.Background(), id)
	if err != nil {
		t.Fatalf("read the record: %v", err)
	}
	record := &filer.Entry{}
	if err = record.DecodeAttributesAndChunks(value); err != nil {
		t.Fatalf("decode the record: %v", err)
	}
	record.Extended = map[string][]byte{filer_pb.ExtLockRequiredKey: []byte(lock)}
	if value, err = record.EncodeAttributesAndChunks(); err != nil {
		t.Fatalf("encode the record: %v", err)
	}
	if err = store.KvPut(context.Background(), id, value); err != nil {
		t.Fatalf("store the record: %v", err)
	}
}

// A name added to a file marked with a named lock takes the mark from the
// file's record, and so needs the lock, though the request carries no mark.
func TestLinkToALockedFileNeedsItsLock(t *testing.T) {
	store := newRenameTestStore()
	server, id := linkedFileServer(t, store, store, "/dir/a.txt", "/dir/b.txt")
	markLinkRecord(t, store, id, "lock-1")

	if resp, err := server.CreateEntry(context.Background(), newNameOf(id, 3)); err != nil || resp.ErrorCode != filer_pb.FilerError_LOCK_NOT_HELD {
		t.Fatalf("a link without the lock: %v %v", err, resp)
	}
	if _, err := server.filer.FindEntry(context.Background(), "/dir/new.txt"); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("the refused name: %v", err)
	}
	checkNoStampInFlight(t, server)

	resp, err := server.CreateEntry(filer.WithHeldLock(context.Background(), "lock-1"), newNameOf(id, 3))
	if err != nil || resp.Error != "" {
		t.Fatalf("a link under the lock: %v %q", err, resp.GetError())
	}
	if mark := entryAt(t, server, "/dir/new.txt").Extended[filer_pb.ExtLockRequiredKey]; string(mark) != "lock-1" {
		t.Fatalf("the new name has lock mark %q, want lock-1", mark)
	}
	checkNoStampInFlight(t, server)
}

// Another client marks the file with a named lock after a rename read it. The
// moved name would take the mark: the rename is refused, and the file keeps
// the name it had and a target its file, whether or not the store's
// transactions take back what the rename wrote.
func TestRenameOfAFileLockedMeanwhileNeedsItsLock(t *testing.T) {
	for _, test := range []struct{ target, txn bool }{{false, false}, {true, false}, {true, true}} {
		t.Run(fmt.Sprintf("target=%v,txn=%v", test.target, test.txn), func(t *testing.T) {
			target, store := test.target, newRenameTestStore()
			var server *FilerServer
			var id filer.HardLinkId
			if test.txn {
				txn := newTxnRenameStore()
				store = txn.renameTestStore
				server, id = linkedFileServer(t, txn, store, "/dir/a.txt", "/other/b.txt")
			} else {
				server, id = linkedFileServer(t, store, store, "/dir/a.txt", "/other/b.txt")
			}
			if target {
				store.entries["/dir/c.txt"] = fileEntryWithChunk("/dir/c.txt", 404, writtenChunk)
			}
			marked := false
			store.afterFind = func(p util.FullPath) {
				if p == "/dir/c.txt" && !marked {
					marked = true
					markLinkRecord(t, store, id, "lock-1")
				}
			}
			_, err := server.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{OldDirectory: "/dir", OldName: "a.txt", NewDirectory: "/dir", NewName: "c.txt"})
			store.afterFind = nil
			if !marked {
				t.Fatal("the rename never looked up its target")
			}
			if err == nil || !strings.Contains(err.Error(), "requires lock lock-1") {
				t.Fatalf("the rename without the lock: %v", err)
			}
			if !target {
				if _, err := server.filer.FindEntry(context.Background(), "/dir/c.txt"); !errors.Is(err, filer_pb.ErrNotFound) {
					t.Fatalf("the refused name: %v", err)
				}
			} else if entry := entryAt(t, server, "/dir/c.txt"); len(entry.HardLinkId) > 0 || entry.Chunks[0].GetFileIdString() != writtenChunk {
				t.Fatalf("the target is now %v", entry)
			}
			if entry := entryAt(t, server, "/dir/a.txt"); entry.HardLinkCounter != 2 {
				t.Fatalf("the old name has link count %d, want 2", entry.HardLinkCounter)
			}
			checkNoStampInFlight(t, server)
		})
	}
}

func entryAt(t *testing.T, server *FilerServer, name util.FullPath) *filer_pb.Entry {
	t.Helper()
	entry, err := server.filer.FindEntry(context.Background(), name)
	if err != nil {
		t.Fatalf("find %s: %v", name, err)
	}
	return entry.ToProtoEntry()
}

// The lock of a linked file is no path: a request whose directory is spelled
// like it does not wait for itself.
func TestLinkLockIsNotADirectory(t *testing.T) {
	store := newRenameTestStore()
	server, id := linkedFileServer(t, store, store, "/dir/a.txt", "/dir/b.txt")
	for _, dir := range []string{fmt.Sprintf("link %x", id), string(id)} {
		done := make(chan struct{})
		go func() {
			defer close(done)
			req := newNameOf(id, 3)
			req.Directory = dir
			server.CreateEntry(context.Background(), req)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("a create in %q waits for itself", dir)
		}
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

// Two clients append to one file through two names, each over the entry it read.
// The second write arrives while the first is between its check and its store:
// it waits, and is refused over the entry the first one stored.
func TestWritesThroughTwoNamesCheckTheSameFile(t *testing.T) {
	const appended = "1,0a01"
	for _, create := range []bool{false, true} {
		t.Run(map[bool]string{false: "update", true: "create"}[create], func(t *testing.T) {
			store := newRenameTestStore()
			server, _ := linkedFileServer(t, store, store, "/dir/a.txt", "/dir/b.txt")
			appendOver := func(name string, chunk string) func() error {
				read, err := server.filer.FindEntry(context.Background(), util.FullPath("/dir").Child(name))
				if err != nil {
					t.Fatalf("find %s: %v", name, err)
				}
				expected := read.ToProtoEntry()
				entry := proto.Clone(expected).(*filer_pb.Entry)
				entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{FileId: chunk, Offset: 4, Size: 4, ModifiedTsNs: 2})
				condition := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: expected}}}
				return func() error {
					if !create {
						_, err := server.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: "/dir", Entry: entry, Condition: condition})
						return err
					}
					resp, err := server.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: "/dir", Entry: entry, Condition: condition, SkipCheckParentDirectory: true})
					if err == nil && resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED {
						err = status.Error(codes.FailedPrecondition, resp.Error)
					}
					return err
				}
			}
			first, second := appendOver("a.txt", appended), appendOver("b.txt", writtenChunk)
			late := make(chan error, 1)
			started := false
			store.afterFind = func(p util.FullPath) {
				if p != "/dir/a.txt" || started {
					return
				}
				started = true
				go func() { late <- second() }()
				select {
				case err := <-late:
					late <- err
				case <-time.After(200 * time.Millisecond):
				}
			}
			if err := first(); err != nil {
				t.Fatalf("the first write: %v", err)
			}
			if err := <-late; status.Code(err) != codes.FailedPrecondition {
				t.Errorf("the second write: %v, want it refused", err)
			}
			store.afterFind = nil
			entry, err := server.filer.FindEntry(context.Background(), "/dir/b.txt")
			if err != nil {
				t.Fatalf("find b.txt: %v", err)
			}
			if len(entry.GetChunks()) != 2 || entry.GetChunks()[1].GetFileIdString() != appended {
				t.Errorf("the file has %v, want what the first write stored", entry.GetChunks())
			}
		})
	}
}
