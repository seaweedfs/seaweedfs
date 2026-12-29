package weed_server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
)

// renameTestStream collects what StreamRenameEntry sends.
type renameTestStream struct {
	grpc.ServerStream
	sent []*filer_pb.StreamRenameEntryResponse
}

func (s *renameTestStream) Context() context.Context { return context.Background() }
func (s *renameTestStream) Send(resp *filer_pb.StreamRenameEntryResponse) error {
	s.sent = append(s.sent, resp)
	return nil
}

func streamRename(t *testing.T, store filer.FilerStore, oldName, newName string) (*renameTestStream, error) {
	t.Helper()
	server := &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: util.NewLockTable[util.FullPath]()}
	stream := &renameTestStream{}
	err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/",
		OldName:      oldName,
		NewDirectory: "/",
		NewName:      newName,
	}, stream)
	return stream, err
}

// A directory renamed onto a non-empty directory is refused. The refusal has
// to end the rename's transaction: a SQL store otherwise keeps it open, and
// with it one of its pool's connections, for the life of the filer.
func TestStreamRenameOntoNonEmptyDirectoryEndsItsTransaction(t *testing.T) {
	store := newRenameTestStore()
	store.strictTx = true
	store.entries["/a"] = newDirectoryEntry("/a", 101)
	store.entries["/b"] = newDirectoryEntry("/b", 102)
	store.entries["/b/x.txt"] = newFileEntry("/b/x.txt", 103)

	stream, err := streamRename(t, store, "a", "b")
	if err == nil || !strings.Contains(err.Error(), "is not empty") {
		t.Fatalf("StreamRenameEntry error = %v, want \"is not empty\"", err)
	}
	if n := store.openTransactions(); n != 0 {
		t.Fatalf("%d transaction(s) left open after the refusal", n)
	}
	if len(stream.sent) != 0 {
		t.Fatalf("sent %d responses for a refused rename", len(stream.sent))
	}
	if _, err := store.FindEntry(context.Background(), "/a"); err != nil {
		t.Fatalf("source after the refusal: %v", err)
	}
}

// failOnceStore fails one read of the directory dir: the first lookup of it, or
// the first listing.
type failOnceStore struct {
	*renameTestStore
	dir                util.FullPath
	failFind, failList bool
}

func (s *failOnceStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	if p == s.dir && s.failFind {
		s.failFind = false
		return nil, errors.New("find: transient failure")
	}
	return s.renameTestStore.FindEntry(ctx, p)
}

func (s *failOnceStore) ListDirectoryPrefixedEntries(ctx context.Context, dir util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc filer.ListEachEntryFunc) (string, error) {
	if dir == s.dir && s.failList {
		s.failList = false
		return "", errors.New("list: transient failure")
	}
	return s.renameTestStore.ListDirectoryPrefixedEntries(ctx, dir, startFileName, includeStartFile, limit, prefix, eachEntryFunc)
}

// A directory is renamed over an empty one only. When the store cannot say what
// is in the target, the rename is refused: moved into a directory with files,
// the source's files replace those of the same names.
func TestStreamRenameOntoADirectoryThatCannotBeReadIsRefused(t *testing.T) {
	for _, c := range []struct {
		name string
		fail func(s *failOnceStore)
		want string
	}{
		{"its listing fails", func(s *failOnceStore) { s.failList = true }, "list /b: list: transient failure"},
		{"its lookup fails", func(s *failOnceStore) { s.failFind = true }, "look up /b: find: transient failure"},
	} {
		t.Run(c.name, func(t *testing.T) {
			store := &failOnceStore{renameTestStore: newRenameTestStore(), dir: "/b"}
			store.strictTx = true
			store.entries["/a"] = newDirectoryEntry("/a", 101)
			store.entries["/a/x.txt"] = newFileEntry("/a/x.txt", 102)
			store.entries["/b"] = newDirectoryEntry("/b", 103)
			store.entries["/b/x.txt"] = newFileEntry("/b/x.txt", 104)
			c.fail(store)

			stream, err := streamRename(t, store, "a", "b")
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("StreamRenameEntry error = %v, want %q", err, c.want)
			}
			if n := store.openTransactions(); n != 0 {
				t.Errorf("%d transaction(s) left open after the refusal", n)
			}
			if len(stream.sent) != 0 {
				t.Errorf("sent %d responses for a refused rename", len(stream.sent))
			}
			for path, inode := range map[util.FullPath]uint64{"/a": 101, "/a/x.txt": 102, "/b": 103, "/b/x.txt": 104} {
				if entry, err := store.FindEntry(context.Background(), path); err != nil || entry.Inode != inode {
					t.Errorf("%s after the refusal: %v, %v, want inode %d", path, entry, err, inode)
				}
			}
		})
	}
}

// The other ways out of StreamRenameEntry end the transaction too.
func TestStreamRenameEndsItsTransaction(t *testing.T) {
	t.Run("onto a file", func(t *testing.T) {
		store := newRenameTestStore()
		store.strictTx = true
		store.entries["/a"] = newDirectoryEntry("/a", 101)
		store.entries["/c.txt"] = newFileEntry("/c.txt", 102)
		if _, err := streamRename(t, store, "a", "c.txt"); err == nil || !strings.Contains(err.Error(), "is not directory") {
			t.Fatalf("StreamRenameEntry error = %v, want \"is not directory\"", err)
		}
		if n := store.openTransactions(); n != 0 {
			t.Fatalf("%d transaction(s) left open", n)
		}
	})
	t.Run("onto an empty directory", func(t *testing.T) {
		store := newRenameTestStore()
		store.strictTx = true
		store.entries["/a"] = newDirectoryEntry("/a", 101)
		store.entries["/a/y.txt"] = newFileEntry("/a/y.txt", 102)
		store.entries["/e"] = newDirectoryEntry("/e", 103)
		if _, err := streamRename(t, store, "a", "e"); err != nil {
			t.Fatalf("StreamRenameEntry: %v", err)
		}
		if n := store.openTransactions(); n != 0 {
			t.Fatalf("%d transaction(s) left open", n)
		}
		if _, err := store.FindEntry(context.Background(), "/e/y.txt"); err != nil {
			t.Fatalf("moved child: %v", err)
		}
	})
}

// The client applies each response at its TsNs over versions its own writes
// left at their log stamps. Where the wall clock is coarse (Windows), those
// stamps run ahead of it: a response stamped from the clock lands below the
// source's last write, and the client keeps the name the rename took away.
func TestStreamRenameResponsesStampAboveEarlierEvents(t *testing.T) {
	cases := []struct {
		name             string
		store            func() *renameTestStore
		oldName, newName string
	}{
		{"file over a file", func() *renameTestStore {
			store := newRenameTestStore()
			store.entries["/dir"] = newDirectoryEntry("/dir", 100)
			store.entries["/dir/src.txt"] = newFileEntry("/dir/src.txt", 101)
			store.entries["/dir/dst.txt"] = newFileEntry("/dir/dst.txt", 102)
			return store
		}, "src.txt", "dst.txt"},
		{"file over a file in place", func() *renameTestStore {
			store := newInPlaceRenameStore()
			store.entries["/dir/dst.txt"] = fileEntryWithChunk("/dir/dst.txt", 202, "2,0b02")
			return store
		}, "src.txt", "dst.txt"},
		{"directory with a child", func() *renameTestStore {
			store := newRenameTestStore()
			store.entries["/dir"] = newDirectoryEntry("/dir", 100)
			store.entries["/dir/a"] = newDirectoryEntry("/dir/a", 101)
			store.entries["/dir/a/x.txt"] = newFileEntry("/dir/a/x.txt", 102)
			return store
		}, "a", "b"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newRenameTestFiler(t, tc.store())
			earlier := f.LocalDeliveredThroughTsNs(time.Now().Add(time.Hour).UnixNano())
			server := &FilerServer{filer: f, entryLockTable: util.NewLockTable[util.FullPath]()}
			stream := &renameTestStream{}
			if err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
				OldDirectory: "/dir", OldName: tc.oldName, NewDirectory: "/dir", NewName: tc.newName,
			}, stream); err != nil {
				t.Fatalf("StreamRenameEntry: %v", err)
			}
			if len(stream.sent) == 0 {
				t.Fatal("no responses")
			}
			for i, resp := range stream.sent {
				if resp.TsNs <= earlier {
					t.Errorf("response %d (%s -> %s) stamped %d, not above %d stamped before the rename", i,
						resp.EventNotification.GetOldEntry().GetName(), resp.EventNotification.GetNewEntry().GetName(), resp.TsNs, earlier)
				}
			}
		})
	}
}

// positionCheckedStream compares each response, as it is sent, with the last
// log position handed out while the rename was under way.
type positionCheckedStream struct {
	renameTestStream
	t       *testing.T
	claimed *int64
}

func (s *positionCheckedStream) Send(resp *filer_pb.StreamRenameEntryResponse) error {
	if *s.claimed == 0 || resp.TsNs <= *s.claimed {
		s.t.Errorf("response (%s -> %s) at %d, not above %d, claimed before its write showed",
			resp.EventNotification.GetOldEntry().GetName(), resp.EventNotification.GetNewEntry().GetName(), resp.TsNs, *s.claimed)
	}
	return s.renameTestStream.Send(resp)
}

// The log goes on while a rename writes and commits. A listing through another
// filer claims a position past the stamps the rename drew for its entries and
// does not have it: its client must not take the responses for the older change.
func TestStreamRenameResponsesStampAboveClaimsDuringTheRename(t *testing.T) {
	for _, oldName := range []string{"file", "dir"} {
		for _, committed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, responses held for a commit %v", oldName, committed), func(t *testing.T) {
				store := newTxnRenameStore()
				store.entries["/ckpt/file"] = newFileEntry("/ckpt/file", 101)
				store.entries["/ckpt/dir"] = newDirectoryEntry("/ckpt/dir", 102)
				store.entries["/ckpt/dir/x"] = newFileEntry("/ckpt/dir/x", 103)
				server := &FilerServer{entryLockTable: util.NewLockTable[util.FullPath]()}
				var claimed int64
				claim := func() { claimed = server.filer.LogFenceTsNs() }
				if committed {
					server.filer = newRenameTestFiler(t, store)
					store.refuse = func(int) error { claim(); return nil }
				} else {
					server.filer = newRenameTestFiler(t, store.renameTestStore)
					store.afterOp = func(string, util.FullPath) { claim() }
				}
				stream := &positionCheckedStream{t: t, claimed: &claimed}
				if err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
					OldDirectory: "/ckpt", OldName: oldName, NewDirectory: "/ckpt", NewName: "new",
				}, stream); err != nil {
					t.Fatalf("StreamRenameEntry: %v", err)
				}
				if want := map[string]int{"file": 2, "dir": 4}[oldName]; len(stream.sent) != want {
					t.Fatalf("%d responses, want %d", len(stream.sent), want)
				}
			})
		}
	}
}

// kvGetHookStore runs afterKvGet after each KvGet.
type kvGetHookStore struct {
	*renameTestStore
	afterKvGet func()
}

func (s *kvGetHookStore) KvGet(ctx context.Context, key []byte) ([]byte, error) {
	value, err := s.renameTestStore.KvGet(ctx, key)
	s.afterKvGet()
	return value, err
}

// A rename over a hard link reads the file's record, to keep the chunks its
// other names read, after it writes the destination. A write that lands
// meanwhile is newer than the move, and its client must not take the move's
// response for the later change.
func TestStreamRenameResponseStampsBeforeTheTargetsChunks(t *testing.T) {
	store := newRenameTestStore()
	store.entries["/dir"] = newDirectoryEntry("/dir", 100)
	hardLinkedTarget(t, store, 2)
	store.entries["/dir/src.txt"] = fileEntryWithChunk("/dir/src.txt", 202, writtenChunk)
	server := &FilerServer{entryLockTable: util.NewLockTable[util.FullPath]()}
	var inserted atomic.Bool
	var writtenTsNs atomic.Int64
	store.afterOp = func(op string, p util.FullPath) {
		if op == "insert" && p == "/dir/dst.txt" {
			inserted.Store(true)
		}
	}
	server.filer = newRenameTestFiler(t, &kvGetHookStore{renameTestStore: store, afterKvGet: func() {
		if inserted.Load() && writtenTsNs.Load() == 0 {
			writtenTsNs.Store(server.filer.LogFenceTsNs())
		}
	}})
	stream := &renameTestStream{}
	if err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/dir", OldName: "src.txt", NewDirectory: "/dir", NewName: "dst.txt",
	}, stream); err != nil {
		t.Fatalf("StreamRenameEntry: %v", err)
	}
	if writtenTsNs.Load() == 0 {
		t.Fatal("the file's record was not read after the destination was written")
	}
	if len(stream.sent) == 0 || stream.sent[0].TsNs >= writtenTsNs.Load() {
		t.Fatalf("responses %v, want the move below %d", stream.sent, writtenTsNs.Load())
	}
}

func TestStreamRenameReportsSourceRevision(t *testing.T) {
	store := newRenameTestStore()
	store.entries["/a"] = newFileEntry("/a", 101)
	store.entries["/a"].CommitTsNs = 77
	stream, err := streamRename(t, store, "a", "b")
	if err != nil {
		t.Fatal(err)
	}
	for _, resp := range stream.sent {
		event := resp.EventNotification
		if event.GetNewEntry().GetName() == "b" {
			if event.GetOldEntry().GetCommitTsNs() != 77 || event.NewEntry.CommitTsNs <= 77 {
				t.Fatalf("rename revisions %d -> %d", event.GetOldEntry().GetCommitTsNs(), event.NewEntry.CommitTsNs)
			}
			return
		}
	}
	t.Fatal("missing destination event")
}
