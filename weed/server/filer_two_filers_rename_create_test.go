package weed_server

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// interruptedStore is one filer's view of the shared store. Right before what that
// filer does there with the number at, act runs.
type interruptedStore struct {
	*racingStore
	at, calls atomic.Int64
	act       func()
}

func (s *interruptedStore) step() {
	if s.calls.Add(1) == s.at.Load() {
		s.act()
	}
}

func (s *interruptedStore) InsertEntry(ctx context.Context, entry *filer.Entry) error {
	s.step()
	return s.racingStore.InsertEntry(ctx, entry)
}

func (s *interruptedStore) UpdateEntry(ctx context.Context, entry *filer.Entry) error {
	s.step()
	return s.racingStore.UpdateEntry(ctx, entry)
}

func (s *interruptedStore) DeleteEntry(ctx context.Context, p util.FullPath) error {
	s.step()
	return s.racingStore.DeleteEntry(ctx, p)
}

func (s *interruptedStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	s.step()
	return s.racingStore.FindEntry(ctx, p)
}

func (s *interruptedStore) ListDirectoryEntries(ctx context.Context, dir util.FullPath, start string, includeStart bool, limit int64, each filer.ListEachEntryFunc) (string, error) {
	s.step()
	return s.racingStore.ListDirectoryEntries(ctx, dir, start, includeStart, limit, each)
}

func (s *interruptedStore) ListDirectoryPrefixedEntries(ctx context.Context, dir util.FullPath, start string, includeStart bool, limit int64, prefix string, each filer.ListEachEntryFunc) (string, error) {
	s.step()
	return s.racingStore.ListDirectoryPrefixedEntries(ctx, dir, start, includeStart, limit, prefix, each)
}

func (s *interruptedStore) CommitTransaction(ctx context.Context) error {
	s.step()
	return s.racingStore.CommitTransaction(ctx)
}

// filesBelow returns the files that are found by going down from dir.
func filesBelow(t *testing.T, fs *FilerServer, dir util.FullPath) (files []string) {
	t.Helper()
	entries, _, err := fs.filer.ListDirectoryEntries(context.Background(), dir, "", false, 1000, "", "", "")
	if err != nil {
		t.Fatalf("list %s: %v", dir, err)
	}
	for _, entry := range entries {
		if entry.IsDirectory() {
			files = append(files, filesBelow(t, fs, entry.FullPath)...)
		} else {
			files = append(files, string(entry.FullPath))
		}
	}
	return files
}

// Filers on one store each have their own path locks, so while one of them
// renames a folder, a mount can create a file in it through another one, at any
// moment. The rename goes on, and the file is found afterwards, under the new name
// or the old one. covered tells whether the store's transactions cover a rename.
func testCreateDuringARenameThroughAnotherFiler(t *testing.T, newStore func(*testing.T) filer.FilerStore, covered bool) {
	swapNotificationQueue(t, &captureQueue{})
	for at, came := int64(1), true; came; at++ {
		t.Run(fmt.Sprintf("before call %d", at), func(t *testing.T) {
			shared := newStore(t)
			h := newRacingFilers(t, shared)
			for _, file := range []util.FullPath{"/ckpt/old/a", "/ckpt/old/sub/b"} {
				if err := createOf(h.b, file, false)(); err != nil {
					t.Fatalf("create %s: %v", file, err)
				}
			}
			came = false
			store := &interruptedStore{racingStore: &racingStore{shared}, act: func() {
				came = true
				if err := createOf(h.b, "/ckpt/old/sub/late", true)(); err != nil {
					t.Errorf("create: %v", err)
				}
			}}
			h.a.filer.Store = filer.NewFilerStoreWrapper(store)
			txCtx, err := h.a.filer.BeginTransaction(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if covers := h.a.filer.TransactionCovers(txCtx, "/ckpt"); covers != covered {
				t.Fatalf("a transaction covers the rename: %v, want %v", covers, covered)
			}
			h.a.filer.RollbackTransaction(txCtx)
			store.at.Store(at)
			if err := h.a.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
				OldDirectory: "/ckpt", OldName: "old", NewDirectory: "/ckpt", NewName: "new",
			}, &renameTestStream{}); err != nil {
				t.Errorf("rename: %v", err)
			}
			want := []string{"/ckpt/new/a", "/ckpt/new/sub/b"}
			files := filesBelow(t, h.b, "/")
			if came {
				late := util.FullPath("/ckpt/new/sub/late")
				if slices.Contains(files, "/ckpt/old/sub/late") {
					late = "/ckpt/old/sub/late"
				}
				want = append(want, string(late))
			}
			if !slices.Equal(files, want) {
				t.Errorf("found %v, want %v", files, want)
			}
		})
	}
}

func TestCreateDuringARenameThroughAnotherFiler(t *testing.T) {
	t.Run("a store without transactions", func(t *testing.T) {
		testCreateDuringARenameThroughAnotherFiler(t, func(*testing.T) filer.FilerStore { return newRenameTestStore() }, false)
	})
	t.Run("a store that shows a transaction what others commit", func(t *testing.T) {
		testCreateDuringARenameThroughAnotherFiler(t, func(*testing.T) filer.FilerStore { return newTxnRenameStore() }, true)
	})
}

// Without transactions, a file that has moved can be written at its old name
// again before its folder goes. That one replaces it, and its chunk is deleted.
func TestFileWrittenAgainWhileItsFolderIsRenamed(t *testing.T) {
	swapNotificationQueue(t, &captureQueue{})
	store := newRenameTestStore()
	store.entries["/ckpt"] = newDirectoryEntry("/ckpt", 101)
	store.entries["/ckpt/old"] = newDirectoryEntry("/ckpt/old", 102)
	store.entries["/ckpt/old/a"] = fileEntryWithChunk("/ckpt/old/a", 103, "3,01637037d6")
	h := newRacingFilers(t, store)
	store.afterOp = func(op string, p util.FullPath) {
		if op != "delete" || p != "/ckpt/old/a" {
			return
		}
		store.afterOp = nil
		if err := store.InsertEntry(context.Background(), fileEntryWithChunk("/ckpt/old/a", 104, "4,02637037d6")); err != nil {
			t.Errorf("the other filer's write: %v", err)
		}
	}
	if err := h.a.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/ckpt", OldName: "old", NewDirectory: "/ckpt", NewName: "new",
	}, &renameTestStream{}); err != nil {
		t.Fatalf("rename: %v", err)
	}
	if store.afterOp != nil {
		t.Fatal("the file was not written again")
	}
	if a := store.entries["/ckpt/new/a"]; a == nil || !slices.Equal(chunkIds(a), []string{"4,02637037d6"}) {
		t.Errorf("/ckpt/new/a is %v, want the file written last", a)
	}
	if left := store.entries["/ckpt/old"]; left != nil {
		t.Errorf("%s is still there", left.FullPath)
	}
	if deleted := queuedDeletions(h.a.filer); !slices.Equal(deleted, []string{"3,01637037d6"}) {
		t.Errorf("deleted chunks: %v, want that of the file written first", deleted)
	}
}

// Without transactions, a folder that has moved can be made again for a file before
// the one above it goes. The file goes along, and followers are told that the empty
// folder is deleted, not all that they have below it. Where an S3 object took the
// name of the folder, the rename fails, and the object stays.
func TestFolderMadeAgainWhileTheOneAboveIsRenamed(t *testing.T) {
	for _, tc := range []struct {
		name, content string
		want          []string
	}{
		{"for a file", "", []string{"/ckpt/new/sub/b", "/ckpt/new/sub/late"}},
		{"as an object", "data", []string{"/ckpt/new/sub/b", "/ckpt/old/sub/late"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queue := &captureQueue{}
			swapNotificationQueue(t, queue)
			store := newRenameTestStore()
			for i, dir := range []string{"/ckpt", "/ckpt/old", "/ckpt/old/sub"} {
				store.entries[dir] = newDirectoryEntry(dir, uint64(101+i))
			}
			store.entries["/ckpt/old/sub/b"] = newFileEntry("/ckpt/old/sub/b", 110)
			h := newRacingFilers(t, store)
			store.afterOp = func(op string, p util.FullPath) {
				if op != "delete" || p != "/ckpt/old/sub" {
					return
				}
				store.afterOp = nil
				sub := newDirectoryEntry("/ckpt/old/sub", 111)
				sub.Content = []byte(tc.content)
				for _, entry := range []*filer.Entry{sub, newFileEntry("/ckpt/old/sub/late", 112)} {
					if err := store.InsertEntry(context.Background(), entry); err != nil {
						t.Errorf("the other filer's write of %s: %v", entry.FullPath, err)
					}
				}
			}
			err := h.a.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
				OldDirectory: "/ckpt", OldName: "old", NewDirectory: "/ckpt", NewName: "new",
			}, &renameTestStream{})
			if files := filesBelow(t, h.b, "/ckpt"); !slices.Equal(files, tc.want) {
				t.Errorf("found %v, want %v", files, tc.want)
			}
			if tc.content != "" {
				if sub := store.entries["/ckpt/old/sub"]; err == nil || sub == nil || string(sub.Content) != tc.content {
					t.Errorf("/ckpt/old/sub is %v (the rename: %v), want the object", sub, err)
				}
				return
			}
			if err != nil {
				t.Errorf("rename: %v", err)
			}
			if store.entries["/ckpt/old"] != nil || store.entries["/ckpt/old/sub"] != nil {
				t.Error("the old folders are still there")
			}
			told := 0
			for _, event := range queue.events {
				if event.key != "/ckpt/old/sub" || event.notification.GetNewEntry() != nil {
					continue
				}
				told++
				for _, mark := range []string{filer.ExtKeepRemoteObjectKey, filer.ExtEmptyFolderDeleteKey} {
					if event.notification.OldEntry.Extended[mark] == nil {
						t.Errorf("the event of the deleted folder has no %s", mark)
					}
				}
			}
			if told != 1 {
				t.Errorf("%d events say that the folder is deleted, want 1", told)
			}
		})
	}
}

// An expired S3 object stays stored while a transaction lists its folder. It does not
// bring the folder back once that is renamed, but a file behind it does.
func TestExpiredObjectDoesNotBringARenamedFolderBack(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprintf("another file comes: %v", late), func(t *testing.T) {
			swapNotificationQueue(t, &captureQueue{})
			store := newTxnRenameStore()
			store.entries["/ckpt/old"] = newDirectoryEntry("/ckpt/old", 101)
			expired := newFileEntry("/ckpt/old/expired", 102)
			expired.Crtime, expired.Mtime, expired.TtlSec = time.Unix(1700000000, 0), time.Unix(1700000000, 0), 60
			expired.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
			store.entries["/ckpt/old/expired"] = expired
			h := newRacingFilers(t, store)
			store.refuse = func(int) error {
				if !late {
					return nil
				}
				return store.renameTestStore.InsertEntry(context.Background(), newFileEntry("/ckpt/old/late", 103))
			}
			if _, err := h.a.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
				OldDirectory: "/ckpt", OldName: "old", NewDirectory: "/ckpt", NewName: "new",
			}); err != nil {
				t.Fatalf("rename: %v", err)
			}
			if there := raceTestHas(store.renameTestStore, "/ckpt/old"); there != late {
				t.Errorf("the old folder is there: %v, want %v", there, late)
			}
		})
	}
}
