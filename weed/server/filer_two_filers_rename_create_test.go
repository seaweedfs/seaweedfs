package weed_server

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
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
