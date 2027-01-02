package weed_server

import (
	"context"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// updatingStore is the shared store as one filer sees it. Like a SQL store it updates
// only what is there. Another filer acts right before its next update, or before its
// next lookup of a file.
type updatingStore struct {
	*racingStore
	act        func()
	beforeFind func()
}

func (s *updatingStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	if act := s.beforeFind; act != nil && p == "/ckpt/f" {
		s.beforeFind = nil
		act()
	}
	return s.racingStore.FindEntry(ctx, p)
}

func (s *updatingStore) UpdateEntry(ctx context.Context, entry *filer.Entry) error {
	if s.act != nil {
		act := s.act
		s.act = nil
		act()
	}
	if _, err := s.racingStore.FindEntry(ctx, entry.FullPath); err != nil {
		if filer.IsUpdateOnly(ctx) {
			return err
		}
		return nil
	}
	return s.racingStore.UpdateEntry(ctx, entry)
}

// takenOnceFoundStore is a shared store that stores every update and cannot tell that the
// entry is gone. Another filer acts right after the first lookup of the file.
type takenOnceFoundStore struct {
	*racingStore
	act func()
}

func (s *takenOnceFoundStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	entry, err := s.racingStore.FindEntry(ctx, p)
	if act := s.act; act != nil && p == "/ckpt/old/f" {
		s.act = nil
		act()
	}
	return entry, err
}

// A file is written over one that another filer renames or deletes at that moment,
// together with its folder. What is new is stored at the name, as by a create that
// comes later. What goes on with the old chunks is refused: they belong to the renamed
// file, which keeps them. A store that refuses conflicting commits reads the file once
// more in the transaction that writes it, and the other filer acts right before that. With
// a store that cannot tell that the file is gone, the read before the update does.
func TestOverwriteOfAFileThatAnotherFilerTakesAway(t *testing.T) {
	const first, second, covered = "3,01637037d6", "4,02637037d6", "5,03637037d6"
	swapNotificationQueue(t, &captureQueue{})
	ctx := context.Background()
	rename := func(h *racingFilers) error {
		_, err := h.a.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: "/ckpt", OldName: "old", NewDirectory: "/ckpt", NewName: "new"})
		return err
	}
	remove := func(h *racingFilers) error {
		_, err := h.a.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: "/ckpt", Name: "old", IsRecursive: true, IsDeleteData: true})
		return err
	}
	for _, take := range []struct {
		name    string
		by      func(h *racingFilers) error
		renames bool
		refuses bool // the store refuses conflicting commits
		silent  bool // the store cannot tell that the file is gone
	}{
		{"renamed", rename, true, false, false}, {"deleted", remove, false, false, false},
		{"renamed before the transaction", rename, true, true, false}, {"deleted before the transaction", remove, false, true, false},
		{"renamed once found", rename, true, false, true}, {"deleted once found", remove, false, false, true},
	} {
		for _, tc := range []struct {
			name      string
			chunks    []string
			appends   bool
			size      uint64
			mount     bool // does not ask for the folder
			checked   bool // under a condition that only the file as it was meets
			stored    bool
			errorCode filer_pb.FilerError
		}{
			{name: "all new", chunks: []string{second}, stored: true},
			{name: "all new, by a mount", chunks: []string{second}, mount: true, stored: true},
			{name: "all new over the old, by a mount", chunks: []string{first, second}, mount: true, stored: true},
			{name: "all new, and written twice", chunks: []string{covered, second}, stored: true},
			{name: "all new, for the file as it was", chunks: []string{second}, checked: true, errorCode: filer_pb.FilerError_PRECONDITION_FAILED},
			{name: "an append", chunks: []string{first, second}, appends: true, errorCode: filer_pb.FilerError_PRECONDITION_FAILED},
			{name: "a larger size", chunks: []string{first}, size: 100, errorCode: filer_pb.FilerError_PRECONDITION_FAILED},
			{name: "a change of attributes", chunks: []string{first}},
		} {
			t.Run(take.name+"/"+tc.name, func(t *testing.T) {
				store := newVersionedTxnStore()
				shared := store.renameTestStore
				var h *racingFilers
				if take.refuses {
					h = newRacingFilers(t, store)
				} else {
					h = newRacingFilers(t, shared)
				}
				act := func() {
					if err := take.by(h); err != nil {
						t.Errorf("the other filer: %v", err)
					}
				}
				write := func(chunks []string, skipParents bool, expected *filer_pb.Entry) *filer_pb.CreateEntryResponse {
					req := raceTestCreateRequest("/ckpt/old/f", skipParents)
					req.Entry.Attributes.Inode = 0
					for i, chunk := range chunks {
						req.Entry.Chunks = append(req.Entry.Chunks, raceChunk(chunk)...)
						if tc.appends {
							req.Entry.Chunks[i].Offset = int64(4 * i)
						}
					}
					if expected != nil {
						req.Entry.Attributes.FileSize = tc.size
						req.Entry.Chunks[0].ModifiedTsNs = expected.Chunks[0].ModifiedTsNs
						clause := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ETAG_NOT_MATCH, Etags: []string{"another"}}
						if tc.checked {
							clause = &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: expected}
						}
						if tc.checked || !take.refuses {
							req.Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{clause}}
						}
					}
					resp, err := h.b.CreateEntry(ctx, req)
					if err != nil {
						t.Fatalf("write %v: %v", chunks, err)
					}
					return resp
				}
				if resp := write([]string{first}, false, nil); resp.Error != "" {
					t.Fatal(resp.Error)
				}
				was, err := h.a.filer.FindEntry(ctx, "/ckpt/old/f")
				if err != nil {
					t.Fatal(err)
				}
				if take.refuses {
					meanwhile(store, "/ckpt/old/f", 1, act)
				} else if take.silent {
					h.b.filer.Store = filer.NewFilerStoreWrapper(&takenOnceFoundStore{racingStore: &racingStore{shared}, act: act})
				} else {
					h.b.filer.Store = filer.NewFilerStoreWrapper(&updatingStore{racingStore: &racingStore{shared}, act: act})
				}
				if resp := write(tc.chunks, tc.mount, was.ToProtoEntry()); resp.ErrorCode != tc.errorCode || tc.errorCode == 0 && resp.Error != "" {
					t.Errorf("the write is answered with %v %q, want %v", resp.ErrorCode, resp.Error, tc.errorCode)
				}

				requireNoOrphans(t, shared)
				written, err := h.a.filer.FindEntry(ctx, "/ckpt/old/f")
				if stored := err == nil && readsChunk(written, second); stored != tc.stored || !stored && err == nil {
					t.Errorf("/ckpt/old/f is %v (%v), stored: want %v", written, err, tc.stored)
				}
				h.drainDeletions()
				if slices.Contains(tc.chunks, covered) && !h.deleted[covered] {
					t.Error("the new chunk that another one covers stays")
				}
				if h.deleted[first] == take.renames {
					t.Errorf("the chunk of the file that was %s is deleted: %v", take.name, h.deleted[first])
				}
				if !take.renames {
					return
				}
				moved, err := h.a.filer.FindEntry(ctx, "/ckpt/new/f")
				if err != nil || !readsChunk(moved, first) {
					t.Fatalf("/ckpt/new/f is %v (%v), want the renamed file", moved, err)
				}
				if tc.stored && moved.Inode == written.Inode {
					t.Errorf("both files have the inode number %d", moved.Inode)
				}
			})
		}
	}
}

// The other filer renames the file, stores another one at the name, and renames that as
// well before the write is done. Each of them keeps its chunks.
func TestOverwriteOfAFileThatAnotherFilerTakesAwayTwice(t *testing.T) {
	const first, second, other = "3,01637037d6", "4,02637037d6", "5,03637037d6"
	swapNotificationQueue(t, &captureQueue{})
	ctx := context.Background()
	shared := newRenameTestStore()
	h := newRacingFilers(t, shared)
	write := func(fs *FilerServer, chunks ...string) {
		req := raceTestCreateRequest("/ckpt/f", false)
		for _, chunk := range chunks {
			req.Entry.Chunks = append(req.Entry.Chunks, raceChunk(chunk)...)
		}
		if resp, err := fs.CreateEntry(ctx, req); err != nil || resp.Error != "" {
			t.Errorf("write %v: %v %v", chunks, err, resp)
		}
	}
	rename := func(to string) {
		if _, err := h.a.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: "/ckpt", OldName: "f", NewDirectory: "/ckpt", NewName: to}); err != nil {
			t.Errorf("rename to %s: %v", to, err)
		}
	}
	write(h.b, first)
	store := &updatingStore{racingStore: &racingStore{shared}}
	store.act = func() {
		rename("g1")
		store.beforeFind = func() {
			write(h.a, other)
			store.act = func() { rename("g2") }
		}
	}
	h.b.filer.Store = filer.NewFilerStoreWrapper(store)
	write(h.b, first, second) // the second covers the first

	for name, chunk := range map[string]string{"f": second, "g1": first, "g2": other} {
		if entry, err := h.a.filer.FindEntry(ctx, util.NewFullPath("/ckpt", name)); err != nil || !readsChunk(entry, chunk) {
			t.Errorf("%s is %v (%v), want it with %s", name, entry, err, chunk)
		}
	}
	h.drainDeletions()
	if len(h.deleted) > 0 {
		t.Errorf("deleted: %v, want nothing", h.deleted)
	}
}

// The same with a file whose chunks are in a manifest: those that the write lists, or
// covers, belong to the renamed file all the same.
func TestOverwriteOfARenamedFileLeavesItWhatIsInItsManifest(t *testing.T) {
	const n = filer.SmallChunkManifestBatch + 10
	swapNotificationQueue(t, &captureQueue{})
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		chunks    []*filer_pb.FileChunk
		errorCode filer_pb.FilerError
	}{
		{"cut short", walChunks(1), filer_pb.FilerError_PRECONDITION_FAILED},
		{"written over", append(walChunks(n), &filer_pb.FileChunk{FileId: "3,ffff00005eed", Size: n * 10, ModifiedTsNs: n + 1}), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shared := newRenameTestStore()
			a := newRacingFilers(t, shared).a
			b, _ := newReuseManifestServer(t, shared)
			a.filer.MasterClient = b.filer.MasterClient
			write := func(entry *filer_pb.Entry) *filer_pb.CreateEntryResponse {
				resp, err := b.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: "/test", Entry: entry})
				if err != nil {
					t.Fatal(err)
				}
				return resp
			}
			if resp := write(walEntry(n)); resp.Error != "" {
				t.Fatal(resp.Error)
			}
			b.filer.Store = filer.NewFilerStoreWrapper(&updatingStore{racingStore: &racingStore{shared}, act: func() {
				if _, err := a.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: "/test", OldName: "wal.log", NewDirectory: "/test", NewName: "old.log"}); err != nil {
					t.Errorf("rename: %v", err)
				}
			}})
			entry := walEntry(n)
			entry.Chunks, entry.Attributes.FileSize = tc.chunks, filer.TotalSize(tc.chunks)
			if resp := write(entry); resp.ErrorCode != tc.errorCode || tc.errorCode == 0 && resp.Error != "" {
				t.Errorf("the write is answered with %v %q, want %v", resp.ErrorCode, resp.Error, tc.errorCode)
			}

			moved, err := a.filer.FindEntry(ctx, "/test/old.log")
			if err != nil || !filer.HasChunkManifest(moved.GetChunks()) {
				t.Fatalf("the renamed file is %v (%v), want one with a manifest", moved, err)
			}
			for _, fs := range []*FilerServer{a, b} {
				fs.filer.FileIdDeletionQueue.Consume(func(fileIds []string) {
					t.Errorf("%d chunks of the renamed file are deleted", len(fileIds))
				})
			}
		})
	}
}

// An object is put under If-Match, and another filer renames the one that matched right
// before the update: the name has no object then that could match.
func TestConditionalPutOfAnObjectThatAnotherFilerRenames(t *testing.T) {
	const first, second = "3,01637037d6", "4,02637037d6"
	swapNotificationQueue(t, &captureQueue{})
	ctx := context.Background()
	for _, tc := range []struct {
		name       string
		kind       filer_pb.WriteCondition_Kind
		onMutation bool
		errorCode  filer_pb.FilerError
	}{
		{"must exist", filer_pb.WriteCondition_IF_EXISTS, false, filer_pb.FilerError_PRECONDITION_FAILED},
		{"must exist for the put", filer_pb.WriteCondition_IF_EXISTS, true, filer_pb.FilerError_PRECONDITION_FAILED},
		{"holds without it", filer_pb.WriteCondition_IF_ETAG_NOT_MATCH, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shared := newRenameTestStore()
			h := newRacingFilers(t, shared)
			req := raceTestCreateRequest("/ckpt/f", false)
			req.Entry.Chunks = raceChunk(first)
			if resp, err := h.b.CreateEntry(ctx, req); err != nil || resp.Error != "" {
				t.Fatalf("create: %v %v", err, resp)
			}
			h.b.filer.Store = filer.NewFilerStoreWrapper(&updatingStore{racingStore: &racingStore{shared}, act: func() {
				if _, err := h.a.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: "/ckpt", OldName: "f", NewDirectory: "/ckpt", NewName: "g"}); err != nil {
					t.Errorf("rename: %v", err)
				}
			}})
			condition := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: tc.kind, Etags: []string{"another"}}}}
			put := raceTestCreateRequest("/ckpt/f", false)
			put.Entry.Chunks = raceChunk(second)
			mutation := &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Directory: "/ckpt", Entry: put.Entry}
			txn := &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/f", Mutations: []*filer_pb.ObjectMutation{mutation}}
			if tc.onMutation {
				mutation.Condition = condition
			} else {
				txn.Condition = condition
			}
			resp, err := h.b.ObjectTransaction(ctx, txn)
			if err != nil || resp.ErrorCode != tc.errorCode || tc.errorCode == 0 && resp.Error != "" {
				t.Errorf("the put is answered with %v %v, want %v", resp, err, tc.errorCode)
			}
			// the gateway takes a failed mutation for the condition of that one
			if tc.errorCode != 0 && (resp.FailedMutation != nil) != tc.onMutation {
				t.Errorf("failed mutation: %v", resp.FailedMutation)
			}
			if entry, err := h.a.filer.FindEntry(ctx, "/ckpt/f"); (err == nil) != (tc.errorCode == 0) {
				t.Errorf("/ckpt/f is %v (%v)", entry, err)
			}
			if moved, err := h.a.filer.FindEntry(ctx, "/ckpt/g"); err != nil || !readsChunk(moved, first) {
				t.Errorf("/ckpt/g is %v (%v), want the renamed object", moved, err)
			}
			h.drainDeletions()
			if h.deleted[first] {
				t.Error("the chunk of the renamed object is deleted")
			}
		})
	}
}
