package weed_server

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// lateWriteStore is the shared store as the filer that renames sees it. Another
// filer writes the file at path right before that one's call with the number at.
// If the store locks what a transaction reads and the transaction has read the
// file by then, the write waits for its end.
type lateWriteStore struct {
	*racingStore
	path             util.FullPath
	locks            bool
	write            func()
	at               int
	mu               sync.Mutex // a rename looks at several folders at once
	calls            int
	waiting, blocked bool
}

func (s *lateWriteStore) step() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.calls++; s.calls == s.at {
		s.waiting = true
	}
	if s.waiting && !s.blocked {
		s.waiting = false
		s.write()
	}
}

func (s *lateWriteStore) InsertEntry(ctx context.Context, entry *filer.Entry) error {
	s.step()
	return s.racingStore.InsertEntry(ctx, entry)
}

func (s *lateWriteStore) UpdateEntry(ctx context.Context, entry *filer.Entry) error {
	s.step()
	return s.racingStore.UpdateEntry(ctx, entry)
}

func (s *lateWriteStore) DeleteEntry(ctx context.Context, p util.FullPath) error {
	s.step()
	return s.racingStore.DeleteEntry(ctx, p)
}

func (s *lateWriteStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	s.step()
	s.mu.Lock()
	s.blocked = s.blocked || s.locks && p == s.path && filer.LockedRead(ctx)
	s.mu.Unlock()
	return s.racingStore.FindEntry(ctx, p)
}

func (s *lateWriteStore) ListDirectoryPrefixedEntries(ctx context.Context, dir util.FullPath, start string, includeStart bool, limit int64, prefix string, each filer.ListEachEntryFunc) (string, error) {
	s.step()
	return s.racingStore.ListDirectoryPrefixedEntries(ctx, dir, start, includeStart, limit, prefix, each)
}

func (s *lateWriteStore) CommitTransaction(ctx context.Context) error {
	s.step()
	err := s.racingStore.CommitTransaction(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.blocked = false; s.waiting {
		s.waiting = false
		s.write()
	}
	return err
}

// A folder, or the file itself, is renamed while another filer writes the file, at
// each moment once. What it wrote is there afterwards, under the new name or the old
// one.
func TestWriteDuringARenameThroughAnotherFiler(t *testing.T) {
	swapNotificationQueue(t, &captureQueue{})
	const first, second = "3,01637037d6", "4,02637037d6"
	for _, tc := range []struct {
		name               string
		newStore           func() filer.FilerStore
		locks              bool
		old, file, newFile string
		mayLose            int // moments between the read of the file and the delete of its old name
	}{
		{"a folder, on a store that locks what it reads", func() filer.FilerStore { return newTxnRenameStore() }, true, "old", "/ckpt/old/sub/f", "/ckpt/new/sub/f", 0},
		{"a file, on a store that locks what it reads", func() filer.FilerStore { return newTxnRenameStore() }, true, "old", "/ckpt/old", "/ckpt/new", 0},
		{"a folder, on a store without transactions", func() filer.FilerStore { return newRenameTestStore() }, false, "old", "/ckpt/old/sub/f", "/ckpt/new/sub/f", 2},
	} {
		lost := 0
		for at, written := 1, true; written; at++ {
			t.Run(fmt.Sprintf("%s/before call %d", tc.name, at), func(t *testing.T) {
				shared := tc.newStore()
				h := newRacingFilers(t, shared)
				write := func(chunk string, skipParents bool) {
					req := raceTestCreateRequest(util.FullPath(tc.file), skipParents)
					req.Entry.Chunks = raceChunk(chunk)
					if resp, err := h.b.CreateEntry(context.Background(), req); err != nil || resp.GetError() != "" {
						t.Errorf("write %s: %v %s", chunk, err, resp.GetError())
					}
				}
				write(first, false)
				written = false
				h.a.filer.Store = filer.NewFilerStoreWrapper(&lateWriteStore{
					racingStore: &racingStore{shared}, path: util.FullPath(tc.file), locks: tc.locks, at: at,
					write: func() { written = true; write(second, true) },
				})
				err := h.a.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
					OldDirectory: "/ckpt", OldName: tc.old, NewDirectory: "/ckpt", NewName: "new",
				}, &renameTestStream{})
				if err != nil && tc.locks {
					t.Errorf("rename: %v", err)
				}
				if !written {
					return
				}
				h.drainDeletions()
				found := false
				var dead []string
				for _, name := range []string{tc.newFile, tc.file} {
					entry, err := h.b.filer.FindEntry(context.Background(), util.FullPath(name))
					if err != nil {
						continue
					}
					found = found || readsChunk(entry, second)
					for _, chunk := range entry.GetChunks() {
						if h.deleted[chunk.GetFileIdString()] {
							dead = append(dead, name)
						}
					}
				}
				if found && len(dead) == 0 {
					return
				}
				if lost++; lost > tc.mayLose {
					t.Errorf("what the other filer wrote is there: %v; files without their chunk: %v", found, dead)
				}
			})
		}
	}
}
