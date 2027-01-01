package weed_server

import (
	"context"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// updatingStore is the shared store as one filer sees it. Like a SQL store it updates
// only what is there, and another filer acts right before its first update.
type updatingStore struct {
	*racingStore
	act func()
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

// A file is written over one that another filer renames or deletes at that moment,
// together with its folder. What is new is stored at the name, as by a create that
// comes later. What goes on with the old chunks is refused: they belong to the renamed
// file, which keeps them.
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
	}{{"renamed", rename, true}, {"deleted", remove, false}} {
		for _, tc := range []struct {
			name      string
			chunks    []string
			appends   bool
			size      uint64
			mount     bool // does not ask for the folder
			stored    bool
			errorCode filer_pb.FilerError
		}{
			{name: "all new", chunks: []string{second}, stored: true},
			{name: "all new, by a mount", chunks: []string{second}, mount: true, stored: true},
			{name: "all new over the old, by a mount", chunks: []string{first, second}, mount: true, stored: true},
			{name: "all new, and written twice", chunks: []string{covered, second}, stored: true},
			{name: "an append", chunks: []string{first, second}, appends: true, errorCode: filer_pb.FilerError_PRECONDITION_FAILED},
			{name: "a larger size", chunks: []string{first}, size: 100, errorCode: filer_pb.FilerError_PRECONDITION_FAILED},
			{name: "a change of attributes", chunks: []string{first}},
		} {
			t.Run(take.name+"/"+tc.name, func(t *testing.T) {
				shared := newRenameTestStore()
				h := newRacingFilers(t, shared)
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
						req.Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: expected}}}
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
				h.b.filer.Store = filer.NewFilerStoreWrapper(&updatingStore{racingStore: &racingStore{shared}, act: func() {
					if err := take.by(h); err != nil {
						t.Errorf("the other filer: %v", err)
					}
				}})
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
