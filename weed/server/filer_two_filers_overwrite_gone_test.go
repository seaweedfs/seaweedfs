package weed_server

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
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
		if !filer.UpsertsGone(ctx) {
			return nil
		}
		return s.racingStore.InsertEntry(ctx, entry)
	}
	return s.racingStore.UpdateEntry(ctx, entry)
}

// A file is written over one that another filer renames or deletes at that moment,
// by itself or with its folder. What was written is found at the name, and the chunk
// of the renamed file stays.
func TestOverwriteOfAFileThatAnotherFilerTakesAway(t *testing.T) {
	const first, second = "3,01637037d6", "4,02637037d6"
	swapNotificationQueue(t, &captureQueue{})
	rename := func(h *racingFilers, from, to string) error {
		_, err := h.a.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{OldDirectory: "/ckpt", OldName: from, NewDirectory: "/ckpt", NewName: to})
		return err
	}
	for _, tc := range []struct {
		name, moved string
		take        func(h *racingFilers) error
	}{
		{"its folder is renamed", "/ckpt/new/f", func(h *racingFilers) error { return rename(h, "old", "new") }},
		{"its folder is deleted", "", func(h *racingFilers) error {
			_, err := h.a.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/ckpt", Name: "old", IsRecursive: true, IsDeleteData: true})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shared := newRenameTestStore()
			h := newRacingFilers(t, shared)
			write := func(chunk string) {
				req := raceTestCreateRequest("/ckpt/old/f", false)
				req.Entry.Chunks = raceChunk(chunk)
				if resp, err := h.b.CreateEntry(context.Background(), req); err != nil || resp.GetError() != "" {
					t.Fatalf("write %s: %v %s", chunk, err, resp.GetError())
				}
			}
			write(first)
			h.b.filer.Store = filer.NewFilerStoreWrapper(&updatingStore{racingStore: &racingStore{shared}, act: func() {
				if err := tc.take(h); err != nil {
					t.Errorf("the other filer: %v", err)
				}
			}})
			write(second)

			requireNoOrphans(t, shared)
			if entry, err := h.a.filer.FindEntry(context.Background(), "/ckpt/old/f"); err != nil || !readsChunk(entry, second) {
				t.Errorf("/ckpt/old/f is %v (%v), want what was written", entry, err)
			}
			h.drainDeletions()
			if tc.moved == "" {
				if !h.deleted[first] {
					t.Error("the chunk of the deleted file stays")
				}
				return
			}
			if entry, err := h.a.filer.FindEntry(context.Background(), util.FullPath(tc.moved)); err != nil || !readsChunk(entry, first) {
				t.Errorf("%s is %v (%v), want the renamed file", tc.moved, entry, err)
			}
			if h.deleted[first] {
				t.Errorf("the chunk of %s is deleted", tc.moved)
			}
		})
	}
}
