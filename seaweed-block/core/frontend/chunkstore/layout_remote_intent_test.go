package chunkstore

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

func TestHolderMaintenanceResumesThePersistedDeleteIntent(t *testing.T) {
	for _, wrongClaim := range []bool{false, true} {
		t.Run(map[bool]string{false: "holder", true: "wrong claim"}[wrongClaim], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cat, ref, cost := largeIntentCatalog(t, 1024)
			me := cleanHolder
			if wrongClaim {
				me.ClaimID += "-old"
			}
			remote, err := NewLayoutRemote(cat, ref, me)
			if err != nil {
				t.Fatal(err)
			}
			called := false
			err = remote.Clean(ctx, func(ctx context.Context, _ layout.HolderID, _ string) error {
				called = true
				h, err := remote.ReadHead(ctx)
				if err == nil && h.List != nil {
					t.Error("fallback sweep started before the persisted intent finished")
				}
				return err
			})
			if wrongClaim {
				if !errors.Is(err, storage.ErrChunkLayerFenced) || called || len(cost.deletes) != 0 {
					t.Fatalf("wrong holder removed work: err=%v callback=%v deletes=%v", err, called, cost.deletes)
				}
				return
			}
			if err != nil || !called || len(cost.deletes) != 4 || cost.lists != 0 {
				t.Fatalf("intent continuation: err=%v callback=%v deletes=%v namespace lists=%d", err, called, cost.deletes, cost.lists)
			}
		})
	}
}

type blockedMaintenanceIntent struct {
	sessionStore
	entered chan struct{}
}

func (s blockedMaintenanceIntent) ReadListPage(ctx context.Context, _ layout.ListRef) ([]byte, bool, error) {
	close(s.entered)
	<-ctx.Done()
	return nil, false, ctx.Err()
}

func TestHolderMaintenanceIntentIsCancelledBeforeTheCutJoins(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cat, ref, cost := largeIntentCatalog(t, 1024)
	remote, err := NewLayoutRemote(cat, ref, cleanHolder)
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	remote.st = blockedMaintenanceIntent{sessionStore: remote.st, entered: entered}
	result := make(chan error, 1)
	go func() {
		result <- remote.Clean(ctx, func(context.Context, layout.HolderID, string) error {
			return errors.New("fallback must not run after cancellation")
		})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("intent did not enter its page read")
	}
	remote.mu.Lock()
	err = remote.stopCleaningLocked(ctx)
	remote.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("intent cancellation: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("maintenance did not join")
	}
	h, err := remote.ReadHead(ctx)
	if err != nil || h.List == nil || h.Activity.Kind != layout.ActIdle || len(cost.deletes) != 0 {
		t.Fatalf("cancelled work lost its continuation: head=%+v err=%v deletes=%v", h, err, cost.deletes)
	}
}

func TestMaintenanceIntentCursorAdvancesAcrossPages(t *testing.T) {
	cat, ref, cost := largeIntentCatalog(t, 1024) // a real two-page persisted intent
	remote, err := NewLayoutRemote(cat, ref, cleanHolder)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	pages := map[uint64]bool{}
	ctx := layout.WithMaintenanceProgress(context.Background(), func(p layout.MaintenancePosition) {
		mu.Lock()
		defer mu.Unlock()
		if p[0] != layout.MaintenanceIntent || p[1] == 0 {
			t.Errorf("intent lost finite cursor scope: %v", p)
		}
		pages[p[1]] = true
	})
	if err := remote.Clean(ctx, func(context.Context, layout.HolderID, string) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if !pages[1] || !pages[2] || len(pages) != 2 || len(cost.deletes) != 4 {
		t.Fatalf("intent progress pages=%v effects=%v", pages, cost.deletes)
	}
}
