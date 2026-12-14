package chunkstore

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// Both consumers finish effects against the same cursor before either can
// publish. The second CAS is delivered only after the first has persisted.
type twoIntentConsumers struct {
	Filer
	mu                                    sync.Mutex
	calls, refused                        int
	firstReady, secondReady, firstWritten chan struct{}
}

func (f *twoIntentConsumers) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if e.Name != layout.HeadName {
		return f.Filer.UpdateEntry(ctx, dir, e, expected)
	}
	f.mu.Lock()
	f.calls++
	call := f.calls
	f.mu.Unlock()
	if call == 1 {
		close(f.firstReady)
		defer close(f.firstWritten)
		select {
		case <-f.secondReady:
		case <-ctx.Done():
			return ctx.Err()
		}
	} else if call == 2 {
		close(f.secondReady)
		select {
		case <-f.firstWritten:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	err := f.Filer.UpdateEntry(ctx, dir, e, expected)
	if errors.Is(err, ErrPrecondition) {
		f.mu.Lock()
		f.refused++
		f.mu.Unlock()
	}
	return err
}

func TestCatalogTwoIntentConsumersSettleARefusedCursorCAS(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	c, v, cost := largeIntentCatalog(t, 1024)
	f := &twoIntentConsumers{Filer: c.f, firstReady: make(chan struct{}), secondReady: make(chan struct{}), firstWritten: make(chan struct{})}
	type result struct {
		pending bool
		err     error
	}
	results := make(chan result, 2)
	for i := range 2 {
		consumer, err := NewBCatalog(f, c.b, c.base)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			pending, err := consumer.CleanSnapshotDeletePage(ctx, v)
			results <- result{pending, err}
		}()
		if i == 0 {
			// Deliver the second consumer after the first's effects, while its
			// cursor update is held. This exercises a duplicate application
			// followed by a real refused CAS, without a Mark conflict first.
			select {
			case <-f.firstReady:
			case <-ctx.Done():
				t.Fatal("first consumer never reached its cursor CAS")
			}
		}
	}
	for range 2 {
		select {
		case r := <-results:
			if r.err != nil || !r.pending {
				t.Errorf("same-page cursor settlement: pending=%v err=%v", r.pending, r.err)
			}
		case <-ctx.Done():
			t.Fatal("two consumers did not finish within the control deadline")
		}
	}
	// The losing CAS really reached the conditional store and was refused.
	// Its prior effects cannot authorize skipping the still-unread tail.
	if f.calls != 2 || f.refused != 1 || cost.headWrites != 1 || len(cost.deletes) != 3 {
		t.Fatalf("contended first page: attempts=%d refused=%d writes=%d deletes=%v", f.calls, f.refused, cost.headWrites, cost.deletes)
	}
	restarted, err := NewBCatalog(f, c.b, c.base)
	if err != nil {
		t.Fatal(err)
	}
	if pending, err := restarted.CleanSnapshotDeletePage(ctx, v); err != nil || pending {
		t.Fatalf("unread tail lost after refused CAS: pending=%v err=%v", pending, err)
	}
	if cost.lists != 0 || cost.headWrites != 2 || len(cost.deletes) != 4 {
		t.Fatalf("completion changed outcome: lists=%d writes=%d deletes=%v", cost.lists, cost.headWrites, cost.deletes)
	}
	for object, count := range cost.deletes {
		if count != 1 {
			t.Errorf("effect changed outcome twice: object=%s count=%d", object, count)
		}
	}
}
