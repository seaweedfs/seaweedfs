package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type timedBatchFiler struct {
	Filer
	mu              sync.Mutex
	id              layout.VolumeID
	start           time.Time
	maxHold         time.Duration
	deletes         int
	tagDelay        time.Duration
	preparationHeld bool
	tagSeen         map[string]bool
}

func (f *timedBatchFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if f.tagDelay > 0 && strings.Contains(dir, "/pool/") {
		f.mu.Lock()
		if f.tagSeen == nil {
			f.tagSeen = map[string]bool{}
		}
		key := dir + "/" + name
		delay := !f.tagSeen[key]
		f.tagSeen[key] = true
		if delay {
			f.preparationHeld = f.preparationHeld || !f.start.IsZero()
		}
		f.mu.Unlock()
		if delay {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(f.tagDelay):
			}
		}
	}
	return f.Filer.LookupEntry(ctx, dir, name)
}

func TestMaintenanceSlowPreparationDoesNotHoldSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cat, ref, _, _ := cleanFixture(t)
		observed := &timedBatchFiler{Filer: cat.f, id: ref.ID, tagDelay: 6 * time.Second}
		cat.f = observed
		started := time.Now()
		if _, _, err := cleanVia(ctx, cat, ref, cleanHolder); err != nil {
			t.Fatal(err)
		}
		if observed.preparationHeld || time.Since(started) < 12*time.Second || observed.maxHold > 5*time.Second || observed.deletes != 2 {
			t.Fatalf("elapsed=%v held during preparation=%v max hold=%v removed=%d", time.Since(started), observed.preparationHeld, observed.maxHold, observed.deletes)
		}
	})
}

type missingBatchPreparationFiler struct {
	Filer
	id     layout.VolumeID
	closed bool
}

func (f *missingBatchPreparationFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if err := f.Filer.UpdateEntry(ctx, dir, e, expected); err != nil {
		return err
	}
	if e.Name == layout.HeadName {
		h, err := DecodeLayoutHeadEntry(e, f.id)
		if err != nil {
			return err
		}
		if h.Activity.Kind == layout.ActIdle {
			f.closed = true
		}
	}
	return nil
}

func (f *missingBatchPreparationFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if name == layout.HeadName && f.closed {
		return nil, ErrNotFound
	}
	return f.Filer.LookupEntry(ctx, dir, name)
}

func TestMaintenanceBatchPreparationAbsentHeadRefuses(t *testing.T) {
	ctx := context.Background()
	cat, ref, st, orphans := cleanFixture(t)
	cat.f = &missingBatchPreparationFiler{Filer: cat.f, id: ref.ID}
	if _, _, err := cleanVia(ctx, cat, ref, cleanHolder); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatalf("missing HEAD accepted for preparation: %v", err)
	}
	for _, n := range orphans {
		if !present(t, st, n) {
			t.Fatal("absent HEAD permitted candidate removal")
		}
	}
}

type preparationRaceFiler struct {
	Filer
	id                layout.VolumeID
	cleanSeen, closed bool
	reads             int
	armed             atomic.Bool
	beforeBegin       func()
}

func (f *preparationRaceFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if err := f.Filer.UpdateEntry(ctx, dir, e, expected); err != nil {
		return err
	}
	if e.Name == layout.HeadName {
		h, err := DecodeLayoutHeadEntry(e, f.id)
		if err != nil {
			return err
		}
		if h.Activity.Kind == layout.ActClean {
			f.cleanSeen = true
		}
		if h.Activity.Kind == layout.ActIdle && f.cleanSeen {
			f.closed = true
		}
	}
	return nil
}

func (f *preparationRaceFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if strings.Contains(dir, "/pool/") && strings.HasPrefix(name, "4-") {
		f.armed.Store(true)
	}
	if name == layout.HeadName && f.closed && f.armed.Load() {
		f.reads++
		// Candidate4 arms this at its tag read. Publish after preparation's
		// authoritative read, just before Begin observes the new generation.
		if f.reads == 2 && f.beforeBegin != nil {
			publish := f.beforeBegin
			f.beforeBegin = nil
			publish()
		}
	}
	return f.Filer.LookupEntry(ctx, dir, name)
}

func TestMaintenanceBatchRefusesPublicationAfterPreparation(t *testing.T) {
	ctx := context.Background()
	cat, ref, st, orphans := cleanFixture(t)
	data := bytes.Repeat([]byte{4}, 4096)
	needed := layout.NameChunk(4, data)
	if err := layout.EnsureObject(ctx, st, needed.Path(), data, "ended"); err != nil {
		t.Fatal(err)
	}
	published := false
	f := &preparationRaceFiler{Filer: cat.f, id: ref.ID}
	f.beforeBegin = func() {
		live := layout.NameChunk(1, bytes.Repeat([]byte{7}, 4096))
		prev := map[uint64]layout.Ref{1: {Owner: ref.Name, OwnerID: ref.ID, Chunk: live}}
		next := map[uint64]layout.Ref{1: prev[1], 4: {Owner: ref.Name, OwnerID: ref.ID, Chunk: needed}}
		commitImage(t, st, ref.Name, "after-preparation", prev, next, map[uint64][]byte{4: data}, 2, "later")
		published = true
	}
	cat.f = f
	if _, _, err := cleanVia(ctx, cat, ref, cleanHolder); !errors.Is(err, layout.ErrPrecondition) {
		t.Fatalf("stale preparation was not refused: %v", err)
	}
	if !published || !present(t, st, needed) {
		t.Fatal("missed publication or removed its candidate")
	}
	for _, n := range orphans {
		if !present(t, st, n) {
			t.Fatalf("stale prepared batch applied effects before refusing: %s", n)
		}
	}
	h, _, err := st.ReadHead(ctx)
	if err != nil || h.Activity.Kind != layout.ActIdle {
		t.Fatalf("refusal left activity: %+v %v", h.Activity, err)
	}
	if _, _, err := cleanVia(ctx, cat, ref, cleanHolder); err != nil {
		t.Fatalf("fresh pass: %v", err)
	}
	if !present(t, st, needed) {
		t.Fatal("fresh pass removed the re-referenced candidate")
	}
}

func (f *timedBatchFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.Filer.UpdateEntry(ctx, dir, e, expected); err != nil {
		return err
	}
	if e.Name == layout.HeadName {
		h, err := DecodeLayoutHeadEntry(e, f.id)
		if err != nil {
			return err
		}
		if h.Activity.Kind == layout.ActClean && f.start.IsZero() {
			f.start = time.Now()
		}
		if h.Activity.Kind != layout.ActClean && !f.start.IsZero() {
			f.maxHold = max(f.maxHold, time.Since(f.start))
			f.start = time.Time{}
		}
	}
	return nil
}

func (f *timedBatchFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	if strings.Contains(dir, "/pool/") {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	if err := f.Filer.DeleteEntry(ctx, dir, name, expected); err != nil {
		return err
	}
	if strings.Contains(dir, "/pool/") {
		f.mu.Lock()
		f.deletes++
		f.mu.Unlock()
	}
	return nil
}

// passCursor is what a cleaning pass left of the refusal history.
type passCursor struct {
	refusals uint8
	stuck    cleanPosition
}

func passCursorOf(cat *BCatalog, v VolumeRef) passCursor {
	cur := cat.cleaningCursor(v)
	return passCursor{refusals: cur.refusals, stuck: cur.stuck}
}

// refusedPass reports whether a cleaning pass that ended with err was a
// batch refused by a publication, which the next pass retries: the refusal
// alone, counted by this pass.
func refusedPass(err error, before, after passCursor) bool {
	if !onlyRefusal(err) {
		return false
	}
	// Each refusal is counted. Progress past the stuck page resets the count,
	// so a pass may also end with a first refusal further on.
	return after.refusals == before.refusals+1 ||
		after.refusals == 1 && before.stuck.before(after.stuck)
}

// onlyRefusal reports whether every cause err carries is the refusal itself.
func onlyRefusal(err error) bool {
	if err == layout.ErrPrecondition {
		return true
	}
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok || len(joined.Unwrap()) == 0 {
		return false
	}
	for _, e := range joined.Unwrap() {
		if !onlyRefusal(e) {
			return false
		}
	}
	return true
}

func TestRefusedPassIsOnlyACountedRefusal(t *testing.T) {
	closeErr := errors.New("clean-end: filer unavailable")
	at := func(refusals uint8, after string) passCursor {
		return passCursor{refusals: refusals, stuck: cleanPosition{phase: 2, after: after}}
	}
	for _, tc := range []struct {
		name          string
		err           error
		before, after passCursor
		want          bool
	}{
		{"refusal counted by this pass", layout.ErrPrecondition, passCursor{}, at(1, "b"), true},
		{"joined refusal counted by this pass", errors.Join(layout.ErrPrecondition, nil), at(1, "b"), at(2, "b"), true},
		{"progress past the stuck page, then a refusal further on", layout.ErrPrecondition, at(1, "b"), at(1, "d"), true},
		{"refusal whose close failed", errors.Join(layout.ErrPrecondition, closeErr), at(1, "b"), at(2, "b"), false},
		{"refusal not counted by this pass", layout.ErrPrecondition, at(1, "b"), at(1, "b"), false},
		{"close error alone", closeErr, at(1, "b"), at(2, "b"), false},
		{"refusal wrapped with another cause", fmt.Errorf("%w: %w", layout.ErrPrecondition, closeErr), passCursor{}, at(1, "b"), false},
	} {
		if got := refusedPass(tc.err, tc.before, tc.after); got != tc.want {
			t.Errorf("%s: refusedPass(%v, %+v, %+v) = %v, want %v", tc.name, tc.err, tc.before, tc.after, got, tc.want)
		}
	}
}

// intentBeforeBeginFiler lands a snapshot delete in the window between a pool
// batch's HEAD read and its begin: the read returns first, so the batch is
// prepared at the old generation and its begin finds the new one.
type intentBeforeBeginFiler struct {
	*timedBatchFiler
	armed atomic.Bool
	fired bool
	land  func() error
	err   error
}

func (f *intentBeforeBeginFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if !f.fired && strings.Contains(dir, "/pool/") && strings.HasPrefix(name, "4-") {
		f.armed.Store(true)
	}
	if name != layout.HeadName || !f.armed.Load() {
		return f.timedBatchFiler.LookupEntry(ctx, dir, name)
	}
	// Candidate 4's tag read arms this; the next HEAD read is the batch's.
	f.armed.Store(false)
	e, err := f.timedBatchFiler.LookupEntry(ctx, dir, name)
	if err != nil {
		return nil, err
	}
	f.fired = true
	f.err = f.land()
	return e, nil
}

func TestMaintenanceFiveSecondBatchLetsSnapshotDeleteFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) { fiveSecondBatchSnapshotDelete(t, false) })
}

// A delete that lands between a batch's HEAD read and its begin refuses that
// batch, and with it the pass; the next pass finishes the cleaning.
func TestMaintenanceDeleteBeforeBatchBeginRefusesOnlyThatPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) { fiveSecondBatchSnapshotDelete(t, true) })
}

func fiveSecondBatchSnapshotDelete(t *testing.T, beforeBegin bool) {
	{
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		cat, ref, st, _ := cleanFixture(t)
		// Existing orphan 2 plus 998 new candidates in shard0, and the existing
		// shard1 orphan: exactly 1000 slow removals; the live chunk stays intact.
		for i := uint64(4); i < 1002; i++ {
			data := bytes.Repeat([]byte{byte(i)}, 4096)
			n := layout.NameChunk(i, data)
			if err := layout.EnsureObject(ctx, st, n.Path(), data, "ended"); err != nil {
				t.Fatal(err)
			}
		}
		h, _, _ := st.ReadHead(ctx)
		h.Version = layout.HeadVersion1
		snap := h.Snapshots["s"]
		snap.Gen = h.Gen + 1
		h.Snapshots["s"] = snap
		if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
			t.Fatal(err)
		}
		op, err := st.AdmitSnapshotDeleteOperation(ctx, "concurrent-delete", "s", SnapshotDeleteTarget(st, "s", 0))
		if err != nil {
			t.Fatal(err)
		}
		observed := &timedBatchFiler{Filer: cat.f, id: ref.ID}
		cat.f = observed
		var hook *intentBeforeBeginFiler
		if beforeBegin {
			admitted := op
			hook = &intentBeforeBeginFiler{timedBatchFiler: observed, land: func() error {
				_, err := cat.RunSnapshotDeleteOperation(ctx, ref, admitted, nil)
				return err
			}}
			cat.f = hook
		}
		deleteDone := make(chan error, 1)
		deleteCtx, deleteCancel := context.WithTimeout(ctx, 30*time.Second)
		defer deleteCancel()
		started := time.Now()
		var deletedAt time.Time
		go func() {
			// Ensure the first request meets the open slow batch.
			time.Sleep(time.Second)
			for {
				answer, err := cat.RunSnapshotDeleteOperation(deleteCtx, ref, op, nil)
				if err == nil && answer.State == "succeeded" {
					deletedAt = time.Now()
					deleteDone <- nil
					return
				}
				if err != nil && !errors.Is(err, layout.ErrBusy) && !errors.Is(err, layout.ErrPrecondition) {
					deleteDone <- err
					return
				}
				select {
				case <-deleteCtx.Done():
					deleteDone <- deleteCtx.Err()
					return
				case <-time.After(100 * time.Millisecond):
				}
				op, err = st.ReadSnapshotOperationHandle(deleteCtx, op.ID, op.Verb, op.Instance, op.Sequence)
				if err != nil {
					deleteDone <- err
					return
				}
			}
		}()
		// A publication between a batch's HEAD read and its begin refuses that
		// batch with no effect and ends the pass; the next pass retries. Three
		// refused passes then a held one bound it, so a fifth pass is a failure.
		var res CleanResult
		for pass := 1; ; pass++ {
			before := passCursorOf(cat, ref)
			got, _, err := cleanVia(ctx, cat, ref, cleanHolder)
			res.Removed += got.Removed
			res.Roots += got.Roots
			res.Segments += got.Segments
			res.Lists += got.Lists
			if err == nil {
				break
			}
			if after := passCursorOf(cat, ref); !refusedPass(err, before, after) || pass == 4 {
				t.Fatalf("pass %d: %v (cursor %+v -> %+v)", pass, err, before, after)
			}
		}
		if hook != nil && (!hook.fired || hook.err != nil) {
			t.Fatalf("delete before the batch's begin: fired=%v err=%v", hook.fired, hook.err)
		}
		if err := <-deleteDone; err != nil {
			t.Fatalf("concurrent snapshot delete: %v; max session hold=%v", err, observed.maxHold)
		}
		t.Logf("max session hold=%v; concurrent delete completed at=%v; slow removals=%d", observed.maxHold, deletedAt.Sub(started), observed.deletes)
		if observed.maxHold > 5050*time.Millisecond || deletedAt.Sub(started) >= 30*time.Second || observed.deletes != 1000 || res.Removed-res.Roots-res.Segments-res.Lists != 1000 {
			// CleanResult has aggregate removals; all seeded slow deletions must
			// finish even when a timer cuts a short final page into more batches.
			// A rerun pass may also retire the delete's consumed intent list.
			t.Fatalf("hold=%v delete at=%v slow removals=%d result=%+v", observed.maxHold, deletedAt.Sub(started), observed.deletes, res)
		}
		live := layout.NameChunk(1, bytes.Repeat([]byte{7}, 4096))
		if !present(t, st, live) {
			t.Fatal("live chunk removed")
		}
	}
}

// An adversarial publisher wins every optimistic pool-page preparation, across
// separate passes. Successful metadata pages before it must not erase that
// same-page starvation history.
type repeatedPreparationFiler struct {
	*timedBatchFiler
	armed                   atomic.Bool
	idleReads, publications int
	attackRevisits          bool
	publish                 func()
}

func (f *repeatedPreparationFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	f.mu.Lock()
	blocked := f.deletes == 0
	f.mu.Unlock()
	if blocked && (strings.Contains(dir, "/pool/") && strings.HasPrefix(name, "4-") || f.attackRevisits && strings.HasSuffix(dir, "/"+layout.RootDir)) {
		f.mu.Lock()
		outside := f.start.IsZero()
		f.mu.Unlock()
		if outside {
			f.armed.Store(true)
		}
	}
	if name == layout.HeadName && f.armed.Load() {
		e, err := f.Filer.LookupEntry(ctx, dir, name)
		if err != nil {
			return nil, err
		}
		h, err := DecodeLayoutHeadEntry(e, f.id)
		if err != nil {
			return nil, err
		}
		if h.Activity.Kind == layout.ActIdle {
			f.idleReads++
			if f.idleReads == 2 {
				f.armed.Store(false)
				f.publications++
				f.publish()
			}
		}
	}
	return f.timedBatchFiler.LookupEntry(ctx, dir, name)
}

func TestMaintenanceRepeatedPreparationPublicationFallsBackAfterThreeRefusals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cat, ref, st, orphans := cleanFixture(t)
		data := bytes.Repeat([]byte{4}, 4096)
		needed := layout.NameChunk(4, data)
		if err := layout.EnsureObject(ctx, st, needed.Path(), data, "ended"); err != nil {
			t.Fatal(err)
		}
		f := &repeatedPreparationFiler{timedBatchFiler: &timedBatchFiler{Filer: cat.f, id: ref.ID}}
		live := layout.NameChunk(1, bytes.Repeat([]byte{7}, 4096))
		image := map[uint64]layout.Ref{1: {Owner: ref.Name, OwnerID: ref.ID, Chunk: live}}
		f.publish = func() {
			next := map[uint64]layout.Ref{1: image[1], 4: {Owner: ref.Name, OwnerID: ref.ID, Chunk: needed}}
			commitImage(t, st, ref.Name, "repeated-preparation", image, next, map[uint64][]byte{4: data}, uint64(f.publications+1), fmt.Sprintf("later-%d", f.publications))
			image = next
		}
		cat.f = f
		for attempt := 1; attempt <= 4; attempt++ {
			f.attackRevisits = attempt == 2 || attempt == 4
			f.armed.Store(false)
			f.idleReads = 0
			// Delay each preparation, including the fourth, to measure it in hold time.
			f.tagSeen = nil
			f.tagDelay = 2 * time.Second
			_, _, err := cleanVia(ctx, cat, ref, cleanHolder)
			if attempt <= 3 {
				cur := cat.cleaningCursor(ref)
				if cur.refusals != uint8(attempt) || cur.stuck.phase != 2 {
					t.Fatalf("attempt %d lost furthest pool history across revisit: count=%d stuck=%+v", attempt, cur.refusals, cur.stuck)
				}
				if !errors.Is(err, layout.ErrPrecondition) || f.deletes != 0 {
					t.Fatalf("attempt %d: want zero-effect preparation refusal, deletes=%d err=%v", attempt, f.deletes, err)
				}
			} else if err != nil {
				t.Fatalf("fourth preparation starved instead of falling back: publications=%d err=%v", f.publications, err)
			}
		}
		if f.publications != 3 || f.deletes != len(orphans) || !f.preparationHeld || f.maxHold > 5*time.Second+50*time.Millisecond || f.maxHold < 2*time.Second {
			t.Fatalf("fallback witness: publications=%d deletes=%d preparationHeld=%v maxHold=%v", f.publications, f.deletes, f.preparationHeld, f.maxHold)
		}
		if !present(t, st, needed) {
			t.Fatal("fallback removed the re-referenced candidate")
		}
		for _, n := range orphans {
			if present(t, st, n) {
				t.Fatalf("fallback left orphan %s", n)
			}
		}
		t.Logf("refusals=3 publications=%d preparation included in max hold=%v deletes=%d", f.publications, f.maxHold, f.deletes)
	})
}

func TestMaintenanceFallbackPreparationSharesSessionCap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cat, ref, st, orphans := cleanFixture(t)
		cur := cat.cleaningCursor(ref)
		cur.refusals, cur.stuck = 3, cleanPosition{phase: 2}
		observed := &timedBatchFiler{Filer: cat.f, id: ref.ID, tagDelay: 6 * time.Second}
		cat.f = observed
		_, _, err := cleanVia(ctx, cat, ref, cleanHolder)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("over-budget preparation must stop before effects: %v", err)
		}
		if observed.deletes != 0 || !observed.preparationHeld || observed.maxHold > 5*time.Second+50*time.Millisecond || cur.refusals != 3 {
			t.Fatalf("preparation escaped session cap: hold=%v deletes=%d held=%v refusals=%d", observed.maxHold, observed.deletes, observed.preparationHeld, cur.refusals)
		}
		h, _, err := st.ReadHead(ctx)
		if err != nil || h.Activity.Kind != layout.ActIdle {
			t.Fatalf("expired preparation left activity: %+v err=%v", h.Activity, err)
		}
		for _, n := range orphans {
			if !present(t, st, n) {
				t.Fatalf("expired preparation removed candidate: %s", n)
			}
		}
		t.Logf("fallback read preparation stopped at session cap=%v; no effects", observed.maxHold)
	})
}
