package chunkstore

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// Observe successful durable HEAD closes, not the end of an in-memory callback.
// One candidate per page makes consecutive removals distinct bounded batches.
type batchReleaseFiler struct {
	Filer
	id                            layout.VolumeID
	idleWrites, lastIdle, deletes int
	between                       func()
}

func (f *batchReleaseFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if err := f.Filer.UpdateEntry(ctx, dir, e, expected); err != nil {
		return err
	}
	if e.Name == layout.HeadName {
		h, err := DecodeLayoutHeadEntry(e, f.id)
		if err != nil {
			return err
		}
		if h.Activity.Kind == layout.ActIdle {
			f.idleWrites++
			if f.deletes > 0 && f.between != nil {
				between := f.between
				f.between = nil
				between()
			}
		}
	}
	return nil
}

func TestMaintenanceBatchDropsReachabilityAfterPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		oldPage := cleanPage
		cleanPage = 1
		defer func() { cleanPage = oldPage }()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		cat, ref, st, orphans := cleanFixture(t)
		// Candidate 4 sorts after the first orphan (2), in the SAME shard whose
		// reachability was cached by the first candidate's removal.
		data := bytes.Repeat([]byte{4}, 4096)
		reused := layout.NameChunk(4, data)
		if err := layout.EnsureObject(ctx, st, reused.Path(), data, "ended"); err != nil {
			t.Fatal(err)
		}
		published := false
		observed := &batchReleaseFiler{Filer: cat.f, id: ref.ID}
		observed.between = func() {
			live := layout.NameChunk(1, bytes.Repeat([]byte{7}, 4096))
			prev := map[uint64]layout.Ref{1: {Owner: ref.Name, OwnerID: ref.ID, Chunk: live}}
			next := map[uint64]layout.Ref{1: prev[1], 4: {Owner: ref.Name, OwnerID: ref.ID, Chunk: reused}}
			// EnsureObject adopts the existing candidate into this publication's
			// session; its bytes were already present before cache construction.
			commitImage(t, st, ref.Name, "between-batches", prev, next, map[uint64][]byte{4: data}, 2, "new-snapshot")
			published = true
		}
		cat.f = observed
		if _, _, err := cleanVia(ctx, cat, ref, cleanHolder); err != nil {
			t.Fatalf("sweep across publication: %v", err)
		}
		if !published || !present(t, st, reused) {
			t.Fatal("publication between batches was missed or its re-referenced candidate was removed")
		}
		for _, n := range orphans {
			if present(t, st, n) {
				t.Fatalf("unreferenced candidate remains: %s", n)
			}
		}
	})
}

type unknownBatchCloseStore struct {
	layout.HeadStore
	apply  bool
	absent bool
	calls  int
}

func (s *unknownBatchCloseStore) ReadHead(ctx context.Context) (layout.Head, bool, error) {
	if s.absent && s.calls > 0 {
		return layout.Head{}, false, nil
	}
	return s.HeadStore.ReadHead(ctx)
}

func (s *unknownBatchCloseStore) UpdateHead(ctx context.Context, gen uint64, next layout.Head, cause layout.HeadWriteCause) error {
	s.calls++
	if s.calls == 1 {
		if s.apply {
			if err := s.HeadStore.UpdateHead(ctx, gen, next, cause); err != nil {
				return err
			}
		}
		return context.DeadlineExceeded
	}
	return s.HeadStore.UpdateHead(ctx, gen, next, cause)
}

func TestMaintenanceBatchSettlesUnknownCloseBeforeReentry(t *testing.T) {
	for _, applied := range []bool{false, true} {
		t.Run(fmt.Sprintf("applied=%v", applied), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				_, _, st, _ := cleanFixture(t)
				if _, err := layout.RunBeginClean(ctx, st, cleanHolder, "this-pass"); err != nil {
					t.Fatal(err)
				}
				unknown := &unknownBatchCloseStore{HeadStore: st, apply: applied}
				if _, err := endCleanBatch(ctx, unknown, cleanHolder, "this-pass"); err != nil {
					t.Fatal(err)
				}
				want := 2
				if applied {
					want = 1
				}
				if unknown.calls != want {
					t.Fatalf("close writes=%d; want %d", unknown.calls, want)
				}
				if _, err := layout.RunBeginClean(ctx, st, cleanHolder, "this-pass"); err != nil {
					t.Fatalf("re-entry after settled close: %v", err)
				}
			})
		})
	}
	t.Run("foreign session is preserved", func(t *testing.T) {
		ctx := context.Background()
		_, _, st, _ := cleanFixture(t)
		if _, err := layout.RunBeginClean(ctx, st, cleanHolder, "other-pass"); err != nil {
			t.Fatal(err)
		}
		before, _, _ := st.ReadHead(ctx)
		if _, err := endCleanBatch(ctx, st, cleanHolder, "this-pass"); err == nil {
			t.Fatal("foreign close accepted")
		}
		after, _, _ := st.ReadHead(ctx)
		if after.Gen != before.Gen || after.Activity != before.Activity {
			t.Fatal("foreign activity changed")
		}
	})
}

func TestMaintenanceBatchUnknownCloseAbsentHeadRefuses(t *testing.T) {
	ctx := context.Background()
	_, _, st, _ := cleanFixture(t)
	if _, err := layout.RunBeginClean(ctx, st, cleanHolder, "this-pass"); err != nil {
		t.Fatal(err)
	}
	unknown := &unknownBatchCloseStore{HeadStore: st, absent: true}
	if _, err := endCleanBatch(ctx, unknown, cleanHolder, "this-pass"); err == nil {
		t.Fatal("absent HEAD settled an unknown close")
	}
	h, _, err := st.ReadHead(ctx)
	if err != nil || unknown.calls != 1 || h.Activity != (layout.Activity{Kind: layout.ActClean, Session: "this-pass"}) {
		t.Fatalf("absent settlement changed activity: %+v calls=%d err=%v", h.Activity, unknown.calls, err)
	}
}

func (f *batchReleaseFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	if !strings.Contains(dir, "/pool/") {
		return f.Filer.DeleteEntry(ctx, dir, name, expected)
	}
	if f.deletes > 0 && f.idleWrites <= f.lastIdle {
		return fmt.Errorf("next removal batch started without a durable idle HEAD between batches (completed=%d)", f.deletes)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(20 * time.Second):
	}
	if err := f.Filer.DeleteEntry(ctx, dir, name, expected); err != nil {
		return err
	}
	f.deletes++
	f.lastIdle = f.idleWrites
	return nil
}

func TestMaintenanceLongPassReleasesLayoutBetweenBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		oldPage := cleanPage
		cleanPage = 1
		defer func() { cleanPage = oldPage }()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		cat, ref, st, orphans := cleanFixture(t)
		for _, index := range []uint64{4, 5} {
			data := bytes.Repeat([]byte{byte(index)}, 4096)
			n := layout.NameChunk(index, data)
			if err := layout.EnsureObject(ctx, st, n.Path(), data, "ended"); err != nil {
				t.Fatal(err)
			}
			orphans = append(orphans, n)
		}
		observed := &batchReleaseFiler{Filer: cat.f, id: ref.ID}
		cat.f = observed
		started := time.Now()
		res, _, err := cleanVia(ctx, cat, ref, cleanHolder)
		if err != nil {
			t.Fatalf("bounded-batch pass: %v (removed=%d)", err, observed.deletes)
		}
		if elapsed := time.Since(started); elapsed <= time.Minute || observed.deletes != len(orphans) || res.Removed != len(orphans) {
			t.Fatalf("long pass witness: elapsed=%v deletes=%d result=%+v; want >1m and all %d orphans gone", elapsed, observed.deletes, res, len(orphans))
		}
		for _, n := range orphans {
			if present(t, st, n) {
				t.Fatalf("orphan remains: %s", n)
			}
		}
		live := layout.NameChunk(1, bytes.Repeat([]byte{7}, 4096))
		if !present(t, st, live) {
			t.Fatal("the current root and snapshot's live chunk was removed")
		}
	})
}

// Return the old, valid settlement read, then let the delayed close and a
// publication land before RunEndClean retries. The retry reads idle and writes
// nothing: its generation belongs to the publication, not to this clean pass.
type delayedBatchCloseFiler struct {
	Filer
	id                                                             layout.VolumeID
	deletes, lost, settled, idleRetryReads, writesAfterPublication int
	pending                                                        func() error
	publish                                                        func()
	published                                                      bool
}

func (f *delayedBatchCloseFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if e.Name == layout.HeadName {
		h, err := DecodeLayoutHeadEntry(e, f.id)
		if err != nil {
			return err
		}
		if h.Activity.Kind == layout.ActIdle && f.deletes == 1 && f.lost == 0 {
			f.lost++
			f.pending = func() error { return f.Filer.UpdateEntry(ctx, dir, e, expected) }
			return context.DeadlineExceeded
		}
		if f.published {
			f.writesAfterPublication++
		}
	}
	return f.Filer.UpdateEntry(ctx, dir, e, expected)
}

func (f *delayedBatchCloseFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	e, err := f.Filer.LookupEntry(ctx, dir, name)
	if err != nil || name != layout.HeadName {
		return e, err
	}
	h, err := DecodeLayoutHeadEntry(e, f.id)
	if err != nil {
		return nil, err
	}
	if f.pending != nil {
		if h.Activity.Kind != layout.ActClean {
			return nil, fmt.Errorf("settlement did not observe own clean: %+v", h.Activity)
		}
		f.settled++
		apply := f.pending
		f.pending = nil
		if err := apply(); err != nil {
			return nil, err
		}
		f.publish()
		f.published = true
		// This read linearized before the delayed close and publication.
		return e, nil
	}
	if f.published && h.Activity.Kind == layout.ActIdle && f.writesAfterPublication == 0 {
		f.idleRetryReads++
	}
	return e, nil
}

func (f *delayedBatchCloseFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	if err := f.Filer.DeleteEntry(ctx, dir, name, expected); err != nil {
		return err
	}
	if strings.Contains(dir, "/pool/") {
		f.deletes++
	}
	return nil
}

func TestMaintenanceDelayedClosePublicationInvalidatesNextPage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		oldPage := cleanPage
		cleanPage = 1
		defer func() { cleanPage = oldPage }()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cat, ref, st, orphans := cleanFixture(t)
		data := bytes.Repeat([]byte{4}, 4096)
		reused := layout.NameChunk(4, data)
		if err := layout.EnsureObject(ctx, st, reused.Path(), data, "ended"); err != nil {
			t.Fatal(err)
		}
		observed := &delayedBatchCloseFiler{Filer: cat.f, id: ref.ID}
		observed.publish = func() {
			live := layout.NameChunk(1, bytes.Repeat([]byte{7}, 4096))
			prev := map[uint64]layout.Ref{1: {Owner: ref.Name, OwnerID: ref.ID, Chunk: live}}
			next := map[uint64]layout.Ref{1: prev[1], 4: {Owner: ref.Name, OwnerID: ref.ID, Chunk: reused}}
			commitImage(t, st, ref.Name, "delayed-close-publication", prev, next, map[uint64][]byte{4: data}, 2, "new-snapshot")
		}
		cat.f = observed
		_, _, err := cleanVia(ctx, cat, ref, cleanHolder)
		if observed.lost != 1 || observed.settled != 1 || observed.idleRetryReads == 0 {
			t.Fatalf("missing delayed-close/no-op-retry witness: lost=%d settled=%d idleReadsBeforeWrite=%d err=%v", observed.lost, observed.settled, observed.idleRetryReads, err)
		}
		t.Logf("lost closes=%d; settlement reads of own clean=%d; idle retry reads before any write=%d", observed.lost, observed.settled, observed.idleRetryReads)
		if err != nil {
			t.Fatalf("next page retained pre-publication reachability: %v", err)
		}
		if !present(t, st, reused) {
			t.Fatal("next page removed the re-referenced candidate")
		}
		for _, n := range orphans {
			if present(t, st, n) {
				t.Fatalf("next-page continuation left orphan %s", n)
			}
		}
	})
}
