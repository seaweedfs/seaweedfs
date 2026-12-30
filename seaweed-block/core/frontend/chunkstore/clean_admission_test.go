package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type publicationProbeKey struct{}

type publicationBackendFiler struct {
	Filer
	beforeCAS func(context.Context) error
}

func (f *publicationBackendFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if e.Name == layout.HeadName && ctx.Value(publicationProbeKey{}) == true {
		if err := f.beforeCAS(ctx); err != nil {
			return err
		}
	}
	return f.Filer.UpdateEntry(ctx, dir, e, expected)
}

type publisherDelayKey struct{}
type pausedPublisherFiler struct {
	Filer
	paused bool
	skip   int
}

func (f *pausedPublisherFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if ctx.Value(publisherDelayKey{}) == true && name == layout.HeadName && !f.paused {
		if f.skip > 0 {
			f.skip--
			return f.Filer.LookupEntry(ctx, dir, name)
		}
		f.paused = true
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return f.Filer.LookupEntry(ctx, dir, name)
}

func TestMaintenanceWaitingPublisherRunsBeforeNextBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cat, ref, st, _ := cleanFixture(t)
		cat.f = &pausedPublisherFiler{Filer: cat.f}
		remote, err := NewLayoutRemote(cat, ref, cleanHolder)
		if err != nil {
			t.Fatal(err)
		}
		g := &cat.cleaningCursor(ref).admission
		release, err := g.batch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := layout.RunBeginClean(ctx, st, cleanHolder, "first-batch"); err != nil {
			release()
			t.Fatal(err)
		}
		publisher := make(chan error, 1)
		go func() {
			remote.mu.Lock()
			_, err := remote.beginSessionLocked(context.WithValue(ctx, publisherDelayKey{}, true))
			remote.mu.Unlock()
			publisher <- err
		}()
		synctest.Wait() // The cut has registered its mark while the first batch holds.
		g.mu.Lock()
		waiting := g.publishers
		g.mu.Unlock()
		if waiting != 1 {
			release()
			t.Fatalf("publisher mark=%d; want 1", waiting)
		}
		next := make(chan error, 1)
		go func() {
			done, err := g.batch(ctx)
			if err != nil {
				next <- err
				return
			}
			defer done()
			_, err = layout.RunBeginClean(ctx, st, cleanHolder, "second-batch")
			next <- err
		}()
		synctest.Wait()
		if _, err := layout.RunEndClean(ctx, st, cleanHolder, "first-batch", layout.CauseCleanEnd); err != nil {
			release()
			t.Fatal(err)
		}
		release()
		// The publisher is deliberately slow AFTER admission, before its HEAD write.
		// A pause/chance is insufficient: no second batch may enter during this gap.
		time.Sleep(10 * time.Millisecond)
		select {
		case err := <-next:
			t.Fatalf("second batch passed waiting publisher before its write: %v", err)
		default:
		}
		if err := <-publisher; err != nil {
			t.Fatal(err)
		}
		if err := <-next; !errors.Is(err, layout.ErrBusy) {
			t.Fatalf("next begin did not observe publisher's open snapshot: %v", err)
		}
		h, _, err := st.ReadHead(ctx)
		if err != nil || h.Activity != (layout.Activity{Kind: layout.ActSnap, Session: remote.session}) {
			t.Fatalf("publisher did not win: %+v err=%v", h.Activity, err)
		}
		if _, err := layout.RunAbort(ctx, st, cleanHolder, remote.session, layout.CauseSessionRollback); err != nil {
			t.Fatal(err)
		}
		t.Log("waiting same-catalog cut wrote HEAD before the next batch could begin")
	})
}

func TestMaintenanceCancelledPublisherWithdrawsItsMark(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g cleanAdmission
		release, err := g.batch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)
		go func() {
			done, err := g.publisher(ctx)
			if done != nil {
				done()
			}
			result <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled publisher: %v", err)
		}
		release()
		done, err := g.batch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		done()
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.publishers != 0 || g.cleaning {
			t.Fatalf("orphaned admission: publishers=%d cleaning=%v", g.publishers, g.cleaning)
		}
	})
}

func TestMaintenancePublisherWaitKeepsRemoteDeadlineClassification(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cat, ref, st, _ := cleanFixture(t)
		remote, err := NewLayoutRemote(cat, ref, cleanHolder)
		if err != nil {
			t.Fatal(err)
		}
		before, _, err := st.ReadHead(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		g := &cat.cleaningCursor(ref).admission
		release, err := g.batch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err = remote.Begin(ctx)
		if !errors.Is(err, storage.ErrChunkRemoteUnavailable) || !errors.Is(err, context.DeadlineExceeded) {
			release()
			t.Fatalf("admission wait changed caller classification: %v", err)
		}
		after, _, err := st.ReadHead(context.Background())
		if err != nil || before.Gen != after.Gen {
			release()
			t.Fatalf("cancelled waiter wrote HEAD: err=%v", err)
		}
		g.mu.Lock()
		pending := g.publishers
		g.mu.Unlock()
		release()
		if pending != 0 {
			t.Fatalf("cancelled remote left %d publisher marks", pending)
		}
		session, err := remote.Begin(context.Background())
		if err != nil {
			t.Fatalf("fresh publisher after cancellation: %v", err)
		}
		if _, err := layout.RunAbort(context.Background(), st, cleanHolder, session, layout.CauseSessionRollback); err != nil {
			t.Fatal(err)
		}
	})
}

func TestMaintenanceOwnCutStillCancelsAndJoinsItsCleanerBeforeAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cat, ref, st, _ := cleanFixture(t)
		remote, err := NewLayoutRemote(cat, ref, cleanHolder)
		if err != nil {
			t.Fatal(err)
		}
		release, err := remote.admission.batch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		cleanCtx, cleanCancel := context.WithCancel(context.Background())
		defer cleanCancel()
		remote.cleaning, remote.cleanCancel, remote.cleanDone = "own-cleaner", cleanCancel, make(chan struct{})
		joined := make(chan struct{})
		go func() {
			<-cleanCtx.Done()
			release()
			remote.mu.Lock()
			remote.cleaning = ""
			close(remote.cleanDone)
			remote.mu.Unlock()
			close(joined)
		}()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		session, err := remote.Begin(ctx)
		if err != nil {
			t.Fatalf("own cut waited on admission without cancelling/joining cleaner: %v", err)
		}
		<-joined
		if cleanCtx.Err() != context.Canceled {
			t.Fatal("own cleaner was not cancelled")
		}
		if _, err := layout.RunAbort(context.Background(), st, cleanHolder, session, layout.CauseSessionRollback); err != nil {
			t.Fatal(err)
		}
	})
}

func TestMaintenanceRetainPublisherPrecedesANewCleanPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cat, ref, st, _ := cleanFixture(t)
		now := time.Now()
		snapshotWithMeta(t, cat, ref, "expired", layout.SnapshotMeta{Class: layout.ClassSemantic, CreatedNs: now.Add(-2 * time.Hour).UnixNano(), ExpiresNs: now.Add(-time.Hour).UnixNano()}, "expiration", 2)
		if err := cat.SetRetention(ctx, ref, retain.Policy{}); err != nil {
			t.Fatal(err)
		}
		// Only "expired" is left to retire: a second retirement could publish while
		// the clean pass prepares a page, and that page is then refused.
		h, _, err := st.ReadHead(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := layout.RunRetireSnapshotAt(ctx, st, "s", h.Snapshots["s"].Gen, now.UnixNano()); err != nil {
			t.Fatal(err)
		}
		cat.f = &pausedPublisherFiler{Filer: cat.f, skip: 1}
		remote, err := NewLayoutRemote(cat, ref, cleanHolder)
		if err != nil {
			t.Fatal(err)
		}
		g := &cat.cleaningCursor(ref).admission
		release, err := g.batch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		retained := make(chan error, 1)
		go func() {
			result, err := cat.Retain(context.WithValue(ctx, publisherDelayKey{}, true), ref, now, false)
			expired := false
			for _, name := range result.Deleted {
				expired = expired || name == "expired"
			}
			if err == nil && !expired {
				err = fmt.Errorf("retention did not publish: deleted=%v", result.Deleted)
			}
			retained <- err
		}()
		synctest.Wait()
		g.mu.Lock()
		marked := g.publishers
		g.mu.Unlock()
		if marked != 1 {
			release()
			t.Fatalf("Retain did not register while batch held: publishers=%d", marked)
		}
		release()
		synctest.Wait() // Retain is paused before its first HEAD read, with mark held.
		entered := make(chan struct{})
		cleaned := make(chan error, 1)
		go func() {
			cleaned <- remote.Clean(ctx, func(ctx context.Context, me layout.HolderID, session string) error {
				close(entered)
				h, found, err := st.ReadHead(ctx)
				if err != nil || !found {
					return fmt.Errorf("clean entry HEAD: found=%v err=%v", found, err)
				}
				if _, present := h.Snapshots["expired"]; present {
					return fmt.Errorf("new clean pass overtook Retain publication")
				}
				_, err = cat.RemoveUnreachableAll(ctx, ref, me, session)
				return err
			})
		}()
		time.Sleep(10 * time.Millisecond)
		select {
		case <-entered:
			t.Fatal("new clean pass entered before marked Retain published")
		default:
		}
		if err := <-retained; err != nil {
			t.Fatal(err)
		}
		if err := <-cleaned; err != nil {
			t.Fatalf("initial admission was not handed to catalog batches: %v", err)
		}
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.cleaning || g.publishers != 0 {
			t.Fatalf("nested initial/batch gate leaked: cleaning=%v publishers=%d", g.cleaning, g.publishers)
		}
	})
}

func TestMaintenanceNestedCatalogPublishersDoNotSelfDeadlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		cat, ref, _, _ := cleanFixture(t)
		done, err := cat.acquirePublishers(ctx, ref, ref)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cat.DeleteSnapshot(ctx, ref, "s"); err != nil {
			done()
			t.Fatalf("nested direct writer deadlocked/refused: %v", err)
		}
		done()
		g := &cat.cleaningCursor(ref).admission
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.publishers != 0 {
			t.Fatalf("nested publisher marks leaked: %d", g.publishers)
		}
	})
}

func TestMaintenancePartialMultiVolumeAdmissionUnwindsOnCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cat, first, _, _ := cleanFixture(t)
		second := newRef(t, "second")
		secondGate := &cat.cleaningCursor(second).admission
		release, err := secondGate.batch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		done, err := cat.acquirePublishers(ctx, first, second)
		if done != nil {
			done()
		}
		release()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("multi-volume wait did not honour context: %v", err)
		}
		for _, ref := range []VolumeRef{first, second} {
			g := &cat.cleaningCursor(ref).admission
			g.mu.Lock()
			pending, held := g.publishers, g.cleaning
			g.mu.Unlock()
			if pending != 0 || held {
				t.Fatalf("partial acquisition leaked for %s: publishers=%d held=%v", ref.Name, pending, held)
			}
		}
	})
}

func TestMaintenanceNestedWriterInsideInitialCleanKeepsKernelSemantics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		cat, ref, st, _ := cleanFixture(t)
		insideCAS := 0
		cat.f = &publicationBackendFiler{Filer: cat.f, beforeCAS: func(context.Context) error {
			insideCAS++
			g := &cat.cleaningCursor(ref).admission
			g.mu.Lock()
			pending := g.publishers
			g.mu.Unlock()
			if pending != 0 {
				return fmt.Errorf("A3 publication transiently registered INSIDE backend CAS: %d", pending)
			}
			return nil
		}}
		remote, err := NewLayoutRemote(cat, ref, cleanHolder)
		if err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		err = remote.Clean(ctx, func(ctx context.Context, _ layout.HolderID, session string) error {
			h, err := cat.DeleteSnapshot(context.WithValue(ctx, publicationProbeKey{}, true), ref, "s")
			if err == nil && h.Activity != (layout.Activity{Kind: layout.ActClean, Session: session}) {
				return fmt.Errorf("nested publisher changed activity: %+v", h.Activity)
			}
			g := &cat.cleaningCursor(ref).admission
			g.mu.Lock()
			pending := g.publishers
			g.mu.Unlock()
			if pending != 0 {
				return fmt.Errorf("A3 removal nested publisher registration: %d", pending)
			}
			return err
		})
		if err != nil || time.Since(started) != 0 {
			t.Fatalf("nested initial writer waited or changed kernel semantics: elapsed=%v err=%v", time.Since(started), err)
		}
		if insideCAS != 1 {
			t.Fatalf("A3 proof did not observe its backend CAS: %d", insideCAS)
		}
		h, _, err := st.ReadHead(ctx)
		if err != nil || h.Activity.Kind != layout.ActIdle {
			t.Fatalf("nested publication left activity: %+v err=%v", h.Activity, err)
		}
		if _, found := h.Snapshots["s"]; found {
			t.Fatal("nested kernel-authorized delete was lost")
		}
	})
}

func TestMaintenanceReleasedBatchContextCannotBypassANewBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g cleanAdmission
		first, err := g.batch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		lease := &cleanAdmissionLease{done: first, gate: &g}
		oldCtx := context.WithValue(context.Background(), heldCleanAdmissionKey{}, lease)
		lease.release()
		second, err := g.batch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(oldCtx, time.Second)
		defer cancel()
		done, err := g.publisher(ctx)
		if done != nil {
			done()
		}
		second()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("released batch context bypassed a later batch: %v", err)
		}
	})
}

func TestMaintenanceCrossVolumeCallbackDoesNotWaitWhileHoldingAClean(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cat, first, _, _ := cleanFixture(t)
		second := newRef(t, "second")
		firstGate := &cat.cleaningCursor(first).admission
		secondGate := &cat.cleaningCursor(second).admission
		releaseFirst, err := firstGate.batch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		lease := &cleanAdmissionLease{done: releaseFirst, gate: firstGate}
		defer lease.release()
		releaseSecond, err := secondGate.batch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer releaseSecond()
		ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), heldCleanAdmissionKey{}, lease), time.Second)
		defer cancel()
		started := time.Now()
		done, err := cat.acquirePublishers(ctx, first, second)
		if done != nil {
			done()
		}
		if !errors.Is(err, layout.ErrBusy) || time.Since(started) != 0 {
			t.Fatalf("cross-volume callback held clean while waiting: elapsed=%v err=%v", time.Since(started), err)
		}
		for _, g := range []*cleanAdmission{firstGate, secondGate} {
			g.mu.Lock()
			pending := g.publishers
			g.mu.Unlock()
			if pending != 0 {
				t.Fatalf("partial nested interest remained: %d", pending)
			}
		}
	})
}

func TestMaintenanceRetainPlanningDoesNotRegister(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cat, ref, _, _ := cleanFixture(t)
		cat.f = &pausedPublisherFiler{Filer: cat.f}
		result := make(chan error, 1)
		go func() {
			_, err := cat.Retain(context.WithValue(ctx, publisherDelayKey{}, true), ref, time.Now(), false)
			result <- err
		}()
		synctest.Wait() // Planning is paused in its first HEAD read.
		g := &cat.cleaningCursor(ref).admission
		g.mu.Lock()
		pending := g.publishers
		g.mu.Unlock()
		if pending != 0 {
			t.Fatalf("planning holds publisher interest: %d", pending)
		}
		release, err := g.batch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		release()
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	})
}

func TestMaintenancePublishingStoreScopesOneConditionalWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cat, ref, plain, _ := cleanFixture(t)
		view := cat.publishingStore(ref, plain)
		g := &cat.cleaningCursor(ref).admission
		release, err := g.batch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		_, found, err := view.ReadHead(ctx)
		if err != nil || !found {
			t.Fatalf("read: %v %v", found, err)
		}
		g.mu.Lock()
		pending := g.publishers
		g.mu.Unlock()
		if pending != 0 || plain.publicationAdmission != nil {
			t.Fatal("read or plain low-level store registered")
		}
		result := make(chan error, 1)
		go func() {
			done, err := view.BeginHeadPublication(ctx)
			if err != nil {
				result <- err
				return
			}
			defer done()
			fresh, _, err := view.ReadHead(ctx)
			if err == nil {
				err = view.UpdateHead(ctx, fresh.Gen, fresh, layout.CauseDependentRelease)
			}
			result <- err
		}()
		synctest.Wait()
		g.mu.Lock()
		pending = g.publishers
		g.mu.Unlock()
		if pending != 1 {
			t.Fatalf("conditional publication did not register: %d", pending)
		}
		release()
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		g.mu.Lock()
		pending = g.publishers
		g.mu.Unlock()
		if pending != 0 {
			t.Fatal("publication retained interest after return")
		}
	})
}

func TestMaintenanceRetainReleasesBetweenRetirements(t *testing.T) {
	cat, ref, _, _ := cleanFixture(t)
	now := time.Now()
	snapshotWithMeta(t, cat, ref, "expired", layout.SnapshotMeta{Class: layout.ClassSemantic, CreatedNs: now.Add(-2 * time.Hour).UnixNano(), ExpiresNs: now.Add(-time.Hour).UnixNano()}, "expiration", 2)
	if err := cat.SetRetention(context.Background(), ref, retain.Policy{}); err != nil {
		t.Fatal(err)
	}
	reports := 0
	ctx := layout.WithMaintenanceProgress(context.Background(), func(layout.MaintenancePosition) {
		reports++
		g := &cat.cleaningCursor(ref).admission
		g.mu.Lock()
		pending := g.publishers
		g.mu.Unlock()
		if pending != 0 {
			t.Errorf("retirement completion retained interest across decisions: %d", pending)
		}
	})
	result, err := cat.Retain(ctx, ref, now, false)
	if err != nil || len(result.Deleted) != 2 || reports != 2 {
		t.Fatalf("retirements: %+v reports=%d err=%v", result, reports, err)
	}
}

func TestMaintenanceReleasePublicationReadsAfterBatchClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cat, ref, st, _ := cleanFixture(t)
		target := newRef(t, "dependent")
		h, _, err := st.ReadHead(ctx)
		if err != nil {
			t.Fatal(err)
		}
		sn := h.Snapshots["s"]
		sn.Dependents = []layout.Dependent{{Target: target.Name, TargetID: target.ID, Root: sn.Root}}
		h.Snapshots["s"] = sn
		if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseDependentAdd); err != nil {
			t.Fatal(err)
		}
		g := &cat.cleaningCursor(ref).admission
		release, err := g.batch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := layout.RunBeginClean(ctx, st, cleanHolder, "publication-wait"); err != nil {
			t.Fatal(err)
		}
		result := make(chan error, 1)
		go func() {
			_, err := layout.RunReleaseDependent(ctx, cat.publishingStore(ref, st), target.ID)
			result <- err
		}()
		synctest.Wait()
		g.mu.Lock()
		pending := g.publishers
		g.mu.Unlock()
		if pending != 1 {
			t.Fatalf("release did not register: %d", pending)
		}
		if _, err := layout.RunEndClean(ctx, st, cleanHolder, "publication-wait", layout.CauseCleanEnd); err != nil {
			t.Fatal(err)
		}
		release()
		if err := <-result; err != nil {
			t.Fatalf("release prepared against batch generation instead of waiting before its read: %v", err)
		}
		h, _, err = st.ReadHead(ctx)
		if err != nil || h.Activity.Kind != layout.ActIdle || len(h.Snapshots["s"].Dependents) != 0 {
			t.Fatalf("release did not publish after batch close: %+v %v", h, err)
		}
	})
}

func TestMaintenancePublisherInterestHeldThroughBackendCAS(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cat, ref, _, _ := cleanFixture(t)
		entered, finish := make(chan struct{}), make(chan struct{})
		cat.f = &publicationBackendFiler{Filer: cat.f, beforeCAS: func(ctx context.Context) error {
			close(entered)
			select {
			case <-finish:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}}
		st, err := cat.Store(ref)
		if err != nil {
			t.Fatal(err)
		}
		published := make(chan error, 1)
		go func() {
			_, err := layout.RunDeleteSnapshot(context.WithValue(ctx, publicationProbeKey{}, true), cat.publishingStore(ref, st), "s")
			published <- err
		}()
		<-entered // The actual backend HEAD CAS has not returned.
		next := make(chan error, 1)
		g := &cat.cleaningCursor(ref).admission
		go func() {
			done, err := g.batch(ctx)
			if err == nil {
				done()
			}
			next <- err
		}()
		synctest.Wait()
		select {
		case err := <-next:
			t.Fatalf("clean batch entered before backend CAS returned: %v", err)
		default:
		}
		g.mu.Lock()
		pending := g.publishers
		g.mu.Unlock()
		if pending != 1 {
			t.Fatalf("backend CAS lost publication interest: %d", pending)
		}
		close(finish)
		if err := <-published; err != nil {
			t.Fatal(err)
		}
		if err := <-next; err != nil {
			t.Fatal(err)
		}
		h, _, err := st.ReadHead(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, present := h.Snapshots["s"]; present {
			t.Fatal("backend CAS did not remove snapshot")
		}
	})
}
