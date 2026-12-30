package durable

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The quiet opening: while a named volume's head position equals its remote
// position AND the position at its attach, the holder ADMITS NO NEW automatic
// attempt that writes the record (an automatic cut's ticket, a scheduled
// take). A command, the opening's own writes and settlements are not
// automatic; a head above the remote is cut as today.

// quietWatch counts the automatic attempts a provider makes: the scheduled
// snapshot worker's calls and the cut loop's tickets.
type quietWatch struct {
	snaps  atomic.Int32
	first  atomic.Int64 // the first snapshot attempt's time (UnixNano); 0: none
	budget *recordingBudget
}

func (w *quietWatch) tickets() int { return len(w.budget.taken()) }

// quietProvider is openAtProviderBlocks with the automatic work on: a cut
// timer short enough that a periodic cut is due at once, a host budget whose
// tickets are counted, and a snapshot schedule of period whose calls are
// counted (each call cuts as the real one does).
func quietProvider(t *testing.T, root string, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, holder string, period time.Duration) (*DurableProvider, *quietWatch) {
	t.Helper()
	w := &quietWatch{budget: newRecordingBudget(t)}
	p, err := NewDurableProvider(ProviderConfig{
		Impl: ImplWALStoreChunk, StorageRoot: root, BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16, ChunkHolder: holder,
		ChunkEndpoint:      layout.Endpoint{Data: "127.0.0.1:3260", Control: "127.0.0.1:3261"},
		ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(ref) },
		ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
			return chunkstore.NewLayoutRemote(cat, ref, me)
		},
		ChunkCaptureInterval: 50 * time.Millisecond,
		ChunkBudget:          w.budget,
		ChunkSnapshotPeriod:  period,
		ChunkScheduledSnapshot: func(ctx context.Context, _ string, _ time.Time, cut func(context.Context) (storage.ChunkHead, error)) error {
			w.first.CompareAndSwap(0, time.Now().UnixNano())
			w.snaps.Add(1)
			_, err := cut(ctx)
			return err
		},
	}, noMaster)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p, w
}

func quietCatalog(t *testing.T) *chunkstore.BCatalog {
	t.Helper()
	cat, err := chunkstore.NewBCatalog(&openAtFiler{MemFiler: chunkstore.NewMemFiler()}, &kzLayoutBlobs{b: map[string][]byte{}}, "/open-at")
	if err != nil {
		t.Fatal(err)
	}
	return cat
}

func quietGeometry() layout.Geometry {
	return layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096}
}

func quietRecord(t *testing.T, ctx context.Context, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef) layout.Head {
	t.Helper()
	h, found, err := cat.ReadHead(ctx, ref)
	if err != nil || !found {
		t.Fatalf("the record of %s: found %t %v", ref.Name, found, err)
	}
	return h
}

func quietOpen(t *testing.T, ctx context.Context, p *DurableProvider, ref chunkstore.VolumeRef, gen uint64) {
	t.Helper()
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := p.OpenAt(ctx, "v1", layout.At{VolumeID: ref.ID, Gen: gen}); err != nil {
		t.Fatalf("the opening of %s at generation %d: %v", ref.Name, gen, err)
	}
}

func quietWrite(t *testing.T, ctx context.Context, p *DurableProvider, off int64, fill byte) {
	t.Helper()
	if _, err := p.Backend("v1").Write(ctx, off, bytes.Repeat([]byte{fill}, 4096)); err != nil {
		t.Fatal(err)
	}
	if err := p.Backend("v1").Sync(ctx); err != nil {
		t.Fatal(err)
	}
}

// quietLiveHolder leaves a born volume LIVE under srv-a with its
// acknowledged write covered (head = remote) on the local copy at root:
// open, one write, the stop's final cut, close.
func quietLiveHolder(t *testing.T, ctx context.Context, cat *chunkstore.BCatalog, root string) chunkstore.VolumeRef {
	t.Helper()
	res, err := cat.CreateNamed(ctx, "v1", quietGeometry())
	if err != nil || res.Outcome != chunkstore.NamedCreated {
		t.Fatalf("create: %+v %v", res, err)
	}
	a := openAtProvider(t, root, cat, res.Ref, "srv-a", noMaster)
	quietOpen(t, ctx, a, res.Ref, res.Gen)
	quietWrite(t, ctx, a, 0, 0x5a)
	if verdict, _, err := a.StopCutVolume(ctx, "v1"); err != nil || verdict != StopCutCovered {
		t.Fatalf("setup: the stop's final cut: verdict %d, %v", verdict, err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if h := quietRecord(t, ctx, cat, res.Ref); h.State != layout.StateLive || h.Holder == "" {
		t.Fatalf("setup: the record %s holder %q; want LIVE and held", h.State, h.Holder)
	}
	return res.Ref
}

// quietStays watches for d (at most waits.MaxAbsent) and fails at the first automatic attempt or
// record write after the opening (the record at the opening's generation
// gen, with no snapshot).
func quietStays(t *testing.T, ctx context.Context, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, w *quietWatch, gen uint64, d time.Duration, what string) {
	t.Helper()
	if err := waits.Absent(ctx, what+": an automatic attempt", d, func() bool { return w.snaps.Load() != 0 || w.tickets() != 0 }); err != nil {
		t.Fatalf("%s: the snapshot schedule made %d attempt(s) and the cut loop took %d host ticket(s) on a quiet opening (a periodic cut is due every 50ms); want none until a guest write (%v)", what, w.snaps.Load(), w.tickets(), err)
	}
	if h := quietRecord(t, ctx, cat, ref); h.Gen != gen || len(h.Snapshots) != 0 {
		t.Fatalf("%s: the record is at generation %d with %d snapshot(s); want the opening's generation %d and none", what, h.Gen, len(h.Snapshots), gen)
	}
}

// quietStats is the volume's chunk layer statistics.
func quietStats(t *testing.T, p *DurableProvider) storage.ChunkLayerStats {
	t.Helper()
	layer, err := p.chunkLayer("v1")
	if err != nil {
		t.Fatal(err)
	}
	return layer.Stats()
}

// waitFor polls cond for up to d.
func waitFor(d time.Duration, cond func() bool) bool {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	return waits.Poll(ctx, "a quiet-opening condition", 20*time.Millisecond, func(context.Context) (bool, error) { return cond(), nil }) == nil
}

// ROW 1 (i): a clean named RESTART (a stop and start on the same local
// copy) with no guest I/O, past a due snapshot slot (no scheduled history:
// due at once) and past a due periodic cut: no automatic attempt, and the
// record stays at the opening's generation.
func TestBlock12QuietRestartAdmitsNoAutomaticAttempt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cat, root := quietCatalog(t), t.TempDir()
	ref := quietLiveHolder(t, ctx, cat, root)
	before := quietRecord(t, ctx, cat, ref)
	b, w := quietProvider(t, root, cat, ref, "srv-a", 24*time.Hour)
	quietOpen(t, ctx, b, ref, before.Gen)
	opened := quietRecord(t, ctx, cat, ref)
	if opened.Gen <= before.Gen {
		t.Fatalf("fixture: the restart wrote no record (generation %d -> %d)", before.Gen, opened.Gen)
	}
	quietStays(t, ctx, cat, ref, w, opened.Gen, time.Second, "a quiet restart")
}

// ROW 1 (ii): a CLONE's FIRST OPENING with NOTHING ABSENT (started from an
// image with no data): no automatic attempt; the record stays at the
// opening's generation with no snapshot.
func TestBlock12QuietCloneOfAnEmptyImageAdmitsNoAutomaticAttempt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cat := quietCatalog(t)
	created, err := cat.CreateNamed(ctx, "img", quietGeometry())
	if err != nil {
		t.Fatal(err)
	}
	a := openAtProvider(t, t.TempDir(), cat, created.Ref, "srv-a", noMaster)
	quietOpen(t, ctx, a, created.Ref, created.Gen)
	if _, _, err := a.DetachVolumePlain(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	_ = a.Close()
	det := quietRecord(t, ctx, cat, created.Ref)
	if _, err := cat.PublishNamed(ctx, created.Ref, layout.At{VolumeID: created.Ref.ID, Gen: det.Gen}); err != nil {
		t.Fatalf("the publish: %v", err)
	}
	res, err := cat.StartNamedFrom(ctx, "w", "img")
	if err != nil || res.Outcome != chunkstore.NamedCreated {
		t.Fatalf("the start from the image: %s %v", res.Outcome, err)
	}
	b, w := quietProvider(t, t.TempDir(), cat, res.Ref, "srv-b", 24*time.Hour)
	quietOpen(t, ctx, b, res.Ref, res.Gen)
	if st := quietStats(t, b); st.AbsentChunks != 0 {
		t.Fatalf("fixture: the clone of an empty image has %d absent chunks; want 0", st.AbsentChunks)
	}
	opened := quietRecord(t, ctx, cat, res.Ref)
	quietStays(t, ctx, cat, res.Ref, w, opened.Gen, time.Second, "a quiet clone's first opening")
}

// ROW 1 (iii), A GREEN GUARD (green on today's code too): a clone still
// FETCHING its image's chunks makes no scheduled take (the restoring skip).
func TestBlock12QuietFetchingCloneTakesNoScheduledSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cat := quietCatalog(t)
	created, err := cat.CreateNamed(ctx, "img", quietGeometry())
	if err != nil {
		t.Fatal(err)
	}
	a := openAtProvider(t, t.TempDir(), cat, created.Ref, "srv-a", noMaster)
	quietOpen(t, ctx, a, created.Ref, created.Gen)
	for i := int64(0); i < 4; i++ {
		quietWrite(t, ctx, a, i*16*4096, byte(0x10+i))
	}
	if _, _, err := a.DetachVolumePlain(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	_ = a.Close()
	det := quietRecord(t, ctx, cat, created.Ref)
	if _, err := cat.PublishNamed(ctx, created.Ref, layout.At{VolumeID: created.Ref.ID, Gen: det.Gen}); err != nil {
		t.Fatalf("the publish: %v", err)
	}
	res, err := cat.StartNamedFrom(ctx, "w", "img")
	if err != nil || res.Outcome != chunkstore.NamedCreated {
		t.Fatalf("the start from the image: %s %v", res.Outcome, err)
	}
	b, w := quietProvider(t, t.TempDir(), cat, res.Ref, "srv-b", 24*time.Hour)
	quietOpen(t, ctx, b, res.Ref, res.Gen)
	if quietStats(t, b).AbsentChunks == 0 {
		t.Skip("the clone fetched every chunk before the first look: nothing absent to guard")
	}
	if err := waits.Absent(ctx, "a fetching clone's scheduled take", time.Second, func() bool { return w.snaps.Load() != 0 }); err != nil {
		t.Fatalf("a fetching clone made %d scheduled snapshot attempt(s); want the restoring skip (%v)", w.snaps.Load(), err)
	}
}

// ROW 2 (A1), a guard: after a quiet opening, ONE guest write; the
// automatic work resumes as today: a ticket is taken and a scheduled take is
// attempted.
func TestBlock12QuietEndsAtTheFirstGuestWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cat, root := quietCatalog(t), t.TempDir()
	ref := quietLiveHolder(t, ctx, cat, root)
	before := quietRecord(t, ctx, cat, ref)
	b, w := quietProvider(t, root, cat, ref, "srv-a", 24*time.Hour)
	quietOpen(t, ctx, b, ref, before.Gen)
	// The 50ms interval passes many times while quiet.
	if err := waits.Absent(ctx, "a ticket before the write", 300*time.Millisecond, func() bool { return w.tickets() != 0 }); err != nil {
		t.Fatal(err)
	}
	quietWrite(t, ctx, b, 4096, 0x6b)
	// Due as today: the quiet time recorded no attempt (no back-off, no
	// spacing), so the cut starts at the first poll after the write.
	if !waitFor(time.Second, func() bool { return w.tickets() > 0 }) {
		t.Fatal("after a guest write no automatic cut took a ticket within 1s (the first poll); the quiet time must record no attempt")
	}
	if !waitFor(10*time.Second, func() bool { return w.snaps.Load() > 0 }) {
		t.Fatal("after a guest write the due scheduled take was not attempted within 10s")
	}
	if !waitFor(10*time.Second, func() bool { h := quietRecord(t, ctx, cat, ref); return h.Position > before.Position }) {
		t.Fatal("after a guest write no automatic cut committed it within 10s")
	}
}

// ROW 6, a guard: a DIRTY opening (the local log holds an acknowledged write
// past the remote position) is cut with no new guest write.
func TestBlock12QuietDirtyOpeningIsCutWithNoNewWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cat, root := quietCatalog(t), t.TempDir()
	res, err := cat.CreateNamed(ctx, "v1", quietGeometry())
	if err != nil {
		t.Fatal(err)
	}
	a := openAtProvider(t, root, cat, res.Ref, "srv-a", noMaster)
	quietOpen(t, ctx, a, res.Ref, res.Gen)
	quietWrite(t, ctx, a, 0, 0x7c) // acknowledged, never cut
	_ = a.Close()
	before := quietRecord(t, ctx, cat, res.Ref)
	b, _ := quietProvider(t, root, cat, res.Ref, "srv-a", 24*time.Hour)
	quietOpen(t, ctx, b, res.Ref, before.Gen)
	if st := quietStats(t, b); st.UnprotectedBytes == 0 {
		t.Fatal("fixture: the reopened copy has nothing unprotected; want the dirty opening")
	}
	if !waitFor(10*time.Second, func() bool { return quietStats(t, b).UnprotectedBytes == 0 }) {
		t.Fatal("the dirty opening's acknowledged write was not cut within 10s with no new guest write")
	}
	if h := quietRecord(t, ctx, cat, res.Ref); h.Position <= before.Position {
		t.Fatalf("the record's position %d did not pass %d", h.Position, before.Position)
	}
}

// ROW 10: AUTOMATIC-ONLY suppression. While quiet, an EXPLICIT snapshot
// request through the shared worker is taken at once; the timer's NEXT slot
// (a short period, so it comes during the test) is NOT taken until a guest
// write.
func TestBlock12QuietSkipsTheTimerNotTheCommand(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cat, root := quietCatalog(t), t.TempDir()
	ref := quietLiveHolder(t, ctx, cat, root)
	before := quietRecord(t, ctx, cat, ref)
	const period = 300 * time.Millisecond
	b, w := quietProvider(t, root, cat, ref, "srv-a", period)
	quietOpen(t, ctx, b, ref, before.Gen)
	if err := waits.Absent(ctx, "a scheduled take before the command", 200*time.Millisecond, func() bool { return w.snaps.Load() != 0 }); err != nil {
		t.Fatalf("before the command the schedule already made %d attempt(s) on a quiet opening (%v)", w.snaps.Load(), err)
	}
	if !b.ScheduleSnapshotNow("v1") {
		t.Fatal("the explicit request was not accepted")
	}
	if !waitFor(5*time.Second, func() bool { return w.snaps.Load() == 1 }) {
		t.Fatalf("the explicit request made %d attempt(s); want it taken at once", w.snaps.Load())
	}
	// The timer's next slots fall in this window.
	if err := waits.Absent(ctx, "a timer slot after the command", 3*period, func() bool { return w.snaps.Load() != 1 }); err != nil {
		t.Fatalf("after the command the timer made %d more attempt(s) on a quiet volume; want none until a guest write (%v)", w.snaps.Load()-1, err)
	}
	quietWrite(t, ctx, b, 4096, 0x6b)
	if !waitFor(5*time.Second, func() bool { return w.snaps.Load() > 1 }) {
		t.Fatal("after a guest write the timer's slot was not taken")
	}
}

// ROW 12, the second equality: after a guest write AND its cut, the head
// equals the remote but is above the attach position: automatic work stays
// enabled (the schedule's later slots are taken with no further write).
func TestBlock12QuietDoesNotReturnAfterAWriteIsCut(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cat, root := quietCatalog(t), t.TempDir()
	ref := quietLiveHolder(t, ctx, cat, root)
	before := quietRecord(t, ctx, cat, ref)
	const period = 300 * time.Millisecond
	b, w := quietProvider(t, root, cat, ref, "srv-a", period)
	quietOpen(t, ctx, b, ref, before.Gen)
	quietWrite(t, ctx, b, 4096, 0x6b)
	if !waitFor(10*time.Second, func() bool { return quietStats(t, b).UnprotectedBytes == 0 }) {
		t.Fatal("the guest write was not cut within 10s")
	}
	n := w.snaps.Load()
	if !waitFor(5*time.Second, func() bool { return w.snaps.Load() > n+1 }) {
		t.Fatalf("after the write was cut (head = remote > attach) the schedule made %d more attempt(s); want its slots taken", w.snaps.Load()-n)
	}
}

// ROW 11, the ticket: with the schedule off, a PERIODIC cut is forced due
// (a 50ms timer) on a quiet restart: the cut loop does not take a host
// ticket. HEAD alone would not show it (an idle periodic cut is a no-op).
func TestBlock12QuietTakesNoCutTicket(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cat, root := quietCatalog(t), t.TempDir()
	ref := quietLiveHolder(t, ctx, cat, root)
	before := quietRecord(t, ctx, cat, ref)
	b, w := quietProvider(t, root, cat, ref, "srv-a", 0)
	quietOpen(t, ctx, b, ref, before.Gen)
	opened := quietRecord(t, ctx, cat, ref)
	quietStays(t, ctx, cat, ref, w, opened.Gen, time.Second, "a quiet restart with the schedule off")
}

// ROW 5, operator commands while quiet: an explicit cut runs (a no-op: no
// new image) and lifts nothing (the timer's due slot and the periodic cut
// stay deferred); the polite stop's final cut runs and says covered.
func TestBlock12QuietCommandsRunAndLiftNothing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cat, root := quietCatalog(t), t.TempDir()
	ref := quietLiveHolder(t, ctx, cat, root)
	before := quietRecord(t, ctx, cat, ref)
	b, w := quietProvider(t, root, cat, ref, "srv-a", 24*time.Hour)
	quietOpen(t, ctx, b, ref, before.Gen)
	opened := quietRecord(t, ctx, cat, ref)
	if _, err := b.CutVolume(ctx, "v1", 0); err != nil {
		t.Fatalf("the explicit cut on a quiet volume: %v", err)
	}
	cut := quietRecord(t, ctx, cat, ref)
	if cut.Position != opened.Position || cut.Current == nil || opened.Current == nil || *cut.Current != *opened.Current {
		t.Fatalf("the explicit cut on a quiet volume moved the image (position %d -> %d); want a no-op", opened.Position, cut.Position)
	}
	quietStays(t, ctx, cat, ref, w, cut.Gen, time.Second, "after an explicit cut")
	verdict, _, err := b.StopCutVolume(ctx, "v1")
	if err != nil || verdict != StopCutCovered {
		t.Fatalf("the polite stop's final cut on a quiet volume: verdict %d, %v; want covered", verdict, err)
	}
}

// ROW 10 (b): an explicit request queued while this volume's sends are held
// (a failed attempt sent objects: the hold T) is kept through the hold: when
// it ends, exactly ONE attempt runs, though the volume is still quiet; the
// timer's slots after it stay skipped. The hold is set as a failed sending
// attempt sets it.
func TestBlock12QuietCommandSurvivesASendHold(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cat, root := quietCatalog(t), t.TempDir()
	ref := quietLiveHolder(t, ctx, cat, root)
	before := quietRecord(t, ctx, cat, ref)
	const period = 300 * time.Millisecond
	b, w := quietProvider(t, root, cat, ref, "srv-a", period)
	quietOpen(t, ctx, b, ref, before.Gen)
	holdEnd := time.Now().Add(600 * time.Millisecond)
	b.holdSends("v1", holdEnd, 1, 0)
	// The first accepted request is the one queued (the worker starts with
	// the opening's end).
	if !waitFor(time.Second, func() bool { return b.ScheduleSnapshotNow("v1") }) {
		t.Fatal("the explicit request was not accepted")
	}
	if !waitFor(5*time.Second, func() bool { return w.snaps.Load() >= 1 }) {
		t.Fatal("the explicit request queued inside the send hold never ran after it ended (the volume is still quiet): the command was lost")
	}
	if first := time.Unix(0, w.first.Load()); first.Before(holdEnd) {
		t.Fatalf("the first attempt ran %v BEFORE the send hold ended; want it at or after the hold's end", holdEnd.Sub(first))
	}
	if err := waits.Absent(ctx, "a timer slot after the held command", 3*period, func() bool { return w.snaps.Load() != 1 }); err != nil {
		t.Fatalf("after the held command ran, %d attempt(s) in all; want exactly one, the timer's slots skipped while quiet (%v)", w.snaps.Load(), err)
	}
}

// quietLossFiler is the in-memory filer with one fault on the record: once
// armed, the lose-th record update from then applies and loses its reply,
// and from that update on every read of the record fails until reads are
// let through again (so the writer cannot settle what happened).
type quietLossFiler struct {
	*chunkstore.MemFiler
	mu        sync.Mutex
	lose      int
	readsFail bool
}

func (f *quietLossFiler) arm(lose int) {
	f.mu.Lock()
	f.lose = lose
	f.mu.Unlock()
}

func (f *quietLossFiler) letReads() {
	f.mu.Lock()
	f.readsFail = false
	f.mu.Unlock()
}

func (f *quietLossFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	f.mu.Lock()
	fail := f.readsFail && isRecordEntry(dir, name)
	f.mu.Unlock()
	if fail {
		return nil, errors.New("connection reset: the store does not answer the read")
	}
	return f.MemFiler.LookupEntry(ctx, dir, name)
}

func (f *quietLossFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	err := f.MemFiler.UpdateEntry(ctx, dir, e, expected)
	if !isRecordEntry(dir, e.GetName()) {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lose > 0 {
		if f.lose--; f.lose == 0 && err == nil {
			f.readsFail = true
			return errors.New("connection reset: the write landed, its answer is lost")
		}
	}
	return err
}

// ROW 13, THE PENDING COMMIT ALONE: on a quiet restart, with the schedule
// OFF (so no scheduled take can cut and resolve it instead), an explicit
// snapshot (SnapshotVolume, the command) at an unchanged head commits a
// session-named root; its commit's answer AND read-back are lost: the layer
// holds a pending proposal. Once the store answers reads again, the next
// periodic attempt is ADMITTED (a ticket within 1 s; the claim is that bound,
// not the 100 ms poll plus the 50 ms timer) and resolves it; after that
// attempt drains (the ticket count still for 500 ms, at most 10 tries), no
// further ticket for 1 s: the volume is quiet again. The lost BEGIN is a
// stated limit, not this row.
func TestBlock12QuietAPendingCommitAdmitsTheNextAttempt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &quietLossFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, err := chunkstore.NewBCatalog(f, &kzLayoutBlobs{b: map[string][]byte{}}, "/open-at")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	ref := quietLiveHolder(t, ctx, cat, root)
	before := quietRecord(t, ctx, cat, ref)
	b, w := quietProvider(t, root, cat, ref, "srv-a", 0) // the schedule off
	quietOpen(t, ctx, b, ref, before.Gen)
	if err := waits.Absent(ctx, "a ticket on the quiet restart", 300*time.Millisecond, func() bool { return w.tickets() != 0 }); err != nil {
		t.Fatalf("fixture: the restart is not quiet: %v", err)
	}
	f.arm(2) // the snapshot's begin passes; its commit lands and its answer is lost
	snapCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	_, serr := b.SnapshotVolume(snapCtx, "v1", "op1", layout.SnapshotMeta{CreatedNs: time.Now().UnixNano(), Class: layout.ClassSemantic})
	stop()
	if !quietStats(t, b).PendingUnresolved {
		t.Fatalf("fixture: after the snapshot whose commit answer was lost (%v) the layer holds no pending proposal", serr)
	}
	if n := w.tickets(); n != 0 {
		t.Fatalf("fixture: %d ticket(s) taken before the store answers reads again", n)
	}
	f.letReads()
	if !waitFor(time.Second, func() bool { return w.tickets() > 0 }) {
		t.Fatal("with a pending commit the next periodic attempt was not admitted (no ticket within 1 s): a pending proposal is not quiet")
	}
	if !waitFor(10*time.Second, func() bool { return !quietStats(t, b).PendingUnresolved }) {
		t.Fatal("the admitted attempt did not resolve the pending commit within 10s")
	}
	// Drained: the ticket count holds still for a poll.
	n := w.tickets()
	for try := 0; waitFor(500*time.Millisecond, func() bool { return w.tickets() != n }); try++ {
		if try == 10 {
			t.Fatalf("the tickets never drained after the resolution: %d and still counting", w.tickets())
		}
		n = w.tickets()
	}
	if err := waits.Absent(ctx, "a ticket after the resolution drained", time.Second, func() bool { return w.tickets() != n }); err != nil {
		t.Fatalf("after the pending commit was resolved the volume is not quiet again (%d tickets after %d): %v", w.tickets(), n, err)
	}
}
