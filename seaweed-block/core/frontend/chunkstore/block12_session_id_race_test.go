package chunkstore

import (
	"errors"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A NAMED SESSION IS NAMED FOR THE GENERATION ITS BEGIN PRODUCES, WHATEVER THE
// CUT READ BEFORE (checked in both orders).
// The module takes a session's number and the
// condition of its begin from ONE reading of the record (PubBegin); the
// cleaner's test "a name at or below my view's generation, and not my view's
// open session, is garbage" is sound only for that.
//
// THE INTERLEAVING, FORCED:
//
//	the cut      reads the record at g (idle) and is HELD before its begin's
//	             transition, which reads the record again and writes on that;
//	the entry    deletes a snapshot through the holder's store: g+1, idle;
//	a pass       reads its view of the record at g+1 and is held before its
//	             listing;
//	the cut      is released: its begin lands at g+2; it uploads a chunk;
//	             it commits;
//	the pass     is released: it lists and deletes, LATE (after the commit;
//	             and, second order, between the upload and the commit).
//
// ASSERTED FIRST BY A COLD READ: the image holds the block the cut committed.
//
// THE THREE ORDERS FAIL DIFFERENTLY ON THE CODE BEFORE THE FIX (the session named
// from the cut's first reading, s-<g+1> landing at g+2, so that the pass's
// view calls the cut's objects garbage); the first and the third are a data
// loss, the second is not:
//
//   - THE LATE DELETE AFTER THE COMMIT: the pass deletes objects the committed
//     image names. RED BY THE COLD READ (the image's root object is missing).
//     An acknowledged block is lost.
//
//   - THE LATE DELETE BEFORE THE COMMIT's OBJECT CHECKS (this row releases the
//     pass before the commit is called): the pass deletes the cut's upload
//     before the commit looks for it. RED AT THE COMMIT, WHICH IS REFUSED (it
//     checks that every object it names is there). NO IMAGE IS DAMAGED; the
//     cut cannot complete. Not a data loss.
//
//   - THE LATE DELETE AFTER THE COMMIT's OBJECT CHECKS AND BEFORE ITS CONDITIONAL
//     WRITE (the commit is two steps where the
//     module has one): the checks have passed, the pass deletes the cut's
//     upload, the write publishes an image that names it. RED BY THE COLD READ,
//     as the first order. An acknowledged block is lost.
//
// One fix covers the three: the cut's objects are numbered above the pass's
// view, so the pass deletes none of them, whenever it runs.
func TestBlock12ANamedSessionIsNamedForTheGenerationItsBeginProduces(t *testing.T) {
	const (
		afterCommit  = "the late delete after the commit"
		beforeChecks = "the late delete before the commit's object checks"
		afterChecks  = "the late delete after the commit's object checks, before its conditional write"
	)
	for _, order := range []string{afterCommit, beforeChecks, afterChecks} {
		t.Run(order, func(t *testing.T) {
			ctx, ff, cat, v, r := namedVolume(t)
			poolDirs(t, ff, v)
			old := namedPut(t, ctx, r, 1, "snapshot-only")
			r.SetSnapshot("s", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassSemantic}, 0)
			if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &old}); err != nil {
				t.Fatal(err)
			}
			cur := namedPut(t, ctx, r, 1, "current")
			if err := namedCommit(ctx, r, 2, map[uint64]*storage.ChunkRef{1: &cur}); err != nil {
				t.Fatal(err)
			}
			idle, _, err := cat.ReadHead(ctx, v)
			if err != nil || idle.Activity.Kind != layout.ActIdle {
				t.Fatalf("setup: the record before the cut: %+v (%v); want idle", idle.Activity, err)
			}

			// The cut's begin, held after its read of the record and before its transition.
			entered, release := make(chan struct{}), make(chan struct{})
			var held sync.Once
			beginAfterReadHook = func() {
				held.Do(func() { close(entered); <-release })
			}
			defer func() { beginAfterReadHook = nil }()
			began := make(chan error, 1)
			go func() { _, err := r.Begin(ctx); began <- err }()
			select {
			case <-entered:
			case err := <-began:
				t.Fatalf("the begin returned without being held: %v", err)
			}

			// The entry's snapshot delete lands on the idle record.
			after, err := holderSnapshotDelete(ctx, cat, v, "s", idle.Snapshots["s"].Gen)
			if err != nil || after.Gen != idle.Gen+1 {
				t.Fatalf("the snapshot delete between the begin's two reads: generation %d, %v; want %d", after.Gen, err, idle.Gen+1)
			}

			// A pass saves its view of that record and is held before its listing.
			viewTaken, releaseClean := make(chan struct{}), make(chan struct{})
			var once sync.Once
			cleanNamedAfterReadHook = func() {
				once.Do(func() { close(viewTaken); <-releaseClean })
			}
			defer func() { cleanNamedAfterReadHook = nil }()
			cleaned := make(chan error, 1)
			go func() { _, err := cat.CleanNamed(ctx, v); cleaned <- err }()
			select {
			case <-viewTaken:
			case err := <-cleaned:
				t.Fatalf("the cleaning returned before it was held: %v", err)
			}
			lateDelete := func() {
				t.Helper()
				close(releaseClean)
				if err := <-cleaned; err != nil {
					t.Fatalf("the late cleaning: %v", err)
				}
			}

			// The begin lands; the cut uploads and commits.
			close(release)
			if err := <-began; err != nil {
				t.Fatalf("the begin after its release: %v", err)
			}
			open, _, err := cat.ReadHead(ctx, v)
			if err != nil || open.Gen != idle.Gen+2 || open.Activity.Kind != layout.ActSnap {
				t.Fatalf("the record after the begin: generation %d, %+v (%v); want generation %d with a session open", open.Gen, open.Activity, err, idle.Gen+2)
			}
			b := []byte("written by the cut")
			key := r.ChunkKey(5, layout.Sum(b))
			if err := r.Put(ctx, key, b); err != nil {
				t.Fatal(err)
			}
			z := storage.ChunkRef{Key: key, SHA256: layout.Sum(b), Encoding: "full"}
			if order == beforeChecks {
				lateDelete()
			}
			// The commit, in its two steps: the object checks, then the conditional write.
			cur2, err := r.GetHead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			exp := storage.ChunkHeadVersion{Gen: cur2.Gen, Epoch: 1}
			next := storage.ChunkHead{Epoch: 1, RemoteLSN: 3}
			changes := map[uint64]*storage.ChunkRef{5: &z}
			if err := r.CheckCommitDelta(ctx, exp, next, changes); err != nil {
				t.Fatalf("the cut's commit, at its object checks: %v", err)
			}
			if order == afterChecks {
				lateDelete()
			}
			if _, err := r.CASHeadDelta(ctx, exp, next, changes); err != nil {
				t.Fatalf("the cut's commit, at its conditional write: %v", err)
			}
			if order == afterCommit {
				lateDelete()
			}

			// THE COLD READ of the image: the block the cut committed.
			readBackAll(t, cat, v, map[uint64]string{1: "current", 5: "written by the cut"})
			if !objectPresent(t, cat, v, objectOf(t, z)) {
				t.Fatal("the cut's committed chunk object is gone from the store")
			}
			// The session is named for the generation its begin produced.
			if want := activityName("s-", open.Gen); open.Activity.Session != want {
				t.Fatalf("the begin landed at generation %d with the session %q; want %q", open.Gen, open.Activity.Session, want)
			}
			// The late cleaning did its own work: what only the deleted snapshot named is gone.
			if objectPresent(t, cat, v, objectOf(t, old)) {
				t.Fatal("the late cleaning left the deleted snapshot's own object")
			}
		})
	}
}

// A CUT NEVER TAKES UP A SESSION IT FINDS OPEN ON THE RECORD:
// the session a cut works in is the one ITS OWN begin's
// accepted record names, and nothing else decides it. A session this holder
// finds open on its reading, whoever opened it, is rolled back, and the begin
// that follows is a fresh one, numbered above. A write whose reply was lost
// is settled by the binding (the same write, sent again), never by a test on
// the record.
func TestBlock12ACutNeverTakesUpASessionItFindsOpenOnTheRecord(t *testing.T) {
	// A BEGIN WHOSE REPLY WAS LOST, BOTH ARMS, AND ITS COST AS A BOUND: the next
	// begin costs ONE abort and ONE more begin, no loop. Landed: the record
	// already shows the session. Not landed: the binding sends the same write
	// again when the record is next read, and then it shows it.
	for _, landed := range []bool{true, false} {
		t.Run(map[bool]string{true: "a begin whose reply was lost, and that landed", false: "a begin whose reply was lost, and that had not landed"}[landed], func(t *testing.T) {
			ctx, ff, cat, v, r := namedVolume(t)
			before, _, err := cat.ReadHead(ctx, v)
			if err != nil {
				t.Fatal(err)
			}
			lost := true
			hook := func(p string) error {
				if isRecordPath(p) && lost {
					lost = false
					return errors.New("connection reset by peer")
				}
				return nil
			}
			ff.mu.Lock()
			if landed {
				ff.failUpdateAfterApply = hook
			} else {
				ff.failUpdate = hook
			}
			ff.mu.Unlock()
			if _, err := r.Begin(ctx); err == nil {
				t.Fatal("a begin whose reply was lost reported success")
			}
			ff.mu.Lock()
			ff.failUpdate, ff.failUpdateAfterApply = nil, nil
			ff.mu.Unlock()
			s, err := r.Begin(ctx)
			if err != nil {
				t.Fatalf("the next begin: %v", err)
			}
			h, _, err := cat.ReadHead(ctx, v)
			if err != nil {
				t.Fatal(err)
			}
			// the lost begin (as sent), its roll back, the fresh begin: three writes, no more
			if want := before.Gen + 3; h.Gen != want || h.Activity.Session != activityName("s-", want) || s != h.Activity.Session {
				t.Fatalf("after a begin whose reply was lost (landed=%t), the next begin: generation %d, the record's session %q, the cut's %q; want generation %d and the session %q (the found session rolled back, ONE fresh begin numbered above)",
					landed, h.Gen, h.Activity.Session, s, want, activityName("s-", want))
			}
		})
	}
	t.Run("a session the engine dropped, at a pending snapshot's commit", func(t *testing.T) {
		ctx, _, cat, v, r := namedVolume(t)
		before, _, err := cat.ReadHead(ctx, v)
		if err != nil {
			t.Fatal(err)
		}
		namedPut(t, ctx, r, 1, "uploaded by the attempt that was dropped") // a begin and an upload: THE FIRST BARRIER
		dropped, _, err := cat.ReadHead(ctx, v)
		if err != nil || dropped.Gen != before.Gen+1 || dropped.Activity.Session != activityName("s-", before.Gen+1) {
			t.Fatalf("setup: the record with the first attempt open: generation %d, %+v (%v)", dropped.Gen, dropped.Activity, err)
		}
		r.Abort()
		r.SetSnapshot("p", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassSemantic}, 0)
		if err := r.CommitPendingSnapshot(ctx); err != nil {
			t.Fatalf("the pending snapshot's commit: %v", err)
		}
		h, _, err := cat.ReadHead(ctx, v)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := h.Snapshots["p"]; !ok {
			t.Fatalf("the snapshot was not recorded: %+v", h.Snapshots)
		}
		// THE SECOND BARRIER IS IN ANOTHER SESSION, WITH RECORD WRITES BETWEEN THE TWO (taken
		// up as it was, the dropped session held two barriers with
		// no record write between them, which the module does not carry): the dropped
		// begin at g+1, ITS ABORT at g+2, A FRESH BEGIN at g+3, the commit at g+4, and the
		// committed root is of the session numbered g+3, above the dropped one.
		if want := before.Gen + 4; h.Gen != want {
			t.Fatalf("the record after the commit is at generation %d; want %d: the dropped attempt's session is rolled back and the commit runs in a fresh one (at %d the commit ran in the dropped session, with no record write between the two barriers)",
				h.Gen, want, before.Gen+2)
		}
		if got, want := h.Snapshots["p"].Root.SessionGen, before.Gen+3; got != want || got <= keyGen(dropped.Activity.Session) {
			t.Fatalf("the snapshot's root is of session %d; want %d, above the dropped session %d", got, want, keyGen(dropped.Activity.Session))
		}
	})
}
