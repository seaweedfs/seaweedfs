package layout

import (
	"context"
	"errors"
	"testing"
)

// Block 1.2, red first:
// a same-disk restart with the master down is ONE record write that advances g, built on the exact observed g,
// and nothing on its path asks the master. Today the idle same-claim restart returns HEAD unchanged
// (start.go:109-120) - these tests are expected to FAIL until step 1 is implemented.
// Not asserted here: the process incarnation the write binds (HEAD has no such field; the Block12 model defines it).

func restartRoot(h Head) LocalRoot {
	return LocalRoot{Geometry: Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096},
		ClaimID: h.ClaimID, Position: h.Position}
}

// The master is down: any lease question fails. A restart must not need one.
func masterDown() *fakeLease { return &fakeLease{ended: false} }

func TestBlock12Step1_SameDiskRestartIsOneWriteAdvancingG(t *testing.T) {
	h := startHead(3, "s1/r1", "k3") // Live at its own epoch, idle, g = 7
	st := &memHead{h: &h}
	lease := masterDown()
	got, err := Start(context.Background(), st, lease, HolderID{Epoch: 3, Holder: "s1/r1"}, restartRoot(h))
	if err != nil {
		t.Fatalf("same-disk restart with the master down: %v", err)
	}
	if st.updates != 1 {
		t.Fatalf("restart wrote HEAD %d time(s); want exactly one write", st.updates)
	}
	if st.h.Gen != 8 || got.Gen != 8 {
		t.Fatalf("restart left g at %d (returned %d); want 8 = the observed 7 + 1", st.h.Gen, got.Gen)
	}
	if st.h.Epoch != 3 || st.h.Holder != "s1/r1" || st.h.ClaimID != "k3" || st.h.State != StateLive {
		t.Fatalf("restart changed the holder: %+v", *st.h)
	}
	if len(lease.calls) != 0 {
		t.Fatalf("restart asked the master (lease calls %v); the master is down", lease.calls)
	}
}

// A Live record WITHOUT a birth (a master-leased volume's) is taken by a
// higher epoch only after the old holder's lease has ended: before, nothing is
// written; after, the new holder's claim lands. (A record that carries a birth
// is never taken while live: TestClaimFollowsTheRecordsKindExhaustively.) A
// claim on the exact Detached version, the first claim of an unclaimed HEAD
// and a replay by the same holder stay as they are.
func TestBlock12Step1_ALiveRecordWithoutABirthIsTakenOnlyAfterTheLease(t *testing.T) {
	newer := HolderID{Epoch: 4, Holder: "srv-b", ClaimID: "k-b"}
	for name, h := range map[string]Head{"idle": idleHead(), "snap(s1)": snapHead("s1"), "clean(c1)": cleanHead("c1")} {
		live := h
		st := &memHead{h: &live}
		if _, err := RunClaim(context.Background(), st, &fakeLease{}, newer); err == nil || st.updates != 0 {
			t.Fatalf("claim over a Live %s HEAD before the old lease ended: %v (%d writes); want refused, nothing written", name, err, st.updates)
		}
		if got, err := RunClaim(context.Background(), st, &fakeLease{ended: true}, newer); err != nil || got.Holder != "srv-b" || st.updates != 1 {
			t.Fatalf("claim over a Live %s HEAD after the old lease ended: %+v %v (%d writes); want it taken", name, got, err, st.updates)
		}
	}
	det := idleHead()
	det.State = StateDetached
	if next, changed, err := det.Claim(newer); err != nil || !changed || next.Holder != "srv-b" {
		t.Fatalf("claim on a Detached HEAD: %+v %t %v; want it as today", next, changed, err)
	}
	un := Head{Gen: 1, VolumeID: idFor("v1"), Activity: Activity{Kind: ActIdle}}
	if next, changed, err := un.Claim(newer); err != nil || !changed || next.Holder != "srv-b" {
		t.Fatalf("first claim of an unclaimed HEAD: %+v %t %v; want it as today", next, changed, err)
	}
	held := idleHead()
	if _, changed, err := held.Claim(me); err != nil || changed {
		t.Fatalf("replay by the holder itself: %t %v; want a replay", changed, err)
	}
}

// The previous process's late close lands between Start's read (an open session at g) and the
// restart's write. The restart must still make ONE write of its own before any I/O (or refuse): never success with
// zero writes by this process.
func TestBlock12Step1_LateCloseStillOneOwnWrite(t *testing.T) {
	for name, open := range map[string]Head{"snap(s1)": snapHead("s1"), "clean(c1)": cleanHead("c1")} {
		h := open
		st := &memHead{h: &h}
		st.afterRead = func() { // the previous process closes its session: idle at g+1
			st.mu.Lock()
			n := st.h.clone()
			n.Activity, n.Gen = Activity{Kind: ActIdle}, st.h.Gen+1
			st.h = &n
			st.mu.Unlock()
		}
		got, err := Start(context.Background(), st, masterDown(), HolderID{Epoch: me.Epoch, Holder: me.Holder},
			LocalRoot{Geometry: Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, ClaimID: me.ClaimID, Position: h.Position})
		if err != nil {
			continue // a refusal (and no I/O) is allowed
		}
		if st.updates != 1 || got.Gen != open.Gen+2 || st.h.Activity.Kind != ActIdle {
			t.Fatalf("%s with a late close: %d own write(s), g %d; want exactly one own write (g %d) before I/O",
				name, st.updates, got.Gen, open.Gen+2)
		}
	}
}

// Race (b): the previous process's close arrives AFTER the restart write. It is conditional on the
// g it read before the restart, so it is refused; the restart's own write stands, activity idle, holder unchanged.
func TestBlock12Step1_LateCloseAfterTheRestartIsRefused(t *testing.T) {
	for name, open := range map[string]Head{"snap(s1)": snapHead("s1"), "clean(c1)": cleanHead("c1")} {
		h := open
		st := &memHead{h: &h}
		got, err := Start(context.Background(), st, masterDown(), HolderID{Epoch: me.Epoch, Holder: me.Holder},
			LocalRoot{Geometry: Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, ClaimID: me.ClaimID, Position: h.Position})
		if err != nil || st.updates != 1 || got.Gen != open.Gen+1 || st.h.Activity.Kind != ActIdle {
			t.Fatalf("%s restart: %+v %v (%d writes); want one own write clearing the activity, g %d", name, got, err, st.updates, open.Gen+1)
		}
		closed := open.clone()
		closed.Activity = Activity{Kind: ActIdle}
		if err := st.UpdateHead(context.Background(), open.Gen, closed, CauseSessionRollback); !errors.Is(err, ErrPrecondition) {
			t.Fatalf("%s: the previous process's close at g %d after the restart: %v; want refused", name, open.Gen, err)
		}
		if st.h.Gen != open.Gen+1 || !st.h.heldBy(me) {
			t.Fatalf("%s: the restart's write did not stand: %+v", name, *st.h)
		}
	}
}

// A delete of a named volume's Live, held record is refused even when the master reports no live lease (the old
// lease lapsed, the master is back): nothing writes a new state over a named live record on the strength of a lapsed
// lease. Delete from Detached is unchanged, and so is the delete of a live record without a birth (its holder stops at
// its lease's end, which the master's lease proof stands for).
func TestBlock12Step1_NoDeleteOfALiveHead(t *testing.T) {
	h := withBirth(t, idleHead())
	st := &memHead{h: &h}
	if _, err := RunMarkDeleting(context.Background(), st, &fakeMaster{}); err == nil || st.updates != 0 || st.h.State != StateLive {
		t.Fatalf("delete of a named Live held HEAD: %v (%d writes, state %s); want refused, nothing written", err, st.updates, st.h.State)
	}
	u := idleHead()
	us := &memHead{h: &u}
	if got, err := RunMarkDeleting(context.Background(), us, &fakeMaster{}); err != nil || got.State != StateDeleting {
		t.Fatalf("delete of a Live held HEAD without a birth, no live lease: %+v %v; want deleting", got, err)
	}
	d := detachedOf(withBirth(t, idleHead()))
	ds := &memHead{h: &d}
	if got, err := RunMarkDeleting(context.Background(), ds, &fakeMaster{}); err != nil || got.State != StateDeleting {
		t.Fatalf("delete from Detached: %+v %v; want it as today", got, err)
	}
}

// The previous process sent its claim and crashed; the successor on the same disk (same epoch,
// holder and claim id) reads the HEAD before that claim lands, and the claim lands before the successor's claim
// re-reads. The successor must not succeed on that replay: one own write before any I/O, or a refusal.
func TestBlock12Step1_LateOwnClaimStillOneOwnWrite(t *testing.T) {
	h := detachedOf(startHead(3, "s1/r1", "k3"))
	st := &memHead{h: &h}
	line := HolderID{Epoch: 4, Holder: "s1/r1"}
	st.afterRead = func() { // the old process's claim {4, s1/r1, k3} lands
		st.mu.Lock()
		n := st.h.clone()
		n.Epoch, n.Holder, n.ClaimID, n.State, n.Gen = 4, "s1/r1", "k3", StateLive, st.h.Gen+1
		st.h = &n
		st.mu.Unlock()
	}
	got, err := Start(context.Background(), st, &fakeLease{ended: true}, line,
		LocalRoot{Geometry: Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, ClaimID: "k3"})
	if err == nil && (st.updates != 1 || got.Gen != h.Gen+2) {
		t.Fatalf("late own claim: %d own write(s), g %d; want exactly one own write (g %d) before I/O", st.updates, got.Gen, h.Gen+2)
	}
	if err != nil && st.updates != 0 {
		t.Fatalf("late own claim refused after %d writes: %v", st.updates, err)
	}
}

// A stale grant (epoch 4) for this very copy while HEAD names it Live at epoch 5 is refused with
// ErrStaleEpoch in one pass and zero writes (the provider fences on it); it is not a moved HEAD to retry.
func TestBlock12Step1_StaleGrantOfThisCopyIsStaleEpoch(t *testing.T) {
	h := startHead(5, "s1/r1", "k")
	st := &memHead{h: &h}
	_, err := Start(context.Background(), st, &fakeLease{ended: true}, HolderID{Epoch: 4, Holder: "s1/r1"},
		LocalRoot{Geometry: Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, ClaimID: "k"})
	if !errors.Is(err, ErrStaleEpoch) || st.updates != 0 {
		t.Fatalf("stale grant of this copy: %v (%d writes); want ErrStaleEpoch, no write", err, st.updates)
	}
}

// Rule 1: a previous process still alive, with the same holder
// identity, is refused after the restart write: each process writes only on the g its own last accepted write
// produced, never on a re-read value.
func TestBlock12Step1_PreviousLiveProcessIsRefusedAfterRestart(t *testing.T) {
	ctx := context.Background()
	h := idleHead()
	st := &memHead{h: &h}
	old := BindStore(st, NewBinding(h))
	if _, err := RunBegin(ctx, old, me, "s-old"); err != nil { // the previous process, mid-cut
		t.Fatal(err)
	}
	restarted, err := RunRestart(ctx, st, me) // the new process's own write
	if err != nil {
		t.Fatal(err)
	}
	nw := BindStore(st, NewBinding(restarted))
	if _, err := RunBegin(ctx, nw, me, "s-new"); err != nil {
		t.Fatal(err)
	}
	_, abortErr := RunAbort(ctx, old, me, "s-new", CauseSessionRollback)
	_, beginErr := RunBegin(ctx, old, me, "s-old-2")
	if abortErr == nil || beginErr == nil || st.h.Activity.Session != "s-new" {
		t.Fatalf("the previous process after the restart write: abort err=%v, begin err=%v; HEAD activity %+v (want both refused, s-new open)",
			abortErr, beginErr, st.h.Activity)
	}
}

// The old process's losing close (Abort, EndClean) produces bytes identical to the successor's
// restart (idle, same holder). Authorship is not inferred from an equal idle record: the old process fences, its
// next Begin fails too, and the successor still serves.
func TestBlock12Step1_AmbiguousCloseFencesThePreviousProcess(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		open  func(st HeadStore) error
		close func(st HeadStore) error
	}{
		"abort": {
			open:  func(st HeadStore) error { _, err := RunBegin(ctx, st, me, "s-old"); return err },
			close: func(st HeadStore) error { _, err := RunAbort(ctx, st, me, "s-old", CauseSessionRollback); return err },
		},
		"end clean": {
			open:  func(st HeadStore) error { _, err := RunBeginClean(ctx, st, me, "c-old"); return err },
			close: func(st HeadStore) error { _, err := RunEndClean(ctx, st, me, "c-old", CauseCleanEnd); return err },
		},
	} {
		h := idleHead()
		st := &memHead{h: &h}
		old := BindStore(st, NewBinding(h))
		if err := tc.open(old); err != nil {
			t.Fatal(err)
		}
		restarted, err := RunRestart(ctx, st, me) // the successor: idle at g+1, same bytes as the old close
		if err != nil {
			t.Fatal(err)
		}
		if err := tc.close(old); err == nil {
			t.Fatalf("%s: the previous process's losing close was taken as its own write", name)
		}
		if _, err := RunBegin(ctx, old, me, "s-old-2"); err == nil {
			t.Fatalf("%s: the previous process wrote again after its losing close", name)
		}
		nw := BindStore(st, NewBinding(restarted))
		if _, err := RunBegin(ctx, nw, me, "s-new"); err != nil {
			t.Fatalf("%s: the successor no longer serves: %v", name, err)
		}
	}
}

// lostReplyOnce applies the first update and then loses its reply (no answer).
type lostReplyOnce struct {
	HeadStore
	lost bool
}

func (s *lostReplyOnce) UpdateHead(ctx context.Context, gen uint64, next Head, cause HeadWriteCause) error {
	err := s.HeadStore.UpdateHead(ctx, gen, next, cause)
	if err == nil && !s.lost {
		s.lost = true
		return context.DeadlineExceeded
	}
	return err
}

// A lost reply on an abort, no second incarnation: the same abort is sent again, refused
// (its own first sending landed), the one read finds exactly that write naming this holder and copy: A goes on.
func TestBlock12Step1_LostReplyResendIsTakenAsOwnWrite(t *testing.T) {
	ctx := context.Background()
	h := idleHead()
	raw := &memHead{h: &h}
	st := &lostReplyOnce{HeadStore: raw, lost: true} // no reply lost yet
	a := BindStore(st, NewBinding(h))
	if _, err := RunBegin(ctx, a, me, "s1"); err != nil {
		t.Fatal(err)
	}
	st.lost = false // the abort's reply is the one lost
	if _, err := RunAbort(ctx, a, me, "s1", CauseSessionRollback); err == nil {
		t.Fatal("a lost reply was reported as success")
	}
	if _, err := RunBegin(ctx, a, me, "s2"); err == nil {
		t.Fatal("another record write was sent while a lost reply was unresolved")
	}
	if _, err := RunAbort(ctx, a, me, "s1", CauseSessionRollback); err != nil {
		t.Fatalf("the resent abort: %v; want it taken as this process's own write", err)
	}
	if _, err := RunBegin(ctx, a, me, "s2"); err != nil {
		t.Fatalf("after the resolved abort, A goes on: %v", err)
	}
}

// withBirth is h carrying a birth: a named volume's record.
func withBirth(t *testing.T, h Head) Head {
	t.Helper()
	nb, err := NamedBirth(h.VolumeID, Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	h.birth, h.Version = nb.birth, HeadVersion1
	return h
}
