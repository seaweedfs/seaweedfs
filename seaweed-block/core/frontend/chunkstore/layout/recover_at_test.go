package layout

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// liveHeldByA: a named record written and detached, then claimed by host
// srv-a (copy k-a): Live, its holder then gone. It returns the record, what an
// operator is shown of it, and a target's fresh copy seeded at its position.
func liveHeldByA(t *testing.T, name string) (namedMemHead, Restore, LocalRoot) {
	t.Helper()
	st := writtenDetached(t, name)
	at, local := claimArgs(t, st)
	local.ClaimID = "k-a"
	if _, err := StartAt(context.Background(), st, "srv-a", Endpoint{Data: "a:1", Control: "a:2"}, local, at); err != nil {
		t.Fatalf("setup: A's claim: %v", err)
	}
	if st.h.State != StateLive || st.h.Holder != "srv-a" || st.h.ClaimID != "k-a" {
		t.Fatalf("setup: the record %+v; want Live held by srv-a, copy k-a", *st.h)
	}
	r := Restore{At: At{VolumeID: st.h.VolumeID, Gen: st.h.Gen}, History: st.h.history, OldHolder: "srv-a", Fenced: FencedOff}
	target := local
	target.ClaimID, target.Position = "k-t", st.h.Position
	return st, r, target
}

// countedNamed counts the reads of the record.
type countedNamed struct {
	namedMemHead
	reads int
}

func (c *countedNamed) ReadHead(ctx context.Context) (Head, bool, error) {
	c.reads++
	return c.namedMemHead.ReadHead(ctx)
}

// THE RESTORE's TABLE: every refusal with ZERO record writes,
// the refusal showing the record; the fence statement refused before
// anything is read; the copy id decides first, whatever host the record
// names.
func TestRecoverAtRefusalsWriteNothing(t *testing.T) {
	ctx := context.Background()
	ep := Endpoint{Data: "t:1", Control: "t:2"}

	t.Run("no fence statement: refused before anything is read", func(t *testing.T) {
		for _, word := range []string{"", "yes", "OFF"} {
			st, r, target := liveHeldByA(t, "r-nofence")
			r.Fenced = word
			c := &countedNamed{namedMemHead: st}
			before := st.updates
			if _, err := RecoverAt(ctx, c, "srv-t", ep, target, r); !errors.Is(err, ErrRestoreUnfenced) || c.reads != 0 || st.updates != before {
				t.Fatalf("a restore stating %q: %v, %d reads, %d writes; want ErrRestoreUnfenced, zero reads, zero writes", word, err, c.reads, st.updates-before)
			}
		}
		for _, word := range []string{FencedOff, FencedLinks} {
			st, r, target := liveHeldByA(t, "r-fence-"+word)
			r.Fenced = word
			if _, err := RecoverAt(ctx, st, "srv-t", ep, target, r); err != nil {
				t.Fatalf("a restore stating %q: %v; want it accepted", word, err)
			}
		}
	})

	t.Run("an absent record", func(t *testing.T) {
		st, r, target := liveHeldByA(t, "r-absent")
		empty := namedMemHead{&memHead{}}
		if _, err := RecoverAt(ctx, empty, "srv-t", ep, target, r); !errors.Is(err, ErrHeadAbsent) || empty.updates != 0 {
			t.Fatalf("a restore of an absent record: %v, %d writes; want ErrHeadAbsent and none", err, empty.updates)
		}
		_ = st
	})

	for _, state := range []string{StateDetached, StatePublished, StateDeleting, StateDeleted} {
		t.Run("a record that is "+state, func(t *testing.T) {
			st, r, target := liveHeldByA(t, "r-state-"+state)
			st.h.State = state
			if state == StatePublished { // a published record names no holder
				st.h.Epoch, st.h.Holder, st.h.ClaimID, st.h.endpoint = 0, "", "", Endpoint{}
			}
			before := st.updates
			_, err := RecoverAt(ctx, st, "srv-t", ep, target, r)
			want := ErrNotAtRestore
			if state == StatePublished {
				want = ErrPublished
			}
			if !errors.Is(err, want) || st.updates != before {
				t.Fatalf("a restore of a %s record: %v, %d writes; want %v and none", state, err, st.updates-before, want)
			}
			if state == StateDetached && !strings.Contains(err.Error(), "claim it at its version") {
				t.Fatalf("the refusal on a detached record does not say which command applies: %v", err)
			}
		})
	}

	for _, tc := range []struct {
		name string
		edit func(*Restore, Head)
	}{
		{"the generation differs", func(r *Restore, _ Head) { r.At.Gen++ }},
		{"the history number differs", func(r *Restore, _ Head) { r.History++ }},
		{"the id differs", func(r *Restore, _ Head) { r.At.VolumeID = idFor("another") }},
		{"the old holder differs", func(r *Restore, _ Head) { r.OldHolder = "srv-z" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, r, target := liveHeldByA(t, "r-mismatch-"+strings.ReplaceAll(tc.name, " ", "-"))
			tc.edit(&r, *st.h)
			before := st.updates
			_, err := RecoverAt(ctx, st, "srv-t", ep, target, r)
			if !errors.Is(err, ErrNotAtRestore) || st.updates != before {
				t.Fatalf("%s: %v, %d writes; want ErrNotAtRestore and none", tc.name, err, st.updates-before)
			}
			for _, shown := range []string{st.h.VolumeID.String(), fmt.Sprintf("generation %d", st.h.Gen), fmt.Sprintf("history %d", st.h.history), `"srv-a"`, "k-a"} {
				if !strings.Contains(err.Error(), shown) {
					t.Fatalf("%s: the refusal does not show the record's %s: %v", tc.name, shown, err)
				}
			}
		})
	}

	for _, tc := range []struct {
		name string
		edit func(*LocalRoot)
	}{
		{"the target's copy carries a landed claim", func(l *LocalRoot) { l.Claimed = true }},
		{"the target's copy is not fresh", func(l *LocalRoot) { l.Fresh = false }},
		{"the target's copy is not at the record's position", func(l *LocalRoot) { l.Position-- }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, r, target := liveHeldByA(t, "r-copy-"+strings.ReplaceAll(tc.name, " ", "-"))
			tc.edit(&target)
			before := st.updates
			if _, err := RecoverAt(ctx, st, "srv-t", ep, target, r); !errors.Is(err, ErrStaleLocalRoot) || st.updates != before {
				t.Fatalf("%s: %v, %d writes; want ErrStaleLocalRoot and none", tc.name, err, st.updates-before)
			}
		})
	}

	// (e): THE RECORD's COPY ID IS THIS ROOT's COPY ID: refused whatever host
	// the process runs on, and whatever its marks say (the deciding form is a
	// copy that is still fresh and unmarked at the record's position: no
	// other check would stop it).
	for _, host := range []string{"srv-a", "srv-b"} {
		for _, marked := range []bool{true, false} {
			t.Run(fmt.Sprintf("the record's own copy opened on %s, marked=%t", host, marked), func(t *testing.T) {
				st, r, target := liveHeldByA(t, fmt.Sprintf("r-own-%s-%t", host, marked))
				target.ClaimID, target.Claimed, target.Fresh = "k-a", marked, !marked
				before := st.updates
				_, err := RecoverAt(ctx, st, host, ep, target, r)
				if !errors.Is(err, ErrRestoreOnRecordsCopy) || st.updates != before {
					t.Fatalf("a restore on the record's own copy, opened on %s: %v, %d writes; want ErrRestoreOnRecordsCopy and none", host, err, st.updates-before)
				}
				for _, shown := range []string{"copy id k-a", `host "srv-a"`, fmt.Sprintf("history %d", st.h.history)} {
					if !strings.Contains(err.Error(), shown) {
						t.Fatalf("the refusal does not show the record's %s: %v", shown, err)
					}
				}
			})
		}
	}
}

// THE RESTORE's WRITE: exactly the holder, the copy id, the
// epoch plus one, the history number plus one, the activity ended, the
// endpoint; the generation plus one; the image, its position, the snapshots
// and the birth byte for byte as they were. A rerun with the same arguments
// on the same copy finds its own result and restarts by rule 4, once: no
// second restore, the history number unchanged.
func TestRecoverAtIsOneWriteThatKeepsTheImage(t *testing.T) {
	ctx := context.Background()
	st, r, target := liveHeldByA(t, "r-write")
	st.h.Activity = Activity{Kind: ActSnap, Session: "s-open"} // the dead holder left a session open
	st.h.Snapshots = map[string]Snapshot{"daily": {Root: *st.h.Current, Position: st.h.Position}}
	shown := st.h.clone()
	before := st.updates
	got, err := RecoverAt(ctx, st, "srv-t", Endpoint{Data: "t:1", Control: "t:2"}, target, r)
	if err != nil || st.updates != before+1 {
		t.Fatalf("the restore: %v, %d writes; want one", err, st.updates-before)
	}
	h := *st.h
	if h.State != StateLive || h.Holder != "srv-t" || h.ClaimID != "k-t" || h.Epoch != shown.Epoch+1 || h.history != shown.history+1 || h.Gen != shown.Gen+1 ||
		h.Activity.Kind != ActIdle || h.endpoint != (Endpoint{Data: "t:1", Control: "t:2"}) {
		t.Fatalf("after the restore: state %q holder %q copy %q epoch %d history %d gen %d activity %q endpoint %+v; want Live, srv-t, k-t, epoch %d, history %d, gen %d, idle, t's endpoint",
			h.State, h.Holder, h.ClaimID, h.Epoch, h.history, h.Gen, h.Activity.Kind, h.endpoint, shown.Epoch+1, shown.history+1, shown.Gen+1)
	}
	if got.Gen != h.Gen || got.history != h.history {
		t.Fatalf("the restore answered generation %d history %d; the record is at %d, %d", got.Gen, got.history, h.Gen, h.history)
	}
	if *h.Current != *shown.Current || h.Position != shown.Position || len(h.Snapshots) != 1 || h.Snapshots["daily"].Root != shown.Snapshots["daily"].Root ||
		!bytes.Equal(h.birth, shown.birth) || h.VolumeID != shown.VolumeID {
		t.Fatalf("the restore changed the image: root %v -> %v, position %d -> %d, snapshots %v, birth equal %t", shown.Current, h.Current, shown.Position, h.Position, h.Snapshots, bytes.Equal(h.birth, shown.birth))
	}

	// The rerun: the record is this restore's own result.
	before = st.updates
	again, err := RecoverAt(ctx, st, "srv-t", Endpoint{Data: "t:1", Control: "t:2"}, target, r)
	if err != nil || st.updates != before+1 || st.h.history != shown.history+1 || st.h.Epoch != shown.Epoch+1 || st.h.Gen != shown.Gen+2 {
		t.Fatalf("the rerun on its own result: %v, %d writes, history %d epoch %d gen %d; want one restart write, history %d, epoch %d, gen %d",
			err, st.updates-before, st.h.history, st.h.Epoch, st.h.Gen, shown.history+1, shown.Epoch+1, shown.Gen+2)
	}
	if again.Holder != "srv-t" || again.ClaimID != "k-t" {
		t.Fatalf("the rerun answered holder %q copy %q", again.Holder, again.ClaimID)
	}

	// The same copy id under another host's name is NOT its own result.
	before = st.updates
	if _, err := RecoverAt(ctx, st, "srv-b", Endpoint{}, target, r); !errors.Is(err, ErrRestoreOnRecordsCopy) || st.updates != before {
		t.Fatalf("the restored copy opened under another host's name: %v, %d writes; want ErrRestoreOnRecordsCopy and none", err, st.updates-before)
	}
}

// THE ONE DECISION POINT OF THE HISTORY NUMBER: a
// restore's write must carry the history number plus exactly one; every
// other write must carry it unchanged.
func TestTheHistoryNumberMovesOnlyByARestoreAndOnlyByOne(t *testing.T) {
	ctx := context.Background()
	step := func(cause HeadWriteCause, by uint64) error {
		st, _, _ := liveHeldByA(t, fmt.Sprintf("r-hist-%s-%d", cause, by))
		before := st.updates
		_, err := runTransition(ctx, st, cause, func(h Head) (Head, bool, error) {
			n := h.clone()
			n.history = h.history + by
			n.Activity = Activity{Kind: ActIdle}
			return n, true, nil
		})
		if err != nil && st.updates != before {
			t.Fatalf("%s by %d: refused (%v) and still %d writes", cause, by, err, st.updates-before)
		}
		return err
	}
	for _, by := range []uint64{0, 2} {
		if err := step(CauseRecover, by); !errors.Is(err, ErrHistoryChanged) {
			t.Fatalf("a restore's write carrying the history number plus %d: %v; want ErrHistoryChanged", by, err)
		}
	}
	if err := step(CauseRecover, 1); err != nil {
		t.Fatalf("a restore's write carrying the history number plus one: %v", err)
	}
	for _, cause := range []HeadWriteCause{CauseClaim, CauseStartRestart, CauseCommit, CauseSessionBegin, CausePublish, CauseDeleteMarking} {
		if err := step(cause, 1); !errors.Is(err, ErrHistoryChanged) {
			t.Fatalf("a %s write raising the history number: %v; want ErrHistoryChanged", cause, err)
		}
	}
}

// THE RESTORE RACING THE OLD HOLDER's LATE COMMIT: the commit lands
// between the restore's read and the read its write is built on: the record
// has moved to another generation and position, so the restore is refused,
// shows the moved record, and writes nothing (the operator was never shown
// that image).
func TestRecoverAtRefusesARecordThatMovedUnderIt(t *testing.T) {
	ctx := context.Background()
	base, r, target := liveHeldByA(t, "r-late")
	st := &lateCommitStore{namedMemHead: base}
	st.late = func() { st.h.Position += 100; st.h.Gen++ }
	before := st.updates
	_, err := RecoverAt(ctx, st, "srv-t", Endpoint{}, target, r)
	if !errors.Is(err, ErrNotAtRestore) || st.updates != before {
		t.Fatalf("the restore after a late commit of the old holder: %v, %d writes; want ErrNotAtRestore and none", err, st.updates-before)
	}
	if !strings.Contains(err.Error(), fmt.Sprintf("generation %d", st.h.Gen)) {
		t.Fatalf("the refusal does not show the moved record's generation %d: %v", st.h.Gen, err)
	}
	if st.h.Holder != "srv-a" || st.h.history != r.History {
		t.Fatalf("the record after the refused restore: holder %q history %d; want the old holder and history", st.h.Holder, st.h.history)
	}
}

// "ITS OWN RESULT" NEEDS A REAL EARLIER RESTORE:
// a rerun restarts by rule 4 only where the record can be what
// THIS restore left: its history number is above zero and exactly one above
// the number typed, AND its generation is above the generation typed (a
// restore built on g lands at g+1 at the least). Two retries that cannot be:
//
//	the original copy at history 0, typing the CURRENT g and the history
//	number MaxUint64: plus one wraps to 0;
//	the restored copy at history 1, typing the CURRENT g and history 0: the
//	arithmetic fits, but no restore from the current g has landed.
//
// Each is refused with zero writes. A genuine landed retry still restarts,
// also after later cuts moved the generation and the position.
func TestRecoverAtOwnResultNeedsARealEarlierRestore(t *testing.T) {
	ctx := context.Background()
	ep := Endpoint{Data: "t:1", Control: "t:2"}

	t.Run("the original copy, the history number typed as the largest number", func(t *testing.T) {
		st, r, target := liveHeldByA(t, "r-wrap")
		target.ClaimID, target.Claimed, target.Fresh = "k-a", true, false // A's own marked root
		r.History = ^uint64(0)
		// With the CURRENT generation typed the generation test refuses it too;
		// with an OLDER one typed only the history test stands between this
		// copy and a restart.
		for _, older := range []uint64{0, 1} {
			typed := r
			typed.At.Gen -= older
			before := st.updates
			if _, err := RecoverAt(ctx, st, "srv-a", ep, target, typed); !errors.Is(err, ErrRestoreOnRecordsCopy) || st.updates != before {
				t.Fatalf("the original copy with history typed as the largest number and generation %d (the record at %d): %v, %d writes; want ErrRestoreOnRecordsCopy and none (plus one must not wrap to the record's 0)", typed.At.Gen, st.h.Gen, err, st.updates-before)
			}
		}
	})

	t.Run("the restored copy, the current generation typed", func(t *testing.T) {
		st, r, target := liveHeldByA(t, "r-current-g")
		if _, err := RecoverAt(ctx, st, "srv-t", ep, target, r); err != nil {
			t.Fatalf("setup: the restore: %v", err)
		}
		typed := Restore{At: At{VolumeID: st.h.VolumeID, Gen: st.h.Gen}, History: st.h.history - 1, OldHolder: "srv-a", Fenced: FencedOff}
		before := st.updates
		if _, err := RecoverAt(ctx, st, "srv-t", ep, target, typed); !errors.Is(err, ErrRestoreOnRecordsCopy) || st.updates != before {
			t.Fatalf("the restored copy typing the record's CURRENT generation %d: %v, %d writes; want ErrRestoreOnRecordsCopy and none (a restore from g lands above g)", st.h.Gen, err, st.updates-before)
		}
	})

	t.Run("a genuine landed retry, after later cuts", func(t *testing.T) {
		st, r, target := liveHeldByA(t, "r-later-cuts")
		if _, err := RecoverAt(ctx, st, "srv-t", ep, target, r); err != nil {
			t.Fatalf("setup: the restore: %v", err)
		}
		st.h.Gen += 4 // the restored holder cut twice since
		st.h.Position += 20
		target.Position, target.Fresh, target.Claimed = st.h.Position, false, true // its copy served and covers the record
		before := st.updates
		if _, err := RecoverAt(ctx, st, "srv-t", ep, target, r); err != nil || st.updates != before+1 || st.h.history != r.History+1 {
			t.Fatalf("the rerun of a landed restore after later cuts: %v, %d writes, history %d; want rule 4's one restart write and history %d", err, st.updates-before, st.h.history, r.History+1)
		}
	})
}

// Recover as a pure step (the closure of the restore's transition): on a
// named Live record held by another copy, the next epoch's holder takes it:
// exactly epoch, holder, copy id, endpoint and history number change, any
// open activity ends, and everything else is as it was. It refuses the
// record's own copy, a caller not at the next epoch, a detached record (a
// detached record is claimed), and a record that is not named.
func TestRecover_Closure(t *testing.T) {
	st, _, _ := liveHeldByA(t, "r-closure")
	h := st.h.clone()
	t2 := HolderID{Epoch: h.Epoch + 1, Holder: "srv-t", ClaimID: "k-t", Endpoint: Endpoint{Data: "t:1", Control: "t:2"}}
	for name, open := range map[string]Activity{"idle": {Kind: ActIdle}, "an open session": {Kind: ActSnap, Session: "s1"}, "an open cleaning": {Kind: ActClean, Session: "c1"}} {
		from := h.clone()
		from.Activity = open
		next, changed, err := from.Recover(t2)
		want := from.clone()
		want.Epoch, want.Holder, want.ClaimID = t2.Epoch, t2.Holder, t2.ClaimID
		want.Activity, want.endpoint, want.history = Activity{Kind: ActIdle}, t2.Endpoint, from.history+1
		if err != nil || !changed || !reflect.DeepEqual(next, want) {
			t.Fatalf("Recover over %s: %+v %t %v; want only epoch, holder, copy id, endpoint and history changed, the activity ended", name, next, changed, err)
		}
	}
	if _, _, err := h.Recover(HolderID{Epoch: h.Epoch + 1, Holder: "srv-t", ClaimID: h.ClaimID}); !errors.Is(err, ErrRestoreOnRecordsCopy) {
		t.Fatalf("Recover by the record's own copy: %v; want ErrRestoreOnRecordsCopy", err)
	}
	// THE NEXT-EPOCH GUARD, on a NAMED LIVE record at epoch 3 and a caller that is valid in every other way (a
	// host, a distinct copy id): an OLDER epoch, the SAME epoch and an epoch two above are each refused by
	// this guard and nothing before it (the stale-holder table's rows run
	// on unnamed heads with an empty copy id and are refused earlier).
	at3 := h.clone()
	at3.Epoch = 3
	if _, changed, err := at3.Recover(HolderID{Epoch: 4, Holder: "srv-t", ClaimID: "k-t"}); err != nil || !changed {
		t.Fatalf("Recover at the next epoch over a named Live record at epoch 3: %t %v; want it accepted", changed, err)
	}
	for _, epoch := range []uint64{1, 2, 3, 5} {
		_, _, err := at3.Recover(HolderID{Epoch: epoch, Holder: "srv-t", ClaimID: "k-t"})
		if !errors.Is(err, ErrNotAtRestore) || !strings.Contains(err.Error(), "the restore is built on epoch") {
			t.Fatalf("Recover at epoch %d over a named Live record at epoch 3 by a valid other copy: %v; want it refused by the next-epoch guard", epoch, err)
		}
	}
	detached := h.clone()
	detached.State = StateDetached
	if _, _, err := detached.Recover(t2); !errors.Is(err, ErrDetached) || !errors.Is(err, ErrNotAtRestore) {
		t.Fatalf("Recover of a detached record: %v; want ErrDetached and ErrNotAtRestore", err)
	}
	if _, _, err := idleHead().Recover(HolderID{Epoch: idleHead().Epoch + 1, Holder: "srv-t", ClaimID: "k-t"}); !errors.Is(err, ErrNotAtRestore) {
		t.Fatalf("Recover of a record that is not named: %v; want ErrNotAtRestore", err)
	}
}

// The restore's write killed at its one record write, before it applies and
// applied with its reply lost. NOT APPLIED: the record is as it was, and the
// same restore sent again lands: one write, the generation and the history
// number each one above. APPLIED: the record names the new holder at history
// + 1; the pure step is NOT repeated (the record's copy is never restored
// on: refused, no write): the rerun is the dispatch's, which finds its own
// result and continues by rule 4's restart, one write, the history number
// unchanged.
func TestRunRecover_InterruptAtEveryStep(t *testing.T) {
	ctx := context.Background()
	for _, after := range []bool{false, true} {
		t.Run(fmt.Sprintf("write1/after=%t", after), func(t *testing.T) {
			src, r, target := liveHeldByA(t, "r-interrupt")
			start := src.h.clone()
			h := start.clone()
			st := &memHead{h: &h, killAt: 1, after: after}
			t2 := HolderID{Epoch: start.Epoch + 1, Holder: "srv-t", ClaimID: target.ClaimID}
			if _, err := RunRecover(ctx, st, t2); !errors.Is(err, errKilled) {
				t.Fatalf("killed restore: %v", err)
			}
			st.restart()
			if !after {
				if st.h.Gen != start.Gen || st.h.history != start.history || st.h.Holder != start.Holder {
					t.Fatalf("the record after a restore killed before it applied: %+v; want it unchanged", *st.h)
				}
				before := st.updates
				got, err := RunRecover(ctx, st, t2)
				if err != nil || st.updates != before+1 || got.Gen != start.Gen+1 || got.history != start.history+1 || got.Holder != "srv-t" {
					t.Fatalf("the restore sent again: %+v %v (%d writes); want one write, generation %d, history %d, held by srv-t", got, err, st.updates-before, start.Gen+1, start.history+1)
				}
				return
			}
			if st.h.Gen != start.Gen+1 || st.h.history != start.history+1 || st.h.Holder != "srv-t" || st.h.ClaimID != target.ClaimID {
				t.Fatalf("the record after a restore applied with its reply lost: %+v; want generation %d, history %d, held by srv-t with its copy", *st.h, start.Gen+1, start.history+1)
			}
			before := st.updates
			if _, err := RunRecover(ctx, st, HolderID{Epoch: st.h.Epoch + 1, Holder: "srv-t", ClaimID: target.ClaimID}); !errors.Is(err, ErrRestoreOnRecordsCopy) || st.updates != before {
				t.Fatalf("the pure step repeated on its own result: %v (%d writes); want ErrRestoreOnRecordsCopy and none", err, st.updates-before)
			}
			got, err := RecoverAt(ctx, st, "srv-t", Endpoint{Data: "t:1", Control: "t:2"}, target, r)
			if err != nil || st.updates != before+1 || got.Gen != start.Gen+2 || got.history != start.history+1 {
				t.Fatalf("the rerun through the dispatch: %+v %v (%d writes); want rule 4's one restart write at generation %d, history %d kept", got, err, st.updates-before, start.Gen+2, start.history+1)
			}
		})
	}
}
