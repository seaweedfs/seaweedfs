package layout

import (
	"context"
	"testing"
)

// detachedWithSnapshot is writtenDetached whose detaching commit also names
// snapshot "snap1".
func detachedWithSnapshot(t *testing.T) namedMemHead {
	t.Helper()
	h := namedRecord(t, "v8a-snap")
	st := namedMemHead{&memHead{h: &h}}
	holder := HolderID{Epoch: 2, Holder: "srv-w", ClaimID: "k-w"}
	root := RootName{Hash: Sum([]byte("written")), SessionGen: 3}
	ctx := context.Background()
	for _, step := range []struct {
		cause HeadWriteCause
		t     func(Head) (Head, bool, error)
	}{
		{CauseClaim, func(h Head) (Head, bool, error) { return h.Claim(holder) }},
		{CauseSessionBegin, func(h Head) (Head, bool, error) { return h.Begin(holder, "") }}, // a named record names its own session
		{CauseCommit, func(h Head) (Head, bool, error) {
			return h.Commit(holder, h.Activity.Session, root, 9, "snap1", SnapshotMeta{}, StateDetached)
		}},
	} {
		if _, err := runTransition(ctx, st, step.cause, step.t); err != nil {
			t.Fatalf("%s: %v", step.cause, err)
		}
	}
	return st
}

func claimArgs(t *testing.T, st namedMemHead) (At, LocalRoot) {
	t.Helper()
	v, _, err := st.ReadVolumeRecord(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return At{VolumeID: st.h.VolumeID, Gen: st.h.Gen}, LocalRoot{Geometry: v.Geometry, ClaimID: "k-t", Fresh: true, Position: st.h.Position, CanStartFrom: anyStart}
}

// 4g: a claim and a volume delete prepared at the same g, both orders:
// exactly one lands.
func TestStartAtRacesAVolumeDelete(t *testing.T) {
	ctx := context.Background()
	t.Run("the delete lands first", func(t *testing.T) {
		st := writtenDetached(t, "v8a-race1")
		at, local := claimArgs(t, st)
		st.hook = func() { // between the claim's read and its write
			if _, err := RunMarkDeletingDetached(ctx, st); err != nil {
				t.Fatal(err)
			}
		}
		_, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at)
		if err == nil || st.h.State != StateDeleting {
			t.Fatalf("claim %v, record %q; want the claim refused and the record Deleting", err, st.h.State)
		}
	})
	t.Run("the claim lands first", func(t *testing.T) {
		st := writtenDetached(t, "v8a-race2")
		at, local := claimArgs(t, st)
		st.hook = func() {
			if _, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at); err != nil {
				t.Fatal(err)
			}
		}
		_, err := RunMarkDeletingDetached(ctx, st)
		if err == nil || st.h.State != StateLive || st.h.Holder != "srv-t" {
			t.Fatalf("delete %v, record %q %q; want the delete refused and the record Live, srv-t", err, st.h.State, st.h.Holder)
		}
	})
}

// 4h: a claim and a snapshot delete at the same g, both orders: exactly one
// lands.
func TestStartAtRacesASnapshotDelete(t *testing.T) {
	ctx := context.Background()
	t.Run("the snapshot delete lands first", func(t *testing.T) {
		st := detachedWithSnapshot(t)
		at, local := claimArgs(t, st)
		sg := st.h.Snapshots["snap1"].Gen
		st.hook = func() {
			if _, err := RunDeleteNamedSnapshotAt(ctx, st, "snap1", sg); err != nil {
				t.Fatal(err)
			}
		}
		_, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at)
		if _, still := st.h.Snapshots["snap1"]; err == nil || still || st.h.State != StateDetached {
			t.Fatalf("claim %v, snapshot kept %t, record %q; want the claim refused, the snapshot gone, Detached", err, still, st.h.State)
		}
	})
	t.Run("the claim lands first", func(t *testing.T) {
		st := detachedWithSnapshot(t)
		at, local := claimArgs(t, st)
		sg := st.h.Snapshots["snap1"].Gen
		st.hook = func() {
			if _, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at); err != nil {
				t.Fatal(err)
			}
		}
		_, err := RunDeleteNamedSnapshotAt(ctx, st, "snap1", sg)
		if _, still := st.h.Snapshots["snap1"]; err == nil || !still || st.h.Holder != "srv-t" {
			t.Fatalf("snapshot delete %v, snapshot kept %t, holder %q; want the delete refused, the snapshot kept, srv-t holding", err, still, st.h.Holder)
		}
	})
}

// 4f: the first opening's write gets no answer and did not land (the process
// stops); the record then moves on (another holder claims and detaches). The
// next process with the SAME at decides from a fresh read: refused, and it
// sends no write.
func TestStartAtDecidesAfreshAfterAStop(t *testing.T) {
	ctx := context.Background()
	st, at, local := movedAt(t)
	st.killAt, st.after = st.updates+1, false // the claim's write: no answer, not applied
	if _, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at); err == nil {
		t.Fatal("setup: the lost claim reported success")
	}
	st.dead = false
	moved := st.h.clone()
	moved.Gen += 2 // another holder's claim and detach
	*st.h = moved
	writes := st.updates
	if _, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at); err == nil {
		t.Fatal("the next process opened on a record that moved past its at")
	}
	if st.updates != writes {
		t.Fatal("the next process sent a write: the stopped claim was resent")
	}
}

// 5: two targets claim at the same g: exactly one lands; the loser is refused
// and the record holds only the winner.
func TestStartAtTwoTargetsAtOneVersion(t *testing.T) {
	ctx := context.Background()
	st := writtenDetached(t, "v8a-two")
	at, local := claimArgs(t, st)
	other := local
	other.ClaimID = "k-u"
	st.hook = func() { // between srv-t's read and its write, srv-u claims
		if _, err := StartAt(ctx, st, "srv-u", Endpoint{}, other, at); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at); err == nil {
		t.Fatal("both targets' claims were accepted")
	}
	if st.h.Holder != "srv-u" || st.h.ClaimID != "k-u" {
		t.Fatalf("the record holds %q %q; want the winner srv-u k-u only", st.h.Holder, st.h.ClaimID)
	}
}
