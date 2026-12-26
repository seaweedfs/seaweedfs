package layout

import (
	"errors"
	"testing"
)

// The named deletes as pure transitions, on hand-made records (no named path
// creates a dependent: restore from or into a named volume is refused).

func namedDeleteHead() Head {
	r := RootName{Hash: Sum([]byte("r")), SessionGen: 5}
	return Head{Gen: 12, State: StateLive, Epoch: 1, Holder: "a", ClaimID: "k-a", Current: &r,
		Snapshots: map[string]Snapshot{"s": {Root: r, Gen: 10}}}
}

// A snapshot with a dependent is not deleted.
func TestNamedSnapshotDeleteRefusedWithADependent(t *testing.T) {
	h := namedDeleteHead()
	s := h.Snapshots["s"]
	s.Dependents = []Dependent{{Target: "t", TargetID: idFor("t")}}
	h.Snapshots["s"] = s
	if _, _, err := h.DeleteNamedSnapshotAt("s", 10); !errors.Is(err, ErrHasDependents) {
		t.Fatalf("delete of a snapshot with a dependent: %v; want ErrHasDependents", err)
	}
}

// At the transition: the g recorded with the name decides; a name-only delete is
// refused; a wrong g leaves the record unchanged.
func TestDeleteNamedSnapshotAt_Closure(t *testing.T) {
	h := namedDeleteHead()
	if _, _, err := h.DeleteNamedSnapshotAt("s", 0); !errors.Is(err, ErrSnapshotGenerationMissing) {
		t.Fatalf("name-only: %v; want ErrSnapshotGenerationMissing", err)
	}
	if next, changed, err := h.DeleteNamedSnapshotAt("s", 9); err != nil || changed || next.Snapshots["s"].Gen != 10 {
		t.Fatalf("wrong g: changed %t, %v; want unchanged", changed, err)
	}
	next, changed, err := h.DeleteNamedSnapshotAt("s", 10)
	if _, still := next.Snapshots["s"]; err != nil || !changed || still {
		t.Fatalf("right g: changed %t, still %t, %v", changed, still, err)
	}
}

// Refused busy while a session is open, judged on the record the write is
// computed from; retention likewise.
func TestRetireNamedSnapshotAt_Closure(t *testing.T) {
	h := namedDeleteHead()
	h.Activity = Activity{Kind: ActSnap, Session: "s-12"}
	if _, _, err := h.DeleteNamedSnapshotAt("s", 10); !errors.Is(err, ErrBusy) {
		t.Fatalf("snapshot delete with a session open: %v; want ErrBusy", err)
	}
	if _, _, err := h.RetireNamedSnapshotAt("s", 10, 1); !errors.Is(err, ErrBusy) {
		t.Fatalf("retire with a session open: %v; want ErrBusy", err)
	}
	h.Activity = Activity{Kind: ActIdle}
	if _, changed, err := h.RetireNamedSnapshotAt("s", 10, 1); err != nil || !changed {
		t.Fatalf("retire on an idle record: changed %t, %v", changed, err)
	}
}

// Deleting from Detached only (the own
// holder's Live delete is cut); any Live, held record, or a dependent, refused.
func TestMarkDeletingDetached_Closure(t *testing.T) {
	h := namedDeleteHead()
	if _, _, err := h.MarkDeletingDetached(); !errors.Is(err, ErrHolderActive) {
		t.Fatalf("Live held (by whoever deletes): %v; want ErrHolderActive", err)
	}
	d := h.clone()
	d.State = StateDetached
	if next, changed, err := d.MarkDeletingDetached(); err != nil || !changed || next.State != StateDeleting {
		t.Fatalf("Detached: %+v %t %v", next.State, changed, err)
	}
	s := d.Snapshots["s"]
	s.Dependents = []Dependent{{Target: "t", TargetID: idFor("t")}}
	d.Snapshots["s"] = s
	if _, _, err := d.MarkDeletingDetached(); !errors.Is(err, ErrHasDependents) {
		t.Fatalf("a dependent: %v; want ErrHasDependents", err)
	}
}

// The write to Deleted is on the exact g of the Deleting record it
// follows; on a moved record it is refused; on Deleted it is the same write.
func TestMarkDeletedAt_Closure(t *testing.T) {
	h := namedDeleteHead()
	h.State = StateDeleting
	if _, _, err := h.MarkDeletedAt(11); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("Deleted on a moved record (Deleting at 12, asked at 11): %v; want ErrPrecondition", err)
	}
	next, changed, err := h.MarkDeletedAt(12)
	if err != nil || !changed || next.State != StateDeleted {
		t.Fatalf("Deleted at the Deleting g: %+v %t %v", next.State, changed, err)
	}
	done := next.clone()
	done.Gen = 13
	if _, changed, err := done.MarkDeletedAt(12); err != nil || changed {
		t.Fatalf("a second finisher on Deleted: changed %t, %v; want the same write (no change)", changed, err)
	}
}

func TestRunDeleteNamedSnapshotAt_InterruptAtEveryStep(t *testing.T) {
	h := idleHead()
	h.Version = HeadVersion1
	h.Snapshots = map[string]Snapshot{"daily": {Root: RootName{}, Gen: 7}}
	interruptHead(t, h, func(st HeadStore) error { _, err := RunDeleteNamedSnapshotAt(t.Context(), st, "daily", 7); return err }, func(t *testing.T, next Head) {
		if _, found := next.Snapshots["daily"]; found {
			t.Fatal("target still present")
		}
	})
}

func TestRunRetireNamedSnapshotAt_InterruptAtEveryStep(t *testing.T) {
	h := idleHead()
	h.Version = HeadVersion1
	h.Snapshots = map[string]Snapshot{"auto": {Root: RootName{Hash: Sum([]byte("r"))}, Gen: 7, Meta: SnapshotMeta{CreatedNs: 1}}}
	interruptHead(t, h, func(st HeadStore) error {
		_, err := RunRetireNamedSnapshotAt(t.Context(), st, "auto", 7, 2)
		return err
	}, func(t *testing.T, next Head) {
		if _, found := next.Snapshots["auto"]; found {
			t.Fatal("snapshot still in HEAD")
		}
	})
}

func TestRunMarkDeletingDetached_InterruptAtEveryStep(t *testing.T) {
	interruptHead(t, detachedHead(4, 9, "k"), func(st HeadStore) error { _, err := RunMarkDeletingDetached(t.Context(), st); return err }, func(t *testing.T, next Head) {
		if next.State != StateDeleting {
			t.Fatalf("state %q", next.State)
		}
	})
}

// A delete names its target as a claim does: Deleting is entered only from
// the record Detached at exactly (id, generation); a record that moved on or
// another volume is ErrNotAtVersion; the same volume already Deleting or
// Deleted is a replay; a Live one is refused as by MarkDeletingDetached.
func TestMarkDeletingDetachedAt_Closure(t *testing.T) {
	d := detachedHead(4, 9, "k")
	at := At{VolumeID: d.VolumeID, Gen: d.Gen}
	if next, changed, err := d.MarkDeletingDetachedAt(at); err != nil || !changed || next.State != StateDeleting {
		t.Fatalf("Detached at the version named: %q %t %v", next.State, changed, err)
	}
	moved := d.clone()
	moved.Gen = d.Gen + 3 // claimed, written, detached again
	if _, changed, err := moved.MarkDeletingDetachedAt(at); !errors.Is(err, ErrNotAtVersion) || changed {
		t.Fatalf("Detached at a later generation: changed %t, %v; want ErrNotAtVersion", changed, err)
	}
	if _, changed, err := d.MarkDeletingDetachedAt(At{VolumeID: idFor("another"), Gen: d.Gen}); !errors.Is(err, ErrNotAtVersion) || changed {
		t.Fatalf("another volume: changed %t, %v; want ErrNotAtVersion", changed, err)
	}
	for _, state := range []string{StateDeleting, StateDeleted} {
		r := moved.clone()
		r.State = state
		if _, changed, err := r.MarkDeletingDetachedAt(at); err != nil || changed {
			t.Fatalf("the same volume already %s: changed %t, %v; want a replay", state, changed, err)
		}
		if _, changed, err := r.MarkDeletingDetachedAt(At{VolumeID: idFor("another"), Gen: r.Gen}); !errors.Is(err, ErrNotAtVersion) || changed {
			t.Fatalf("another volume's version over a %s record: changed %t, %v; want ErrNotAtVersion", state, changed, err)
		}
	}
	live := d.clone()
	live.State = StateLive
	if _, _, err := live.MarkDeletingDetachedAt(At{VolumeID: live.VolumeID, Gen: live.Gen}); !errors.Is(err, ErrHolderActive) {
		t.Fatalf("Live: %v; want ErrHolderActive", err)
	}
}

func TestRunMarkDeletingDetachedAt_InterruptAtEveryStep(t *testing.T) {
	h := detachedHead(4, 9, "k")
	interruptHead(t, h, func(st HeadStore) error {
		_, _, err := RunMarkDeletingDetachedAt(t.Context(), st, At{VolumeID: h.VolumeID, Gen: h.Gen})
		return err
	}, func(t *testing.T, next Head) {
		if next.State != StateDeleting {
			t.Fatalf("state %q", next.State)
		}
	})
}

func TestRunMarkDeletedAt_InterruptAtEveryStep(t *testing.T) {
	h := deletingHead()
	interruptHead(t, h, func(st HeadStore) error { _, _, err := RunMarkDeletedAt(t.Context(), st, h.Gen); return err }, func(t *testing.T, next Head) {
		if next.State != StateDeleted {
			t.Fatalf("state %q", next.State)
		}
	})
}

// Deleting is entered from Detached ONLY: a record never
// claimed (Live, no holder) is refused too.
func TestMarkDeletingDetachedRefusesAFreshLiveRecord(t *testing.T) {
	h := Unclaimed(idFor("v"), nil)
	h.Version = HeadVersion1
	if _, _, err := h.MarkDeletingDetached(); !errors.Is(err, ErrHolderActive) {
		t.Fatalf("a never-claimed Live record: %v; want refused", err)
	}
}
