package layout

import (
	"context"
	"errors"
	"testing"
)

// countedHead counts the reads a transition makes of the record (the memHead
// under it counts the writes sent).
type countedHead struct {
	*memHead
	reads int
}

func (c *countedHead) ReadHead(ctx context.Context) (Head, bool, error) {
	c.reads++
	return c.memHead.ReadHead(ctx)
}

// A RELEASE AGAINST A DELETED RECORD SENDS NOTHING (the kernel table marks the
// cell unreachable; no test drove it). The record is brought to Deleted by the
// kernel's own marks from Detached and idle, with a snapshot and no dependent.
// Then RunReleaseDependent, the entry of the fork-release path and of the
// delete's own loop over its sources: it returns the record unchanged, sends
// no write, and is not tried again (one read, zero writes).
//
// WHY it sends nothing: the release has no check of the state; it writes only
// where it finds the target among a snapshot's dependents, and a Deleted
// record has none. The two premises are driven here too: a record that has a
// dependent is not marked Deleting (refused, no write), and a dependent is not
// added to a Deleted record (refused, no write).
func TestAReleaseAgainstADeletedRecordSendsNothing(t *testing.T) {
	ctx := context.Background()
	o, h, _, _ := removeFixture(t)
	h.Activity, h.State = Activity{Kind: ActIdle}, StateDetached
	h.Epoch, h.Holder, h.ClaimID = 0, "", ""
	if len(h.Snapshots) == 0 {
		t.Fatal("the fixture has no snapshot: the release would have nothing to look at")
	}
	r, err := NewReader(removeBase, "v1", o.fetch)
	if err != nil {
		t.Fatal(err)
	}
	target := Dependent{Target: "t", TargetID: idFor("t")}

	// PREMISE 1: a record that has a dependent is not marked Deleting.
	with := h.clone()
	for n, s := range with.Snapshots {
		d := target
		d.Root = s.Root
		s.Dependents = []Dependent{d}
		with.Snapshots[n] = s
		break
	}
	ws := &countedHead{memHead: &memHead{h: &with}}
	if _, err := RunMarkDeleting(ctx, ws, &fakeMaster{}); !errors.Is(err, ErrHasDependents) || ws.updates != 0 {
		t.Fatalf("a delete mark on a record that has a dependent: %v, %d writes; want ErrHasDependents and none", err, ws.updates)
	}

	// THE RECORD, Deleted by the kernel's own two marks.
	st := &countedHead{memHead: &memHead{h: h}}
	if _, err := RunMarkDeleting(ctx, st, &fakeMaster{}); err != nil {
		t.Fatalf("setup: the delete mark: %v", err)
	}
	if _, err := RunMarkDeleted(ctx, st); err != nil {
		t.Fatalf("setup: the deleted mark: %v", err)
	}
	if st.h.State != StateDeleted {
		t.Fatalf("setup: the record is %q; want deleted", st.h.State)
	}
	gen, writes := st.h.Gen, st.updates
	st.reads = 0

	// THE RELEASE: unchanged, nothing sent, not tried again.
	got, err := RunReleaseDependent(ctx, st, target.TargetID)
	if err != nil {
		t.Fatalf("a release against a Deleted record: %v; want the record unchanged and no error", err)
	}
	if st.updates != writes || st.reads != 1 {
		t.Fatalf("a release against a Deleted record: %d writes sent, %d reads; want zero writes and one read (not tried again)", st.updates-writes, st.reads)
	}
	if got.State != StateDeleted || got.Gen != gen || st.h.State != StateDeleted || st.h.Gen != gen {
		t.Fatalf("a release against a Deleted record: returned (%q, generation %d), the record is (%q, generation %d); want deleted at generation %d, unchanged", got.State, got.Gen, st.h.State, st.h.Gen, gen)
	}

	// PREMISE 2: a dependent is not added to a Deleted record.
	if _, err := RunAddDependent(ctx, st, r, "daily", target); !errors.Is(err, ErrVolumeDeleting) || st.updates != writes {
		t.Fatalf("a dependent added to a Deleted record: %v, %d writes; want ErrVolumeDeleting and none", err, st.updates-writes)
	}
	if st.h.State != StateDeleted || st.h.Gen != gen {
		t.Fatalf("after both calls the record is (%q, generation %d); want deleted at generation %d", st.h.State, st.h.Gen, gen)
	}
}
