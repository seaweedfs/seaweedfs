package layout

import (
	"context"
	"testing"
)

// A DELETING RECORD HAS EXACTLY ONE SUCCESSOR, Deleted; a Deleted record has
// none; A PUBLISHED RECORD HAS NONE: no entry point of the kernel writes on
// any of them, except the write to Deleted on a Deleting record.
//
// It is the check of the ONE EXCEPTION in a named volume's delete: a command
// never builds a write on a generation newer than the one it was authorised
// at, except the delete's finishing write, which stands on the Deleting
// record's generation (one the caller never named). That is sound only
// because nothing else can move a Deleting record.
//
// The loop is the kernel table's own registry: every row of the table on a
// deleting, a deleted and a published HEAD, then every composed entry point
// (the named volume's transitions) on a named record in the three states. A new entry point
// without a case here fails the test.
func TestADeletingRecordHasOneSuccessor(t *testing.T) {
	for _, state := range []string{"deleting", "deleted"} {
		for _, e := range kernelEntries {
			if kernelUnreachable[e][state] {
				continue // a deleting source has no dependents (TestDeleteVolume)
			}
			got := kernelCell(t, state, e)
			if want := state == "deleting" && e == "MarkDeleted"; (got == "write") != want {
				t.Errorf("%s on a %s HEAD: %s; only the Deleted write on a Deleting record writes", e, state, got)
			}
		}
	}

	// PUBLISHED IS ABSORBING: no entry writes a successor of a Published
	// record. The delete's mark is sent on state Detached only, and that is
	// safe for a published image only if it can never be Detached again.
	for _, e := range kernelEntries {
		if got := kernelCell(t, "published", e); got == "write" {
			t.Errorf("%s on a PUBLISHED record writes; nothing writes on a published image", e)
		}
	}

	ctx := context.Background()
	at := func(h Head) At { return At{VolumeID: h.VolumeID, Gen: h.Gen} }
	named := map[string]func(st *memHead, h Head) error{
		"RunRestart": func(st *memHead, h Head) error {
			_, err := RunRestart(ctx, st, HolderID{Epoch: h.Epoch, Holder: h.Holder, ClaimID: h.ClaimID})
			return err
		},
		"RunClaim": func(st *memHead, h Head) error {
			_, err := RunClaim(ctx, st, &fakeLease{ended: true}, HolderID{Epoch: h.Epoch + 1, Holder: "srv-b", ClaimID: "k-b"})
			return err
		},
		"StartAt": func(st *memHead, h Head) error {
			_, err := StartAt(ctx, st, "srv-b", Endpoint{}, LocalRoot{Geometry: tableGeometry, ClaimID: "k-b", Fresh: true, CanStartFrom: anyStart}, at(h))
			return err
		},
		"RunPublish": func(st *memHead, h Head) error { _, err := RunPublish(ctx, st, h.VolumeID, h.Gen); return err },
		"RunRecover": func(st *memHead, h Head) error { // A restore is of a Live record only
			_, err := RunRecover(ctx, st, HolderID{Epoch: h.Epoch + 1, Holder: "srv-b", ClaimID: "k-b"})
			return err
		},
		"RunDeleteNamedSnapshotAt": func(st *memHead, h Head) error {
			_, err := RunDeleteNamedSnapshotAt(ctx, st, "s", h.Snapshots["s"].Gen)
			return err
		},
		"RunRetireNamedSnapshotAt": func(st *memHead, h Head) error {
			_, err := RunRetireNamedSnapshotAt(ctx, st, "s", h.Snapshots["s"].Gen, 2)
			return err
		},
		"RunMarkDeletingDetached": func(st *memHead, h Head) error { _, err := RunMarkDeletingDetached(ctx, st); return err },
		"RunMarkDeletingDetachedAt": func(st *memHead, h Head) error {
			_, _, err := RunMarkDeletingDetachedAt(ctx, st, at(h))
			return err
		},
		"RunMarkDeletedAt": func(st *memHead, h Head) error { _, _, err := RunMarkDeletedAt(ctx, st, h.Gen); return err },
	}
	for name := range kernelComposed {
		if name != "DeleteVolume" && named[name] == nil { // DeleteVolume composes rows of the table above
			t.Errorf("composed entry point %s has no case against a Deleting and a Deleted record", name)
		}
	}
	for _, state := range []string{StateDeleting, StateDeleted, StatePublished} {
		for name, run := range named {
			h, err := NamedBirth(idFor("v"), tableGeometry)
			if err != nil {
				t.Fatal(err)
			}
			h.Gen, h.State = 5, state
			if state == StatePublished {
				h.Epoch, h.Holder, h.ClaimID = 0, "", "" // a published image has no holder
			}
			h.Snapshots = map[string]Snapshot{"s": {Root: RootName{Hash: Sum([]byte("r")), SessionGen: 2}, Gen: 3}}
			start := h.clone()
			st := &memHead{h: &start}
			err = run(st, h)
			want := state == StateDeleting && name == "RunMarkDeletedAt"
			if wrote := st.updates != 0; wrote != want {
				t.Errorf("%s on a named %s record: %d record writes (%v); only the Deleted write on a Deleting record writes", name, state, st.updates, err)
			}
			if want && (err != nil || st.h.State != StateDeleted) {
				t.Errorf("%s on a named %s record: state %q, %v; want Deleted", name, state, st.h.State, err)
			}
			if !want && st.h.State != state {
				t.Errorf("%s on a named %s record left it %q", name, state, st.h.State)
			}
		}
	}
}
