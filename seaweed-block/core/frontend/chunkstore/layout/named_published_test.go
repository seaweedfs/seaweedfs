package layout

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

// Block 1.2 fork codec: the state Published (named records only, reached
// from Detached and idle by one conditional write bound to the record the
// command read, never left) and the optional base in the birth.

// writtenDetached is a named volume that was really claimed, written and
// detached: its record remembers the last holder's tuple.
func writtenDetached(t *testing.T, name string) namedMemHead {
	t.Helper()
	h := namedRecord(t, name)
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
			return h.Commit(holder, h.Activity.Session, root, 9, "", SnapshotMeta{}, StateDetached)
		}},
	} {
		if _, err := runTransition(ctx, st, step.cause, step.t); err != nil {
			t.Fatalf("%s: %v", step.cause, err)
		}
	}
	if !DetachedBy(*st.h, holder) {
		t.Fatalf("fixture is not a written detach of %+v: %+v", holder, *st.h)
	}
	return st
}

func TestPublishAfterARealDetachClearsTheRememberedHolder(t *testing.T) {
	st := writtenDetached(t, "img")
	before := *st.h
	sends := st.updates
	got, err := RunPublish(context.Background(), st, before.VolumeID, before.Gen)
	if err != nil || st.updates != sends+1 {
		t.Fatalf("publish: %v, %d sends", err, st.updates-sends)
	}
	if got.State != StatePublished || got.Holder != "" || got.ClaimID != "" || got.Epoch != 0 {
		t.Fatalf("published record %+v: want Published with the remembered tuple cleared", got)
	}
	if before.Epoch == 0 {
		t.Fatal("fixture detached at epoch 0")
	}
	// A cold reader decodes the published record from its bytes.
	if cold, _, err := DecodeNamedHead(encoded(t, *st.h), st.h.Gen, nil); err != nil || cold.State != StatePublished || cold.Epoch != 0 {
		t.Fatalf("cold decode of the published record: %v %+v", err, cold)
	}
	if got.Current == nil || *got.Current != *before.Current || got.Position != before.Position {
		t.Fatalf("publish moved the image: %+v -> %+v", before.Current, got.Current)
	}
	// A rerun reads Published and writes nothing.
	if _, err := RunPublish(context.Background(), st, before.VolumeID, before.Gen); err != nil || st.updates != sends+1 {
		t.Fatalf("rerun: %v, %d sends; want nil, none", err, st.updates-sends-1)
	}
}

func TestStalePublishIsRefused(t *testing.T) {
	st := writtenDetached(t, "img")
	read := *st.h
	// A claim and a detach land after the command's read.
	again := HolderID{Epoch: 5, Holder: "srv-x", ClaimID: "k-x"}
	ctx := context.Background()
	for cause, step := range map[HeadWriteCause]func(Head) (Head, bool, error){
		CauseClaim: func(h Head) (Head, bool, error) { return h.Claim(again) },
	} {
		if _, err := runTransition(ctx, st, cause, step); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := runTransition(ctx, st, CauseSessionBegin, func(h Head) (Head, bool, error) { return h.Begin(again, "") }); err != nil {
		t.Fatal(err)
	}
	if _, err := runTransition(ctx, st, CauseCommit, func(h Head) (Head, bool, error) {
		return h.Commit(again, h.Activity.Session, *h.Current, h.Position, "", SnapshotMeta{}, StateDetached)
	}); err != nil {
		t.Fatal(err)
	}
	if st.h.State != StateDetached || st.h.Gen == read.Gen {
		t.Fatalf("fixture: %+v", *st.h)
	}
	sends := st.updates
	if _, err := RunPublish(ctx, st, read.VolumeID, read.Gen); !errors.Is(err, ErrStalePublish) || st.updates != sends {
		t.Fatalf("stale publish: %v, %d sends; want ErrStalePublish, none", err, st.updates-sends)
	}
	if _, err := RunPublish(ctx, st, idFor("other"), st.h.Gen); !errors.Is(err, ErrIdentity) || st.updates != sends {
		t.Fatalf("publish of another id: %v, %d sends; want ErrIdentity, none", err, st.updates-sends)
	}
}

func TestPublishOnlyFromDetachedAndIdle(t *testing.T) {
	ctx := context.Background()
	// Live, held.
	h := namedRecord(t, "v")
	st := namedMemHead{&memHead{h: &h}}
	if _, err := runTransition(ctx, st, CauseClaim, func(h Head) (Head, bool, error) { return h.Claim(me) }); err != nil {
		t.Fatal(err)
	}
	sends := st.updates
	if _, err := RunPublish(ctx, st, st.h.VolumeID, st.h.Gen); !errors.Is(err, ErrHolderActive) || st.updates != sends {
		t.Fatalf("publish of a Live record: %v; want ErrHolderActive, no send", err)
	}
	// Deleting.
	d := namedRecord(t, "d")
	d.Gen = 4
	d.State = StateDeleting
	dst := namedMemHead{&memHead{h: &d}}
	if _, err := RunPublish(ctx, dst, d.VolumeID, d.Gen); !errors.Is(err, ErrHolderActive) || dst.updates != 0 {
		t.Fatalf("publish of a Deleting record: %v; want ErrHolderActive, no send", err)
	}
	// An unnamed Detached record.
	root := RootName{Hash: Sum([]byte("u"))}
	u := Unclaimed(idFor("u"), &root)
	u.Gen, u.State = 4, StateDetached
	ust := &memHead{h: &u}
	if _, err := RunPublish(ctx, ust, u.VolumeID, u.Gen); !errors.Is(err, ErrMalformed) || ust.updates != 0 {
		t.Fatalf("publish of an unnamed record: %v; want ErrMalformed, no send", err)
	}
}

// Nothing leaves Published: every changed write off a Published record is
// refused in runTransition before the send, whatever the transition.
func TestNothingLeavesPublished(t *testing.T) {
	ctx := context.Background()
	published := func(t *testing.T) namedMemHead {
		st := writtenDetached(t, "img")
		if _, err := RunPublish(ctx, st, st.h.VolumeID, st.h.Gen); err != nil {
			t.Fatal(err)
		}
		return st
	}
	for name, step := range map[string]func(Head) (Head, bool, error){
		"claim":         func(h Head) (Head, bool, error) { return h.Claim(HolderID{Epoch: 9, Holder: "n", ClaimID: "k"}) },
		"begin":         func(h Head) (Head, bool, error) { return h.Begin(me, "") },
		"mark-deleting": func(h Head) (Head, bool, error) { return h.MarkDeletingDetached() },
		// A transition that does not look at the state at all.
		"blind-detach": func(h Head) (Head, bool, error) { n := h.clone(); n.State = StateDetached; return n, true, nil },
		"blind-move": func(h Head) (Head, bool, error) {
			n := h.clone()
			r := RootName{Hash: Sum([]byte("moved")), SessionGen: 9}
			n.Current = &r
			return n, true, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			st := published(t)
			sends := st.updates
			if _, err := runTransition(ctx, st, CauseCommit, step); err == nil || st.updates != sends {
				t.Fatalf("a write off Published: %v, %d sends; want a refusal, none", err, st.updates-sends)
			}
			if st.h.State != StatePublished {
				t.Fatalf("state %q", st.h.State)
			}
		})
	}
	st := published(t)
	_, err := runTransition(ctx, st, CauseCommit, func(h Head) (Head, bool, error) { n := h.clone(); n.State = StateDetached; return n, true, nil })
	if !errors.Is(err, ErrPublished) {
		t.Fatalf("blind write off Published: %v; want ErrPublished", err)
	}
}

// Both decoders refuse a state they do not know; Published is valid only in
// a named record.
func TestDecodersRefuseUnknownStatesAndUnnamedPublished(t *testing.T) {
	named := encoded(t, namedRecord(t, "v"))
	root := RootName{Hash: Sum([]byte("u"))}
	plain := Unclaimed(idFor("u"), &root)
	plain.Gen, plain.State, plain.Version = 2, StateDetached, HeadVersion1
	unnamed := encoded(t, plain)
	for _, state := range []string{"frozen", "Published", "publishing"} {
		nb := bytes.Replace(named, []byte(`"state":"detached"`), []byte(`"state":"`+state+`"`), 1)
		if bytes.Equal(nb, named) {
			t.Fatal("fixture has no detached state")
		}
		if _, _, err := DecodeNamedHead(nb, 1, nil); !errors.Is(err, ErrMalformed) {
			t.Fatalf("named record in state %q: %v; want ErrMalformed", state, err)
		}
		ub := bytes.Replace(unnamed, []byte(`"state":"detached"`), []byte(`"state":"`+state+`"`), 1)
		if _, err := DecodeHead(ub, 2, plain.VolumeID); !errors.Is(err, ErrMalformed) {
			t.Fatalf("unnamed record in state %q: %v; want ErrMalformed", state, err)
		}
	}
	ub := bytes.Replace(unnamed, []byte(`"state":"detached"`), []byte(`"state":"published"`), 1)
	if _, err := DecodeHead(ub, 2, plain.VolumeID); !errors.Is(err, ErrMalformed) {
		t.Fatalf("an unnamed published record: %v; want ErrMalformed", err)
	}
	// A published named record round-trips.
	st := writtenDetached(t, "img")
	got, err := RunPublish(context.Background(), st, st.h.VolumeID, st.h.Gen)
	if err != nil {
		t.Fatal(err)
	}
	if back, _, err := DecodeNamedHead(encoded(t, got), got.Gen, nil); err != nil || back.State != StatePublished {
		t.Fatalf("published record: %v %q", err, back.State)
	}
	// Published with a holder is malformed.
	bad := got.clone()
	bad.Epoch, bad.Holder, bad.ClaimID = 1, "h", "k"
	if _, err := bad.Encode(); !errors.Is(err, ErrMalformed) {
		t.Fatalf("published record with a holder: %v; want ErrMalformed", err)
	}
}

func TestBirthBase(t *testing.T) {
	img := idFor("image")
	h, err := NamedBirthFrom(idFor("v"), namedGeo, img)
	if err != nil {
		t.Fatal(err)
	}
	if b, ok := h.BirthBase(); !ok || b != img {
		t.Fatalf("base %s %t; want %s", b, ok, img)
	}
	back, id, err := DecodeNamedHead(encoded(t, h), h.Gen, nil)
	if err != nil || id.Base != img || id.ID != idFor("v") || id.Geometry != namedGeo {
		t.Fatalf("round trip: %+v %v", id, err)
	}
	if b, ok := back.BirthBase(); !ok || b != img {
		t.Fatal("decoded base lost")
	}
	// A plain create writes no base: its bytes are unchanged.
	plain := namedRecord(t, "v")
	if bytes.Contains(encoded(t, plain), []byte("base")) {
		t.Fatal("a plain create writes a base")
	}
	if _, ok := plain.BirthBase(); ok {
		t.Fatal("a plain create reports a base")
	}
	// A volume is not its own base.
	if _, err := NamedBirthFrom(idFor("v"), namedGeo, idFor("v")); !errors.Is(err, ErrMalformed) {
		t.Fatalf("own id as base: %v; want ErrMalformed", err)
	}
	// Reopen with another base is another identity.
	opened := NamedIdentity{ID: idFor("v"), Geometry: namedGeo, Base: idFor("other")}
	if _, _, err := DecodeNamedHead(encoded(t, h), h.Gen, &opened); !errors.Is(err, ErrIdentity) {
		t.Fatalf("reopen with another base: %v; want ErrIdentity", err)
	}
	opened.Base = VolumeID{}
	if _, _, err := DecodeNamedHead(encoded(t, h), h.Gen, &opened); !errors.Is(err, ErrIdentity) {
		t.Fatalf("reopen as a plain create: %v; want ErrIdentity", err)
	}
	// Malformed bases in the bytes are refused.
	b := encoded(t, h)
	for _, bad := range []string{strings.ToUpper(img.String()), "00000000000000000000000000000000", "abc"} {
		nb := bytes.Replace(b, []byte(img.String()), []byte(bad), 1)
		if _, _, err := DecodeNamedHead(nb, h.Gen, nil); !errors.Is(err, ErrMalformed) {
			t.Fatalf("base %q: %v; want ErrMalformed", bad, err)
		}
	}
	// No write changes the base.
	st := namedMemHead{&memHead{h: &h}}
	other, _ := NamedBirthFrom(idFor("v"), namedGeo, idFor("other"))
	_, err = runTransition(context.Background(), st, CauseClaim, func(h Head) (Head, bool, error) {
		n, c, err := h.Claim(me)
		n.birth = other.birth
		return n, c, err
	})
	if !errors.Is(err, ErrBirthChanged) || st.updates != 0 {
		t.Fatalf("base changed by a write: %v, %d sends", err, st.updates)
	}
}

func TestNamedRecordWithDependentsIsMalformed(t *testing.T) {
	st := writtenDetached(t, "v")
	h := st.h.clone()
	root := *h.Current
	h.Snapshots = map[string]Snapshot{"s": {Root: root, Position: h.Position, Gen: h.Gen, Dependents: deps(root, "t")}}
	b, err := h.Encode()
	if err != nil {
		t.Fatalf("fixture: %v", err)
	}
	if _, _, err := DecodeNamedHead(b, h.Gen, nil); !errors.Is(err, ErrMalformed) {
		t.Fatalf("named record with dependents: %v; want ErrMalformed", err)
	}
	h.Snapshots["s"] = Snapshot{Root: root, Position: h.Position, Gen: h.Gen}
	if _, _, err := DecodeNamedHead(encoded(t, h), h.Gen, nil); err != nil {
		t.Fatalf("the same record without dependents: %v", err)
	}
	// Publish refuses a record carrying one.
	h.Snapshots["s"] = Snapshot{Root: root, Position: h.Position, Gen: h.Gen, Dependents: deps(root, "t")}
	if _, _, err := h.Publish(h.VolumeID, h.Gen); !errors.Is(err, ErrHasDependents) {
		t.Fatalf("publish with a dependent: %v; want ErrHasDependents", err)
	}
}

// detachedNamed is a named record Detached by a holder at a nonzero epoch:
// it remembers the tuple.
func detachedNamed(t *testing.T) Head {
	t.Helper()
	h := namedRecord(t, "img")
	root := RootName{Hash: Sum([]byte("written")), SessionGen: 3}
	h.Gen, h.Epoch, h.Holder, h.ClaimID, h.Current, h.Position = 4, 2, "srv-w", "k-w", &root, 9
	return h
}

func TestPublish_Closure(t *testing.T) {
	h := detachedNamed(t)
	next, changed, err := h.Publish(h.VolumeID, h.Gen)
	if err != nil || !changed || next.State != StatePublished || next.Epoch != 0 || next.Holder != "" || next.ClaimID != "" {
		t.Fatalf("publish: %+v %t %v", next, changed, err)
	}
	if *next.Current != *h.Current || next.Position != h.Position || !bytes.Equal(next.birth, h.birth) {
		t.Fatal("publish changed the image or the birth")
	}
	if h.State != StateDetached || h.Holder != "srv-w" {
		t.Fatal("publish changed its receiver")
	}
	next.Gen = h.Gen + 1 // as the store writes it
	if again, changed, err := next.Publish(h.VolumeID, h.Gen); err != nil || changed || again.State != StatePublished {
		t.Fatalf("publish of a published record: %t %v; want a replay", changed, err)
	}
	if _, _, err := next.Publish(h.VolumeID, h.Gen-1); !errors.Is(err, ErrStalePublish) {
		t.Fatalf("a record published by another write: %v; want ErrStalePublish", err)
	}
	for name, tc := range map[string]struct {
		u    VolumeID
		g    uint64
		want error
	}{
		"stale generation": {h.VolumeID, h.Gen - 1, ErrStalePublish},
		"zero generation":  {h.VolumeID, 0, ErrStalePublish},
		"another id":       {idFor("other"), h.Gen, ErrIdentity},
	} {
		if _, _, err := h.Publish(tc.u, tc.g); !errors.Is(err, tc.want) {
			t.Errorf("%s: %v; want %v", name, err, tc.want)
		}
	}
	live := h.clone()
	live.State = StateLive
	if _, _, err := live.Publish(h.VolumeID, h.Gen); !errors.Is(err, ErrHolderActive) {
		t.Errorf("Live: %v; want ErrHolderActive", err)
	}
}

func TestRunPublish_InterruptAtEveryStep(t *testing.T) {
	h := detachedNamed(t)
	interruptHead(t, h, func(st HeadStore) error { _, err := RunPublish(t.Context(), st, h.VolumeID, h.Gen); return err }, func(t *testing.T, next Head) {
		if next.State != StatePublished || next.Holder != "" || next.Epoch != 0 {
			t.Fatalf("after publish: %+v", next)
		}
	})
}

// A rerun of a stale publish after another image was
// published (re-claim, a different root, detach, publish) is refused, with
// no send: the published record is not proof of this command's write.
func TestStalePublishAfterAnotherImageWasPublished(t *testing.T) {
	ctx := context.Background()
	st := writtenDetached(t, "img")
	read := *st.h // the stale command read image A here
	again := HolderID{Epoch: 5, Holder: "srv-x", ClaimID: "k-x"}
	rootB := RootName{Hash: Sum([]byte("image B")), SessionGen: 6}
	if _, err := runTransition(ctx, st, CauseClaim, func(h Head) (Head, bool, error) { return h.Claim(again) }); err != nil {
		t.Fatal(err)
	}
	if _, err := runTransition(ctx, st, CauseSessionBegin, func(h Head) (Head, bool, error) { return h.Begin(again, "") }); err != nil {
		t.Fatal(err)
	}
	if _, err := runTransition(ctx, st, CauseCommit, func(h Head) (Head, bool, error) {
		return h.Commit(again, h.Activity.Session, rootB, 20, "", SnapshotMeta{}, StateDetached)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := RunPublish(ctx, st, read.VolumeID, st.h.Gen); err != nil {
		t.Fatal(err)
	}
	if *st.h.Current != rootB || st.h.State != StatePublished {
		t.Fatalf("fixture: %+v", *st.h)
	}
	sends := st.updates
	if _, err := RunPublish(ctx, st, read.VolumeID, read.Gen); !errors.Is(err, ErrStalePublish) || st.updates != sends {
		t.Fatalf("stale publish over another published image: %v, %d sends; want ErrStalePublish, none", err, st.updates-sends)
	}
}

// The birth's manifest size is the encoded empty root's, and a record with
// a birth always has a current root.
func TestNamedBirthSizeAndCurrent(t *testing.T) {
	h := namedRecord(t, "v")
	rb, err := Root{}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if h.CurrentBytes == nil || *h.CurrentBytes != uint64(len(rb)) || len(rb) != 9 {
		t.Fatalf("birth size %v; want the encoded empty root's %d (9)", h.CurrentBytes, len(rb))
	}
	back, _, err := DecodeNamedHead(encoded(t, h), h.Gen, nil)
	if err != nil || back.CurrentBytes == nil || *back.CurrentBytes != 9 {
		t.Fatalf("decoded birth size: %v %v", back.CurrentBytes, err)
	}
	live, _, err := h.Claim(me) // Live: the Detached rule alone does not need an image
	if err != nil {
		t.Fatal(err)
	}
	live.Current, live.CurrentBytes = nil, nil
	if _, err := live.Encode(); !errors.Is(err, ErrMalformed) {
		t.Fatalf("a named record without a current root: %v; want ErrMalformed", err)
	}
}
