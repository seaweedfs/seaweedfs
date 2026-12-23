package layout

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

// Block 1.2 codec: the endpoint in a named record (written only by the
// opening writes, cleared by a detach and a publish, carried by every other
// write) and the history number (changed by no transition).

var (
	epA = Endpoint{Data: "10.0.0.1:3260", Control: "10.0.0.1:9333"}
	epB = Endpoint{Data: "10.0.0.1:3261", Control: "10.0.0.1:9334"}
)

// The opening writes go through StartAt: a claim publishes the line's
// endpoint; the same holder's restart on another port rewrites it; a cut,
// a snapshot, a clean and a rollback carry the bytes verbatim.
func TestEndpointIsWrittenOnlyByTheOpeningWrites(t *testing.T) {
	ctx := context.Background()
	h := namedRecord(t, "ep")
	h.Gen = 1
	st := namedMemHead{&memHead{h: &h}}
	local := LocalRoot{Geometry: namedGeo, ClaimID: "k1", Fresh: true, Position: h.Position, CanStartFrom: anyStart}
	got, err := StartAt(ctx, st, "srv-a", epA, local, At{VolumeID: h.VolumeID, Gen: h.Gen})
	if err != nil || got.Endpoint() != epA || st.h.Endpoint() != epA {
		t.Fatalf("claim through StartAt: endpoint %+v (stored %+v), %v; want %+v", got.Endpoint(), st.h.Endpoint(), err, epA)
	}
	me := HolderID{Epoch: 1, Holder: "srv-a", ClaimID: "k1"} // no endpoint: the carried bytes must not depend on it
	root := RootName{Hash: Sum([]byte("cut")), SessionGen: st.h.Gen + 1}
	for _, step := range []struct {
		cause HeadWriteCause
		t     func(Head) (Head, bool, error)
	}{
		{CauseSessionBegin, func(h Head) (Head, bool, error) { return h.Begin(me, "") }}, // a named record names its own session
		{CauseCommit, func(h Head) (Head, bool, error) {
			return h.Commit(me, h.Activity.Session, root, 5, "snap", SnapshotMeta{}, StateLive)
		}},
		{CauseCleanBegin, func(h Head) (Head, bool, error) { return h.BeginClean(me, "c1") }},
		{CauseCleanEnd, func(h Head) (Head, bool, error) { return h.EndClean(me, "c1") }},
		{CauseSessionBegin, func(h Head) (Head, bool, error) { return h.Begin(me, "") }},
		{CauseSessionRollback, func(h Head) (Head, bool, error) { return h.Abort(me, h.Activity.Session) }},
	} {
		if _, err := runTransition(ctx, st, step.cause, step.t); err != nil {
			t.Fatalf("%s: %v", step.cause, err)
		}
		if st.h.Endpoint() != epA {
			t.Fatalf("%s changed the endpoint to %+v", step.cause, st.h.Endpoint())
		}
	}
	local = LocalRoot{Geometry: namedGeo, ClaimID: "k1", Position: st.h.Position}
	if got, err := StartAt(ctx, st, "srv-a", epB, local, At{VolumeID: st.h.VolumeID, Gen: st.h.Gen}); err != nil || got.Endpoint() != epB {
		t.Fatalf("restart through StartAt on another port: endpoint %+v, %v; want %+v", got.Endpoint(), err, epB)
	}
}

// A detach clears the endpoint and keeps the remembered holder; a publish
// clears it too.
func TestEndpointIsClearedByADetachAndAPublish(t *testing.T) {
	ctx := context.Background()
	h := namedRecord(t, "ep")
	st := namedMemHead{&memHead{h: &h}}
	holder := HolderID{Epoch: 2, Holder: "srv-w", ClaimID: "k-w", Endpoint: epA}
	root := RootName{Hash: Sum([]byte("written")), SessionGen: 3}
	for _, step := range []struct {
		cause HeadWriteCause
		t     func(Head) (Head, bool, error)
	}{
		{CauseClaim, func(h Head) (Head, bool, error) { return h.Claim(holder) }},
		{CauseSessionBegin, func(h Head) (Head, bool, error) { return h.Begin(holder, "") }},
	} {
		if _, err := runTransition(ctx, st, step.cause, step.t); err != nil {
			t.Fatal(err)
		}
	}
	if st.h.Endpoint() != epA {
		t.Fatalf("live endpoint %+v", st.h.Endpoint())
	}
	if _, err := runTransition(ctx, st, CauseCommit, func(h Head) (Head, bool, error) {
		return h.Commit(holder, h.Activity.Session, root, 9, "", SnapshotMeta{}, StateDetached)
	}); err != nil {
		t.Fatal(err)
	}
	if st.h.Endpoint() != (Endpoint{}) || !DetachedBy(*st.h, holder) {
		t.Fatalf("after the detach: endpoint %+v, remembered holder kept %t", st.h.Endpoint(), DetachedBy(*st.h, holder))
	}
	// A detached record still carrying one (an older writer): the publish clears it.
	st.h.endpoint = epA
	if _, err := RunPublish(ctx, st, st.h.VolumeID, st.h.Gen); err != nil || st.h.Endpoint() != (Endpoint{}) {
		t.Fatalf("publish: endpoint %+v, %v; want cleared", st.h.Endpoint(), err)
	}
}

// Guard enumeration: every census cause other than the opening ones is
// refused an injected endpoint change (to another address, or cleared on a
// live record), before the store is called; the opening causes pass it.
// Every cause but the restore's is refused an injected history change; the
// restore's write (the third form of the opening) must raise it, by exactly
// one (TestTheHistoryNumberMovesOnlyByARestoreAndOnlyByOne).
func TestEndpointAndHistoryGuardsEnumerateTheCensus(t *testing.T) {
	ctx := context.Background()
	live := func() namedMemHead {
		h := namedRecord(t, "ep")
		h.State, h.Epoch, h.Holder, h.ClaimID, h.endpoint, h.history = StateLive, 2, "srv-a", "k1", epA, 1
		return namedMemHead{&memHead{h: &h}}
	}
	inject := func(st namedMemHead, cause HeadWriteCause, edit func(*Head)) error {
		_, err := runTransition(ctx, st, cause, func(h Head) (Head, bool, error) {
			next := h.clone()
			edit(&next)
			return next, true, nil
		})
		return err
	}
	for _, cause := range HeadWriteCauses {
		opening := cause == CauseClaim || cause == CauseStartRestart || cause == CauseRecover
		for name, ep := range map[string]Endpoint{"another address": epB, "cleared while live": {}} {
			st := live()
			err := inject(st, cause, func(n *Head) { n.endpoint = ep })
			if !opening && (!errors.Is(err, ErrEndpointChanged) || st.updates != 0) {
				t.Errorf("%s, endpoint %s: %v, %d updates; want ErrEndpointChanged, none", cause, name, err, st.updates)
			}
			if opening && errors.Is(err, ErrEndpointChanged) {
				t.Errorf("opening cause %s refused an endpoint change", cause)
			}
		}
		for _, d := range []int{+1, -1} {
			st := live()
			err := inject(st, cause, func(n *Head) { n.history = uint64(int(n.history) + d) })
			if cause == CauseRecover && d == +1 {
				if err != nil || st.updates != 1 {
					t.Errorf("%s, history %+d: %v, %d updates; want the one write accepted", cause, d, err, st.updates)
				}
				continue
			}
			if !errors.Is(err, ErrHistoryChanged) || st.updates != 0 {
				t.Errorf("%s, history %+d: %v, %d updates; want ErrHistoryChanged, none", cause, d, err, st.updates)
			}
		}
	}
}

// The codec is strict: named records only, a whole pair of valid addresses,
// known members, an unsigned history.
func TestEndpointAndHistoryDecodeStrictly(t *testing.T) {
	named := namedRecord(t, "ep")
	named.endpoint, named.history = epA, 3
	b := encoded(t, named)
	got, _, err := DecodeNamedHead(b, 1, nil)
	if err != nil || got.Endpoint() != epA || got.History() != 3 {
		t.Fatalf("round trip: %+v %d %v", got.Endpoint(), got.History(), err)
	}
	for name, edit := range map[string][2]string{
		"half pair":      {`"control":"10.0.0.1:9333"`, `"control":""`},
		"bad address":    {`"data":"10.0.0.1:3260"`, `"data":"10.0.0.1"`},
		"unknown member": {`"control":"10.0.0.1:9333"`, `"control":"10.0.0.1:9333","admin":"x:1"`},
		"negative h":     {`"history":3`, `"history":-1`},
	} {
		bad := bytes.Replace(b, []byte(edit[0]), []byte(edit[1]), 1)
		if bytes.Equal(bad, b) {
			t.Fatalf("%s: fixture edit did not apply to %s", name, b)
		}
		if _, _, err := DecodeNamedHead(bad, 1, nil); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: %v; want malformed", name, err)
		}
	}
	unnamed := idleHead()
	for name, edit := range map[string]func(*Head){"endpoint": func(h *Head) { h.endpoint = epA }, "history": func(h *Head) { h.history = 1 }} {
		h := unnamed.clone()
		edit(&h)
		if _, err := h.Encode(); !errors.Is(err, ErrMalformed) {
			t.Errorf("unnamed record with %s encoded: %v", name, err)
		}
	}
	ub := encoded(t, unnamed)
	withEP := bytes.Replace(ub, []byte(`{`), []byte(`{"endpoint":{"data":"10.0.0.1:3260","control":"10.0.0.1:9333"},`), 1)
	if _, err := DecodeHead(withEP, 1, unnamed.VolumeID); !errors.Is(err, ErrMalformed) {
		t.Fatalf("unnamed record bytes with an endpoint decoded: %v", err)
	}
	if got := encoded(t, unnamed); !bytes.Equal(got, ub) || bytes.Contains(ub, []byte("endpoint")) || bytes.Contains(ub, []byte("history")) {
		t.Fatalf("unnamed bytes changed: %s", got)
	}
}
