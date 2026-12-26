package layout

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"testing"
)

func sessionAt(gen uint64) Activity {
	return Activity{Kind: ActSnap, Session: "s-" + strconv.FormatUint(gen, 10)}
}

// A NAMED RECORD NAMES ITS OWN SESSION (the module's begin step: the session's
// number and the condition of its write come from ONE reading of the record).
// The pure step derives the name from the record it is applied to; a name
// given by a caller is refused, the right one included; a record that shows
// any activity open is busy (no replay: a write whose reply was lost is
// settled by the binding's resend of that write, never by a test here).
func TestANamedRecordNamesItsOwnSession(t *testing.T) {
	st, _, _ := liveHeldByA(t, "session-name")
	h := st.h.clone()
	me := HolderID{Epoch: h.Epoch, Holder: h.Holder, ClaimID: h.ClaimID}
	if SessionName(7) != "s-7" {
		t.Fatalf("SessionName(7) = %q; the form is s-<generation>, which an object's name carries", SessionName(7))
	}
	for _, gen := range []uint64{h.Gen, 41, 1 << 40} {
		from := h.clone()
		from.Gen = gen
		next, changed, err := from.Begin(me, "")
		want := from.clone()
		want.Activity = sessionAt(gen + 1)
		if err != nil || !changed || !reflect.DeepEqual(next, want) {
			t.Fatalf("Begin on a named record at generation %d: %+v %t %v; want only the activity changed, to %+v", gen, next.Activity, changed, err, want.Activity)
		}
	}
	for _, given := range []string{sessionAt(h.Gen).Session, sessionAt(h.Gen + 1).Session, sessionAt(h.Gen + 2).Session, "s1"} {
		if next, changed, err := h.Begin(me, given); !errors.Is(err, ErrSessionName) || changed {
			t.Fatalf("Begin on a named record at generation %d with the name %q given by its caller: %+v, %t, %v; want ErrSessionName", h.Gen, given, next.Activity, changed, err)
		}
	}
	for name, open := range map[string]Activity{"its own session, as a landed begin leaves it": sessionAt(h.Gen), "another session": {Kind: ActSnap, Session: "s1"}, "a cleaning": {Kind: ActClean, Session: "c1"}} {
		from := h.clone()
		from.Activity = open
		if _, changed, err := from.Begin(me, ""); !errors.Is(err, ErrBusy) || changed {
			t.Fatalf("Begin on a named record that shows %s open: %t %v; want ErrBusy", name, changed, err)
		}
	}
	other := HolderID{Epoch: h.Epoch, Holder: "srv-b", ClaimID: "k-b"}
	for _, given := range []string{"", "s1"} {
		if _, _, err := h.Begin(other, given); !errors.Is(err, ErrNotHolder) {
			t.Fatalf("Begin on a named record by another holder (name %q): %v; want ErrNotHolder", given, err)
		}
	}
	// A record that is not named is as before: its caller names the session.
	u := idleHead()
	um := HolderID{Epoch: u.Epoch, Holder: u.Holder, ClaimID: u.ClaimID}
	if next, changed, err := u.Begin(um, "drawn"); err != nil || !changed || next.Activity != (Activity{Kind: ActSnap, Session: "drawn"}) {
		t.Fatalf("Begin on a record that is not named: %+v %t %v; want the caller's session", next.Activity, changed, err)
	}
	if _, _, err := u.Begin(um, ""); err == nil {
		t.Fatal("Begin without a session on a record that is not named: accepted")
	}
}

// THE RUNNER: the session is named for the generation the begin's write
// produces, whatever its caller read earlier; and a name computed from an
// earlier reading is refused with no write.
func TestRunBeginOnANamedRecordNamesTheSessionFromTheRecordItWritesOn(t *testing.T) {
	ctx := context.Background()
	src, _, _ := liveHeldByA(t, "session-runner")
	h := src.h.clone()
	st := &memHead{h: &h}
	me := HolderID{Epoch: h.Epoch, Holder: h.Holder, ClaimID: h.ClaimID}
	read := h.Gen // the caller's earlier reading
	// another write of the holder lands after that reading
	moved := h.clone()
	if err := st.UpdateHead(ctx, read, moved, CauseSessionRollback); err != nil {
		t.Fatalf("setup: the write between: %v", err)
	}
	before := st.updates
	if got, err := RunBegin(ctx, st, me, sessionAt(read+1).Session); !errors.Is(err, ErrSessionName) || st.updates != before {
		t.Fatalf("RunBegin with a name from the earlier reading (generation %d, the record now at %d): %+v %v (%d writes); want ErrSessionName and no write", read, read+1, got.Activity, err, st.updates-before)
	}
	got, err := RunBegin(ctx, st, me, "")
	if err != nil || st.updates != before+1 || got.Gen != read+2 || got.Activity != sessionAt(got.Gen) {
		t.Fatalf("RunBegin on a named record: generation %d, %+v, %v (%d writes); want one write and the session named for the generation it produced (%d)", got.Gen, got.Activity, err, st.updates-before, read+2)
	}
}

// THE BEGIN's ONE WRITE, interrupted: killed before it applied, the record is
// unchanged and a new run is a fresh begin; applied with its reply lost, the
// record shows the session and a new run finds it BUSY and writes nothing (it
// does not take the session up: the binding settles its own write).
func TestRunBeginOnANamedRecord_InterruptAtItsWrite(t *testing.T) {
	ctx := context.Background()
	for _, after := range []bool{false, true} {
		t.Run(fmt.Sprintf("write1/after=%t", after), func(t *testing.T) {
			src, _, _ := liveHeldByA(t, "session-interrupt")
			start := src.h.clone()
			h := start.clone()
			st := &memHead{h: &h, killAt: 1, after: after}
			me := HolderID{Epoch: h.Epoch, Holder: h.Holder, ClaimID: h.ClaimID}
			if _, err := RunBegin(ctx, st, me, ""); !errors.Is(err, errKilled) {
				t.Fatalf("killed begin: %v", err)
			}
			st.restart()
			before := st.updates
			if !after {
				if !reflect.DeepEqual(*st.h, start) {
					t.Fatalf("the record after a begin killed before it applied: %+v; want it unchanged", *st.h)
				}
				got, err := RunBegin(ctx, st, me, "")
				if err != nil || st.updates != before+1 || got.Activity != sessionAt(start.Gen+1) {
					t.Fatalf("the begin run again: %+v %v (%d writes); want one write and %+v", got.Activity, err, st.updates-before, sessionAt(start.Gen+1))
				}
				return
			}
			if st.h.Gen != start.Gen+1 || st.h.Activity != sessionAt(start.Gen+1) {
				t.Fatalf("the record after a begin applied with its reply lost: generation %d, %+v; want %d and %+v", st.h.Gen, st.h.Activity, start.Gen+1, sessionAt(start.Gen+1))
			}
			if _, err := RunBegin(ctx, st, me, ""); !errors.Is(err, ErrBusy) || st.updates != before {
				t.Fatalf("the begin run again on its own landed result: %v (%d writes); want ErrBusy and no write", err, st.updates-before)
			}
		})
	}
}
