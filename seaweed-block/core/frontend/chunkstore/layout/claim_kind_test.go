package layout

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
)

// claimNamedFrozen is Claim as it stood for a record that carries a birth
// before a record without one could be taken over again: a live record with
// a holder is never taken. Kept frozen here; Claim on a head with a birth
// must equal it.
func claimNamedFrozen(h Head, me HolderID) (next Head, changed bool, err error) {
	if me.Epoch == 0 || me.Holder == "" || me.ClaimID == "" {
		return Head{}, false, errors.New("layout: Claim needs an epoch, a holder and a claim id")
	}
	if h.State == StateDetached && me.Epoch <= h.Epoch {
		return Head{}, false, ErrDetached
	}
	if h.State != StateLive && h.State != StateDetached {
		return Head{}, false, fmt.Errorf("%w: HEAD is %s", ErrVolumeDeleting, h.State)
	}
	switch {
	case me.Epoch < h.Epoch:
		return Head{}, false, fmt.Errorf("%w: HEAD epoch %d, caller %d", ErrStaleEpoch, h.Epoch, me.Epoch)
	case h.heldBy(me):
		return h, false, nil
	case h.State == StateLive && h.Holder != "":
		return Head{}, false, fmt.Errorf("%w: HEAD is live, held by %q at epoch %d", ErrNotHolder, h.Holder, h.Epoch)
	case me.Epoch == h.Epoch:
		return Head{}, false, fmt.Errorf("%w: epoch %d is held by %q with claim %q", ErrNotHolder, h.Epoch, h.Holder, h.ClaimID)
	}
	next = h.clone()
	next.Epoch, next.Holder, next.ClaimID = me.Epoch, me.Holder, me.ClaimID
	next.Activity = Activity{Kind: ActIdle}
	next.State = StateLive
	next.endpoint = me.Endpoint
	return next, true, nil
}

// claimLeasedFrozen is the public line's Claim (a record without a birth):
// a higher epoch takes the record, live or detached, after the old lease's
// end (RunClaim waits for it). Kept frozen here; Claim on a head without a
// birth must equal it.
func claimLeasedFrozen(h Head, me HolderID) (next Head, changed bool, err error) {
	if me.Epoch == 0 || me.Holder == "" || me.ClaimID == "" {
		return Head{}, false, errors.New("layout: Claim needs an epoch, a holder and a claim id")
	}
	if h.State == StateDetached && me.Epoch <= h.Epoch {
		return Head{}, false, ErrDetached
	}
	if h.State != StateLive && h.State != StateDetached {
		return Head{}, false, fmt.Errorf("%w: HEAD is %s", ErrVolumeDeleting, h.State)
	}
	switch {
	case me.Epoch < h.Epoch:
		return Head{}, false, fmt.Errorf("%w: HEAD epoch %d, caller %d", ErrStaleEpoch, h.Epoch, me.Epoch)
	case h.heldBy(me):
		return h, false, nil
	case me.Epoch == h.Epoch:
		return Head{}, false, fmt.Errorf("%w: epoch %d is held by %q with claim %q", ErrNotHolder, h.Epoch, h.Holder, h.ClaimID)
	}
	next = h.clone()
	next.Epoch, next.Holder, next.ClaimID = me.Epoch, me.Holder, me.ClaimID
	next.Activity = Activity{Kind: ActIdle}
	next.State = StateLive
	return next, true, nil
}

// claimClass is an error's class for the table: the sentinel it wraps, or
// "other" for an error that wraps none, or "" for no error.
func claimClass(err error) string {
	for _, s := range []error{ErrDetached, ErrVolumeDeleting, ErrStaleEpoch, ErrNotHolder} {
		if errors.Is(err, s) {
			return s.Error()
		}
	}
	if err != nil {
		return "other"
	}
	return ""
}

// claimHeads is every head the table covers: each state, a holder or none,
// two claim ids, a birth or none (a parsing one and one that does not parse).
func claimHeads() []Head {
	var out []Head
	for _, state := range []string{StateLive, StateDetached, StateDeleting, StateDeleted} {
		for _, holder := range []string{"", "a", "b"} {
			for _, claim := range []string{"c1", "c2"} {
				for _, birth := range []json.RawMessage{nil, json.RawMessage(`{"size_bytes":4096}`), json.RawMessage(`not json`)} {
					h := Head{Gen: 5, Epoch: 3, State: state, Holder: holder, ClaimID: claim, Activity: Activity{Kind: ActIdle}, birth: birth}
					if holder == "" {
						h.ClaimID = ""
					}
					out = append(out, h)
				}
			}
		}
	}
	return out
}

func claimCallers(endpoint Endpoint) []HolderID {
	var out []HolderID
	for _, e := range []uint64{0, 2, 3, 4} {
		for _, holder := range []string{"a", "b"} {
			for _, claim := range []string{"c1", "c2"} {
				out = append(out, HolderID{Epoch: e, Holder: holder, ClaimID: claim, Endpoint: endpoint})
			}
		}
	}
	return out
}

// THE CLAIM BY THE RECORD'S KIND, exhaustively: on every head that carries a
// birth (parsing or not) Claim equals the frozen named rule; on every head
// without one it equals the frozen public rule. A caller of a record without
// a birth publishes no endpoint (such a record cannot carry one).
func TestClaimFollowsTheRecordsKindExhaustively(t *testing.T) {
	cases := 0
	for _, h := range claimHeads() {
		frozen, callers := claimLeasedFrozen, claimCallers(Endpoint{})
		if h.CarriesBirth() {
			frozen, callers = claimNamedFrozen, claimCallers(Endpoint{Data: "10.0.0.1:4420", Control: "10.0.0.1:8080"})
		}
		for _, me := range callers {
			cases++
			gotNext, gotChanged, gotErr := h.Claim(me)
			wantNext, wantChanged, wantErr := frozen(h, me)
			if gotChanged != wantChanged || claimClass(gotErr) != claimClass(wantErr) || !reflect.DeepEqual(gotNext, wantNext) {
				t.Errorf("head %s holder %q claim %q birth %q, caller %+v: Claim = (%t, %q), the frozen rule = (%t, %q)",
					h.State, h.Holder, h.ClaimID, h.birth, me, gotChanged, claimClass(gotErr), wantChanged, claimClass(wantErr))
			}
		}
	}
	t.Logf("%d heads x callers compared", cases)
}

// The kind is the decoders' test, not Birth's second result: a named record
// whose birth does not parse is still named, and its live holder is not taken.
func TestAUnparsableBirthIsStillANamedRecord(t *testing.T) {
	h := Head{Gen: 5, Epoch: 3, State: StateLive, Holder: "a", ClaimID: "c1", Activity: Activity{Kind: ActIdle}, birth: json.RawMessage(`not json`)}
	if _, parsed := h.Birth(); parsed || !h.CarriesBirth() {
		t.Fatalf("Birth parsed %t, CarriesBirth %t; want an unparsable birth that is still carried", parsed, h.CarriesBirth())
	}
	if _, changed, err := h.Claim(HolderID{Epoch: 4, Holder: "b", ClaimID: "c2"}); changed || !errors.Is(err, ErrNotHolder) {
		t.Fatalf("a higher epoch on a live named record whose birth does not parse: changed %t, %v; want refused", changed, err)
	}
}
