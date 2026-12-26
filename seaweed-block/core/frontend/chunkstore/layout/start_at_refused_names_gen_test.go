package layout

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// A named opening whose write the store refuses names the generation it
// read, for both writes (the claim, and rule 4's restart write): the exit an
// operator reads after the unit's last start names the store's answer and
// the generation it was conditional on. The refusal is still the same error.
func TestStartAtRefusedWriteNamesTheGenerationRead(t *testing.T) {
	ctx := context.Background()
	st := writtenDetached(t, "v8c-refused")
	at, local := claimArgs(t, st)
	readGen := st.h.Gen
	st.hook = func() { st.h.Gen++ } // the record moves between the read and the write
	_, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at)
	if !errors.Is(err, ErrPrecondition) || !strings.Contains(err.Error(), fmt.Sprintf("generation %d", readGen)) {
		t.Fatalf("the refused claim: %v; want ErrPrecondition naming generation %d", err, readGen)
	}

	st = writtenDetached(t, "v8c-refused-restart")
	at, local = claimArgs(t, st)
	if _, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at); err != nil {
		t.Fatalf("setup: the claim: %v", err)
	}
	local.Fresh, local.Position = false, st.h.Position
	readGen = st.h.Gen
	st.hook = func() { st.h.Gen++ }
	_, err = StartAt(ctx, st, "srv-t", Endpoint{}, local, at)
	if !errors.Is(err, ErrPrecondition) || !strings.Contains(err.Error(), fmt.Sprintf("generation %d", readGen)) {
		t.Fatalf("the refused restart write: %v; want ErrPrecondition naming generation %d", err, readGen)
	}
}

// A named opening refused at a Live record (held by another copy) names the
// state it read in words: "live", never the empty string Live is stored as.
func TestStartAtRefusalNamesALiveRecordLive(t *testing.T) {
	ctx := context.Background()
	st := writtenDetached(t, "v8c-live")
	at, local := claimArgs(t, st)
	if _, err := StartAt(ctx, st, "srv-u", Endpoint{}, LocalRoot{Geometry: local.Geometry, ClaimID: "k-u", Fresh: true, Position: local.Position, CanStartFrom: anyStart}, at); err != nil {
		t.Fatalf("setup: another target's claim: %v", err)
	}
	_, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at)
	if !errors.Is(err, ErrNotAtVersion) || !strings.Contains(err.Error(), `the record is "live"`) {
		t.Fatalf("the opening over a Live record of another copy: %v; want ErrNotAtVersion naming the state \"live\"", err)
	}
}

// lateCommitStore runs late once, right after the first HEAD read returned:
// a delayed commit of this same copy landing between the opening's read and
// the read its restart write is built on.
type lateCommitStore struct {
	namedMemHead
	reads int
	late  func()
}

func (s *lateCommitStore) ReadHead(ctx context.Context) (Head, bool, error) {
	h, ok, err := s.namedMemHead.ReadHead(ctx)
	if s.reads++; s.reads == 1 && s.late != nil {
		s.late()
	}
	return h, ok, err
}

// Rule 4 decides on the record it WRITES: a same-copy commit landing between
// the opening's read and the restart write's read moves the record past the
// local copy; the restart is refused naming both positions, with zero
// conditional writes. Where the local copy covers the moved record and the
// store refuses the write, the refusal names the generation written against.
func TestStartAtRestartDecidesOnTheRecordItWrites(t *testing.T) {
	ctx := context.Background()
	claimed := func(name string) (*lateCommitStore, At, LocalRoot) {
		t.Helper()
		base := writtenDetached(t, name)
		at, local := claimArgs(t, base)
		if _, err := StartAt(ctx, base, "srv-t", Endpoint{}, local, at); err != nil {
			t.Fatalf("setup: the claim: %v", err)
		}
		local.Fresh = false
		return &lateCommitStore{namedMemHead: base}, at, local
	}
	st, at, local := claimed("v8c-late-behind")
	local.Position = st.h.Position
	st.late = func() { st.h.Position += 100; st.h.Gen++ }
	before := st.updates
	_, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at)
	if !errors.Is(err, ErrStaleLocalRoot) || !strings.Contains(err.Error(), fmt.Sprintf("position %d", local.Position)) ||
		!strings.Contains(err.Error(), fmt.Sprintf("published %d", st.h.Position)) || st.updates != before {
		t.Fatalf("the restart after a late commit past the local copy: %v (%d conditional writes); want ErrStaleLocalRoot naming %d and %d, no write", err, st.updates-before, local.Position, st.h.Position)
	}

	st, at, local = claimed("v8c-late-covered")
	local.Position = st.h.Position + 100
	st.late = func() { st.h.Position += 100; st.h.Gen++; st.hook = func() { st.h.Gen++ } }
	_, err = StartAt(ctx, st, "srv-t", Endpoint{}, local, at)
	if want := st.h.Gen - 1; !errors.Is(err, ErrPrecondition) || !strings.Contains(err.Error(), fmt.Sprintf("generation %d", want)) {
		t.Fatalf("the refused restart write after a late covered commit: %v; want ErrPrecondition naming generation %d (the record written against)", err, want)
	}
}

// THE PREMISE OF THE RESTART RULE: a copy that has served can never claim
// again (a claim requires Fresh, cleared for good before the copy serves).
// (1) A claim by a copy whose Fresh is cleared, of a record Detached at
// exactly the version it names, is refused with zero record writes.
// (2) A crash between a landed claim and the clearing of Fresh: the record
// names this host and copy, the copy is still Fresh; the next opening takes
// rule 4's restart, never a second claim (the epoch the claim set stays).
func TestStartAtAServedCopyNeverClaimsAgain(t *testing.T) {
	ctx := context.Background()
	st := writtenDetached(t, "v8c-served")
	at, local := claimArgs(t, st)
	local.Fresh = false
	before := st.updates
	if _, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at); !errors.Is(err, ErrStaleLocalRoot) || st.updates != before {
		t.Fatalf("a claim by a copy that is no longer fresh: %v (%d record writes); want ErrStaleLocalRoot and none", err, st.updates-before)
	}

	st = writtenDetached(t, "v8c-crash-after-claim")
	at, local = claimArgs(t, st)
	claimed, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at)
	if err != nil {
		t.Fatalf("setup: the claim: %v", err)
	}
	before = st.updates
	again, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at) // still Fresh: the crash came first
	if err != nil || again.Epoch != claimed.Epoch || st.updates != before+1 || st.h.Epoch != claimed.Epoch {
		t.Fatalf("the opening after a crash between the claim and the clearing of Fresh: %v, epoch %d -> %d (%d writes); want rule 4's one restart write at the claim's epoch", err, claimed.Epoch, st.h.Epoch, st.updates-before)
	}
}
