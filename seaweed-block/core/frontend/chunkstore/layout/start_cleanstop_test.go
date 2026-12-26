package layout

import (
	"context"
	"errors"
	"testing"
)

// detachedHead is a committed, idle detach by s1/r1 at epoch 3 of the
// lineage claim, at position pos.
func detachedHead(gen, pos uint64, claim string) Head {
	h := startHead(3, "s1/r1", claim)
	rn := RootName{Hash: Sum([]byte("image"))}
	h.Gen, h.State, h.Position, h.Current = gen, StateDetached, pos, &rn
	return h
}

// rereadHead answers its first read with first and every later read (the
// claim's own) with then: what another writer between Start's read and the
// claim's transition would leave.
type rereadHead struct {
	*memHead
	reads int
	then  Head
}

func (r *rereadHead) ReadHead(ctx context.Context) (Head, bool, error) {
	r.reads++
	if r.reads == 2 {
		r.memHead.mu.Lock()
		h := r.then
		r.memHead.h = &h
		r.memHead.mu.Unlock()
	}
	return r.memHead.ReadHead(ctx)
}

var cleanStopLine = HolderID{Epoch: 4, Holder: "s1/r1"}

// startReporting is Start with ReportCleanStop recording what it is told.
func startReporting(st StartStore, local LocalRoot) (*CleanStop, Head, error) {
	var proof *CleanStop
	local.ReportCleanStop = func(p *CleanStop) { proof = p }
	h, err := Start(context.Background(), st, &fakeLease{ended: true}, cleanStopLine, local)
	return proof, h, err
}

func startFrom(t *testing.T, st StartStore, local LocalRoot) (*CleanStop, Head) {
	t.Helper()
	proof, h, err := startReporting(st, local)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	return proof, h
}

// A start at a higher epoch on HEAD detached by this root's lineage reports
// the clean stop: the detach's position, the lineage and the HEAD generation
// the claim was built on. The claim makes HEAD live; the proof is what the
// storage's upgrade seeds on.
func TestStart_ReportsTheCleanStopItClaimedFrom(t *testing.T) {
	h := detachedHead(7, 9, "k1")
	proof, got := startFrom(t, &memHead{h: &h}, LocalRoot{Geometry: seedGeometry, ClaimID: "k1", Position: 9})
	if proof == nil || *proof != (CleanStop{Position: 9, ClaimID: "k1", Gen: 7}) {
		t.Fatalf("clean stop %+v, want {9 k1 7}", proof)
	}
	if got.State != StateLive || got.Epoch != 4 || got.Position != 9 {
		t.Fatalf("claimed HEAD %+v: want live at epoch 4, position 9", got)
	}
}

// No clean stop: a live HEAD (an unclean stop of the old holder), a detach
// that is not idle, a detach of another lineage claimed by a fresh root, and a
// restart that continues its own claim (HEAD already live at this epoch).
func TestStart_NoCleanStopWithoutADetachOfThisLineage(t *testing.T) {
	live := startHead(3, "s1/r1", "k1")
	live.Position = 9
	if proof, _, err := startReporting(&memHead{h: &live}, LocalRoot{Geometry: seedGeometry, ClaimID: "k1", Position: 9}); proof != nil || err != nil {
		t.Fatalf("own live HEAD of an older epoch: clean stop %+v, %v; want no proof, the restart", proof, err)
	}
	foreign := startHead(3, "s1/r1", "k-other")
	foreign.Position = 9
	if proof, _, err := startReporting(&memHead{h: &foreign}, LocalRoot{Geometry: seedGeometry, ClaimID: "k1", Position: 9}); proof != nil || !errors.Is(err, ErrNotHolder) {
		t.Fatalf("another copy's live HEAD: clean stop %+v, %v; want no proof, refused (no takeover)", proof, err)
	}
	busy := detachedHead(7, 9, "k1")
	busy.Activity = Activity{Kind: ActSnap, Session: "s"}
	st := &memHead{h: &busy}
	if proof, _, _ := startReporting(st, LocalRoot{Geometry: seedGeometry, ClaimID: "k1", Position: 9}); proof != nil {
		t.Fatalf("a detach with an open session: clean stop %+v", proof)
	}
	other := detachedHead(7, 9, "k-old")
	fresh := LocalRoot{Geometry: seedGeometry, ClaimID: "k-new", Fresh: true, CanStartFrom: func(Head) error { return nil }}
	if proof, _ := startFrom(t, &memHead{h: &other}, fresh); proof != nil {
		t.Fatalf("another lineage's detach: clean stop %+v", proof)
	}
	own := startHead(4, "s1/r1", "k1")
	own.State, own.Position = StateLive, 9
	if proof, _ := startFrom(t, &memHead{h: &own}, LocalRoot{Geometry: seedGeometry, ClaimID: "k1", Position: 9}); proof != nil {
		t.Fatalf("a continuing claim: clean stop %+v", proof)
	}
}

// The proof is judged on the HEAD the claim's update is built on (its own
// re-read), not on Start's first read: the lease wait and the re-read sit
// between them.
func TestStart_TheCleanStopIsTheClaimsOwnRead(t *testing.T) {
	first := detachedHead(7, 9, "k1")
	st := &rereadHead{memHead: &memHead{h: &first}, then: detachedHead(8, 11, "k1")}
	proof, _ := startFrom(t, st, LocalRoot{Geometry: seedGeometry, ClaimID: "k1", Position: 11})
	if st.reads < 2 {
		t.Fatalf("the control needs the claim's own read (%d reads)", st.reads)
	}
	if proof == nil || *proof != (CleanStop{Position: 11, ClaimID: "k1", Gen: 8}) {
		t.Fatalf("clean stop %+v, want the claim's read {11 k1 8}", proof)
	}
	live := startHead(3, "s1/r1", "k1")
	live.Gen, live.Position = 8, 9
	st = &rereadHead{memHead: &memHead{h: &first}, then: live}
	if proof, _, err := startReporting(st, LocalRoot{Geometry: seedGeometry, ClaimID: "k1", Position: 9}); proof != nil || err != nil {
		t.Fatalf("detached at Start's read, this copy live at the claim's: clean stop %+v, %v; want no proof, a fresh decision (the restart)", proof, err)
	}
}
