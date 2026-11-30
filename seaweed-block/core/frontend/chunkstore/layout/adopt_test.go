package layout

import (
	"context"
	"errors"
	"testing"
)

// adoptObjects is one entry whose metadata a test controls; each Reuse
// is counted and may be made to lose its race (the entry changes first).
type adoptObjects struct {
	meta    ObjectMeta
	found   bool
	statErr error
	reuses  int
	// beforeReuse, if set, runs before each Reuse's condition is checked:
	// a change it makes is what the Reuse finds.
	beforeReuse func(s *adoptObjects)
}

func (s *adoptObjects) Stat(ctx context.Context, rel string) (ObjectMeta, bool, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, false, err
	}
	return s.meta, s.found, s.statErr
}

func (s *adoptObjects) Reuse(ctx context.Context, rel string, expect ObjectMeta, session string) error {
	s.reuses++
	if s.beforeReuse != nil {
		s.beforeReuse(s)
	}
	if !s.found || s.meta != expect {
		return ErrPrecondition
	}
	s.meta.Session, s.meta.Mark = session, ""
	return nil
}

func (s *adoptObjects) Create(context.Context, string, []byte, string) error { return ErrExists }
func (s *adoptObjects) Mark(context.Context, string, ObjectMeta, string) error {
	return ErrPrecondition
}
func (s *adoptObjects) DeleteMarked(context.Context, string, string) error { return nil }
func (s *adoptObjects) DeleteOfVolume(context.Context, string, VolumeID) error {
	return nil
}

var (
	adoptVol   = VolumeID{0x11}
	otherVol   = VolumeID{0x22}
	adoptRel   = "pool/0/0-x"
	adoptOther = "s-earlier"
	adoptNow   = "s-now"
)

// Another volume's entry is never adopted and never re-stamped, even when it
// already names the committing session.
func TestAnotherVolumesEntryIsNeverAdopted(t *testing.T) {
	for _, session := range []string{adoptOther, adoptNow} {
		s := &adoptObjects{found: true, meta: ObjectMeta{Session: session, Volume: otherVol}}
		ok, err := ownedOrAdopted(context.Background(), s, adoptRel, adoptNow, adoptVol)
		if ok || err != nil || s.reuses != 0 {
			t.Fatalf("another volume's entry stamped %q: owned=%t err=%v reuses=%d; want not owned, no error, no Reuse", session, ok, err, s.reuses)
		}
	}
}

// A Reuse that loses its race reads again; the next round adopts the entry
// as it now is and clears the latest mark.
func TestAnAdoptionThatLosesItsRaceReadsAgainAndClearsTheLatestMark(t *testing.T) {
	s := &adoptObjects{found: true, meta: ObjectMeta{Session: adoptOther, Volume: adoptVol}}
	first := true
	s.beforeReuse = func(s *adoptObjects) {
		if first { // a cleaning marks the entry between the Stat and the Reuse
			first = false
			s.meta.Mark = "clean-late"
		}
	}
	ok, err := ownedOrAdopted(context.Background(), s, adoptRel, adoptNow, adoptVol)
	if !ok || err != nil {
		t.Fatalf("adoption after a lost race: owned=%t err=%v; want owned", ok, err)
	}
	if s.reuses != 2 || s.meta.Session != adoptNow || s.meta.Mark != "" {
		t.Fatalf("after the retry: reuses=%d meta=%+v; want 2 Reuses, the entry stamped %q and unmarked", s.reuses, s.meta, adoptNow)
	}
}

// An entry deleted between the Stat and the Reuse is not owned: the commit
// refuses it (the cut starts over) instead of naming an absent object.
func TestAnEntryDeletedDuringTheAdoptionIsNotOwned(t *testing.T) {
	s := &adoptObjects{found: true, meta: ObjectMeta{Session: adoptOther, Mark: "clean", Volume: adoptVol}}
	s.beforeReuse = func(s *adoptObjects) { s.found = false } // the cleaning's delete wins
	ok, err := ownedOrAdopted(context.Background(), s, adoptRel, adoptNow, adoptVol)
	if ok || err != nil {
		t.Fatalf("an entry deleted during the adoption: owned=%t err=%v; want not owned, no error", ok, err)
	}
}

// Conflicts that never end stop after the bounded rounds with an error.
func TestAnAdoptionThatKeepsLosingStopsAfterItsRounds(t *testing.T) {
	s := &adoptObjects{found: true, meta: ObjectMeta{Session: adoptOther, Volume: adoptVol}}
	n := 0
	s.beforeReuse = func(s *adoptObjects) { n++; s.meta.Mark = "m" + string(rune('a'+n)) }
	ok, err := ownedOrAdopted(context.Background(), s, adoptRel, adoptNow, adoptVol)
	if ok || err == nil || s.reuses != maxEnsureRounds {
		t.Fatalf("endless conflicts: owned=%t err=%v reuses=%d; want an error after %d Reuses", ok, err, s.reuses, maxEnsureRounds)
	}
}

// A cancelled check returns its error and adopts nothing.
func TestACancelledAdoptionAdoptsNothing(t *testing.T) {
	s := &adoptObjects{found: true, meta: ObjectMeta{Session: adoptOther, Volume: adoptVol}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := allOwnedBySession(ctx, s, []string{adoptRel}, adoptNow, adoptVol, true)
	if !errors.Is(err, context.Canceled) || s.reuses != 0 || s.meta.Session != adoptOther {
		t.Fatalf("a cancelled check: err=%v reuses=%d meta=%+v; want context.Canceled, nothing adopted", err, s.reuses, s.meta)
	}
}

// The HEAD step's own lookups never adopt: an entry of another session is
// not prepared there, as before.
func TestTheHeadStepsLookupsDoNotAdopt(t *testing.T) {
	s := &adoptObjects{found: true, meta: ObjectMeta{Session: adoptOther, Volume: adoptVol}}
	err := allOwnedBySession(context.Background(), s, []string{adoptRel}, adoptNow, adoptVol, false)
	if !errors.Is(err, ErrNotPrepared) || s.reuses != 0 {
		t.Fatalf("lookups without adoption: err=%v reuses=%d; want ErrNotPrepared and no Reuse", err, s.reuses)
	}
}
