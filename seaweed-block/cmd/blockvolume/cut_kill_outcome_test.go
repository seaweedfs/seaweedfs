package main_test

import "testing"

// cutKillReading is what one kill-during-a-cut attempt observed: the HEAD's
// current root and open session before the cut and after the kill (before any
// restart), and the chunk objects (layout.SegDir files) the cut added.
type cutKillReading struct {
	currentBefore, currentAfter string
	sessionBefore, sessionAfter string
	newChunks                   int
}

// cutKillOutcome decides one attempt. committed: the current root moved (the
// cut committed before the kill; try shorter). landed: the root did not move,
// the HEAD holds an open session that was not there before (this cut's begin),
// and at least one chunk object of it is in the store (a kill in the middle of
// an upload). Anything else is too early (try longer): a begin with no chunk
// object yet, or nothing at all. The HEAD's generation is no sign: a cut's
// session-begin writes the HEAD too.
func cutKillOutcome(r cutKillReading) string {
	switch {
	case r.currentAfter != r.currentBefore:
		return "committed"
	case r.sessionAfter != "" && r.sessionAfter != r.sessionBefore && r.newChunks > 0:
		return "landed"
	case r.sessionAfter != "" && r.sessionAfter != r.sessionBefore:
		return "begun, no chunk object"
	}
	return "nothing"
}

// The old reading (any HEAD gen change = committed) against the attempts of
// the 12-24 red: HEAD gen 7 -> 8 by the cut's session-begin s-8, the root
// unchanged, then the kill. The old reading said committed six times; the
// decision says the kill was inside the cut.
func TestCutKillOutcomeReadsTheRootNotTheGeneration(t *testing.T) {
	const a, b = `"root-a"`, `"root-b"`
	oldReading := func(genBefore, genAfter uint64) string {
		if genAfter != genBefore {
			return "committed"
		}
		return "not committed"
	}
	if got := oldReading(7, 8); got != "committed" {
		t.Fatalf("the old reading of gen 7 -> 8: %s", got)
	}
	for _, c := range []struct {
		name string
		r    cutKillReading
		want string
	}{
		{"the 12-24 attempt: begin s-8 landed, root unchanged, chunks uploaded", cutKillReading{a, a, "", "s-8", 3}, "landed"},
		{"the root moved: committed", cutKillReading{a, b, "", "", 48}, "committed"},
		{"the root moved and a later session open: committed", cutKillReading{a, b, "", "s-9", 2}, "committed"},
		{"begun, no chunk object yet", cutKillReading{a, a, "", "s-8", 0}, "begun, no chunk object"},
		{"nothing uploaded, no session", cutKillReading{a, a, "", "", 0}, "nothing"},
		{"chunks but no session of this cut", cutKillReading{a, a, "", "", 5}, "nothing"},
		{"the same session as before the cut", cutKillReading{a, a, "s-7", "s-7", 5}, "nothing"},
	} {
		if got := cutKillOutcome(c.r); got != c.want {
			t.Errorf("%s: %s; want %s", c.name, got, c.want)
		}
	}
}
