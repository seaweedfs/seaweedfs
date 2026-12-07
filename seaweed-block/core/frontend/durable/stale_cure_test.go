package durable_test

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// staleCureFaults lists what an operator-visible stale-root cure gets wrong.
// The root may hold acknowledged writes the published image lacks, so the
// cure states the complete instruction (the process stopped, move aside,
// under a new name, report) and, after each exact "do not delete it" is
// taken out, no clearing word remains.
func staleCureFaults(cure string) []string {
	var bad []string
	low := strings.ToLower(cure)
	rest := strings.ReplaceAll(low, "do not delete it", "")
	for _, w := range []string{"clear", "remove", "delete", "wipe", "discard"} {
		if strings.Contains(rest, w) {
			bad = append(bad, "advises "+w)
		}
	}
	for _, w := range []string{"process", "stopped", "aside", "new name", "report"} {
		if !strings.Contains(low, w) {
			bad = append(bad, "lacks "+w)
		}
	}
	return bad
}

// The helper's own controls: affirmative clearing after a "do not delete"
// fails; an incomplete instruction fails; the approved form passes.
func TestStaleCureFaultsControls(t *testing.T) {
	ok := "the directory may hold acknowledged writes the published image lacks: do not delete it; with its process stopped, move it aside under a new name, report it, and start again"
	if bad := staleCureFaults(ok); len(bad) != 0 {
		t.Fatalf("the approved form fails: %v", bad)
	}
	for _, mut := range []string{
		"do not delete it; with its process stopped, move it aside under a new name, report it, then clear it",
		"do not delete it; with its process stopped, move it aside under a new name, report it, then delete it",
		"with its process stopped, remove the directory, report it",
		"do not delete it; move it aside under a new name, report it",                // no stopped process
		"do not delete it; with its process stopped, move it aside, report it",       // no new name
		"do not delete it; with its process stopped, move it aside under a new name", // no report
	} {
		if len(staleCureFaults(mut)) == 0 {
			t.Errorf("mutant passes: %q", mut)
		}
	}
}

// The chunk stale-root cure (a root behind HEAD's position) follows the rule.
func TestChunkStaleLocalRootCureNeverAdvisesClearing(t *testing.T) {
	if bad := staleCureFaults(durable.ChunkStaleLocalRootCure); len(bad) != 0 {
		t.Fatalf("ChunkStaleLocalRootCure %q: %v", durable.ChunkStaleLocalRootCure, bad)
	}
}
