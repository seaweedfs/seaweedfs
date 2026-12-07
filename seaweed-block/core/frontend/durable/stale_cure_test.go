package durable

import (
	"fmt"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// staleCureRequired are the parts of the complete instruction: the
// prohibition, the stopped process, the movement, the new name, the report.
var staleCureRequired = []string{"do not delete it", "process stopped", "move it aside", "new name", "report it"}

// staleCureClearing are the words that advise clearing the root.
var staleCureClearing = []string{"clear", "remove", "delete", "wipe", "discard"}

// StaleCureFaults lists what an operator-visible stale-root cure gets wrong.
// The root may hold acknowledged writes the published image lacks, so the
// cure states every part of the complete instruction and, after each exact
// "do not delete it" is taken out, no clearing word remains. Exported for
// the package's external tests.
func StaleCureFaults(cure string) []string {
	var bad []string
	low := strings.ToLower(cure)
	rest := strings.ReplaceAll(low, "do not delete it", "")
	for _, w := range staleCureClearing {
		if strings.Contains(rest, w) {
			bad = append(bad, "advises "+w)
		}
	}
	for _, w := range staleCureRequired {
		if !strings.Contains(low, w) {
			bad = append(bad, "lacks "+w)
		}
	}
	return bad
}

// The helper's own controls on the approved literal text: it passes; with
// any one required part dropped it fails; with any clearing word appended
// to the otherwise complete text it fails.
func TestStaleCureFaultsControls(t *testing.T) {
	const ok = "the local root may hold acknowledged writes the published image lacks: do not delete it; with its process stopped, move it aside under a new name, report it, and start again to attach fresh from HEAD"
	if bad := StaleCureFaults(ok); len(bad) != 0 {
		t.Fatalf("the approved text fails: %v", bad)
	}
	for _, frag := range staleCureRequired {
		mut := strings.Replace(ok, frag, "", 1)
		if mut == ok {
			t.Fatalf("control broken: %q not in the approved text", frag)
		}
		if len(StaleCureFaults(mut)) == 0 {
			t.Errorf("passes without %q: %q", frag, mut)
		}
	}
	for _, w := range staleCureClearing {
		mut := ok + "; then " + w + " it"
		if len(StaleCureFaults(mut)) == 0 {
			t.Errorf("passes with %q appended: %q", w, mut)
		}
	}
}

// A startup that ends on a chunk root behind HEAD's position latches the
// cure the process prints on its final exit line; that cure follows the
// rule. The layout stale-root refusal latches its own cure, also checked.
func TestChunkStaleRootStartupCureNeverAdvisesClearing(t *testing.T) {
	for _, cause := range []error{
		fmt.Errorf("attach: %w", ErrChunkStaleLocalRoot),
		fmt.Errorf("attach: %w", layout.ErrStaleLocalRoot),
	} {
		h := &volHandle{recoverGen: 1}
		p := &DurableProvider{volumes: map[string]*volHandle{"v1": h}, startupUpdates: make(chan struct{}, 1)}
		p.endChunkStartup(h, 1, cause)
		cure := p.ChunkStartupCure("v1", 1)
		if cure == "" {
			t.Fatalf("%v: no cure latched", cause)
		}
		if bad := StaleCureFaults(cure); len(bad) != 0 {
			t.Fatalf("%v: cure %q: %v", cause, cure, bad)
		}
	}
}
