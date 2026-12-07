package layout

import (
	"errors"
	"strings"
	"testing"
)

// clearingAdvice lists what an operator-visible stale-root cure gets wrong
// (the same rule as the durable package's staleCureFaults): it states the
// complete instruction (the process stopped, move aside, under a new name,
// report) and, after each exact "do not delete it" is taken out, no clearing
// word remains. A stale root may hold acknowledged writes the published
// image lacks (a filer rollback past its seal, a forced move away and back).
func clearingAdvice(cure string) []string {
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

// The filer rolls HEAD back past a claim change: this host's root carries
// the newer claim k5 (its clean stop was published, then lost), HEAD again
// names the older claim k3. Above HEAD's epoch the non-fresh root of
// another lineage is refused as stale, and the refusal must not advise
// clearing a directory that may be the only copy of acknowledged writes.
func TestStaleRootCureAfterRollbackPastAClaimChange(t *testing.T) {
	h := startHead(3, "s1/r1", "k3")
	_, _, err := start(t, h, HolderID{Epoch: 6, Holder: "s1/r1"}, LocalRoot{Geometry: Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, ClaimID: "k5", Position: 10})
	if !errors.Is(err, ErrStaleLocalRoot) {
		t.Fatalf("rolled-back HEAD with a newer local claim: %v; want ErrStaleLocalRoot", err)
	}
	if bad := clearingAdvice(err.Error()); len(bad) != 0 {
		t.Fatalf("the refusal %q: %v", err, bad)
	}
}

// A forced move away and a move back: HEAD at this epoch and server holds
// the claim of the root that served meanwhile, this directory an older one.
func TestStaleRootCureAfterAMoveAwayAndBack(t *testing.T) {
	_, _, err := start(t, startHead(6, "s1/r1", "k6"), HolderID{Epoch: 6, Holder: "s1/r1"}, LocalRoot{Geometry: Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, ClaimID: "k3", Position: 10})
	if !errors.Is(err, ErrStaleLocalRoot) {
		t.Fatalf("old directory after a move away and back: %v; want ErrStaleLocalRoot", err)
	}
	if bad := clearingAdvice(err.Error()); len(bad) != 0 {
		t.Fatalf("the refusal %q: %v", err, bad)
	}
	if bad := clearingAdvice(StaleLocalRootCure); len(bad) != 0 {
		t.Fatalf("StaleLocalRootCure %q: %v", StaleLocalRootCure, bad)
	}
}
