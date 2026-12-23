package timebound

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// censusPinFindings checks the census table against its pins: every row of
// the table has exactly one pin, naming its cause, whose hash is the sha256
// of the row's line as it stands; every pin names a row of the table. A row
// changed after it was pinned (stale), a row with no pin (missing), and a pin
// whose row is gone are each a finding.
func censusPinFindings(census, pins string) []string {
	rows := map[string]string{}
	for _, l := range strings.Split(census, "\n") {
		l = strings.TrimRight(l, "\r")
		if f := strings.SplitN(l, "\t", 2); len(f) == 2 && !strings.HasPrefix(l, "#") {
			rows[f[0]] = l
		}
	}
	pinned := map[string][]string{}
	for _, l := range strings.Split(pins, "\n") {
		l = strings.TrimRight(l, "\r")
		if f := strings.Fields(l); len(f) == 2 && !strings.HasPrefix(l, "#") {
			pinned[f[1]] = append(pinned[f[1]], f[0])
		}
	}
	var out []string
	for cause, line := range rows {
		sum := sha256.Sum256([]byte(line))
		got := hex.EncodeToString(sum[:])
		switch pins := pinned[cause]; {
		case len(pins) == 0:
			out = append(out, cause+": no pin (the row is not released)")
		case len(pins) > 1:
			out = append(out, cause+": more than one pin")
		case pins[0] != got:
			out = append(out, cause+": stale pin "+pins[0][:12]+", the row's line now hashes to "+got[:12])
		}
	}
	for cause := range pinned {
		if _, ok := rows[cause]; !ok {
			out = append(out, cause+": pinned, but the table has no such row")
		}
	}
	sort.Strings(out)
	return out
}

// Every census row is pinned to its current text: the pins are recomputed
// from the table on every run, so a row edited after its release, a new row,
// and a pin left behind are all red.
func TestBlock12EveryCensusRowIsPinnedToItsText(t *testing.T) {
	root := repoRoot(t)
	read := func(rel string) string {
		b, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	for _, f := range censusPinFindings(read(".github/block12-census-trace.tsv"), read(censusReleasedPath)) {
		t.Error(f)
	}
}

// The pin check is not vacuous: a row edited after its pin, a row with no
// pin, and a pin whose row is gone are each one finding; a table whose every
// row matches its pin has none.
func TestBlock12CensusPinCheckCatchesStaleAndMissingPins(t *testing.T) {
	hash := func(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }
	a, b := "alpha\tBlock12.SendTake", "beta\tNONE: text-and-tests: a reason long enough"
	pins := hash(a) + "  alpha\n" + hash(b) + "  beta\n"
	if f := censusPinFindings(a+"\n"+b+"\n", pins); len(f) != 0 {
		t.Fatalf("every row pinned to its text: %v; want no finding", f)
	}
	if f := censusPinFindings(a+"\n"+b+" (edited)\n", pins); len(f) != 1 || !strings.Contains(f[0], "beta: stale pin") {
		t.Fatalf("a row edited after its pin: %v; want beta stale", f)
	}
	if f := censusPinFindings(a+"\n"+b+"\ngamma\tBlock12.PubCommit\n", pins); len(f) != 1 || !strings.Contains(f[0], "gamma: no pin") {
		t.Fatalf("a row with no pin: %v; want gamma missing", f)
	}
	if f := censusPinFindings(a+"\n", pins); len(f) != 1 || !strings.Contains(f[0], "beta: pinned, but the table has no such row") {
		t.Fatalf("a pin whose row is gone: %v; want beta named", f)
	}
}
