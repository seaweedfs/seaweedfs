package timebound

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found above the test directory")
		}
		dir = parent
	}
}

// Every fixed time bound in core/ and cmd/ has one row in docs/time-bounds.tsv
// naming its class and model row; a per-call bound never wraps a loop over
// chunks or objects; a pending-fix row names its fix PR and a ruled-total row
// cites the release-note line that states it. TIME_BOUNDS_UPDATE=1
// drops vanished sites and appends new ones as unclassified
// (which still fails until classified).
func TestTheTimeBoundRegistryNamesEveryBound(t *testing.T) {
	root := repoRoot(t)
	sites, err := scan(root)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(root, registryPath))
	if err != nil {
		t.Fatal(err)
	}
	comments, rows, err := parseRegistry(string(raw))
	if err != nil {
		t.Fatal(err)
	}
	traceRaw, err := os.ReadFile(filepath.Join(root, tracePath))
	if err != nil {
		t.Fatal(err)
	}
	trace := parseTrace(string(traceRaw))
	if pin, err := os.ReadFile(filepath.Join(root, block12PinPath)); err == nil {
		// The installed signed Block12 trace: scope rows are judged by its rule (block12_trace_test.go).
		b, _ := loadBlock12(root, strings.TrimSpace(string(pin)))
		activeB12 = b
		t.Cleanup(func() { activeB12 = block12{} })
	}
	if os.Getenv("TIME_BOUNDS_UPDATE") == "1" {
		if err := os.WriteFile(filepath.Join(root, registryPath), []byte(update(comments, sites, rows, trace)), 0o644); err != nil {
			t.Fatal(err)
		}
		if comments, rows, err = parseRegistry(update(comments, sites, rows, trace)); err != nil {
			t.Fatal(err)
		}
	}
	counts := map[string]int{}
	for _, r := range rows {
		counts[r.Class]++
	}
	t.Logf("%d bounds: %v", len(sites), counts)
	for _, p := range check(sites, rows, trace, readFile(root)) {
		t.Error(p)
	}
}

// The scanner finds every kind of bound the registry covers, in functions and
// in package-level var initializers, including a catalog command's budget;
// a time.After wait and a time.Now().Add deadline value count (one in an
// AfterFunc callback too, but not one that is a WithDeadline or SetDeadline
// deadline argument, already that call's); it
// skips a deadline clear and sees a sized loop after a bound in the same
// function, a package-level function literal's included.
func TestTheScannerFindsEveryKindOfBound(t *testing.T) {
	sites, err := scanFile(filepath.Join("testdata", "bounds.go.txt"), "testdata/bounds.go")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	var loops []string
	for _, s := range sites {
		got[s.Func+" "+s.Kind]++
		loops = append(loops, s.Loops...)
	}
	want := map[string]int{
		"timeouts context.WithTimeout": 1, "timeouts context.WithDeadline": 1, "timeouts context.WithTimeoutCause": 1,
		"timeouts context.WithDeadlineCause": 1, "timers time.NewTimer": 1, "timers time.AfterFunc": 1,
		"timers time.After": 1, "timers time.Now().Add": 2,
		"deadlines SetDeadline": 1, "deadlines SetReadDeadline": 1, "deadlines SetWriteDeadline": 1,
		"httpBounds http.Client.Timeout": 1, "httpBounds http.Server.ReadHeaderTimeout": 1,
		"httpBounds set.Timeout": 1, "passes boundedPass": 2, "S.sized context.WithTimeout": 1,
		"var defaultClient http.Client.Timeout": 1, "var initCtx context.WithTimeout": 1, "catalog newBCommand": 1,
		"var load context.WithTimeout": 1, "verify watchVerifyProgress": 1,
	}
	for k, n := range want {
		if got[k] != n {
			t.Errorf("%s: found %d, want %d", k, got[k], n)
		}
	}
	for k, n := range got {
		if want[k] == 0 {
			t.Errorf("unexpected site %s (%d)", k, n)
		}
	}
	if len(loops) != 2 || !strings.Contains(strings.Join(loops, " "), "chunks") || !strings.Contains(strings.Join(loops, " "), "objects") {
		t.Errorf("sized loops after a bound: %v, want the chunk loop in S.sized and the object loop in var load's literal", loops)
	}
}

// The check fails each way a registry can drift from the code. Each case is
// one change to an otherwise passing registry.
func TestTheRegistryCheckRefusesEachDrift(t *testing.T) {
	trace := map[string]map[string]bool{"core/m.go": {"Mod.Act": true}}
	docs := func(p string) (string, error) {
		if p == "docs/notes.md" {
			return "the total took 1 s\n  at the cap", nil
		}
		return "", os.ErrNotExist
	}
	baseSites := []site{
		{Path: "core/a.go", Func: "f", Kind: "context.WithTimeout", Ordinal: 1, Line: 10},
		{Path: "core/m.go", Func: "g", Kind: "time.NewTimer", Ordinal: 1, Line: 20},
		{Path: "core/a.go", Func: "h", Kind: "boundedPass", Ordinal: 1, Line: 30},
		{Path: "core/a.go", Func: "k", Kind: "context.WithTimeout", Ordinal: 1, Line: 40},
	}
	baseRows := func() []row {
		return []row{
			{site: baseSites[0], Class: "per-call", Model: "NONE: no model row maps this file yet", Note: "one RPC"},
			{site: baseSites[1], Class: "control-timer", Model: "Mod.Act", Note: "poll"},
			{site: baseSites[2], Class: "pending-fix", Model: "NONE: no model row maps this file yet", Note: "fix #12"},
			{site: baseSites[3], Class: "ruled-total", Model: "NONE: no model row maps this file yet", Note: `docs/notes.md: "the total took 1 s at the cap"`},
		}
	}
	if p := check(baseSites, baseRows(), trace, docs); len(p) != 0 {
		t.Fatalf("the passing registry fails: %v", p)
	}
	cases := []struct {
		name  string
		edit  func(s []site, r []row) ([]site, []row)
		wants string
	}{
		{"a new bound with no row", func(s []site, r []row) ([]site, []row) {
			return append(s, site{Path: "core/a.go", Func: "n", Kind: "time.AfterFunc", Ordinal: 1, Line: 50}), r
		}, "is not in"},
		{"a package-level initializer bound with no row", func(s []site, r []row) ([]site, []row) {
			return append(s, site{Path: "core/a.go", Func: "var client", Kind: "http.Client.Timeout", Ordinal: 1, Line: 5}), r
		}, "is not in"},
		{"a per-call bound in an initializer's function literal around an object loop", func(s []site, r []row) ([]site, []row) {
			s = append(s, site{Path: "core/a.go", Func: "var load", Kind: "context.WithTimeout", Ordinal: 1, Line: 6, Loops: []string{"8: objects"}})
			return s, append(r, row{site: s[len(s)-1], Class: "per-call", Model: "NONE: no model row maps this file yet", Note: "one step"})
		}, "loops over chunks or objects"},
		{"a time.After wait with no row", func(s []site, r []row) ([]site, []row) {
			return append(s, site{Path: "core/a.go", Func: "w", Kind: "time.After", Ordinal: 1, Line: 60}), r
		}, "is not in"},
		{"a loop deadline with no row", func(s []site, r []row) ([]site, []row) {
			return append(s, site{Path: "core/a.go", Func: "w", Kind: "time.Now().Add", Ordinal: 1, Line: 61}), r
		}, "is not in"},
		{"a callback-local deadline with no row", func(s []site, r []row) ([]site, []row) {
			return append(s, site{Path: "core/a.go", Func: "t", Kind: "time.Now().Add", Ordinal: 2, Line: 62}), r
		}, "is not in"},
		{"a verify window with no row", func(s []site, r []row) ([]site, []row) {
			return append(s, site{Path: "cmd/v.go", Func: "chunkVerify", Kind: "watchVerifyProgress", Ordinal: 1, Line: 9}), r
		}, "is not in"},
		{"a row for a vanished bound", func(s []site, r []row) ([]site, []row) { return s[1:], r }, "no such bound"},
		{"a per-call bound around a chunk loop", func(s []site, r []row) ([]site, []row) {
			s = append([]site(nil), s...)
			s[0].Loops = []string{"12: l.chunks"}
			return s, r
		}, "loops over chunks or objects"},
		{"an unknown class", func(s []site, r []row) ([]site, []row) { r[0].Class = "fast"; return s, r }, "class \"fast\""},
		{"an unclassified new row", func(s []site, r []row) ([]site, []row) { r[0].Class = unclassified; return s, r }, "class \"unclassified\""},
		{"pending-fix without a PR or the measurement owed", func(s []site, r []row) ([]site, []row) { r[2].Note = "fix soon"; return s, r }, "names its fix PR"},
		{"ruled-total without a citation", func(s []site, r []row) ([]site, []row) { r[3].Note = "measured"; return s, r }, "cites the line"},
		{"ruled-total citing words the doc lacks", func(s []site, r []row) ([]site, []row) {
			r[3].Note = `docs/notes.md: "the total took 9 s"`
			return s, r
		}, "does not say"},
		{"NONE for a mapped file", func(s []site, r []row) ([]site, []row) { r[1].Model = "NONE: not modelled here at all"; return s, r }, "cite one, not NONE"},
		{"a model action that is no trace row", func(s []site, r []row) ([]site, []row) { r[1].Model = "Mod.Other"; return s, r }, "is no row of"},
		{"NONE without a reason", func(s []site, r []row) ([]site, []row) { r[0].Model = "NONE: x"; return s, r }, "at least 10 characters"},
		{"a row without a note", func(s []site, r []row) ([]site, []row) { r[0].Note = ""; return s, r }, "says what the bound covers"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, r := tc.edit(append([]site(nil), baseSites...), baseRows())
			p := check(s, r, trace, docs)
			if !strings.Contains(strings.Join(p, "\n"), tc.wants) {
				t.Errorf("problems %v, want one saying %q", p, tc.wants)
			}
		})
	}
}

// The update mode keeps each row's class, model and note without source locations,
// drops vanished sites and appends new ones as unclassified.
func TestTheRegistryUpdateKeepsClassesAndAddsNewSitesUnclassified(t *testing.T) {
	old := []row{
		{site: site{Path: "core/a.go", Func: "f", Kind: "time.NewTimer", Ordinal: 1, Line: 10}, Class: "control-timer", Model: "NONE: no model row maps this file yet", Note: "poll"},
		{site: site{Path: "core/a.go", Func: "gone", Kind: "time.NewTimer", Ordinal: 1, Line: 20}, Class: "per-call", Model: "NONE: no model row maps this file yet", Note: "x"},
	}
	sites := []site{
		{Path: "core/a.go", Func: "f", Kind: "time.NewTimer", Ordinal: 1, Line: 12},
		{Path: "core/a.go", Func: "new", Kind: "context.WithTimeout", Ordinal: 1, Line: 30},
	}
	_, rows, err := parseRegistry(update([]string{"# c"}, sites, old, nil))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Line != 0 || rows[0].Class != "control-timer" || rows[0].Note != "poll" ||
		rows[1].Func != "new" || rows[1].Class != unclassified {
		t.Fatalf("updated rows %+v", rows)
	}
}

// A rebase that adds lines before a bound must not change either committed
// registry. Locations remain available from the scanner for CI diagnostics.
func TestLineOnlyRebaseLeavesBothRegistriesUnchanged(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bounds.go")
	source := "package example\nimport (\"context\"; \"time\")\nfunc wait() { context.WithTimeout(context.Background(), time.Second) }\n"
	write := func(text string) []site {
		t.Helper()
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		sites, err := scanFile(path, "core/example.go")
		if err != nil {
			t.Fatal(err)
		}
		return sites
	}
	before := write(source)
	rows := []row{{site: before[0], Class: "per-call", Model: "Example.Wait", Note: "one call"}}
	traceText := "core/example.go\tExample.Wait\n"
	trace := parseTrace(traceText)
	registry := update(nil, before, rows, trace)
	after := write("// unrelated rebase\n\n\n" + source)
	if after[0].Line <= before[0].Line {
		t.Fatal("fixture did not move the bound")
	}
	if got := update(nil, after, rows, trace); got != registry {
		t.Fatalf("line-only rebase changes committed registry:\nbefore:\n%safter:\n%s", registry, got)
	}
	_, parsed, err := parseRegistry(registry)
	if err != nil {
		t.Fatal(err)
	}
	if problems := check(after, parsed, parseTrace(traceText), nil); len(problems) != 0 {
		t.Fatalf("line-only rebase fails classifications/model check: %v", problems)
	}
	parsed[0].Class = "wrong"
	problems := strings.Join(check(after, parsed, trace, nil), "\n")
	if !strings.Contains(problems, "core/example.go:6") || !strings.Contains(problems, `class "wrong"`) {
		t.Fatalf("classification error must report the regenerated location: %s", problems)
	}
}
