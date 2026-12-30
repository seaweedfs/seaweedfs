package timebound

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The signed Block12 trace (conditions 1-7): within the scope files a time-bound row cites an action of
// the pinned module that the trace maps to its own path, or a classified NONE; the trace and the census carry
// classified NONE rows; every record-write cause has one census row. Outside the scope nothing changes.

const fixtureModel = `---- MODULE Block12 ----
Init == TRUE
Prepare(x, k) == TRUE
OpenRestart(x) == TRUE
Commit == TRUE
====
`

func fixtureB12() block12 {
	return block12{
		scope: map[string]bool{"core/b.go": true, "core/c.go": true},
		names: modelNames(fixtureModel),
	}
}

func TestBlock12RowsInScope(t *testing.T) {
	trace := map[string]map[string]bool{
		"core/m.go": {"Mod.Act": true},
		"core/b.go": {"Block12.Prepare": true},
		"core/c.go": {"Block12.OpenRestart": true},
	}
	b := fixtureB12()
	site1 := site{Path: "core/b.go", Func: "f", Kind: "context.WithTimeout", Ordinal: 1, Line: 1}
	cases := []struct {
		name, model, wants string // wants "" = accepted
	}{
		{"R1 a classified NONE on a Block12 file", "NONE: not-a-safety-bound: the release timer returns control", ""},
		{"a local Block12 action", "Block12.Prepare", ""},
		{"R2 an empty NONE reason", "NONE: not-a-safety-bound:", "reason of at least 10 characters"},
		{"R2 a short NONE reason", "NONE: not-a-safety-bound: short", "reason of at least 10 characters"},
		{"an unknown NONE class", "NONE: fast-enough: the bound is small enough", "class \"fast-enough\""},
		{"a NONE with no class", "NONE: no model row maps this file yet", "class"},
		{"R3 a row with no model", "", "cites a Block12 action"},
		{"R4 a retired module", "Mod.Act", "not the signed Block12"},
		{"a Block12 action borrowed from another path", "Block12.OpenRestart", "not mapped to core/b.go"},
		{"an action the module does not define", "Block12.Vanished", "not mapped to core/b.go"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := row{site: site1, Class: "per-call", Model: tc.model, Note: "one RPC"}
			p := strings.Join(checkModelB12("where", r, trace, b), "\n")
			if tc.wants == "" && p != "" {
				t.Errorf("refused: %s", p)
			}
			if tc.wants != "" && !strings.Contains(p, tc.wants) {
				t.Errorf("problems %q, want one saying %q", p, tc.wants)
			}
		})
	}
	// Outside the scope nothing changes: NONE on a mapped file is refused as today.
	out := row{site: site{Path: "core/m.go", Func: "g", Kind: "time.NewTimer", Ordinal: 1}, Class: "control-timer", Model: "NONE: not-a-safety-bound: a poll of the master", Note: "poll"}
	if p := strings.Join(checkModelB12("where", out, trace, b), "\n"); !strings.Contains(p, "cite one, not NONE") {
		t.Errorf("a released-line file accepted NONE: %q", p)
	}
}

func TestBlock12TraceRows(t *testing.T) {
	b := fixtureB12()
	good := "core/b.go\tBlock12.Prepare\ncore/c.go\tNONE: outside-model-scope: transport setup only\n"
	if p := b.checkTrace(good); len(p) != 0 {
		t.Fatalf("R6 a valid trace with a NONE row refused: %v", p)
	}
	// A mixed path, an action and a NONE annotation, is accepted; the NONE waives nothing.
	mixed := "core/b.go\tBlock12.Prepare\ncore/b.go\tNONE: outside-model-scope: transport setup only\ncore/c.go\tBlock12.OpenRestart\n"
	if p := b.checkTrace(mixed); len(p) != 0 {
		t.Fatalf("R8 a mixed path refused: %v", p)
	}
	if acts, _ := splitTrace(mixed); !acts["core/b.go"]["Block12.Prepare"] || len(acts["core/b.go"]) != 1 {
		t.Fatalf("R8 the NONE annotation entered the path's actions: %v", acts["core/b.go"])
	}
	if acts := parseTrace(mixed); len(acts["core/b.go"]) != 1 || len(acts["core/c.go"]) != 1 {
		t.Fatalf("R8 the registry's trace reader took a NONE row as an action: %v", acts)
	}
	for _, tc := range []struct{ name, text, wants string }{
		{"R7 an empty reason", "core/c.go\tNONE: outside-model-scope:\n", "reason of at least 10 characters"},
		{"an unknown class", "core/c.go\tNONE: nope: transport setup only\n", "class \"nope\""},
		{"R10 an action the module does not define", "core/b.go\tBlock12.Vanished\n", "not defined in"},
		{"a scope file with no trace row", "core/b.go\tBlock12.Prepare\n", "core/c.go has no trace row"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			text := tc.text
			if !strings.Contains(text, "core/c.go") {
				text += "core/c.go\tBlock12.OpenRestart\n"
			}
			if tc.name == "a scope file with no trace row" {
				text = tc.text
			}
			if p := strings.Join(b.checkTrace(text), "\n"); !strings.Contains(p, tc.wants) {
				t.Errorf("problems %q, want one saying %q", p, tc.wants)
			}
		})
	}
}

func TestBlock12Census(t *testing.T) {
	b := fixtureB12()
	causes := []string{"claim", "start-restart"}
	good := "claim\tBlock12.Prepare\nstart-restart\tBlock12.OpenRestart\n"
	if p := b.checkCensus(good, causes); len(p) != 0 {
		t.Fatalf("a complete census refused: %v", p)
	}
	for _, tc := range []struct{ name, text, wants string }{
		{"R11 a cause with no row (a new writer)", "claim\tBlock12.Prepare\n", "start-restart has no census row"},
		{"two rows for one cause", good + "claim\tNONE: old-form-unreachable: TestNamedRefusesOldBatch shows it\n", "claim has 2 census rows"},
		{"a row for no cause", good + "teleport\tBlock12.Commit\n", "teleport is no cause"},
		{"a census action the module lacks", "claim\tBlock12.Vanished\nstart-restart\tBlock12.OpenRestart\n", "not defined in"},
		{"a census NONE with no class", "claim\tNONE: because it is so\nstart-restart\tBlock12.OpenRestart\n", "class"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if p := strings.Join(b.checkCensus(tc.text, causes), "\n"); !strings.Contains(p, tc.wants) {
				t.Errorf("problems %q, want one saying %q", p, tc.wants)
			}
		})
	}
}

// The census reader takes the causes from the census file's rows (its real shape: an object with "rows").
func TestBlock12CensusCausesFromTheRepositoryFile(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), censusJSONPath))
	if err != nil {
		t.Fatal(err)
	}
	causes, err := censusCauses(raw)
	var generic struct {
		Rows []map[string]any `json:"rows"`
	}
	if jerr := json.Unmarshal(raw, &generic); jerr != nil {
		t.Fatal(jerr)
	}
	if err != nil || len(causes) == 0 || len(causes) != len(generic.Rows) {
		t.Fatalf("%d causes, %v; want one per census row (%d)", len(causes), err, len(generic.Rows))
	}
}

// The module file is pinned by its hash; a different file is refused.
func TestBlock12ModelPin(t *testing.T) {
	pin := modelSHA(fixtureModel)
	if _, err := loadModel(fixtureModel, pin); err != nil {
		t.Fatalf("the pinned module refused: %v", err)
	}
	if _, err := loadModel(fixtureModel+"\\* edited\n", pin); err == nil || !strings.Contains(err.Error(), "pin") {
		t.Fatalf("a module that is not the pinned one: %v, want a pin refusal", err)
	}
}

// The repository's own Block12 trace, once installed (the pin file present): pinned module, scope, trace, census
// and registry rows in scope; it prints the NONE counts by class.
func TestTheBlock12TraceIsCompleteAndPinned(t *testing.T) {
	root := repoRoot(t)
	pinRaw, err := os.ReadFile(filepath.Join(root, block12PinPath))
	skip, problem := installGate(err, os.Getenv("BLOCK12_GO") == "1")
	if problem != "" {
		t.Fatal(problem)
	}
	if skip {
		t.Skipf("%s absent: the signed Block12 trace is not installed on this branch", block12PinPath)
	}
	if err != nil {
		t.Fatal(err)
	}
	b, problems := loadBlock12(root, strings.TrimSpace(string(pinRaw)))
	if os.Getenv("BLOCK12_GO") == "1" { // the end-to-end GO: no row may still owe its test
		problems = append(problems, b.goProblems()...)
	}
	for _, p := range problems {
		t.Error(p)
	}
	t.Logf("Block12 NONE rows by class: %s", b.counts())
	if out := os.Getenv("BLOCK12_NONE_PAGE"); out != "" {
		if err := os.WriteFile(out, []byte(b.page()), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// A label for another module hides nothing: a changed file outside the scope stays a gap whatever the trace says of
// it, and inside the scope the label is refused, unless this file and this action are admitted by name.
func TestAnotherModulesLabelHidesNoScopeGap(t *testing.T) {
	const file, admitted = "core/storage/flusher.go", "WALHold.Reclaim"
	text := map[string]string{tracePath: "core/new.go\t" + admitted + "\n" + file + "\t" + admitted + "\n"}
	read := func(p string) (string, error) {
		if s, ok := text[p]; ok {
			return s, nil
		}
		return "package x\n", nil
	}
	if gaps, excluded := scopeGaps([]string{"core/new.go", file}, nil, read); len(gaps) != 2 || len(excluded) != 0 {
		t.Errorf("gaps %v excluded %v, want both files as gaps", gaps, excluded)
	}
	b := fixtureB12()
	b.scope = map[string]bool{"core/new.go": true, file: true}
	for row, refused := range map[string]bool{
		file + "\t" + admitted:        false, // by name
		"core/new.go\t" + admitted:    true,  // the same label on another file
		file + "\tWALHold.Stall":      true,  // another label on the same file
		file + "\tRecoveryProgress.X": true,
	} {
		p := strings.Join(b.checkTrace(row+"\n"), "\n")
		if got := strings.Contains(p, "a module other than the signed Block12"); got != refused {
			t.Errorf("%q refused %v, want %v: %s", row, got, refused, p)
		}
	}
}

// The scope check (receipt rule): a changed non-test production Go file missing from the scope fails, except by a
// stated rule: a file carrying Go's generated-code header, a file of the test helpers (the trace gate's
// paths: testutil below the module root, internal/weedtest), and a file under .github.
func TestBlock12ScopeGapsExcludeOnlyByStatedRules(t *testing.T) {
	files := map[string]string{
		"core/a.go":                "package a\n",
		"core/gen.pb.go":           "// Copyright\n\n// Code generated by protoc-gen-go. DO NOT EDIT.\n\npackage gen\n",
		"core/notgen.go":           "package notgen\n\n// Code generated by protoc-gen-go. DO NOT EDIT.\n",
		"internal/testutil/x/x.go": "package x\n",
		"core/testutil/x.go":       "package testutil\n",
		"testutil/x.go":            "package testutil\n",
		"internal/weedtest/x.go":   "package weedtest\n",
		"internal/weedtestx/x.go":  "package weedtestx\n",
		".github/scripts/x.go":     "package main\n",
		"core/missing.go":          "package missing\n",
		"core/missing_test.go":     "package missing\n",
	}
	read := func(p string) (string, error) { return files[p], nil }
	changed := []string{"core/a.go", "core/gen.pb.go", "core/notgen.go", "internal/testutil/x/x.go", "core/testutil/x.go", "testutil/x.go", "internal/weedtest/x.go", "internal/weedtestx/x.go", ".github/scripts/x.go", "core/missing.go", "core/missing_test.go", "docs/x.md"}
	gaps, excluded := scopeGaps(changed, map[string]bool{"core/a.go": true}, read)
	if strings.Join(gaps, ",") != "core/missing.go,core/notgen.go,internal/weedtestx/x.go,testutil/x.go" {
		t.Errorf("gaps %v, want the non-generated production files missing from the scope (a header after the package clause is not one)", gaps)
	}
	if len(excluded) != 5 {
		t.Errorf("excluded %v, want the generated file, the three test helpers and the CI program, each with its rule", excluded)
	}
}

// The repository's scope against the changed files since BLOCK12_SCOPE_BASE (a slice's receipt sets it).
func TestBlock12ScopeCoversTheChangedFiles(t *testing.T) {
	base := os.Getenv("BLOCK12_SCOPE_BASE")
	root := repoRoot(t)
	if base == "" {
		t.Skip("BLOCK12_SCOPE_BASE unset: a slice's receipt sets it to the 1.2 base")
	}
	raw, err := os.ReadFile(filepath.Join(root, block12ScopePath))
	if err != nil {
		t.Fatal(err)
	}
	scope := map[string]bool{}
	for _, l := range strings.Fields(string(raw)) {
		scope[l] = true
	}
	out, err := exec.Command("git", "-C", root, "diff", "--name-only", "--relative", base, "HEAD").Output()
	if err != nil {
		t.Fatalf("git diff %s: %v", base, err)
	}
	gaps, excluded := scopeGaps(strings.Fields(string(out)), scope, func(p string) (string, error) {
		b, err := os.ReadFile(filepath.Join(root, p))
		return string(b), err
	})
	t.Logf("excluded by rule: %v", excluded)
	for _, g := range gaps {
		t.Errorf("%s changed since %s and is not in %s", g, base, block12ScopePath)
	}
}

// A NONE of class old-form-unreachable or text-and-tests names an existing test, or says it is owed (counted apart,
// and refused in the end-to-end GO mode); the other classes name no test.
func TestBlock12NoneNamesItsTest(t *testing.T) {
	b := fixtureB12()
	b.tests = map[string]bool{"TestEveryLegacyWriterRefusesANamedVolume": true}
	causes := []string{"claim", "clean-begin", "clean-end", "commit", "tombstone"}
	text := "claim\tNONE: old-form-unreachable: TestEveryLegacyWriterRefusesANamedVolume refuses it\n" +
		"clean-begin\tNONE: old-form-unreachable: test owed, slice 13b: the legacy writers' refusal\n" +
		"clean-end\tNONE: text-and-tests: the rule 5 text and TestNotWrittenYet\n" +
		"commit\tNONE: text-and-tests: rule 5 says so, no test cited here\n" +
		"tombstone\tNONE: outside-model-scope: the absent target's marker, no test needed\n"
	p := strings.Join(b.checkCensus(text, causes), "\n")
	for _, want := range []string{"TestNotWrittenYet, which no _test.go", "commit: a NONE of class text-and-tests names its test"} {
		if !strings.Contains(p, want) {
			t.Errorf("problems %q, want one saying %q", p, want)
		}
	}
	if strings.Contains(p, "claim") || strings.Contains(p, "clean-begin") || strings.Contains(p, "tombstone") {
		t.Errorf("a row naming an existing test, an owed test or no test in another class was refused: %q", p)
	}
	if len(b.owed) != 1 || !strings.Contains(b.counts(), "test owed: 1") {
		t.Errorf("owed %v, counts %q; want the one owed row counted apart", b.owed, b.counts())
	}
	if g := b.goProblems(); len(g) != 1 || !strings.Contains(g[0], "must be 0 at the end-to-end GO") {
		t.Errorf("GO mode %v, want it refused while a row owes its test", g)
	}
}

// The generated page: one markdown file, grouped by class, stable in order.
func TestBlock12NonePageIsGroupedAndStable(t *testing.T) {
	b := fixtureB12()
	b.checkTrace("core/b.go\tBlock12.Prepare\ncore/c.go\tNONE: outside-model-scope: transport setup only\n")
	b.checkCensus("claim\tNONE: not-a-safety-bound: the release timer returns control\nstart-restart\tBlock12.OpenRestart\n", []string{"claim", "start-restart"})
	page := b.page()
	i, j := strings.Index(page, "## not-a-safety-bound"), strings.Index(page, "## outside-model-scope")
	if i < 0 || j < 0 || i > j || !strings.Contains(page, "| trace | core/c.go | transport setup only |") || !strings.Contains(page, "| census | claim | the release timer returns control |") {
		t.Fatalf("page not grouped by class in order with each row:\n%s", page)
	}
	again := fixtureB12()
	again.checkCensus("claim\tNONE: not-a-safety-bound: the release timer returns control\nstart-restart\tBlock12.OpenRestart\n", []string{"claim", "start-restart"})
	again.checkTrace("core/b.go\tBlock12.Prepare\ncore/c.go\tNONE: outside-model-scope: transport setup only\n")
	if again.page() != page {
		t.Fatal("the page depends on the order the rows were read in")
	}
}

// The GO mode fails on a tree with no installed trace; without it, the test skips.
func TestBlock12GoModeNeedsTheInstalledTrace(t *testing.T) {
	missing := &os.PathError{Op: "open", Path: block12PinPath, Err: os.ErrNotExist}
	if skip, p := installGate(missing, false); !skip || p != "" {
		t.Errorf("no pin, not GO: skip %v problem %q; want a skip", skip, p)
	}
	if skip, p := installGate(missing, true); skip || p == "" {
		t.Errorf("no pin in GO mode: skip %v problem %q; want a failure", skip, p)
	}
	if skip, p := installGate(nil, true); skip || p != "" {
		t.Errorf("installed in GO mode: skip %v problem %q; want neither", skip, p)
	}
}

// Only real test functions count: TestMain, a commented-out declaration, a method or a helper of another
// signature does not.
func TestBlock12ScanTestsCountsOnlyTestFunctions(t *testing.T) {
	dir := t.TempDir()
	src := `package x

import "testing"

func TestMain(m *testing.M) {}

// func TestCommented(t *testing.T) {}

func TestReal(t *testing.T) {}

func TestHelper(n int) {}

type s struct{}

func (s) TestMethod(t *testing.T) {}
`
	if err := os.WriteFile(filepath.Join(dir, "x_test.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	got := scanTests(dir)
	if len(got) != 1 || !got["TestReal"] {
		t.Fatalf("tests %v, want only TestReal", got)
	}
}

// A row of code under a slice not yet accepted reads 'NOT ACCEPTED: slice N: <reason>': neither passing nor
// refused, counted apart, and refused in the end-to-end GO mode; a malformed one is refused.
func TestBlock12NotAcceptedIsAThirdState(t *testing.T) {
	b := fixtureB12()
	trace := "core/b.go\tBlock12.Prepare\ncore/c.go\tNOT ACCEPTED: slice 12: the cap's first round is not accepted\n"
	if p := b.checkTrace(trace); len(p) != 0 {
		t.Fatalf("a NOT ACCEPTED trace row refused: %v", p)
	}
	census := "claim\tNOT ACCEPTED: slice 12: the cap's first round is not accepted\nstart-restart\tBlock12.OpenRestart\n"
	if p := b.checkCensus(census, []string{"claim", "start-restart"}); len(p) != 0 {
		t.Fatalf("a NOT ACCEPTED census row refused: %v", p)
	}
	r := row{site: site{Path: "core/b.go", Func: "f", Kind: "context.WithTimeout", Ordinal: 1}, Class: "per-call",
		Model: "NOT ACCEPTED: slice 12: the NVMe transfer limit waits for round 2", Note: "one RPC"}
	if p := checkModelB12("where", r, map[string]map[string]bool{"core/b.go": {"Block12.Prepare": true}}, b); len(p) != 0 {
		t.Fatalf("a NOT ACCEPTED registry row refused: %v", p)
	}
	if len(b.notAccepted) != 2 || !strings.Contains(b.counts(), "not accepted: 2") {
		t.Errorf("not accepted %v, counts %q; want the trace and census rows counted apart", b.notAccepted, b.counts())
	}
	if g := strings.Join(b.goProblems(), "\n"); !strings.Contains(g, "NOT ACCEPTED (must be 0 at the end-to-end GO)") {
		t.Errorf("GO mode %q, want it refused while rows are NOT ACCEPTED", g)
	}
	if p := b.checkTrace("core/b.go\tBlock12.Prepare\ncore/c.go\tNOT ACCEPTED: the cap\n"); len(p) == 0 {
		t.Error("a malformed NOT ACCEPTED row (no slice, short reason) was accepted")
	}
	if acts := parseTrace(trace); len(acts["core/c.go"]) != 0 {
		t.Errorf("the registry's trace reader took a NOT ACCEPTED row as an action: %v", acts["core/c.go"])
	}
}

// A malformed trace line is refused, never skipped: a NOT ACCEPTED row with an extra field beside a valid action
// must not let the action pass for the path while GO sees nothing pending.
func TestBlock12MalformedTraceLineIsRefused(t *testing.T) {
	b := fixtureB12()
	mixedBad := "core/b.go\tBlock12.Prepare\ncore/b.go\tNOT ACCEPTED: slice 12: cap pending, round two owed\textra\ncore/c.go\tBlock12.OpenRestart\n"
	if p := strings.Join(b.checkTrace(mixedBad), "\n"); !strings.Contains(p, "want PATH<TAB>") {
		t.Errorf("a malformed NOT ACCEPTED line beside a valid action passed: %q", p)
	}
	good := fixtureB12()
	mixed := "core/b.go\tBlock12.Prepare\ncore/b.go\tNOT ACCEPTED: slice 12: cap pending, round two owed\ncore/c.go\tBlock12.OpenRestart\n"
	if p := good.checkTrace(mixed); len(p) != 0 || len(good.notAccepted) != 1 || len(good.goProblems()) != 1 {
		t.Errorf("the valid pending row: problems %v, not accepted %v, GO %v; want it counted and blocking GO", p, good.notAccepted, good.goProblems())
	}
	alone := fixtureB12()
	if p := alone.checkTrace("core/b.go\tBlock12.Prepare\ncore/c.go\tBlock12.OpenRestart\n"); len(p) != 0 || len(alone.goProblems()) != 0 {
		t.Errorf("actions alone: problems %v, GO %v; want both empty", p, alone.goProblems())
	}
	for _, bad := range []string{"core/b.go\n", "\tBlock12.Prepare\n", "core/b.go\t \n"} {
		if p := fixtureB12(); len(p.checkTrace(bad+"core/c.go\tBlock12.OpenRestart\n")) == 0 {
			t.Errorf("malformed line %q passed", bad)
		}
	}
}
