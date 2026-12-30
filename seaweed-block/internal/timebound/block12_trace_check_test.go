package timebound

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// The signed Block12 trace (conditions 1-7). Within the scope files (the production files
// the 1.2 slices changed) a time-bound row cites an action of the pinned Block12 module that the trace maps to its
// own path, or a classified NONE; the trace and the census carry classified NONE rows, kept apart from actions (a
// NONE annotates, it never waives); every head-write cause has exactly one census row. Outside the scope every row
// is judged as before. The files are installed with the trace patches; until the pin file exists nothing changes.

// THE PIN: at the one later revision of the module, the pin moves in ONE commit that changes nothing else (the
// module file and block12-model.sha256 only); the same test then re-checks every mapping against the new
// action names, and a row citing a name the new module lacks fails.
const (
	block12ModelPath  = "docs/design/tla/Block12.tla"
	block12PinPath    = ".github/block12-model.sha256"
	block12ScopePath  = ".github/block12-scope.txt"
	block12CensusPath = ".github/block12-census-trace.tsv"
	censusJSONPath    = "core/frontend/chunkstore/layout/head-write-census.json"
)

// noneClasses: the fixed classes of a NONE row.
var noneClasses = map[string]string{
	"text-and-tests":       "the reason names the text rule and the test",
	"old-form-unreachable": "the old form's writer, unreachable on a named volume; the reason names the test",
	"not-a-safety-bound":   "no exclusion rests on it",
	"outside-model-scope":  "codecs, retention metadata, transport, the master's assignment and lease",
}

var modelDefRe = regexp.MustCompile(`(?m)^([A-Za-z_][A-Za-z0-9_]*)(\([^)]*\))?\s*==`)

type block12 struct {
	scope       map[string]bool
	names       map[string]bool
	tests       map[string]bool           // Test functions defined in the module's _test.go files (nil: not checked)
	none        map[string]map[string]int // where (trace, registry, census) -> class -> rows
	owed        []string
	notAccepted []string    // rows of code under a slice not yet accepted ("NOT ACCEPTED: slice N: <reason>")                  // NONE rows whose test is owed ("test owed, slice N")
	rows        []noneEntry // every NONE row, for the generated page
}

// noneEntry is one NONE row: where it is (trace, registry, census), its path, site or cause, class and reason.
type noneEntry struct{ kind, key, class, reason string }

var (
	testNameRe    = regexp.MustCompile(`\bTest[A-Z][A-Za-z0-9_]*\b`)
	notAcceptedRe = regexp.MustCompile(`^NOT ACCEPTED: slice [0-9A-Za-z.]+: \S.{8,}\S$`)
	testOwedRe    = regexp.MustCompile(`\btest owed, slice [0-9A-Za-z.]+\b`)
)

// noneRow checks one NONE cell of kind at key, records it, and checks the test it names (classes old-form-unreachable
// and text-and-tests name an existing test, or say "test owed, slice N", counted apart).
func (b *block12) noneRow(kind, key, cell string) []string {
	class, problems := parseNone(cell)
	if class == "" {
		return problems
	}
	_, reason, _ := strings.Cut(strings.TrimSpace(strings.TrimPrefix(cell, "NONE:")), ":")
	reason = strings.TrimSpace(reason)
	b.count(kind, class)
	b.rows = append(b.rows, noneEntry{kind, key, class, reason})
	if b.tests == nil || (class != "old-form-unreachable" && class != "text-and-tests") {
		return nil
	}
	if testOwedRe.MatchString(reason) {
		b.owed = append(b.owed, kind+" "+key)
		return nil
	}
	names := testNameRe.FindAllString(reason, -1)
	if len(names) == 0 {
		return []string{fmt.Sprintf("%s %s: a NONE of class %s names its test (TestXxx), or says 'test owed, slice N'", kind, key, class)}
	}
	var out []string
	for _, n := range names {
		if !b.tests[n] {
			out = append(out, fmt.Sprintf("%s %s: NONE names %s, which no _test.go of the module defines (write it, or say 'test owed, slice N')", kind, key, n))
		}
	}
	return out
}

// notAccepted takes a row of code under a slice not yet accepted: neither passing nor refused, counted apart.
func (b *block12) notAcceptedRow(kind, key, cell string) []string {
	if !notAcceptedRe.MatchString(strings.TrimSpace(cell)) {
		return []string{fmt.Sprintf("%s %s: %q is not 'NOT ACCEPTED: slice <N>: <reason of 10+ characters>'", kind, key, cell)}
	}
	b.notAccepted = append(b.notAccepted, kind+" "+key)
	return nil
}

// goProblems is the end-to-end GO mode: no row may still owe its test or wait for its slice's acceptance.
func (b block12) goProblems() []string {
	var out []string
	if len(b.owed) != 0 {
		out = append(out, fmt.Sprintf("%d NONE rows still owe their test (must be 0 at the end-to-end GO): %s", len(b.owed), strings.Join(b.owed, "; ")))
	}
	if len(b.notAccepted) != 0 {
		out = append(out, fmt.Sprintf("%d rows are NOT ACCEPTED (must be 0 at the end-to-end GO): %s", len(b.notAccepted), strings.Join(b.notAccepted, "; ")))
	}
	return out
}

// page is the generated page of NONE rows: one markdown file, grouped by class, stable in order.
func (b block12) page() string {
	rows := append([]noneEntry(nil), b.rows...)
	sort.Slice(rows, func(i, j int) bool {
		x, y := rows[i], rows[j]
		if x.class != y.class {
			return x.class < y.class
		}
		if x.kind != y.kind {
			return x.kind < y.kind
		}
		if x.key != y.key {
			return x.key < y.key
		}
		return x.reason < y.reason
	})
	var w strings.Builder
	w.WriteString("# Block12 trace: NONE rows by class\n\n(generated by internal/timebound; do not edit)\n")
	w.WriteString("\nLimit of the outside-scope check: action files are not split (6 files, 52 functions at the head it was ruled on); their writer sites must be mapped actions; their call paths are read by a person, not checked by the test. The check is TestBlock12OutsideScopeHoldsNoRecordWriter (its rules' red controls: TestBlock12OutsideScopeCheckCatchesAWriter, TestBlock12MixedFileIsCheckedRowByRow, TestBlock12ActionFileWriterSitesAreMappedOrNamed, TestBlock12RecordWriteCarrierCallersAreCounted, TestBlock12ReachesActionMustMatchItsSite, TestBlock12ReachesCensusNeedsATestedRow).\n")
	w.WriteString("\nThe counts below are made with the typed caller coverage of the record and object write carriers green (TestBlock12RecordWriteCarrierCallersAreCounted, TestBlock12ObjectWriteCallersAreOwned); counts made before it were provisional (a census that missed callers). The coverage is a CALLER INVENTORY, NOT A FLOW PROOF: a function that takes a cause is exempt as a forwarder even if it passes on a different expression, and the cause sets are listed for the inputs of the three variable-cause transitions only, not their outputs.\n")
	w.WriteString("\nThe record PUT inventory is A DIRECT CALLER INVENTORY, NOT A PROOF THAT EVERY NEW WRITE SITE IS RED. It lists the functions that directly call the chunkstore filer's UpdateEntry or CreateEntry: among them the record is updated only at layout_store.go:320 (sendHead's UpdateEntry, conditional on id and version) and first written by one of three exclusive creates (layout_store.go:318, layout_create.go:55, named_create.go:103); an undeclared direct caller is red (TestBlock12RecordWritesPassTheConditionalWrite). EXEMPT, and so not checked: whole files (the snapshot operation guard and index, the filer client itself) and any further call inside a listed function.\n")
	w.WriteString("\nNo code path deletes or overwrites a Deleted record. OVERWRITE: the kernel table's Deleted column has no write (TestKernelTable; a new entry point needs its row, TestKernelTable_Covers). Every entry point is refused (VolumeDeleting) or is a no-op: on a Deleted record it writes nothing to THIS record and returns a refusal or an unchanged return; a NEW create is never told success: the named create and the start refuse a Deleting or Deleted name (ErrNamedDeleted at every door, the start's first: TestBlock12ATakenNameIsClassifiedAlikeAtEveryDoor's subtests 'deleted, the asked birth', 'deleted, another birth', 'deleting, the asked birth' and 'deleting, another birth'; TestANamedCreateOverADeletingOrDeletedRecordIsRefused). THE RELEASE OF A DEPENDENT (ReleaseDependent, the fork-release path and the legacy delete's loop over its sources) ON A DELETED RECORD is a PREMISE, not a refusal (the legacy delete relies on its silent unchanged return): it has no state check and writes only where it finds the target among a snapshot's dependents, and a Deleted record has none, because (a) a record with a dependent is never marked Deleting (MarkDeleting refuses it, layout/delete.go:76-78, ErrHasDependents) and (b) no dependent is ever added to a Deleted record (AddDependent refuses it, layout/snapshots.go:50-51, ErrVolumeDeleting: a STATE CHECK on the record the transition reads, not a version condition on a fresh read). Both refusals and the release itself are DRIVEN by TestAReleaseAgainstADeletedRecordSendsNothing (one read, zero writes, not tried again; each premise refused with no write); in the kernel table the call on a Deleted record is a no-op, and only the fixture with a dependent is unreachable by (a), (b) (TestKernelTable). The release has no named product caller: the catalog refuses a named source or target (catalog_b.go:301, :367, :395) and a named record carrying dependents is malformed (layout/head.go:752); only the legacy CLI reaches it, and the census listed it from the start (head-write-census.json:169; census row dependent-release, NONE old-form-unreachable). The composed named entries start only from Live, Detached or Deleting at an exact version (TestMarkDeletedAt_Closure). DELETE AND REPLACE: the inventory lists every direct DeleteEntry caller, and none removes a record entry (names/<name> or a HEAD): objects, the deleted volume's ids/<id> objects, the snapshot operation index, the startup probe's own directory. The filer client deletes NON-RECURSIVELY only (swfs.go: IsRecursive false), so no call removes an ancestor of a record (names/, a volume directory) with its contents; the filer protocol subset the product uses has NO rename or move call, so nothing moves an entry onto or off a record path; and a record is never overwritten unconditionally: every record update is the (id, version) conditional write (an update passing nil or an empty expected map is red) and every record create is exclusive. All three are checked (TestBlock12RecordWritesPassTheConditionalWrite; the inventory is a direct caller inventory, as above). NO RELIANCE ON DIRECTORY ABSENCE: the named delete's sweep removes the CHILDREN of the deleted volume's ids/<id> and never that directory itself (delete_named.go:136-160), and no create, start or name check decides from a directory's absence: the named create reads names/ only (named_create.go:103, :104); the start reads the image and the target by name (start_named_from.go:73, :87) and the image's objects only once it is Published (:77), and its check of a drawn id lists ids/<id> AND checks every record, Deleted ones included, for that id (namedIDInUse, :175-:189); the plain create relies on fresh ids (16 random bytes, layout.NewVolumeID). OUTSIDE THE PRODUCT: the repository sets no store lifecycle or expiry rule (the documented fs.configure rules on the chunk path are replication, fsync and collection; no -ttl anywhere), and its one documented admin removal (docs/releases/verify-production-layout.md:34, fs.rm) removes only reported legacy lists/ leaf paths; a rule an operator sets outside the repository is not checkable here, and the operator runbook forbids it (docs/operations-manual.md:163): 'Never set a store expiry, TTL or lifecycle rule on the volume records' path (names/ under the chunk path) or any ancestor of it, and never restore the store to a point in time before a volume's delete: a deleted volume's record is kept for ever and is what keeps its name and id from being used again.'\n")
	class := ""
	for _, r := range rows {
		if r.class != class {
			class = r.class
			fmt.Fprintf(&w, "\n## %s\n\n%s\n\n| where | path, site or cause | reason |\n|---|---|---|\n", class, noneClasses[class])
		}
		fmt.Fprintf(&w, "| %s | %s | %s |\n", r.kind, strings.ReplaceAll(r.key, "|", "\\|"), strings.ReplaceAll(r.reason, "|", "\\|"))
	}
	return w.String()
}

// scanTests returns the test functions declared in the _test.go files under root: top-level, no receiver,
// named Test*, taking exactly one *testing.T (TestMain and comments are not tests).
func scanTests(root string) map[string]bool {
	out := map[string]bool{}
	fset := token.NewFileSet()
	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(p, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, p, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil
		}
		for _, decl := range f.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, "Test") && takesTestingT(fn) {
				out[fn.Name.Name] = true
			}
		}
		return nil
	})
	return out
}

// takesTestingT: the function's only parameter is a *testing.T.
func takesTestingT(fn *ast.FuncDecl) bool {
	ps := fn.Type.Params.List
	if len(ps) != 1 || len(ps[0].Names) > 1 {
		return false
	}
	star, ok := ps[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	sel, ok := star.X.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	return ok && pkg.Name == "testing" && sel.Sel.Name == "T"
}

// installGate decides the repository test before the trace is installed: without the pin file it skips, except in
// the end-to-end GO mode, where an uninstalled trace is a failure (no debt was checked).
func installGate(pinErr error, goMode bool) (skip bool, problem string) {
	if pinErr == nil || !os.IsNotExist(pinErr) {
		return false, ""
	}
	if goMode {
		return false, block12PinPath + " absent: the end-to-end GO needs the signed Block12 trace installed"
	}
	return true, ""
}

// activeB12 is the installed Block12 trace the registry check applies; the zero value (no scope) changes nothing.
var activeB12 block12

func modelNames(text string) map[string]bool {
	out := map[string]bool{}
	for _, m := range modelDefRe.FindAllStringSubmatch(text, -1) {
		out[m[1]] = true
	}
	return out
}

func modelSHA(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

// loadModel returns the module's definition names when its bytes are the pinned ones.
func loadModel(text, pin string) (map[string]bool, error) {
	if got := modelSHA(text); got != pin {
		return nil, fmt.Errorf("%s: sha256 %s is not the pin %s (%s); move the pin deliberately", block12ModelPath, got, pin, block12PinPath)
	}
	return modelNames(text), nil
}

// parseNone checks one NONE cell, "NONE: <class>: <reason>", and returns its class ("" when refused).
func parseNone(cell string) (class string, problems []string) {
	rest := strings.TrimSpace(strings.TrimPrefix(cell, "NONE:"))
	c, reason, found := strings.Cut(rest, ":")
	c = strings.TrimSpace(c)
	if !found {
		return "", []string{fmt.Sprintf("NONE %q needs a class: NONE: <class>: <reason>, class one of %s", cell, strings.Join(sortedKeys(noneClasses), ", "))}
	}
	if _, ok := noneClasses[c]; !ok {
		problems = append(problems, fmt.Sprintf("NONE class %q; want one of %s", c, strings.Join(sortedKeys(noneClasses), ", ")))
	}
	if len(strings.TrimSpace(reason)) < 10 {
		problems = append(problems, "NONE needs a reason of at least 10 characters")
	}
	if len(problems) != 0 {
		return "", problems
	}
	return c, nil
}

func (b *block12) count(where, class string) {
	if b.none == nil {
		b.none = map[string]map[string]int{}
	}
	if b.none[where] == nil {
		b.none[where] = map[string]int{}
	}
	b.none[where][class]++
}

func (b block12) counts() string {
	var parts []string
	for _, where := range []string{"trace", "registry", "census"} {
		parts = append(parts, fmt.Sprintf("%s %v", where, b.none[where]))
	}
	return strings.Join(parts, "; ") + fmt.Sprintf("; test owed: %d; not accepted: %d", len(b.owed), len(b.notAccepted))
}

// checkModelB12 judges a registry row's model cell: in a scope file by the Block12 rule, elsewhere as before.
func checkModelB12(where string, r row, trace map[string]map[string]bool, b block12) []string {
	all := map[string]bool{}
	for _, acts := range trace {
		for a := range acts {
			all[a] = true
		}
	}
	if !b.scope[r.Path] {
		return checkModel(where, r, trace, all)
	}
	cell := strings.TrimSpace(r.Model)
	if cell == "" {
		return []string{fmt.Sprintf("%s: a scope file's bound cites a Block12 action mapped to %s or a classified NONE", where, r.Path)}
	}
	if strings.HasPrefix(cell, "NOT ACCEPTED:") {
		p := b.notAcceptedRow("registry", r.Path+" "+r.Func+" "+r.Kind, cell)
		for i := range p {
			p[i] = where + ": " + p[i]
		}
		return p
	}
	if strings.HasPrefix(cell, "NONE:") {
		p := b.noneRow("registry", r.Path+" "+r.Func+" "+r.Kind, cell)
		for i := range p {
			p[i] = where + ": " + p[i]
		}
		return p
	}
	var out []string
	for _, a := range strings.Split(cell, ";") {
		a = strings.TrimSpace(a)
		switch {
		case !strings.HasPrefix(a, "Block12."):
			out = append(out, fmt.Sprintf("%s: %q is not the signed Block12 module (a retired module) in a scope file", where, a))
		case !trace[r.Path][a]:
			out = append(out, fmt.Sprintf("%s: %q is not mapped to %s (a site cites an action of its own path, or a classified NONE)", where, a, r.Path))
		}
	}
	return out
}

// splitTrace reads the trace: actions per path, and NONE (and NOT ACCEPTED) annotations per path, apart.
func splitTrace(text string) (map[string]map[string]bool, map[string][]string) {
	acts, nones := map[string]map[string]bool{}, map[string][]string{}
	for _, line := range strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 2 {
			continue
		}
		if strings.HasPrefix(f[1], "NONE:") || strings.HasPrefix(f[1], "NOT ACCEPTED:") {
			nones[f[0]] = append(nones[f[0]], f[1])
			continue
		}
		if acts[f[0]] == nil {
			acts[f[0]] = map[string]bool{}
		}
		acts[f[0]][f[1]] = true
	}
	return acts, nones
}

// admittedRows are rows that two files had when they entered the scope: each file and action is admitted by name in
// review. Such a row says nothing about a later change of its file; the NONE rows beside it do.
var admittedRows = map[string]bool{
	"core/storage/flusher.go\tWALHold.Reclaim":            true,
	"core/storage/walstore_v3.go\tRecoveryProgress.Fence": true,
	"core/storage/walstore_v3.go\tSlotFence2.OpenNew":     true,
}

// checkTrace: Block12 actions exist in the module; NONE rows are classified; a scope file has a row and maps to
// no module other than Block12, but for admittedRows.
func (b *block12) checkTrace(text string) []string {
	var out []string
	// Every non-comment line is exactly PATH<TAB>CELL, both non-empty: a malformed line is refused here, never
	// skipped (the readers below would drop it, and an action beside it would pass for the path).
	for i, line := range strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if f := strings.Split(line, "\t"); len(f) != 2 || strings.TrimSpace(f[0]) == "" || strings.TrimSpace(f[1]) == "" {
			out = append(out, fmt.Sprintf("%s:%d: want PATH<TAB>(Block12.Action | NONE: <class>: <reason> | NOT ACCEPTED: slice <N>: <reason>), got %q", tracePath, i+1, line))
		}
	}
	acts, nones := splitTrace(text)
	for _, p := range sortedKeys(acts) {
		for _, a := range sortedKeys(acts[p]) {
			name, isB12 := strings.CutPrefix(a, "Block12.")
			switch {
			case isB12 && !b.names[name]:
				out = append(out, fmt.Sprintf("%s: %s: Block12.%s is not defined in %s", tracePath, p, name, block12ModelPath))
			case !isB12 && b.scope[p] && !admittedRows[p+"\t"+a]:
				out = append(out, fmt.Sprintf("%s: %s maps a scope file to %s, a module other than the signed Block12", tracePath, p, a))
			}
		}
	}
	for _, p := range sortedKeys(nones) {
		for _, cell := range nones[p] {
			if strings.HasPrefix(cell, "NOT ACCEPTED:") {
				for _, q := range b.notAcceptedRow("trace", p, cell) {
					out = append(out, fmt.Sprintf("%s: %s", tracePath, q))
				}
				continue
			}
			for _, q := range b.noneRow("trace", p, cell) {
				out = append(out, fmt.Sprintf("%s: %s", tracePath, q))
			}
		}
	}
	for _, p := range sortedKeys(b.scope) {
		if len(acts[p]) == 0 && len(nones[p]) == 0 {
			out = append(out, fmt.Sprintf("%s: scope file %s has no trace row (a Block12 action or a classified NONE)", tracePath, p))
		}
	}
	return out
}

// checkCensus: exactly one row per head-write cause, each a defined Block12 action or a classified NONE.
func (b *block12) checkCensus(text string, causes []string) []string {
	known := map[string]bool{}
	for _, c := range causes {
		known[c] = true
	}
	rows := map[string]int{}
	var out []string
	for i, line := range strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 2 {
			out = append(out, fmt.Sprintf("%s:%d: want <cause><TAB><Block12.Action or NONE: class: reason>", block12CensusPath, i+1))
			continue
		}
		cause, cell := f[0], strings.TrimSpace(f[1])
		rows[cause]++
		if !known[cause] {
			out = append(out, fmt.Sprintf("%s:%d: %s is no cause of the head-write census", block12CensusPath, i+1, cause))
		}
		if strings.HasPrefix(cell, "NOT ACCEPTED:") {
			for _, q := range b.notAcceptedRow("census", cause, cell) {
				out = append(out, fmt.Sprintf("%s:%d: %s", block12CensusPath, i+1, q))
			}
			continue
		}
		if strings.HasPrefix(cell, "NONE:") {
			for _, q := range b.noneRow("census", cause, cell) {
				out = append(out, fmt.Sprintf("%s:%d: %s", block12CensusPath, i+1, q))
			}
			continue
		}
		name, isB12 := strings.CutPrefix(cell, "Block12.")
		switch {
		case !isB12:
			out = append(out, fmt.Sprintf("%s:%d: %s cites %q, not the signed Block12 module", block12CensusPath, i+1, cause, cell))
		case !b.names[name]:
			out = append(out, fmt.Sprintf("%s:%d: %s: Block12.%s is not defined in %s", block12CensusPath, i+1, cause, name, block12ModelPath))
		}
	}
	for _, c := range causes {
		switch n := rows[c]; {
		case n == 0:
			out = append(out, fmt.Sprintf("%s: %s has no census row (a new writer of the record needs one)", block12CensusPath, c))
		case n > 1:
			out = append(out, fmt.Sprintf("%s: %s has %d census rows", block12CensusPath, c, n))
		}
	}
	return out
}

// generatedRe is Go's generated-code marker; it counts only before the package clause.
var generatedRe = regexp.MustCompile(`^// Code generated .* DO NOT EDIT\.$`)

func isGeneratedGo(text string) bool {
	for _, line := range strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n") {
		if strings.HasPrefix(line, "package ") {
			return false
		}
		if generatedRe.MatchString(line) {
			return true
		}
	}
	return false
}

// scopeGaps returns the changed non-test production Go files missing from the scope; excluded lists the ones a
// stated rule leaves out (Go's generated-code header; the test helpers, by the paths of is_helper in
// spec-trace-check.sh, which keeps them out of the product; .github, which holds no product), each with its rule.
func scopeGaps(changed []string, scope map[string]bool, read func(string) (string, error)) (gaps, excluded []string) {
	for _, f := range changed {
		if !strings.HasSuffix(f, ".go") || strings.HasSuffix(f, "_test.go") || scope[f] {
			continue
		}
		if strings.Contains(f, "/testutil/") || strings.HasPrefix(f, "internal/weedtest/") || strings.HasPrefix(f, ".github/") {
			excluded = append(excluded, f+" (a test helper or a CI program: no product)")
			continue
		}
		if text, err := read(f); err == nil && isGeneratedGo(text) {
			excluded = append(excluded, f+" (generated-code header: compiled in production, excluded by the stated rule)")
			continue
		}
		gaps = append(gaps, f)
	}
	sort.Strings(gaps)
	return gaps, excluded
}

// censusCauses returns the head-write census's causes, sorted (the file is an object whose "rows" carry them).
func censusCauses(raw []byte) ([]string, error) {
	var census struct {
		Rows []struct {
			Cause string `json:"cause"`
		} `json:"rows"`
	}
	if err := json.Unmarshal(raw, &census); err != nil {
		return nil, err
	}
	causes := make([]string, 0, len(census.Rows))
	for _, r := range census.Rows {
		if r.Cause != "" {
			causes = append(causes, r.Cause)
		}
	}
	sort.Strings(causes)
	return causes, nil
}

// loadBlock12 reads the installed trace (module, pin, scope, trace, census, registry) and returns it with every
// problem found.
func loadBlock12(root, pin string) (block12, []string) {
	var out []string
	read := func(rel string) string {
		b, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			out = append(out, err.Error())
		}
		return string(b)
	}
	b := block12{scope: map[string]bool{}, tests: scanTests(root)}
	names, err := loadModel(read(block12ModelPath), pin)
	if err != nil {
		out = append(out, err.Error())
	}
	b.names = names
	for _, line := range strings.Split(strings.ReplaceAll(read(block12ScopePath), "\r\n", "\n"), "\n") {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
			b.scope[line] = true
			if _, err := os.Stat(filepath.Join(root, line)); err != nil {
				out = append(out, fmt.Sprintf("%s: %s: %v", block12ScopePath, line, err))
			}
		}
	}
	out = append(out, b.checkTrace(read(tracePath))...)
	causes, err := censusCauses([]byte(read(censusJSONPath)))
	if err != nil {
		out = append(out, fmt.Sprintf("%s: %v", censusJSONPath, err))
	}
	out = append(out, b.checkCensus(read(block12CensusPath), causes)...)
	if _, rows, err := parseRegistry(read(registryPath)); err == nil {
		for _, r := range rows {
			if b.scope[r.Path] && strings.HasPrefix(strings.TrimSpace(r.Model), "NOT ACCEPTED:") {
				for _, q := range b.notAcceptedRow("registry", r.Path+" "+r.Func+" "+r.Kind, strings.TrimSpace(r.Model)) {
					out = append(out, fmt.Sprintf("%s: %s", registryPath, q))
				}
			}
			if b.scope[r.Path] && strings.HasPrefix(strings.TrimSpace(r.Model), "NONE:") {
				for _, q := range b.noneRow("registry", r.Path+" "+r.Func+" "+r.Kind, strings.TrimSpace(r.Model)) {
					out = append(out, fmt.Sprintf("%s: %s", registryPath, q))
				}
			}
		}
	} else {
		out = append(out, err.Error())
	}
	return b, out
}
