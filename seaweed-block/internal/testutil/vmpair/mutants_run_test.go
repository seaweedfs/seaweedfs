//go:build vmpair_mutants

package vmpair

// THE MUTANT HARNESS of the three decision functions and of the third form's
// label. Not part of an ordinary test run (it runs the test runner once per
// term and once more per function): ask for it by its tag,
//
//	go test -tags vmpair_mutants -run TestMutants -v ./internal/testutil/vmpair/
//
// It works on a COPY of this package in a directory of its own, which the
// test framework removes; the package's own files are never changed. For
// each term of a decision it replaces that term's condition by true in the
// copy, runs the decision's table test there, and asks the judge
// (judgeMutant) for the verdict: the run whole, the term's own cases red,
// every other case green, against the complete list of cases taken from a
// run of the unchanged copy.

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

func TestMutantsOfTheResumeDecision(t *testing.T) {
	runMutants(t, "pair.go", "TestTheResumeDecisionTermByTerm", Terms)
}

func TestMutantsOfTheCloneDecision(t *testing.T) {
	runMutants(t, "clone.go", "TestTheCloneDecisionTermByTerm", CloneTerms)
}

func TestMutantsOfTheKeptDecision(t *testing.T) {
	runMutants(t, "kept.go", "TestTheKeptDecisionTermByTerm", KeptTerms)
}

func TestMutantsOfTheKeptLabel(t *testing.T) {
	runMutants(t, "kept_label.go", "TestTheKeptLabelCheckByCheck", KeptLabelChecks)
}

var termConst = regexp.MustCompile(`(Term\w+)\s+Term = "([^"]+)"`)

func runMutants(t *testing.T, file, test string, terms []Term) {
	dir := t.TempDir()
	names, err := filepath.Glob("*.go")
	if err != nil || len(names) == 0 {
		t.Fatalf("this package's source files: %v, %v", names, err)
	}
	idents := map[Term]string{}
	for _, name := range names {
		b, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o644); err != nil {
			t.Fatal(err)
		}
		for _, m := range termConst.FindAllStringSubmatch(string(b), -1) {
			idents[Term(m[2])] = m[1]
		}
	}
	// The copy is a module of its own UNDER THIS PACKAGE's IMPORT PATH, so
	// that a test of the external test package, which imports the package by
	// that path, finds the copy and not the original.
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module "+reflect.TypeOf(Decision{}).PkgPath()+"\n\n"+goLine(t)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	pristine, err := os.ReadFile(filepath.Join(dir, file))
	if err != nil {
		t.Fatal(err)
	}
	if n := len(checkCall.FindAllString(string(pristine), -1)); n != len(terms) {
		t.Fatalf("%s has %d checks; the decision has %d terms", file, n, len(terms))
	}

	events, exit := runCopy(t, dir, test)
	inventory, err := inventoryOf(test, terms, events, exit)
	if err != nil {
		t.Fatalf("the unchanged copy: %v\nthe end of its output:\n%s", err, outputTail(events, 25))
	}
	t.Logf("the unchanged copy: %d cases, all green; this is the complete list", len(inventory))

	bad := 0
	for _, term := range terms {
		ident, ok := idents[term]
		if !ok {
			t.Fatalf("no constant of the term %q in the source", term)
		}
		mutated, cond, err := replaceCondition(string(pristine), ident)
		if err != nil {
			t.Fatalf("%s: %v", ident, err)
		}
		if err := os.WriteFile(filepath.Join(dir, file), []byte(mutated), 0o644); err != nil {
			t.Fatal(err)
		}
		events, exit := runCopy(t, dir, test)
		r := readRun(test, events)
		verdict := "its own cases red, every other case green, the run whole"
		if err := judgeMutant(test, inventory, term, events, exit); err != nil {
			verdict = "NOT AS WANTED: " + err.Error()
			bad++
		}
		// THE CUT-SHORT CONTROL, on this run's REAL events: the same run cut
		// off after its first red case, with the same failing exit, must be
		// refused. A verdict that this passes is no verdict.
		cut := -1
		for i, e := range events {
			if e.Action == "fail" && strings.HasPrefix(e.Test, test+"/") {
				cut = i
				break
			}
		}
		if cut < 0 {
			t.Errorf("%s: the mutant's run has no red case to cut after", ident)
		} else if err := judgeMutant(test, inventory, term, events[:cut+1], exit); !errors.Is(err, errMutant) {
			t.Errorf("%s: THE CUT-SHORT CONTROL FAILED: the run cut after its first red case (%d of %d events) was judged: %v", ident, cut+1, len(events), err)
			bad++
		}
		if len(cond) > 70 {
			cond = cond[:70] + "..."
		}
		t.Logf("%-16s removed (%q replaced by true): exit %d; red %d, green %d of %d -> %s", ident, cond, exit, len(r.cases("fail")), len(r.cases("pass")), len(inventory), verdict)
	}
	if err := os.WriteFile(filepath.Join(dir, file), pristine, 0o644); err != nil {
		t.Fatal(err)
	}
	if bad != 0 {
		t.Fatalf("%d of %d mutants NOT AS WANTED", bad, len(terms))
	}
	t.Logf("ALL %d AS WANTED, and each one's run cut after its first red case was refused", len(terms))
}

// outputTail returns the last n lines the run printed: what a copy that does
// not build says for itself.
func outputTail(events []testEvent, n int) string {
	var lines []string
	for _, e := range events {
		if e.Action == "output" {
			lines = append(lines, strings.TrimRight(e.Output, "\n"))
		}
	}
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

// goLine returns the "go" line of the module this package is in, so that
// the copy is compiled as the package is.
func goLine(t *testing.T) string {
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if b, err := os.ReadFile(filepath.Join(dir, "go.mod")); err == nil {
			for line := range strings.SplitSeq(string(b), "\n") {
				if line = strings.TrimSpace(line); strings.HasPrefix(line, "go ") {
					return line
				}
			}
			t.Fatalf("%s has no go line", filepath.Join(dir, "go.mod"))
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no go.mod above this package")
		}
		dir = parent
	}
}

// runCopy runs one table test in the copy and returns every event and the
// exit. A line that is not an event is kept as output: nothing is dropped,
// so a copy that does not build shows as a run that is not whole.
func runCopy(t *testing.T, dir, test string) ([]testEvent, int) {
	cmd := exec.Command("go", "test", "-json", "-count=1", "-run", "^"+test+"$", ".")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	exit := 0
	if err := cmd.Run(); err != nil {
		var ee *exec.ExitError
		if !errors.As(err, &ee) {
			t.Fatalf("the test runner did not start: %v", err)
		}
		exit = ee.ExitCode()
	}
	var events []testEvent
	sc := bufio.NewScanner(&out)
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	for sc.Scan() {
		var e testEvent
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil || e.Action == "" {
			e = testEvent{Action: "output", Output: sc.Text()}
		}
		events = append(events, e)
	}
	return events, exit
}
