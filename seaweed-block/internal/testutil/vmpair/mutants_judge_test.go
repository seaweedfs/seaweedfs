package vmpair

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// THE MUTANT HARNESS's JUDGE. A mutant is one term's condition replaced by
// true in a copy of the decision's source; the table test is then run on the
// copy. The judge says whether that run shows what a control must show: the
// term's OWN cases red, every other case green, and the run WHOLE.
//
// It is in a test file because only tests use it; it is not behind the
// harness's build tag because its own controls run with every test run.

// testEvent is one line of `go test -json`.
type testEvent struct {
	Action  string `json:"Action"`
	Package string `json:"Package"`
	Test    string `json:"Test"`
	Output  string `json:"Output"`
}

// errMutant is the class of every refusal of the judge.
var errMutant = errors.New("not as wanted")

// caseKey is the start of a table case's subtest name for a term: the test
// runner writes a case named "<term>: <what>" as "<test>/<term>:_<what>",
// with every space an underscore.
func caseKey(test string, term Term) string {
	return test + "/" + strings.ReplaceAll(string(term), " ", "_") + ":_"
}

// runOf is what one run of the table test showed, read from its events.
type runOf struct {
	ended    map[string][]string // each case's ending actions (pass, fail, skip), in order
	started  map[string]bool     // each case that was started
	testEnd  []string            // the endings of the table test itself
	pkgEnd   []string            // the endings of the package
	panicked bool                // some output line reports a panic or a fatal error
}

func readRun(test string, events []testEvent) runOf {
	r := runOf{ended: map[string][]string{}, started: map[string]bool{}}
	for _, e := range events {
		ending := e.Action == "pass" || e.Action == "fail" || e.Action == "skip"
		switch {
		case e.Action == "output":
			if strings.Contains(e.Output, "panic:") || strings.Contains(e.Output, "fatal error:") {
				r.panicked = true
			}
		case strings.HasPrefix(e.Test, test+"/"):
			if e.Action == "run" {
				r.started[e.Test] = true
			} else if ending {
				r.ended[e.Test] = append(r.ended[e.Test], e.Action)
			}
		case e.Test == test && ending:
			r.testEnd = append(r.testEnd, e.Action)
		case e.Test == "" && ending:
			r.pkgEnd = append(r.pkgEnd, e.Action)
		}
	}
	return r
}

// whole says whether the run reached its end: no panic; the table test and
// the package each ended exactly once, as want; every case that was started
// ended exactly once, and none was skipped. A run that was cut short, at any
// point, is not whole.
func (r runOf) whole(want string) error {
	switch {
	case r.panicked:
		return fmt.Errorf("%w: the run panicked", errMutant)
	case !slices.Equal(r.testEnd, []string{want}):
		return fmt.Errorf("%w: the table test ended as %v, want exactly [%s]: the run is not whole", errMutant, r.testEnd, want)
	case !slices.Equal(r.pkgEnd, []string{want}):
		return fmt.Errorf("%w: the package ended as %v, want exactly [%s]: the run is not whole", errMutant, r.pkgEnd, want)
	}
	for c := range r.started {
		if len(r.ended[c]) != 1 {
			return fmt.Errorf("%w: the case %q was started and ended %d times: the run is not whole", errMutant, c, len(r.ended[c]))
		}
	}
	for c, ends := range r.ended {
		if len(ends) != 1 || ends[0] == "skip" {
			return fmt.Errorf("%w: the case %q ended as %v, want one pass or one fail", errMutant, c, ends)
		}
	}
	return nil
}

// cases returns the cases that ended as action, sorted.
func (r runOf) cases(action string) []string {
	var out []string
	for c, ends := range r.ended {
		if len(ends) == 1 && ends[0] == action {
			out = append(out, c)
		}
	}
	slices.Sort(out)
	return out
}

// judgeMutant says whether a mutant's run is as wanted: the run is WHOLE and
// ended red; its failed cases are EXACTLY the term's own cases of the
// complete list, all of them; and its passed cases are EXACTLY all the
// others. A verdict by the names of the terms is not enough: one failing
// case of the term and a failing exit are also what a run cut short shows.
func judgeMutant(test string, inventory []string, term Term, events []testEvent, exit int) error {
	var own, others []string
	for _, c := range inventory {
		if strings.HasPrefix(c, caseKey(test, term)) {
			own = append(own, c)
		} else {
			others = append(others, c)
		}
	}
	slices.Sort(own)
	slices.Sort(others)
	if len(own) == 0 {
		return fmt.Errorf("%w: the term %q has no case of its own in the complete list", errMutant, term)
	}
	r := readRun(test, events)
	if exit == 0 {
		return fmt.Errorf("%w: the mutant's run exited 0: nothing caught it", errMutant)
	}
	if err := r.whole("fail"); err != nil {
		return err
	}
	if failed := r.cases("fail"); !slices.Equal(failed, own) {
		return fmt.Errorf("%w: the red cases are %d, want exactly the term's own %d:\n red  %v\n own  %v", errMutant, len(failed), len(own), failed, own)
	}
	if passed := r.cases("pass"); !slices.Equal(passed, others) {
		return fmt.Errorf("%w: the green cases are %d, want exactly the %d of the other terms:\n green %v\n want  %v", errMutant, len(passed), len(others), passed, others)
	}
	return nil
}

// inventoryOf returns the table test's cases from a run of the UNCHANGED
// source: the complete green list every mutant's run is compared with. The
// run must be whole and green, every case passed, and every term must have
// a case of its own.
func inventoryOf(test string, terms []Term, events []testEvent, exit int) ([]string, error) {
	r := readRun(test, events)
	if exit != 0 {
		return nil, fmt.Errorf("%w: the unchanged source's run exited %d", errMutant, exit)
	}
	if err := r.whole("pass"); err != nil {
		return nil, err
	}
	inv := r.cases("pass")
	if len(inv) == 0 || len(inv) != len(r.ended) {
		return nil, fmt.Errorf("%w: the unchanged source's run: %d cases passed of %d", errMutant, len(inv), len(r.ended))
	}
	for _, term := range terms {
		if !slices.ContainsFunc(inv, func(c string) bool { return strings.HasPrefix(c, caseKey(test, term)) }) {
			return nil, fmt.Errorf("%w: the term %q has no case in the unchanged source's run", errMutant, term)
		}
	}
	return inv, nil
}

var checkCall = regexp.MustCompile(`\n\tcheck\((Term\w+), `)

// replaceCondition returns src with the condition of ident's check replaced
// by true: the text between "check(<ident>, " and the next comma that is not
// inside brackets. ident must have exactly one check.
func replaceCondition(src, ident string) (string, string, error) {
	marker := "\n\tcheck(" + ident + ", "
	if strings.Count(src, marker) != 1 {
		return "", "", fmt.Errorf("%w: %d checks of %s in the source, want exactly one", errMutant, strings.Count(src, marker), ident)
	}
	start := strings.Index(src, marker) + len(marker)
	depth := 0
	for i := start; i < len(src); i++ {
		switch src[i] {
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			depth--
		case ',':
			if depth == 0 {
				return src[:start] + "true" + src[i:], src[start:i], nil
			}
		}
	}
	return "", "", fmt.Errorf("%w: the check of %s has no end", errMutant, ident)
}
