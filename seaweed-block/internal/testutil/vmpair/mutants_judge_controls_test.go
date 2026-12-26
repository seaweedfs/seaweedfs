package vmpair

import (
	"errors"
	"strings"
	"testing"
)

// A small table test's run, as the test runner reports it: three terms, two
// cases each. run builds the events of one run of it from each case's result
// ("pass", "fail", "skip", or "" for a case that was started and never ended).
const judgeTest = "TestSomeDecisionTermByTerm"

var judgeCases = []string{
	judgeTest + "/first_opening:_never_opened",
	judgeTest + "/first_opening:_two_generations_on",
	judgeTest + "/new_id:_the_label's_own",
	judgeTest + "/new_id:_another_record",
	judgeTest + "/position:_the_head_is_ahead",
	judgeTest + "/position:_the_remote_is_behind",
}

func judgeRun(results map[string]string, whole bool) []testEvent {
	ev := []testEvent{{Action: "start", Package: "p"}, {Action: "run", Package: "p", Test: judgeTest}}
	top := "pass"
	for _, c := range judgeCases {
		r, started := results[c]
		if !started {
			continue
		}
		ev = append(ev, testEvent{Action: "run", Package: "p", Test: c})
		if r == "" {
			continue
		}
		ev = append(ev, testEvent{Action: r, Package: "p", Test: c})
		if r == "fail" {
			top = "fail"
		}
	}
	if whole {
		ev = append(ev, testEvent{Action: top, Package: "p", Test: judgeTest}, testEvent{Action: top, Package: "p"})
	}
	return ev
}

// all gives every case the result of its term: own for the term's cases,
// other for the rest.
func judgeResults(term Term, own, other string) map[string]string {
	m := map[string]string{}
	for _, c := range judgeCases {
		if strings.HasPrefix(c, caseKey(judgeTest, term)) {
			m[c] = own
		} else {
			m[c] = other
		}
	}
	return m
}

// THE JUDGE's OWN CONTROLS. A mutant's run is as wanted only if it is WHOLE
// and its failed and passed cases are EXACTLY the term's own and all the
// others, against the complete list from the unchanged source. The first
// refused run below is the one a verdict by term names let through: a run
// cut short after one failing case of the term, with a failing exit.
func TestTheMutantJudge(t *testing.T) {
	const term = TermFirstOpening
	good := judgeRun(judgeResults(term, "fail", "pass"), true)
	if err := judgeMutant(judgeTest, judgeCases, term, good, 1); err != nil {
		t.Fatalf("the term's two cases red, the other four green, the run whole: %v", err)
	}

	edit := func(f func(m map[string]string)) map[string]string {
		m := judgeResults(term, "fail", "pass")
		f(m)
		return m
	}
	refused := []struct {
		name   string
		events []testEvent
		exit   int
	}{
		{"CUT SHORT after one failing case of the term, with a failing exit", judgeRun(map[string]string{judgeCases[0]: "fail"}, false), 1},
		{"cut short after the term's cases: the other terms never ran", judgeRun(map[string]string{judgeCases[0]: "fail", judgeCases[1]: "fail"}, true), 1},
		{"one of the term's own cases is green (the mutant is not caught by it)", judgeRun(edit(func(m map[string]string) { m[judgeCases[1]] = "pass" }), true), 1},
		{"a case of another term is red too", judgeRun(edit(func(m map[string]string) { m[judgeCases[4]] = "fail" }), true), 1},
		{"a case of another term did not run", judgeRun(edit(func(m map[string]string) { delete(m, judgeCases[5]) }), true), 1},
		{"a case of another term was started and never ended", judgeRun(edit(func(m map[string]string) { m[judgeCases[5]] = "" }), false), 1},
		{"a case was skipped", judgeRun(edit(func(m map[string]string) { m[judgeCases[3]] = "skip" }), true), 1},
		{"the run has no end of the test and of the package", judgeRun(judgeResults(term, "fail", "pass"), false), 1},
		{"a panic in the output", append(judgeRun(judgeResults(term, "fail", "pass"), true), testEvent{Action: "output", Package: "p", Test: judgeTest, Output: "panic: runtime error: index out of range\n"}), 1},
		{"a case the unchanged source does not have", append(judgeRun(judgeResults(term, "fail", "pass"), true), testEvent{Action: "pass", Package: "p", Test: judgeTest + "/position:_a_case_from_nowhere"}), 1},
		{"a case reported twice", append(judgeRun(judgeResults(term, "fail", "pass"), true), testEvent{Action: "pass", Package: "p", Test: judgeCases[4]}), 1},
		{"the term's cases red and the exit is 0", good, 0},
		{"nothing is red", judgeRun(judgeResults(term, "pass", "pass"), true), 0},
		{"no events at all", nil, 1},
	}
	for _, c := range refused {
		t.Run(c.name, func(t *testing.T) {
			err := judgeMutant(judgeTest, judgeCases, term, c.events, c.exit)
			if !errors.Is(err, errMutant) {
				t.Fatalf("want a refusal; got %v", err)
			}
		})
	}
	// A term with no case of its own in the complete list has no control at all.
	if err := judgeMutant(judgeTest, judgeCases, TermBirth, judgeRun(judgeResults(term, "pass", "pass"), true), 1); !errors.Is(err, errMutant) {
		t.Fatalf("a term with no case of its own: want a refusal; got %v", err)
	}
}

// The complete list comes from a run of the unchanged source in which every
// case passed and every term has a case: anything less is no list to judge by.
func TestTheMutantInventory(t *testing.T) {
	terms := []Term{TermFirstOpening, TermNewID, TermPosition}
	inv, err := inventoryOf(judgeTest, terms, judgeRun(judgeResults(TermImage, "pass", "pass"), true), 0)
	if err != nil || len(inv) != len(judgeCases) {
		t.Fatalf("a whole green run: %v, %v; want the %d cases", inv, err, len(judgeCases))
	}
	refused := []struct {
		name   string
		terms  []Term
		events []testEvent
		exit   int
	}{
		{"a red case in the unchanged source", terms, judgeRun(judgeResults(TermNewID, "fail", "pass"), true), 1},
		{"a run cut short", terms, judgeRun(map[string]string{judgeCases[0]: "pass", judgeCases[1]: ""}, false), 0},
		{"a term with no case", append([]Term{TermBirth}, terms...), judgeRun(judgeResults(TermImage, "pass", "pass"), true), 0},
		{"a skipped case", terms, judgeRun(judgeResults(TermNewID, "skip", "pass"), true), 0},
		{"a failing exit with every case green", terms, judgeRun(judgeResults(TermImage, "pass", "pass"), true), 1},
		{"no events", terms, nil, 0},
	}
	for _, c := range refused {
		t.Run(c.name, func(t *testing.T) {
			if inv, err := inventoryOf(judgeTest, c.terms, c.events, c.exit); !errors.Is(err, errMutant) || inv != nil {
				t.Fatalf("want a refusal and no list; got %v, %v", inv, err)
			}
		})
	}
}

func TestReplaceCondition(t *testing.T) {
	src := "func f() {\n\tcheck(TermA, a && g(b, c) && m[d], read(x), \"y\")\n\tcheck(TermB, b, \"\", \"\")\n}\n"
	out, cond, err := replaceCondition(src, "TermA")
	if want := "func f() {\n\tcheck(TermA, true, read(x), \"y\")\n\tcheck(TermB, b, \"\", \"\")\n}\n"; err != nil || out != want || cond != "a && g(b, c) && m[d]" {
		t.Fatalf("the condition of TermA: %q, %q, %v", out, cond, err)
	}
	for name, c := range map[string][2]string{
		"no check of the term":   {src, "TermC"},
		"two checks of the term": {src + "\n\tcheck(TermB, b, \"\", \"\")\n", "TermB"},
		"a check with no end":    {"\n\tcheck(TermA, f(a", "TermA"},
	} {
		t.Run(name, func(t *testing.T) {
			if out, _, err := replaceCondition(c[0], c[1]); !errors.Is(err, errMutant) || out != "" {
				t.Fatalf("want a refusal and no source; got %q, %v", out, err)
			}
		})
	}
}
