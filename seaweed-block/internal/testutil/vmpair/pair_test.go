package vmpair

import (
	"fmt"
	"math"
	"strings"
	"testing"
)

// A label and an observation in which EVERY term holds, for a restart in
// place: the record one generation on, nothing else changed.
func trueCase() (Label, Expected, Observed) {
	l := Label{ImageSHA256: "img-a", ID: "vol-1", Gen: 10, History: 2, Root: "root-r-g9", Holder: "host-a", Copy: "copy-1", Position: 4096}
	o := Observed{
		ImageRead: true, RecordRead: true, StatusRead: true, HostRead: true,
		ImageSHA256: "img-a",
		ID:          "vol-1", Gen: 11, History: 2, Root: "root-r-g9", Holder: "host-a", Copy: "copy-1",
		Attached: true, Fenced: false, FrontierKnown: true, HeadPosition: 4096, RemotePosition: 4096,
		ConnectionNew: true, OldConnectionAlive: false,
	}
	return l, InPlace(l), o
}

// THE TABLE TEST OF THE DECISION FUNCTION: all
// nine terms true gives RESUME; each term false ALONE gives REFUSED, naming
// that term and no other; every decision prints all nine terms. A removal of
// any one check from Decide turns that term's own case red.
func TestTheResumeDecisionTermByTerm(t *testing.T) {
	l, want, o := trueCase()
	d := Decide(&l, want, o)
	if !d.Resume || len(d.False()) != 0 || len(d.Lines) != len(Terms) {
		t.Fatalf("all terms true: want RESUME with %d terms printed and none false; got:\n%s", len(Terms), d)
	}
	for i, term := range Terms {
		if d.Lines[i].Term != term {
			t.Fatalf("term %d is printed as %q; want %q (the order is part of the page)", i, d.Lines[i].Term, term)
		}
	}

	// Each term false ALONE. A term with several ways of being false has a case for each.
	cases := []struct {
		name string
		term Term
		edit func(o *Observed)
	}{
		{"another image is offered", TermImage, func(o *Observed) { o.ImageSHA256 = "img-b" }},
		{"another volume's id", TermID, func(o *Observed) { o.ID = "vol-2" }},
		{"no opening at all (the generation is the label's)", TermGeneration, func(o *Observed) { o.Gen = 10 }},
		{"two generations on (a miss is a cold boot, never a tolerance of two)", TermGeneration, func(o *Observed) { o.Gen = 12 }},
		{"a restore in between (the history is one higher)", TermHistory, func(o *Observed) { o.History = 3 }},
		{"a commit in between (another root)", TermRoot, func(o *Observed) { o.Root = "root-s-g11" }},
		{"another holder", TermHolderCopy, func(o *Observed) { o.Holder = "host-b" }},
		{"another copy of the same holder", TermHolderCopy, func(o *Observed) { o.Copy = "copy-2" }},
		{"not attached", TermAttached, func(o *Observed) { o.Attached = false }},
		{"fenced", TermAttached, func(o *Observed) { o.Fenced = true }},
		{"the frontier is not known", TermAttached, func(o *Observed) { o.FrontierKnown = false }},
		{"a local write beyond the sealed position (the head is ahead)", TermPosition, func(o *Observed) { o.HeadPosition = 8192 }},
		{"the remote position is not the label's", TermPosition, func(o *Observed) { o.RemotePosition = 0 }},
		{"head and remote equal each other but not the label (a write and a cut)", TermPosition, func(o *Observed) { o.HeadPosition, o.RemotePosition = 8192, 8192 }},
		{"the connection is not new", TermConnection, func(o *Observed) { o.ConnectionNew = false }},
		{"a connection from before the label is still alive", TermConnection, func(o *Observed) { o.OldConnectionAlive = true }},
	}
	covered := map[Term]bool{}
	for _, c := range cases {
		t.Run(string(c.term)+": "+c.name, func(t *testing.T) {
			l, want, o := trueCase()
			c.edit(&o)
			d := Decide(&l, want, o)
			if d.Resume {
				t.Fatalf("the decision says RESUME; the term %q is false:\n%s", c.term, d)
			}
			if got := d.False(); len(got) != 1 || got[0] != c.term {
				t.Fatalf("false terms %v; want exactly [%s]:\n%s", got, c.term, d)
			}
			if len(d.Lines) != len(Terms) {
				t.Fatalf("a refusal printed %d terms; want all %d:\n%s", len(d.Lines), len(Terms), d)
			}
			if s := d.String(); !strings.HasPrefix(s, "REFUSED: false: ["+string(c.term)+"]") {
				t.Fatalf("the refusal's first line does not name the term:\n%s", s)
			}
		})
		covered[c.term] = true
	}
	for _, term := range Terms {
		if !covered[term] {
			t.Errorf("the term %q has no case in which it alone is false", term)
		}
	}
}

// No label: refused before any term is read.
func TestNoLabelIsRefusedBeforeAnyTermIsRead(t *testing.T) {
	_, want, o := trueCase()
	d := Decide(nil, want, o)
	if d.Resume || !d.NoLabel || len(d.Lines) != 0 {
		t.Fatalf("no label: want a refusal with no term read; got %+v", d)
	}
	if !strings.Contains(d.String(), "no label") {
		t.Fatalf("the refusal does not say why: %s", d)
	}
}

// Way C: a claim of the sealed record on a fresh root. The record then names
// the claiming holder and its NEW copy, one generation on; the label's own
// holder and copy are the old ones and must NOT be what is found.
func TestTheResumeDecisionAfterAClaim(t *testing.T) {
	l, _, o := trueCase()
	o.Holder, o.Copy = "host-b", "copy-9"
	if d := Decide(&l, Claimed("host-b", "copy-9"), o); !d.Resume {
		t.Fatalf("a claim by the expected holder and copy, one generation on:\n%s", d)
	}
	o.Holder, o.Copy = l.Holder, l.Copy // the old holder's copy is still named: no claim happened
	if d := Decide(&l, Claimed("host-b", "copy-9"), o); d.Resume || fmt.Sprint(d.False()) != "["+string(TermHolderCopy)+"]" {
		t.Fatalf("the record still names the old holder and copy; want a refusal on that term alone:\n%s", d)
	}
}

// Several terms false at once: the decision names every one of them (a real
// attempt asserts the SET, not the first).
func TestARefusalNamesEveryFalseTerm(t *testing.T) {
	l, want, o := trueCase()
	o.History, o.Copy, o.OldConnectionAlive = 3, "copy-2", true // a restore, with the old connection kept
	d := Decide(&l, want, o)
	if got := fmt.Sprint(d.False()); d.Resume || got != fmt.Sprint([]Term{TermHistory, TermHolderCopy, TermConnection}) {
		t.Fatalf("false terms %s; want history, holder and copy, connection:\n%s", got, d)
	}
}

// THE ESCAPES OF THE FIRST FORM, each as its own case:
// a decision that says RESUME on any of them is wrong. The step is no longer
// a caller's choice (it is the constant Step), so "expect two" cannot be
// written at all; the others are refused by the function.
func TestTheResumeDecisionRefusesWhatWasNotReadOrCannotBeRight(t *testing.T) {
	record := []Term{TermID, TermGeneration, TermHistory, TermRoot, TermHolderCopy}
	cases := []struct {
		name string
		edit func(l *Label, want *Expected, o *Observed)
		want []Term
	}{
		{"the generation wraps: the label at the largest number, the record at 0", func(l *Label, _ *Expected, o *Observed) { l.Gen, o.Gen = math.MaxUint64, 0 }, []Term{TermGeneration}},
		{"the label's generation is 0: not a generation any record has", func(l *Label, _ *Expected, o *Observed) { l.Gen, o.Gen = 0, 1 }, []Term{TermGeneration}},
		{"the record is one generation BEHIND the label", func(l *Label, _ *Expected, o *Observed) { o.Gen = l.Gen - 1 }, []Term{TermGeneration}},
		{"both image hashes empty: unreadable is not equal", func(l *Label, _ *Expected, o *Observed) { l.ImageSHA256, o.ImageSHA256 = "", "" }, []Term{TermImage}},
		{"both ids empty", func(l *Label, _ *Expected, o *Observed) { l.ID, o.ID = "", "" }, []Term{TermID}},
		{"both roots empty", func(l *Label, _ *Expected, o *Observed) { l.Root, o.Root = "", "" }, []Term{TermRoot}},
		{"holder empty on every side", func(l *Label, want *Expected, o *Observed) { l.Holder, want.Holder, o.Holder = "", "", "" }, []Term{TermHolderCopy}},
		{"copy empty on every side", func(l *Label, want *Expected, o *Observed) { l.Copy, want.Copy, o.Copy = "", "", "" }, []Term{TermHolderCopy}},
		{"the image was not hashed (its field holds the right value by default or by copy)", func(_ *Label, _ *Expected, o *Observed) { o.ImageRead = false }, []Term{TermImage}},
		{"the record was not read", func(_ *Label, _ *Expected, o *Observed) { o.RecordRead = false }, record},
		{"the status was not read", func(_ *Label, _ *Expected, o *Observed) { o.StatusRead = false }, []Term{TermAttached, TermPosition}},
		{"the host's devices were not listed", func(_ *Label, _ *Expected, o *Observed) { o.HostRead = false }, []Term{TermConnection}},
		{"a claim that names the LABEL's copy as its own: a claim makes a new copy", func(l *Label, want *Expected, o *Observed) {
			*want = Claimed("host-b", l.Copy)
			o.Holder, o.Copy = "host-b", l.Copy
		}, []Term{TermHolderCopy}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			l, want, o := trueCase()
			c.edit(&l, &want, &o)
			d := Decide(&l, want, o)
			if d.Resume || fmt.Sprint(d.False()) != fmt.Sprint(c.want) {
				t.Fatalf("resume=%t, false terms %v; want a refusal on exactly %v:\n%s", d.Resume, d.False(), c.want, d)
			}
			if len(d.Lines) != len(Terms) {
				t.Fatalf("the refusal printed %d terms; want all %d", len(d.Lines), len(Terms))
			}
		})
	}
	// WAY C WITH THE LABEL's OWN IDENTITY MISSING: a valid claim and a matching observation, the label's holder or its
	// copy cleared ALONE. A missing old identity is not evidence of a new one: refused, on holder and copy only.
	for name, clear := range map[string]func(l *Label){
		"a claim, the label's copy unknown":   func(l *Label) { l.Copy = "" },
		"a claim, the label's holder unknown": func(l *Label) { l.Holder = "" },
	} {
		t.Run(name, func(t *testing.T) {
			l, _, o := trueCase()
			o.Copy = "copy-9"
			want := Claimed(o.Holder, "copy-9") // the same host, a new copy: resumes when the label is whole (below)
			clear(&l)
			d := Decide(&l, want, o)
			if d.Resume || fmt.Sprint(d.False()) != fmt.Sprint([]Term{TermHolderCopy}) {
				t.Fatalf("resume=%t, false terms %v; want a refusal on holder and copy only:\n%s", d.Resume, d.False(), d)
			}
		})
	}
	// What stays allowed: a claim by THE SAME HOST as a new copy.
	l, _, o := trueCase()
	o.Copy = "copy-9"
	if d := Decide(&l, Claimed(l.Holder, "copy-9"), o); !d.Resume {
		t.Fatalf("a claim by the same host as a new copy, one generation on, must resume:\n%s", d)
	}
}
