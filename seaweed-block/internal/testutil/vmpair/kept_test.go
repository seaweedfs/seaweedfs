package vmpair

import (
	"reflect"
	"strings"
	"testing"
)

// The process that serves the guest, as recorded before the freeze, and a
// sample at the label in which every check holds.
func keptServing() (Serving, LabelSample) {
	before := Serving{ProcessID: "inc-a1", OSPID: 4242, StartTime: 987654, ID: "vol-1", Epoch: 3, Holder: "host-a", Copy: "copy-1"}
	at := LabelSample{ImageRead: true, StatusRead: true, ProcessRead: true, RecordRead: true,
		ImageSHA256: "img-a", ProcessID: "inc-a1", HeadPosition: 4096, OSPID: 4242, StartTime: 987654,
		Live: true, ID: "vol-1", Epoch: 3, History: 2, Holder: "host-a", Copy: "copy-1"}
	return before, at
}

// THE LABEL's TABLE TEST: all three checks
// true writes a label carrying the serving process's own opening; each check
// false ALONE writes NO LABEL, naming that check and no other. A removal of
// any one check from MakeKeptLabel turns that check's own cases red.
func TestTheKeptLabelCheckByCheck(t *testing.T) {
	before, at := keptServing()
	is := MakeKeptLabel(before, at)
	want := KeptLabel{made: true, v: KeptLabelValues{ImageSHA256: "img-a", ProcessID: "inc-a1", OSPID: 4242, StartTime: 987654,
		ID: "vol-1", Epoch: 3, Holder: "host-a", Copy: "copy-1", History: 2, HeadPosition: 4096}}
	if is.Label == nil || *is.Label != want || len(is.False()) != 0 || len(is.Lines) != len(KeptLabelChecks) {
		t.Fatalf("every check true: want the label %+v with %d checks printed; got:\n%s\n%+v", want, len(KeptLabelChecks), is, is.Label)
	}
	for i, c := range KeptLabelChecks {
		if is.Lines[i].Term != c {
			t.Fatalf("check %d is printed as %q; want %q", i, is.Lines[i].Term, c)
		}
	}

	cases := []struct {
		name  string
		check Term
		edit  func(b *Serving, at *LabelSample)
	}{
		{"another incarnation answers the status (the process was replaced between the freeze and the label)", TermLabelProcess, func(b *Serving, at *LabelSample) { at.ProcessID = "inc-b2" }},
		{"another pid", TermLabelProcess, func(b *Serving, at *LabelSample) { at.OSPID = 4243 }},
		{"the same pid started at another time (the pid came back on another process)", TermLabelProcess, func(b *Serving, at *LabelSample) { at.StartTime = 987999 }},
		{"the operating system was not asked", TermLabelProcess, func(b *Serving, at *LabelSample) { at.ProcessRead = false }},
		{"no incarnation was recorded before the freeze, and the status has none", TermLabelProcess, func(b *Serving, at *LabelSample) { b.ProcessID, at.ProcessID = "", "" }},
		{"no pid was recorded before the freeze, and none is read", TermLabelProcess, func(b *Serving, at *LabelSample) { b.OSPID, at.OSPID = 0, 0 }},
		// THE PRE-LABEL DISPLACEMENT: a restore
		// elsewhere before the freeze; this process still serves its guest,
		// attached and unfenced, and the store names the other holder.
		{"DISPLACED BEFORE THE FREEZE: the store names another holder and copy at a higher epoch", TermLabelOpening, func(b *Serving, at *LabelSample) { at.Epoch, at.Holder, at.Copy = 4, "host-b", "copy-9" }},
		{"another copy of the same holder", TermLabelOpening, func(b *Serving, at *LabelSample) { at.Copy = "copy-2" }},
		{"another epoch", TermLabelOpening, func(b *Serving, at *LabelSample) { at.Epoch = 4 }},
		{"another volume's id at the name", TermLabelOpening, func(b *Serving, at *LabelSample) { at.ID = "vol-2" }},
		{"the record is not live (a detach landed)", TermLabelOpening, func(b *Serving, at *LabelSample) { at.Live = false }},
		{"the opening names no copy, and the record has none", TermLabelOpening, func(b *Serving, at *LabelSample) { b.Copy, at.Copy = "", "" }},
		{"the opening has no epoch, and the record has none", TermLabelOpening, func(b *Serving, at *LabelSample) { b.Epoch, at.Epoch = 0, 0 }},
		{"the image files were not hashed", TermLabelWhole, func(b *Serving, at *LabelSample) { at.ImageRead = false }},
		{"the image's hash is empty", TermLabelWhole, func(b *Serving, at *LabelSample) { at.ImageSHA256 = "" }},
	}
	covered := map[Term]bool{}
	for _, c := range cases {
		t.Run(string(c.check)+": "+c.name, func(t *testing.T) {
			before, at := keptServing()
			c.edit(&before, &at)
			is := MakeKeptLabel(before, at)
			if is.Label != nil {
				t.Fatalf("A LABEL WAS WRITTEN; the check %q is false:\n%s", c.check, is)
			}
			if got := is.False(); len(got) != 1 || got[0] != c.check {
				t.Fatalf("false checks %v; want exactly [%s]:\n%s", got, c.check, is)
			}
			if s := is.String(); !strings.HasPrefix(s, "NO LABEL: false: ["+string(c.check)+"]") || len(is.Lines) != len(KeptLabelChecks) {
				t.Fatalf("the refusal does not name the check, or does not print all %d:\n%s", len(KeptLabelChecks), s)
			}
		})
		covered[c.check] = true
	}
	for _, c := range KeptLabelChecks {
		if !covered[c] {
			t.Errorf("the check %q has no case of its own", c)
		}
	}
}

// A source that was not read at the label makes false exactly the checks
// that read it.
func TestTheKeptLabelRefusesWhatWasNotRead(t *testing.T) {
	cases := []struct {
		name  string
		edit  func(at *LabelSample)
		false []Term
	}{
		{"the status was not read", func(at *LabelSample) { at.StatusRead = false }, []Term{TermLabelProcess, TermLabelWhole}},
		{"the record was not read", func(at *LabelSample) { at.RecordRead = false }, []Term{TermLabelOpening, TermLabelWhole}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			before, at := keptServing()
			c.edit(&at)
			is := MakeKeptLabel(before, at)
			if got := is.False(); is.Label != nil || !reflect.DeepEqual(got, c.false) {
				t.Fatalf("label %v, false checks %v; want no label and exactly %v:\n%s", is.Label != nil, got, c.false, is)
			}
		})
	}
}

// A label and an observation in which EVERY term holds. The holder was
// busy while the guest slept: the record's generation and root moved, and
// neither is in the observation, because neither is asked.
func keptTrueCase(t *testing.T) (*KeptLabel, KeptObserved) {
	t.Helper()
	before, at := keptServing()
	is := MakeKeptLabel(before, at)
	if is.Label == nil {
		t.Fatalf("the true case's label was refused:\n%s", is)
	}
	o := KeptObserved{
		ImageRead: true, StatusRead: true, ProcessRead: true, RecordRead: true, HostRead: true,
		ImageSHA256: "img-a",
		ProcessID:   "inc-a1", Attached: true, Fenced: false, FrontierKnown: true, HeadPosition: 4096,
		OSPID: 4242, StartTime: 987654,
		Live: true, ID: "vol-1", Epoch: 3, History: 2, Holder: "host-a", Copy: "copy-1",
		ConnectionNew: true, OldConnectionAlive: false,
	}
	return is.Label, o
}

// THE TABLE TEST OF THE THIRD FORM: all eight terms true gives
// RESUME; each term false ALONE gives REFUSED, naming that term and no
// other; every decision prints all eight terms. A removal of any one check
// from DecideKept turns that term's own cases red.
func TestTheKeptDecisionTermByTerm(t *testing.T) {
	l, o := keptTrueCase(t)
	d := DecideKept(l, o)
	if !d.Resume || len(d.False()) != 0 || len(d.Lines) != len(KeptTerms) {
		t.Fatalf("all terms true: want RESUME with %d terms printed and none false; got:\n%s", len(KeptTerms), d)
	}
	for i, term := range KeptTerms {
		if d.Lines[i].Term != term {
			t.Fatalf("term %d is printed as %q; want %q (the order is part of the page)", i, d.Lines[i].Term, term)
		}
	}

	cases := []struct {
		name string
		term Term
		edit func(o *KeptObserved)
	}{
		{"another image is offered", TermImage, func(o *KeptObserved) { o.ImageSHA256 = "img-b" }},
		{"another volume's id at the name", TermID, func(o *KeptObserved) { o.ID = "vol-2" }},
		{"another incarnation (a polite stop and a start by name: a restart in place happened)", TermSameProcess, func(o *KeptObserved) { o.ProcessID = "inc-b2" }},
		{"the status has no incarnation", TermSameProcess, func(o *KeptObserved) { o.ProcessID = "" }},
		{"another pid", TermSameProcess, func(o *KeptObserved) { o.OSPID = 4243 }},
		{"the same pid started at another time", TermSameProcess, func(o *KeptObserved) { o.StartTime = 987999 }},
		{"the operating system was not asked", TermSameProcess, func(o *KeptObserved) { o.ProcessRead = false }},
		{"the history is one higher", TermHistory, func(o *KeptObserved) { o.History = 3 }},
		{"another holder", TermEpochHolderCopy, func(o *KeptObserved) { o.Holder = "host-b" }},
		{"another copy of the same holder", TermEpochHolderCopy, func(o *KeptObserved) { o.Copy = "copy-2" }},
		{"another epoch", TermEpochHolderCopy, func(o *KeptObserved) { o.Epoch = 4 }},
		{"the record is not live (a detach landed while the guest slept)", TermEpochHolderCopy, func(o *KeptObserved) { o.Live = false }},
		{"not attached", TermAttached, func(o *KeptObserved) { o.Attached = false }},
		{"fenced", TermAttached, func(o *KeptObserved) { o.Fenced = true }},
		{"the frontier is not known", TermAttached, func(o *KeptObserved) { o.FrontierKnown = false }},
		{"THE MOST DANGEROUS: a second connection wrote one block and went (the head is ahead)", TermHeadPosition, func(o *KeptObserved) { o.HeadPosition = 4097 }},
		{"the head is behind the label's", TermHeadPosition, func(o *KeptObserved) { o.HeadPosition = 4095 }},
		{"the connection is not new", TermConnection, func(o *KeptObserved) { o.ConnectionNew = false }},
		{"a connection from before the label is still alive", TermConnection, func(o *KeptObserved) { o.OldConnectionAlive = true }},
	}
	covered := map[Term]bool{}
	for _, c := range cases {
		t.Run(string(c.term)+": "+c.name, func(t *testing.T) {
			l, o := keptTrueCase(t)
			c.edit(&o)
			d := DecideKept(l, o)
			if d.Resume {
				t.Fatalf("the decision says RESUME; the term %q is false:\n%s", c.term, d)
			}
			if got := d.False(); len(got) != 1 || got[0] != c.term {
				t.Fatalf("false terms %v; want exactly [%s]:\n%s", got, c.term, d)
			}
			if s := d.String(); !strings.HasPrefix(s, "REFUSED: false: ["+string(c.term)+"]") || len(d.Lines) != len(KeptTerms) {
				t.Fatalf("the refusal does not name the term, or does not print all %d:\n%s", len(KeptTerms), s)
			}
		})
		covered[c.term] = true
	}
	for _, term := range KeptTerms {
		if !covered[term] {
			t.Errorf("the term %q has no case of its own", term)
		}
	}
}

// No label, or a label that MakeKeptLabel did not make: refused before any
// term is read. A source that was not read makes false exactly the terms
// that read it. A restore elsewhere after the label moves two terms.
func TestTheKeptDecisionRefusesWhatIsNotALabelOrWasNotRead(t *testing.T) {
	_, o := keptTrueCase(t)
	if d := DecideKept(nil, o); d.Resume || !d.NoLabel || len(d.Lines) != 0 {
		t.Fatalf("no label: want a refusal with no term read; got:\n%s", d)
	}
	l, _ := keptTrueCase(t)
	byHand := *l
	byHand.made = false
	if d := DecideKept(&byHand, o); d.Resume || !d.NoLabel || len(d.Lines) != 0 {
		t.Fatalf("a label not made by MakeKeptLabel: want a refusal with no term read; got:\n%s", d)
	}
	cases := []struct {
		name  string
		edit  func(o *KeptObserved)
		false []Term
	}{
		{"the image files were not hashed", func(o *KeptObserved) { o.ImageRead = false }, []Term{TermImage}},
		{"the status was not read", func(o *KeptObserved) { o.StatusRead = false }, []Term{TermSameProcess, TermAttached, TermHeadPosition}},
		{"the record was not read", func(o *KeptObserved) { o.RecordRead = false }, []Term{TermID, TermHistory, TermEpochHolderCopy}},
		{"the host's devices were not listed", func(o *KeptObserved) { o.HostRead = false }, []Term{TermConnection}},
		{"a restore elsewhere after the label (a false fence): the history and the holder moved; the old process's status still says attached and unfenced",
			func(o *KeptObserved) { o.History, o.Epoch, o.Holder, o.Copy = 3, 4, "host-b", "copy-9" }, []Term{TermHistory, TermEpochHolderCopy}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			l, o := keptTrueCase(t)
			c.edit(&o)
			d := DecideKept(l, o)
			if got := d.False(); d.Resume || !reflect.DeepEqual(got, c.false) {
				t.Fatalf("resume %t, false terms %v; want a refusal on exactly %v:\n%s", d.Resume, got, c.false, d)
			}
		})
	}
}

// WHY THE LABEL HAS A PROVENANCE (a hole an earlier form had, kept as a
// test). A holder A is displaced before the freeze by a restore elsewhere:
// A's status still says attached and unfenced, the store names B. A label
// that takes each value where it finds it (the process and the head from
// A's status; id, epoch, holder, copy and history from the store) is a
// MIXED-SOURCE label, and the eight terms hold against it, at both
// decisions. MakeKeptLabel refuses to write it.
func TestAMixedSourceLabelWouldResumeAndIsNeverWritten(t *testing.T) {
	before, at := keptServing()
	at.History, at.Epoch, at.Holder, at.Copy = 3, 4, "host-b", "copy-9" // the store, after the restore elsewhere

	// That earlier construction, by hand: every value where it was found. Only a
	// test INSIDE the package can build it; from outside a label's values
	// cannot be written (TestAnIssuedLabelCannotBeRefreshed).
	mixed := &KeptLabel{made: true, v: KeptLabelValues{ImageSHA256: at.ImageSHA256, ProcessID: at.ProcessID, OSPID: at.OSPID, StartTime: at.StartTime,
		ID: at.ID, Epoch: at.Epoch, Holder: at.Holder, Copy: at.Copy, History: at.History, HeadPosition: at.HeadPosition}}
	o := KeptObserved{
		ImageRead: true, StatusRead: true, ProcessRead: true, RecordRead: true, HostRead: true,
		ImageSHA256: "img-a",
		ProcessID:   "inc-a1", Attached: true, Fenced: false, FrontierKnown: true, HeadPosition: 4096, // A's own status: it has not noticed
		OSPID: 4242, StartTime: 987654,
		Live: true, ID: "vol-1", Epoch: 4, History: 3, Holder: "host-b", Copy: "copy-9", // the store: B
		ConnectionNew: true,
	}
	for _, which := range []string{"first", "second"} {
		if d := DecideKept(mixed, o); !d.Resume {
			t.Fatalf("the %s decision on the mixed-source label: this test documents that it RESUMES; got:\n%s", which, d)
		}
	}
	// The label's own checks never write it: the store does not name this
	// process's own opening.
	is := MakeKeptLabel(before, at)
	if got := is.False(); is.Label != nil || !reflect.DeepEqual(got, []Term{TermLabelOpening}) {
		t.Fatalf("label %v, false checks %v; want NO LABEL on exactly [%s]:\n%s", is.Label != nil, got, TermLabelOpening, is)
	}
	// And a label that WAS rightly written before the displacement refuses
	// B's record at the decision, on two terms.
	before, at = keptServing()
	good := MakeKeptLabel(before, at).Label
	if d := DecideKept(good, o); d.Resume || !reflect.DeepEqual(d.False(), []Term{TermHistory, TermEpochHolderCopy}) {
		t.Fatalf("a rightly written label against the new holder's record: want a refusal on [history, epoch-holder-copy]; got:\n%s", d)
	}
}
