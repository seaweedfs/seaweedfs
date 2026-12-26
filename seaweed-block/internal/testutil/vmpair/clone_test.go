package vmpair

import (
	"reflect"
	"strings"
	"testing"
)

// A source volume's label and a clone's observation in which EVERY term
// holds: the clone created by this call from the published image of the
// label's root, with the label's geometry, opened once, nothing written.
func cloneTrueCase() (Label, CloneObserved) {
	l := Label{ImageSHA256: "img-a", ID: "vol-1", Gen: 10, History: 2, Root: "root-r-g9", Holder: "host-a", Copy: "copy-1", Position: 4096,
		SizeBytes: 1 << 30, BlockSize: 4096}
	o := CloneObserved{
		ImageRead: true, BirthRead: true, SourceRead: true, RecordRead: true, StatusRead: true, HostRead: true,
		ImageSHA256: "img-a",
		Created:     true, BirthDetached: true, BirthID: "vol-9", BirthGen: 1, BirthImageID: "vol-1", SizeBytes: 1 << 30, BlockSize: 4096,
		SourceID: "vol-1", SourcePublished: true, SourceRoot: "root-r-g9",
		ID: "vol-9", Gen: 2, Live: true,
		Attached: true, Fenced: false, FrontierKnown: true, HeadPosition: 4096, RemotePosition: 4096,
		ConnectionNew: true, OldConnectionAlive: false,
	}
	return l, o
}

// THE TABLE TEST OF THE CLONE's FORM: all
// eight terms true gives RESUME; each term false ALONE gives REFUSED, naming
// that term and no other; every decision prints all eight terms. A removal
// of any one check from DecideClone turns that term's own cases red.
func TestTheCloneDecisionTermByTerm(t *testing.T) {
	l, o := cloneTrueCase()
	d := DecideClone(&l, o)
	if !d.Resume || len(d.False()) != 0 || len(d.Lines) != len(CloneTerms) {
		t.Fatalf("all terms true: want RESUME with %d terms printed and none false; got:\n%s", len(CloneTerms), d)
	}
	for i, term := range CloneTerms {
		if d.Lines[i].Term != term {
			t.Fatalf("term %d is printed as %q; want %q (the order is part of the page)", i, d.Lines[i].Term, term)
		}
	}

	// Each term false ALONE. A term with several ways of being false has a case for each.
	cases := []struct {
		name string
		term Term
		edit func(o *CloneObserved)
	}{
		{"another image is offered", TermImage, func(o *CloneObserved) { o.ImageSHA256 = "img-b" }},
		{"the volume is the label's own (no new id)", TermNewID, func(o *CloneObserved) { o.ID, o.BirthID = "vol-1", "vol-1" }},
		{"the record at the name is not the one the start-from answered", TermNewID, func(o *CloneObserved) { o.ID = "vol-8" }},
		{"started from another image", TermBirth, func(o *CloneObserved) { o.BirthImageID = "vol-2" }},
		{"the record at the image's name is another volume", TermBirth, func(o *CloneObserved) { o.SourceID = "vol-2" }},
		{"the source is not published", TermBirth, func(o *CloneObserved) { o.SourcePublished = false }},
		{"the image's root is not the label's (equal data under another name is a cold boot)", TermBirth, func(o *CloneObserved) { o.SourceRoot = "root-s-g11" }},
		{"another size", TermGeometry, func(o *CloneObserved) { o.SizeBytes = 2 << 30 }},
		{"another block size", TermGeometry, func(o *CloneObserved) { o.BlockSize = 512 }},
		{"not created by this call (the answer was EXISTS)", TermFirstOpening, func(o *CloneObserved) { o.Created = false }},
		{"never opened (the generation is its birth's)", TermFirstOpening, func(o *CloneObserved) { o.Gen = 1 }},
		{"two generations after its birth (a second opening, or a write)", TermFirstOpening, func(o *CloneObserved) { o.Gen = 3 }},
		// The create's reply is lost and a claim lands
		// before the command reads the record back, so the answer is CREATED
		// with the record's generation THEN, 2, and its state then; a restart
		// of that holder with no write gives 3. One generation apart, every
		// other term true, and it is a SECOND opening.
		{"the answer is CREATED at generation 2 and the record is at 3 (one apart, but a second opening)", TermFirstOpening, func(o *CloneObserved) { o.BirthGen, o.Gen = 2, 3 }},
		{"the answer's state was not detached (the record had already been claimed when it was read back)", TermFirstOpening, func(o *CloneObserved) { o.BirthDetached = false }},
		{"the record is not live", TermFirstOpening, func(o *CloneObserved) { o.Live = false }},
		{"not attached", TermAttached, func(o *CloneObserved) { o.Attached = false }},
		{"fenced", TermAttached, func(o *CloneObserved) { o.Fenced = true }},
		{"the frontier is not known", TermAttached, func(o *CloneObserved) { o.FrontierKnown = false }},
		{"a local write beyond the image's position (the head is ahead)", TermPosition, func(o *CloneObserved) { o.HeadPosition = 8192 }},
		{"the remote position is not the label's", TermPosition, func(o *CloneObserved) { o.RemotePosition = 0 }},
		{"head and remote equal each other but not the label (a write and a cut)", TermPosition, func(o *CloneObserved) { o.HeadPosition, o.RemotePosition = 8192, 8192 }},
		{"the connection is not new", TermConnection, func(o *CloneObserved) { o.ConnectionNew = false }},
		{"a connection from before the label is still alive", TermConnection, func(o *CloneObserved) { o.OldConnectionAlive = true }},
	}
	covered := map[Term]bool{}
	for _, c := range cases {
		t.Run(string(c.term)+": "+c.name, func(t *testing.T) {
			l, o := cloneTrueCase()
			c.edit(&o)
			d := DecideClone(&l, o)
			if d.Resume {
				t.Fatalf("the decision says RESUME; the term %q is false:\n%s", c.term, d)
			}
			if got := d.False(); len(got) != 1 || got[0] != c.term {
				t.Fatalf("false terms %v; want exactly [%s]:\n%s", got, c.term, d)
			}
			if len(d.Lines) != len(CloneTerms) {
				t.Fatalf("a refusal printed %d terms; want all %d:\n%s", len(d.Lines), len(CloneTerms), d)
			}
			if s := d.String(); !strings.HasPrefix(s, "REFUSED: false: ["+string(c.term)+"]") {
				t.Fatalf("the refusal's first line does not name the term:\n%s", s)
			}
		})
		covered[c.term] = true
	}
	for _, term := range CloneTerms {
		if !covered[term] {
			t.Errorf("the term %q has no case of its own", term)
		}
	}
}

// No label: refused before any term is read, as for any resume.
func TestTheCloneDecisionWithNoLabel(t *testing.T) {
	_, o := cloneTrueCase()
	d := DecideClone(nil, o)
	if d.Resume || !d.NoLabel || len(d.Lines) != 0 {
		t.Fatalf("no label: want a refusal with no term read; got:\n%s", d)
	}
}

// A source that was not read makes false exactly the terms that read it,
// and a label that lacks a value cannot be compared with: the clone's form
// never takes "not read" or "unknown" for "equal".
func TestTheCloneDecisionRefusesWhatWasNotReadOrCannotBeRight(t *testing.T) {
	cases := []struct {
		name  string
		edit  func(l *Label, o *CloneObserved)
		false []Term
	}{
		{"the image files were not hashed", func(l *Label, o *CloneObserved) { o.ImageRead = false }, []Term{TermImage}},
		{"the start-from's answer was not read", func(l *Label, o *CloneObserved) { o.BirthRead = false }, []Term{TermNewID, TermBirth, TermGeometry, TermFirstOpening}},
		{"the image's record was not read", func(l *Label, o *CloneObserved) { o.SourceRead = false }, []Term{TermBirth}},
		{"the clone's record was not read", func(l *Label, o *CloneObserved) { o.RecordRead = false }, []Term{TermNewID, TermFirstOpening}},
		{"the status was not read", func(l *Label, o *CloneObserved) { o.StatusRead = false }, []Term{TermAttached, TermPosition}},
		{"the host's devices were not listed", func(l *Label, o *CloneObserved) { o.HostRead = false }, []Term{TermConnection}},
		{"the label has no id (every id is then 'not the label's')", func(l *Label, o *CloneObserved) { l.ID, o.BirthImageID, o.SourceID = "", "", "" }, []Term{TermNewID, TermBirth}},
		{"the label has no root, and neither has the image", func(l *Label, o *CloneObserved) { l.Root, o.SourceRoot = "", "" }, []Term{TermBirth}},
		{"the label has no size and block size, and the clone reports none", func(l *Label, o *CloneObserved) { l.SizeBytes, l.BlockSize, o.SizeBytes, o.BlockSize = 0, 0, 0, 0 }, []Term{TermGeometry}},
		{"the clone's id is empty on both sides", func(l *Label, o *CloneObserved) { o.ID, o.BirthID = "", "" }, []Term{TermNewID}},
		{"the birth has no generation, and the record is one on from zero", func(l *Label, o *CloneObserved) { o.BirthGen, o.Gen = 0, 1 }, []Term{TermFirstOpening}},
		{"the label has no image hash, and none was computed", func(l *Label, o *CloneObserved) { l.ImageSHA256, o.ImageSHA256 = "", "" }, []Term{TermImage}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			l, o := cloneTrueCase()
			c.edit(&l, &o)
			d := DecideClone(&l, o)
			if d.Resume {
				t.Fatalf("the decision says RESUME:\n%s", d)
			}
			if got := d.False(); !reflect.DeepEqual(got, c.false) {
				t.Fatalf("false terms %v; want exactly %v:\n%s", got, c.false, d)
			}
		})
	}
}
