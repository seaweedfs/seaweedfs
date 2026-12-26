// Package vmpair holds the one decision a VM test harness makes before it
// resumes a guest from a memory image: has NOTHING HAPPENED to the volume
// between the moment the image's label was written and the moment the guest
// gets access again?
//
// The product has no notion of a memory image. The rule is the harness's,
// over things the product already prints (the record by name, the volume's
// status) and things the harness itself observes on the host (the image
// files, the initiator's connections). Only test code imports this package.
//
// The rule's meaning is content: the guest's view of the disk equals the disk
// at guest access. Its check for a resume is the stronger and simpler
// "nothing happened": exactly the one expected opening lies between label
// and access, and no restore, commit, other holder, local write or kept
// connection.
package vmpair

import (
	"fmt"
	"strings"
)

// Term names one condition of the decision.
type Term string

// The nine terms, in the order they are evaluated and printed.
const (
	TermImage      Term = "image hash"
	TermID         Term = "id"
	TermGeneration Term = "generation"
	TermHistory    Term = "history"
	TermRoot       Term = "root"
	TermHolderCopy Term = "holder and copy"
	TermAttached   Term = "attached, unfenced, frontier known"
	TermPosition   Term = "position"
	TermConnection Term = "connection"
)

// Terms is every term, in order.
var Terms = []Term{TermImage, TermID, TermGeneration, TermHistory, TermRoot, TermHolderCopy, TermAttached, TermPosition, TermConnection}

// Label is what the harness writes beside a memory image, once, AFTER the
// stop or detach that followed the pause was confirmed: the record as that
// stop or detach left it, read from the store, and the image files' hash.
type Label struct {
	ImageSHA256 string // of the memory image files
	ID          string // the volume's id
	Gen         uint64 // the record's generation
	History     uint64 // the record's history number (a restore raises it)
	Root        string // the record's current root
	Holder      string // the record's holder
	Copy        string // the record's copy id
	Position    uint64 // the record's position: the sealed content's end

	// The volume's geometry. A root's name does not carry it, so the clone's
	// form asks for it (DecideClone); a resume of the same volume does not.
	SizeBytes uint64
	BlockSize uint32
}

// Step is how many generations lie between a label and guest access: exactly
// one, the one opening (a restart in place, or a claim). It is not a caller's
// choice: a miss is a cold boot, never a tolerance of two.
const Step = 1

// Expected is what one way of coming back is allowed to change between the
// label and guest access: the holder and copy the record must then name. It
// is built by InPlace or Claimed and by nothing else.
type Expected struct {
	claim  bool   // a claim on a fresh root, not a restart in place
	Holder string // in place: the label's; a claim: the claiming holder (the same host is allowed)
	Copy   string // in place: the label's; a claim: the claim's NEW copy
}

// InPlace is the expectation of a restart in place: this copy's own restart write and
// nothing else. The record must name the label's holder and the label's copy.
func InPlace(l Label) Expected { return Expected{Holder: l.Holder, Copy: l.Copy} }

// Claimed is the expectation of a claim on a fresh root: one claim of the sealed record by
// holder, as the NEW copy that claim created. holder and copyID come from
// the claiming process's OWN ACKNOWLEDGED CLAIM WRITE (its record-write log
// line for the claim: the same id, the generation one on, the intended
// holder, and the copy it took), NEVER from the record the decision is about
// to read and never from an unknown reply: an expectation taken from what is
// observed expects nothing. The process's start line does not serve: it
// prints the incarnation and the epoch, not the copy.
func Claimed(holder, copyID string) Expected {
	return Expected{claim: true, Holder: holder, Copy: copyID}
}

// Observed is what is read after the start or claim and BEFORE the guest
// gets access.
type Observed struct {
	// Evidence that each source was READ, whole and decoded: set by the reader
	// only then. A zero or false field of a source that was read is a value;
	// of a source that was not, it is nothing, and its terms are refused.
	ImageRead  bool // the image files were hashed
	RecordRead bool // the record was read by name and decoded
	StatusRead bool // the volume's status was read and decoded
	HostRead   bool // the host's initiator devices were listed

	ImageSHA256 string // the image files, hashed again now

	// The record, by name.
	ID      string
	Gen     uint64
	History uint64
	Root    string
	Holder  string
	Copy    string

	// The volume's status.
	Attached       bool
	Fenced         bool
	FrontierKnown  bool
	HeadPosition   uint64
	RemotePosition uint64

	// The host, by the harness's own listing of the initiator's devices.
	ConnectionNew      bool // the connection the guest will use was made after the start or claim
	OldConnectionAlive bool // a connection made before the label is still alive
}

// Line is one term of a decision: whether it held, what was read and what
// was expected.
type Line struct {
	Term     Term
	OK       bool
	Read     string
	Expected string
}

// Decision is the answer: resume, or refused with every term printed.
type Decision struct {
	Resume  bool
	NoLabel bool // refused before any term was read
	Lines   []Line
}

// False returns the terms that did not hold, in order.
func (d Decision) False() []Term {
	var out []Term
	for _, l := range d.Lines {
		if !l.OK {
			out = append(out, l.Term)
		}
	}
	return out
}

// String prints the verdict and EVERY term with the value read and the value
// expected, not only the first false one.
func (d Decision) String() string {
	var b strings.Builder
	switch {
	case d.NoLabel:
		return "REFUSED: no label; no term was read; cold boot"
	case d.Resume:
		b.WriteString("RESUME: every term holds")
	default:
		fmt.Fprintf(&b, "REFUSED: false: %v; cold boot", d.False())
	}
	for _, l := range d.Lines {
		mark := "ok "
		if !l.OK {
			mark = "NO "
		}
		fmt.Fprintf(&b, "\n  %s %-34s read %s; expected %s", mark, l.Term, l.Read, l.Expected)
	}
	return b.String()
}

// Decide is the one function the harness decides a resume with. A nil label
// is refused before any term is read. Every term is evaluated and recorded,
// whatever the earlier ones said.
func Decide(l *Label, want Expected, o Observed) Decision {
	if l == nil {
		return Decision{NoLabel: true}
	}
	d := Decision{Resume: true}
	check := func(t Term, ok bool, read, expected string) {
		d.Lines = append(d.Lines, Line{Term: t, OK: ok, Read: read, Expected: expected})
		if !ok {
			d.Resume = false
		}
	}
	// same is equality of two values that were both READ: an empty value is a
	// value that could not be read, and unreadable is not equal.
	same := func(read bool, a, b string) bool { return read && a != "" && a == b }
	// The record must name the expected holder and copy. The label's own
	// holder and copy must be KNOWN on both ways: a missing old identity is not
	// evidence of a new one. In place the expectation is the label's own;
	// after a claim the copy must be a NEW one (not the label's).
	holderCopy := l.Holder != "" && l.Copy != "" && same(o.RecordRead, o.Holder, want.Holder) && same(o.RecordRead, o.Copy, want.Copy)
	if want.claim {
		holderCopy = holderCopy && want.Copy != l.Copy
	} else {
		holderCopy = holderCopy && want.Holder == l.Holder && want.Copy == l.Copy
	}
	check(TermImage, same(o.ImageRead, o.ImageSHA256, l.ImageSHA256), read(o.ImageRead, o.ImageSHA256), l.ImageSHA256)
	check(TermID, same(o.RecordRead, o.ID, l.ID), read(o.RecordRead, o.ID), l.ID)
	// One opening, by subtraction (an addition could wrap): the label's
	// generation is a real one, the record is ahead of it, by exactly Step.
	check(TermGeneration, o.RecordRead && l.Gen > 0 && o.Gen > l.Gen && o.Gen-l.Gen == Step, read(o.RecordRead, fmt.Sprint(o.Gen)), fmt.Sprintf("the label's %d and exactly %d more", l.Gen, Step))
	check(TermHistory, o.RecordRead && o.History == l.History, read(o.RecordRead, fmt.Sprint(o.History)), fmt.Sprint(l.History))
	check(TermRoot, same(o.RecordRead, o.Root, l.Root), read(o.RecordRead, o.Root), l.Root)
	check(TermHolderCopy, holderCopy, read(o.RecordRead, o.Holder+" / "+o.Copy), want.Holder+" / "+want.Copy+expectedCopyNote(want, *l))
	check(TermAttached, o.StatusRead && o.Attached && !o.Fenced && o.FrontierKnown, read(o.StatusRead, fmt.Sprintf("attached=%t fenced=%t frontier known=%t", o.Attached, o.Fenced, o.FrontierKnown)), "attached=true fenced=false frontier known=true")
	check(TermPosition, o.StatusRead && o.HeadPosition == l.Position && o.RemotePosition == l.Position, read(o.StatusRead, fmt.Sprintf("head %d, remote %d", o.HeadPosition, o.RemotePosition)), fmt.Sprintf("head %d, remote %d", l.Position, l.Position))
	check(TermConnection, o.HostRead && o.ConnectionNew && !o.OldConnectionAlive, read(o.HostRead, fmt.Sprintf("new=%t, one from before the label alive=%t", o.ConnectionNew, o.OldConnectionAlive)), "new=true, one from before the label alive=false")
	return d
}

// read prints a value of a source that was read, or says the source was not.
func read(ok bool, v string) string {
	switch {
	case !ok:
		return "(NOT READ)"
	case v == "":
		return "(empty)"
	}
	return v
}

// expectedCopyNote says what kind of copy the expectation names.
func expectedCopyNote(want Expected, l Label) string {
	switch {
	case l.Holder == "" || l.Copy == "":
		return " (the label's own holder or copy is unknown: nothing can be compared with it)"
	case !want.claim:
		return " (in place: the label's own)"
	case want.Copy == l.Copy:
		return " (a claim, but this is the label's own copy: a claim makes a new one)"
	}
	return " (a claim: a new copy)"
}
