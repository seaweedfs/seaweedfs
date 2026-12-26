package vmpair

import (
	"fmt"
	"strings"
)

// THE THIRD FORM: the guest is resumed from a memory image and
// THE VOLUME's PROCESS KEPT RUNNING. The guest is frozen, paused and imaged,
// the hypervisor ended and the host path closed; the volume is not stopped,
// and its own cuts, takes and retirements go on while the guest sleeps.
// Nothing is opened, so no generation step can be asked; what is asked is
// that it is still THE SAME PROCESS, that the store still names its opening,
// and that no write reached it.
//
// This file is the LABEL of that form. A label is not "what the status and
// the store say at that moment": a holder already displaced before the
// freeze still reports attached and unfenced while the store names the new
// holder, and a label that took each value where it found it would mix the
// two. A label is made only for the process that SERVED THE GUEST, known
// from before the freeze, and only if the store still names that process's
// own opening.

// The label's three checks.
const (
	TermLabelProcess Term = "the same process as before the freeze"
	TermLabelOpening Term = "the record is this process's own opening"
	TermLabelWhole   Term = "nothing missing"
)

// KeptLabelChecks is every check of the label, in order.
var KeptLabelChecks = []Term{TermLabelProcess, TermLabelOpening, TermLabelWhole}

// Serving is the process that serves the guest, recorded BEFORE THE FREEZE.
type Serving struct {
	ProcessID string // the process's incarnation, from its status
	OSPID     int    // the operating system's pid of the process the harness started
	StartTime uint64 // and its start time, from the operating system

	// The process's OWN ACKNOWLEDGED OPENING (its claim, restart or restore),
	// from its own record-write line: never from the record.
	ID     string
	Epoch  uint64
	Holder string
	Copy   string
}

// LabelSample is what is read AT THE LABEL, after the host path was closed.
type LabelSample struct {
	ImageRead   bool // the image files were hashed
	StatusRead  bool // the volume's status was read and decoded
	ProcessRead bool // the operating system was asked for the process
	RecordRead  bool // the record was read by name and decoded

	ImageSHA256 string

	// The status.
	ProcessID    string
	HeadPosition uint64

	// The operating system.
	OSPID     int
	StartTime uint64

	// The record, by name.
	Live    bool
	ID      string
	Epoch   uint64
	History uint64
	Holder  string
	Copy    string
}

// KeptLabel is the label of the third form. It is made by MakeKeptLabel and
// by nothing else, and WHAT IT CARRIES IS PRIVATE: an issued label cannot be
// brought up to date with what is observed later, or every refusal would be
// one assignment away from a resume. A label built outside this package is
// no label.
type KeptLabel struct {
	made bool
	v    KeptLabelValues
}

// KeptLabelValues is a COPY of what a label carries, for printing. Changing
// a copy changes no label.
type KeptLabelValues struct {
	ImageSHA256 string
	ProcessID   string // the serving process's incarnation
	OSPID       int
	StartTime   uint64
	ID          string // the serving process's own opening
	Epoch       uint64
	Holder      string
	Copy        string
	History     uint64 // the record's, as read at the label
	// HeadPosition is the STATUS's head as read at the label, after the host
	// path was closed: not the record's position, which is where the last
	// cut stood.
	HeadPosition uint64
}

// Values returns a copy of what the label carries.
func (l *KeptLabel) Values() KeptLabelValues {
	if l == nil {
		return KeptLabelValues{}
	}
	return l.v
}

// Issuance is the answer of MakeKeptLabel: a label, or none with every check
// printed.
type Issuance struct {
	Label *KeptLabel
	Lines []Line
}

// False returns the checks that did not hold, in order.
func (i Issuance) False() []Term {
	var out []Term
	for _, l := range i.Lines {
		if !l.OK {
			out = append(out, l.Term)
		}
	}
	return out
}

// String prints the verdict and every check.
func (i Issuance) String() string {
	var b strings.Builder
	if i.Label != nil {
		b.WriteString("LABEL WRITTEN: every check holds")
	} else {
		fmt.Fprintf(&b, "NO LABEL: false: %v; the image is good for a cold boot only", i.False())
	}
	for _, l := range i.Lines {
		mark := "ok "
		if !l.OK {
			mark = "NO "
		}
		fmt.Fprintf(&b, "\n  %s %-42s read %s; expected %s", mark, l.Term, l.Read, l.Expected)
	}
	return b.String()
}

// MakeKeptLabel makes the label of the third form, or refuses: three checks,
// every one evaluated and printed, and NO LABEL unless all hold. The label's
// id, epoch, holder and copy are the serving process's OWN OPENING's, which
// the store was just checked to name: not "what the store says".
func MakeKeptLabel(before Serving, at LabelSample) Issuance {
	var out Issuance
	ok := true
	check := func(t Term, holds bool, read, expected string) {
		out.Lines = append(out.Lines, Line{Term: t, OK: holds, Read: read, Expected: expected})
		if !holds {
			ok = false
		}
	}
	// same is equality of two values that were both READ: an empty value is a
	// value that could not be read, and unreadable is not equal.
	same := func(read bool, a, b string) bool { return read && a != "" && a == b }
	// (1) No process was replaced between the freeze and the label: the same
	// incarnation answers the status, and the operating system still shows
	// the same pid started at the same time. A pid alone can come back.
	check(TermLabelProcess, same(at.StatusRead, at.ProcessID, before.ProcessID) && at.ProcessRead && before.OSPID > 0 && at.OSPID == before.OSPID && before.StartTime > 0 && at.StartTime == before.StartTime, read(at.StatusRead, at.ProcessID)+"; "+read(at.ProcessRead, fmt.Sprintf("pid %d started at %d", at.OSPID, at.StartTime)), fmt.Sprintf("%s; pid %d started at %d", before.ProcessID, before.OSPID, before.StartTime))
	// (2) The store's record is live and names exactly this process's own
	// opening. A holder displaced before the freeze fails here: its status
	// still says attached and unfenced, and the store names the other.
	check(TermLabelOpening, at.RecordRead && at.Live && same(at.RecordRead, at.ID, before.ID) && before.Epoch > 0 && at.Epoch == before.Epoch && same(at.RecordRead, at.Holder, before.Holder) && same(at.RecordRead, at.Copy, before.Copy), read(at.RecordRead, fmt.Sprintf("live=%t id %s epoch %d holder %s copy %s", at.Live, at.ID, at.Epoch, at.Holder, at.Copy)), fmt.Sprintf("live=true id %s epoch %d holder %s copy %s", before.ID, before.Epoch, before.Holder, before.Copy))
	// (3) Every value the label carries was read: the image's hash, the
	// status (the head position), the record (the history).
	check(TermLabelWhole, at.ImageRead && at.ImageSHA256 != "" && at.StatusRead && at.RecordRead, fmt.Sprintf("image %s; status %s; record %s", read(at.ImageRead, at.ImageSHA256), read(at.StatusRead, "read"), read(at.RecordRead, "read")), "the image's hash, the status and the record, each read")
	if !ok {
		return out
	}
	out.Label = &KeptLabel{made: true, v: KeptLabelValues{ImageSHA256: at.ImageSHA256, ProcessID: before.ProcessID, OSPID: before.OSPID, StartTime: before.StartTime,
		ID: before.ID, Epoch: before.Epoch, Holder: before.Holder, Copy: before.Copy, History: at.History, HeadPosition: at.HeadPosition}}
	return out
}
