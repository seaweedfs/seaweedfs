package vmpair

import "fmt"

// THE DECISION of the third form: the volume's process kept
// running. The generation, the root and the remote position are NOT asked:
// the holder's own cuts, takes and retirements move them and change no
// content. No write of a running named volume changes what a block reads
// while its head position stands still: so the head position is asked, with the same
// process, the same opening in the store, and a new connection.

// The third form's own terms. The others are the resume decision's.
const (
	TermSameProcess     Term = "same process"
	TermEpochHolderCopy Term = "epoch, holder and copy"
	TermHeadPosition    Term = "head position"
)

// KeptTerms is every term of the third form, in the order they are
// evaluated and printed.
var KeptTerms = []Term{TermImage, TermID, TermSameProcess, TermHistory, TermEpochHolderCopy, TermAttached, TermHeadPosition, TermConnection}

// KeptObserved is what is read after the new connection and BEFORE the guest
// gets access. As in Observed, each source has a flag its reader sets only
// when the source was read whole and decoded.
type KeptObserved struct {
	ImageRead   bool // the image files were hashed
	StatusRead  bool // the volume's status was read and decoded
	ProcessRead bool // the operating system was asked for the process
	RecordRead  bool // the record was read by name and decoded
	HostRead    bool // the host's initiator devices were listed

	ImageSHA256 string // the image files, hashed again now

	// The status.
	ProcessID     string // the process's incarnation
	Attached      bool
	Fenced        bool
	FrontierKnown bool
	HeadPosition  uint64

	// The operating system.
	OSPID     int
	StartTime uint64

	// The record, by name. The status alone is not enough: a holder learns
	// that it was superseded only at its next record write.
	Live    bool
	ID      string
	Epoch   uint64
	History uint64
	Holder  string
	Copy    string

	// The host, by the harness's own listing of the initiator's devices.
	ConnectionNew      bool
	OldConnectionAlive bool
}

// DecideKept is the one function the harness decides a resume with when the
// volume's process was kept running. A nil label, or one not made by
// MakeKeptLabel, is refused before any term is read. Every term is evaluated
// and recorded, whatever the earlier ones said.
func DecideKept(l *KeptLabel, o KeptObserved) Decision {
	if l == nil || !l.made {
		return Decision{NoLabel: true}
	}
	d := Decision{Resume: true}
	v := l.v // the label's own values: private, as issued
	check := func(t Term, ok bool, read, expected string) {
		d.Lines = append(d.Lines, Line{Term: t, OK: ok, Read: read, Expected: expected})
		if !ok {
			d.Resume = false
		}
	}
	// same is equality of two values that were both READ: an empty value is a
	// value that could not be read, and unreadable is not equal.
	same := func(read bool, a, b string) bool { return read && a != "" && a == b }
	check(TermImage, same(o.ImageRead, o.ImageSHA256, v.ImageSHA256), read(o.ImageRead, o.ImageSHA256), v.ImageSHA256)
	check(TermID, same(o.RecordRead, o.ID, v.ID), read(o.RecordRead, o.ID), v.ID)
	// No opening since the label: the same incarnation answers the status (a
	// named volume's process opens its record once in its life), and the
	// operating system still shows the same pid started at the same time.
	check(TermSameProcess, same(o.StatusRead, o.ProcessID, v.ProcessID) && o.ProcessRead && v.OSPID > 0 && o.OSPID == v.OSPID && v.StartTime > 0 && o.StartTime == v.StartTime, read(o.StatusRead, o.ProcessID)+"; "+read(o.ProcessRead, fmt.Sprintf("pid %d started at %d", o.OSPID, o.StartTime)), fmt.Sprintf("%s; pid %d started at %d", v.ProcessID, v.OSPID, v.StartTime))
	// A second lock: a restore is refused on the record's own copy, so it
	// always changes the copy too.
	check(TermHistory, o.RecordRead && o.History == v.History, read(o.RecordRead, fmt.Sprint(o.History)), fmt.Sprint(v.History))
	// THE RECORD, not the status: no claim, restore or detach elsewhere while
	// the guest slept. A takeover always writes another copy id; a detach
	// leaves the record not live.
	check(TermEpochHolderCopy, o.RecordRead && o.Live && v.Epoch > 0 && o.Epoch == v.Epoch && same(o.RecordRead, o.Holder, v.Holder) && same(o.RecordRead, o.Copy, v.Copy), read(o.RecordRead, fmt.Sprintf("live=%t epoch %d holder %s copy %s", o.Live, o.Epoch, o.Holder, o.Copy)), fmt.Sprintf("live=true epoch %d holder %s copy %s", v.Epoch, v.Holder, v.Copy))
	check(TermAttached, o.StatusRead && o.Attached && !o.Fenced && o.FrontierKnown, read(o.StatusRead, fmt.Sprintf("attached=%t fenced=%t frontier known=%t", o.Attached, o.Fenced, o.FrontierKnown)), "attached=true fenced=false frontier known=true")
	// NO WRITE REACHED THE VOLUME: the status's head is where it stood at the
	// label. Ahead is a write; behind is not this process's own past.
	check(TermHeadPosition, o.StatusRead && o.HeadPosition == v.HeadPosition, read(o.StatusRead, fmt.Sprint(o.HeadPosition)), fmt.Sprintf("the label's head position %d", v.HeadPosition))
	check(TermConnection, o.HostRead && o.ConnectionNew && !o.OldConnectionAlive, read(o.HostRead, fmt.Sprintf("new=%t, one from before the label alive=%t", o.ConnectionNew, o.OldConnectionAlive)), "new=true, one from before the label alive=false")
	return d
}
