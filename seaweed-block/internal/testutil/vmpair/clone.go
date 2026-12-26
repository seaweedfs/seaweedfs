package vmpair

import "fmt"

// THE CLONE's FORM of the decision.
//
// A clone is a volume started from a published image: it has a new id and a
// new record, so "nothing happened" cannot be asked of it. What is asked
// instead is a CONTENT key, and only here: the clone was born from the
// published image of exactly the label's root, with the label's size and
// block size; it is at its first opening; it has taken no write; and the
// host path is new. The memory image's hash is asked as for any resume.
//
// The label is the SOURCE volume's label, written before the publish: the
// record as the detach left it. Publishing turns that record itself into the
// image, so the image's id is the label's id.

// The clone's own terms. The other four are the resume decision's.
const (
	TermNewID        Term = "new id"
	TermBirth        Term = "birth"
	TermGeometry     Term = "size and block size"
	TermFirstOpening Term = "first opening"
)

// cloneBirthGen is the generation a named record's create writes: the
// start-from's own word for an accepted create is "Detached, generation 1".
const cloneBirthGen = 1

// CloneTerms is every term of the clone's decision, in the order they are
// evaluated and printed.
var CloneTerms = []Term{TermImage, TermNewID, TermBirth, TermGeometry, TermFirstOpening, TermAttached, TermPosition, TermConnection}

// CloneObserved is what is read after the clone's first start and BEFORE the
// guest gets access. As in Observed, each source has a flag its reader sets
// only when the source was read whole and decoded.
type CloneObserved struct {
	ImageRead  bool // the image files were hashed
	BirthRead  bool // the start-from command's own answer was read and decoded
	SourceRead bool // the published image's record was read by the image's name and decoded
	RecordRead bool // the clone's record was read by the clone's name and decoded
	StatusRead bool // the clone's status was read and decoded
	HostRead   bool // the host's initiator devices were listed

	ImageSHA256 string // the image files, hashed again now

	// The start-from command's own answer: the clone's birth (its JSON
	// fields outcome, id, gen, image_id, size_bytes, block_size).
	Created       bool   // the answer's first word was CREATED: this call's own exclusive create, not EXISTS
	BirthDetached bool   // the answer's state was detached: the record as its create wrote it
	BirthID       string // the new volume's id
	BirthGen      uint64 // the generation the answer carries
	BirthImageID  string // the id of the published image the volume was started from
	SizeBytes     uint64 // the new volume's size
	BlockSize     uint32 // the new volume's block size

	// The published image's record, by the image's name.
	SourceID        string
	SourcePublished bool // its state is published
	SourceRoot      string

	// The clone's record, by the clone's name, after its first start.
	ID   string
	Gen  uint64
	Live bool // its state is live

	// The clone's status.
	Attached       bool
	Fenced         bool
	FrontierKnown  bool
	HeadPosition   uint64
	RemotePosition uint64

	// The host, by the harness's own listing of the initiator's devices.
	ConnectionNew      bool // the connection the guest will use was made after the clone's start
	OldConnectionAlive bool // a connection made before the label is still alive
}

// DecideClone is the one function the harness decides a resume ONTO A CLONE
// with. A nil label is refused before any term is read. Every term is
// evaluated and recorded, whatever the earlier ones said.
func DecideClone(l *Label, o CloneObserved) Decision {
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
	check(TermImage, same(o.ImageRead, o.ImageSHA256, l.ImageSHA256), read(o.ImageRead, o.ImageSHA256), l.ImageSHA256)
	// The record at the clone's name is the one this run's start-from
	// answered, and it is not the label's volume. A label without an id cannot
	// say what "not the label's" is.
	check(TermNewID, o.BirthRead && same(o.RecordRead, o.ID, o.BirthID) && l.ID != "" && o.ID != l.ID, read(o.RecordRead, o.ID), fmt.Sprintf("the id the start-from answered, %s, and not the label's %s", read(o.BirthRead, o.BirthID), l.ID))
	// The clone names the label's volume as its image; the record at the
	// image's name IS that volume, published; and its current root is exactly
	// the label's. A different root name is a cold boot even on equal data.
	check(TermBirth, same(o.BirthRead, o.BirthImageID, l.ID) && same(o.SourceRead, o.SourceID, l.ID) && o.SourcePublished && same(o.SourceRead, o.SourceRoot, l.Root), read(o.BirthRead, "image "+o.BirthImageID)+"; that image: "+read(o.SourceRead, fmt.Sprintf("id %s published=%t root %s", o.SourceID, o.SourcePublished, o.SourceRoot)), fmt.Sprintf("image %s; that image: id %s published=true root %s", l.ID, l.ID, l.Root))
	// A root's name does not carry the volume's size or block size.
	check(TermGeometry, o.BirthRead && l.SizeBytes > 0 && l.BlockSize > 0 && o.SizeBytes == l.SizeBytes && o.BlockSize == l.BlockSize, read(o.BirthRead, fmt.Sprintf("size %d, block size %d", o.SizeBytes, o.BlockSize)), fmt.Sprintf("size %d, block size %d", l.SizeBytes, l.BlockSize))
	// The start-from answered CREATED with the record AS ITS CREATE WROTE IT
	// (detached, the birth generation), and the record now is live exactly
	// one opening on. "One generation after the answer's" is not enough: the
	// answer's generation is the record's when the command read it back, and
	// after a lost create reply and a claim that is 2, with a restart giving 3.
	check(TermFirstOpening, o.BirthRead && o.Created && o.BirthDetached && o.BirthGen == cloneBirthGen && o.RecordRead && o.Live && o.Gen == cloneBirthGen+Step, read(o.BirthRead, fmt.Sprintf("created by this call=%t detached=%t at generation %d", o.Created, o.BirthDetached, o.BirthGen))+"; now "+read(o.RecordRead, fmt.Sprintf("live=%t at generation %d", o.Live, o.Gen)), fmt.Sprintf("created by this call=true detached=true at generation %d; now live=true at generation %d", cloneBirthGen, cloneBirthGen+Step))
	check(TermAttached, o.StatusRead && o.Attached && !o.Fenced && o.FrontierKnown, read(o.StatusRead, fmt.Sprintf("attached=%t fenced=%t frontier known=%t", o.Attached, o.Fenced, o.FrontierKnown)), "attached=true fenced=false frontier known=true")
	// No write taken: nothing local beyond the image's content, which ends at
	// the label's position.
	check(TermPosition, o.StatusRead && o.HeadPosition == l.Position && o.RemotePosition == l.Position, read(o.StatusRead, fmt.Sprintf("head %d, remote %d", o.HeadPosition, o.RemotePosition)), fmt.Sprintf("head %d, remote %d", l.Position, l.Position))
	check(TermConnection, o.HostRead && o.ConnectionNew && !o.OldConnectionAlive, read(o.HostRead, fmt.Sprintf("new=%t, one from before the label alive=%t", o.ConnectionNew, o.OldConnectionAlive)), "new=true, one from before the label alive=false")
	return d
}
