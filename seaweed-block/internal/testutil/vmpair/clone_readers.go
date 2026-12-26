package vmpair

import (
	"encoding/json"
	"fmt"
)

// The readers of the clone's observation. As the other readers: each returns
// a WHOLE, decoded value or an error; a missing field is not a zero and not a
// false; an answer about another name says nothing about this one.

// Birth is what the start-from command's OWN answer says about the clone: the
// record as the command read it back after its create.
type Birth struct {
	Created   bool   // the answer's first word was CREATED; false: EXISTS
	Detached  bool   // the answer's state was detached
	ID        string // the new volume's id
	Gen       uint64 // the record's generation as the command read it back
	ImageID   string // the id of the published image the volume was started from
	SizeBytes uint64
	BlockSize uint32
}

// BirthFromStartFrom decodes the answer of
// `sw-block ops chunk named-start-from --name <name> --image <image>`.
//
// The outcome must be CREATED or EXISTS: both are whole answers, and only
// CREATED is this call's own create (the decision refuses the other). The
// answer must be of the name asked for. The id, the state and the image's id
// must be present and not empty; the generation, the size and the block size
// must be PRESENT (a missing number is not zero). The state and the
// generation are read AS THEY ARE: the command reads the record back after
// its create, and what it read may already be a claimed record. An answer
// with no image id is a plain create's, not a start-from's: refused.
func BirthFromStartFrom(answer []byte, name string) (Birth, error) {
	if name == "" {
		return Birth{}, fmt.Errorf("%w: no volume name was asked for", ErrNotRead)
	}
	var a struct {
		Outcome   *string `json:"outcome"`
		Name      *string `json:"name"`
		ID        *string `json:"id"`
		State     *string `json:"state"`
		Gen       *uint64 `json:"gen"`
		SizeBytes *uint64 `json:"size_bytes"`
		BlockSize *uint32 `json:"block_size"`
		ImageID   *string `json:"image_id"`
	}
	// Unmarshal takes ONE value and nothing after it: a trailing byte refuses.
	if err := json.Unmarshal(answer, &a); err != nil {
		return Birth{}, fmt.Errorf("%w: the start-from's answer does not decode: %v", ErrNotRead, err)
	}
	if a.Outcome == nil || (*a.Outcome != "CREATED" && *a.Outcome != "EXISTS") {
		return Birth{}, fmt.Errorf("%w: the start-from's outcome is %s, not CREATED or EXISTS", ErrNotRead, quoted(a.Outcome))
	}
	if a.Name == nil || *a.Name != name {
		return Birth{}, fmt.Errorf("%w: the start-from's answer is of %s, not of %q", ErrNotRead, quoted(a.Name), name)
	}
	for field, p := range map[string]*string{"id": a.ID, "state": a.State, "image_id": a.ImageID} {
		if p == nil || *p == "" {
			return Birth{}, fmt.Errorf("%w: the start-from's answer has no %q", ErrNotRead, field)
		}
	}
	switch {
	case a.Gen == nil:
		return Birth{}, fmt.Errorf("%w: the start-from's answer has no \"gen\"", ErrNotRead)
	case a.SizeBytes == nil:
		return Birth{}, fmt.Errorf("%w: the start-from's answer has no \"size_bytes\"", ErrNotRead)
	case a.BlockSize == nil:
		return Birth{}, fmt.Errorf("%w: the start-from's answer has no \"block_size\"", ErrNotRead)
	}
	return Birth{Created: *a.Outcome == "CREATED", Detached: *a.State == "detached", ID: *a.ID, Gen: *a.Gen, ImageID: *a.ImageID,
		SizeBytes: *a.SizeBytes, BlockSize: *a.BlockSize}, nil
}

// Image is the published record a clone was started from.
type Image struct {
	ID   string
	Root string // its current root
}

// PublishedFromShow decodes the answer of
// `sw-block ops chunk named-restore-show --name <name>` for a PUBLISHED
// record: the image, read by its name. Any other state is refused (a record
// not yet published is no image), as is an answer of another name. The id
// and the root must be present and not empty.
func PublishedFromShow(answer []byte, name string) (Image, error) {
	if name == "" {
		return Image{}, fmt.Errorf("%w: no image name was asked for", ErrNotRead)
	}
	var a struct {
		Outcome *string `json:"outcome"`
		Name    *string `json:"name"`
		ID      *string `json:"id"`
		State   *string `json:"state"`
		Root    *string `json:"root"`
	}
	if err := json.Unmarshal(answer, &a); err != nil {
		return Image{}, fmt.Errorf("%w: the image's show does not decode: %v", ErrNotRead, err)
	}
	if a.Outcome == nil || *a.Outcome != "SHOWN" {
		return Image{}, fmt.Errorf("%w: the image's show has the outcome %s, not SHOWN", ErrNotRead, quoted(a.Outcome))
	}
	if a.Name == nil || *a.Name != name {
		return Image{}, fmt.Errorf("%w: the show is of %s, not of the image %q", ErrNotRead, quoted(a.Name), name)
	}
	if a.State == nil || *a.State != "published" {
		return Image{}, fmt.Errorf("%w: the record at %q is %s, not published", ErrNotRead, name, quoted(a.State))
	}
	for field, p := range map[string]*string{"id": a.ID, "root": a.Root} {
		if p == nil || *p == "" {
			return Image{}, fmt.Errorf("%w: the image's show has no %q", ErrNotRead, field)
		}
	}
	return Image{ID: *a.ID, Root: *a.Root}, nil
}

// LiveRecordOf decodes the same command's answer for the LIVE record at name:
// RecordFromShow, and the answer must be of the name asked for.
func LiveRecordOf(answer []byte, name string) (Record, error) {
	if name == "" {
		return Record{}, fmt.Errorf("%w: no volume name was asked for", ErrNotRead)
	}
	var a struct {
		Name *string `json:"name"`
	}
	if err := json.Unmarshal(answer, &a); err != nil {
		return Record{}, fmt.Errorf("%w: the show's answer does not decode: %v", ErrNotRead, err)
	}
	if a.Name == nil || *a.Name != name {
		return Record{}, fmt.Errorf("%w: the show is of %s, not of %q", ErrNotRead, quoted(a.Name), name)
	}
	return RecordFromShow(answer)
}

// CloneSources is every raw source of the clone's observation, as the
// harness got it, plus the three things the harness observes itself.
type CloneSources struct {
	CloneName string // the clone's name
	ImageName string // the published image's name

	StartFromAnswer []byte // the start-from command's own answer, from the call that made the clone
	ImageShow       []byte // named-restore-show of the image's name
	CloneShow       []byte // named-restore-show of the clone's name, after its first start
	CloneStatus     []byte // GET /status/durable?volume=<the clone's name>

	// The harness's own observations. A flag says the observation was made.
	ImageHashed        bool
	ImageSHA256        string
	HostListed         bool
	ConnectionNew      bool
	OldConnectionAlive bool
}

// ObserveClone reads every source and fills the clone's observation: a
// source's Read flag is set only when its reader returned a whole value, and
// its fields are filled only then. The errors are the refusals, one per
// source that was not read; the decision refuses on its own from the flags.
func ObserveClone(s CloneSources) (CloneObserved, []error) {
	var o CloneObserved
	var errs []error
	if b, err := BirthFromStartFrom(s.StartFromAnswer, s.CloneName); err != nil {
		errs = append(errs, err)
	} else {
		o.BirthRead = true
		o.Created, o.BirthDetached, o.BirthID, o.BirthGen, o.BirthImageID = b.Created, b.Detached, b.ID, b.Gen, b.ImageID
		o.SizeBytes, o.BlockSize = b.SizeBytes, b.BlockSize
	}
	if img, err := PublishedFromShow(s.ImageShow, s.ImageName); err != nil {
		errs = append(errs, err)
	} else {
		// The reader returns a published record or nothing.
		o.SourceRead, o.SourcePublished, o.SourceID, o.SourceRoot = true, true, img.ID, img.Root
	}
	if r, err := LiveRecordOf(s.CloneShow, s.CloneName); err != nil {
		errs = append(errs, err)
	} else {
		// The reader returns a live record or nothing.
		o.RecordRead, o.Live, o.ID, o.Gen = true, true, r.ID, r.Gen
	}
	if st, err := StatusOf(s.CloneStatus, s.CloneName); err != nil {
		errs = append(errs, err)
	} else {
		o.StatusRead = true
		o.Attached, o.Fenced, o.FrontierKnown, o.HeadPosition, o.RemotePosition = st.Attached, st.Fenced, st.FrontierKnown, st.HeadPosition, st.RemotePosition
	}
	if !s.ImageHashed {
		errs = append(errs, fmt.Errorf("%w: the image files were not hashed", ErrNotRead))
	} else {
		o.ImageRead, o.ImageSHA256 = true, s.ImageSHA256
	}
	if !s.HostListed {
		errs = append(errs, fmt.Errorf("%w: the host's initiator devices were not listed", ErrNotRead))
	} else {
		o.HostRead, o.ConnectionNew, o.OldConnectionAlive = true, s.ConnectionNew, s.OldConnectionAlive
	}
	return o, errs
}
