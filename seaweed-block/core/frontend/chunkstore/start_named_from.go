package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"sort"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// ErrNamedStartSource: a start names a source that is not a published image.
// Final; nothing written.
var ErrNamedStartSource = errors.New("chunkstore: a volume is started only from a published image")

// ErrNamedStartUnconfirmed: an object this start wrote under its new id could
// not be read back; the record was not created.
var ErrNamedStartUnconfirmed = errors.New("chunkstore: an object of the start is not confirmed; no record created")

// ErrNamedIDInUse: the id this start drew for its new volume already has
// objects or a record. Nothing written; run the start again (it draws anew).
var ErrNamedIDInUse = errors.New("chunkstore: the id drawn for the new volume is already in use; nothing written: run the start again")

// namedStartGen is the generation that names the objects a start writes: the
// born record's own generation.
const namedStartGen = 1

// StartNamedFrom starts the named volume name FROM THE PUBLISHED IMAGE image
// Block 1.2: the new volume has the image's geometry and reads the image's
// data until it overwrites it. The image is taken BY NAME and is only read:
// nothing is written to its record or under its id, so any number of volumes
// start from one image.
//
// THE ORDER. (1) The image's record is read: anything but Published is
// refused, nothing written (ErrNamedStartSource). (2) THE TARGET NAME IS
// READ, before anything is written and before an id is drawn: a record there
// answers by THE ONE CLASSIFICATION OF A TAKEN NAME (namedRecordAnswer: a
// refusal for a volume being deleted, deleted or published; else EXISTS or
// CONFLICT by births), it is never taken for this call's own create, and
// nothing is sent to the store, so a rerun of a start
// that succeeded writes nothing; a read that fails stops the call; only an
// absent record lets it go on. THEN A NEW ID IS DRAWN, as a plain create
// draws its own: 16 bytes of the system's random source; that such a draw
// never repeats an id that existed is a PREMISE, not something this code
// reserves. The id drawn is looked at once before the first write
// (namedIDInUse): one that already has objects or a record is refused,
// nothing written. (3) The image's root and segments are read and
// checked; this volume's segments,
// then its root, are created under ids/<new id>/, each by the exclusive
// create of an object, their chunk references unchanged (they name chunks
// under the image's id, or under the id of an image the image itself was
// started from). (4) Every object just written is read back and compared:
// one that is not there, or a read that does not answer, stops the call with
// no record created (ErrNamedStartUnconfirmed). (5) The one record write:
// the exclusive create of names/<name>, whose birth carries the image's id
// and geometry and whose image is the root of step 3, at the image's
// position. THE NAME IS DECIDED THERE, with a plain create's answers:
// CREATED; EXISTS for a record of the same birth (the same image and
// geometry), which is not claimed to be this caller's; CONFLICT for another
// birth. Only CREATED wrote a record.
//
// THE LIMIT: a start that read the name absent and then did not create its
// record (it was interrupted, or another start won the name between its read
// and its create) leaves the segments and root it wrote under an id no
// record names.
func (c *BCatalog) StartNamedFrom(ctx context.Context, name, image string) (NamedCreateResult, error) {
	entry, err := layout.NamedRecordEntry(name)
	if err != nil {
		return NamedCreateResult{}, err
	}
	img, ih, err := c.OpenNamed(ctx, image)
	if err != nil {
		return NamedCreateResult{}, err
	}
	if ih.State != layout.StatePublished {
		state := ih.State
		if state == layout.StateLive {
			state = "live"
		}
		return NamedCreateResult{}, fmt.Errorf("%w: %q is %s: publish it first", ErrNamedStartSource, image, state)
	}
	// THE TARGET NAME, before anything is written and BEFORE AN ID IS DRAWN: a
	// record there answers by its own state and birth, whatever this call
	// would have drawn; it is never this call's own create (nothing was sent).
	switch taken, th, err := c.OpenNamed(ctx, name); {
	case err == nil:
		return namedRecordAnswer(name, img.geo, img.ID, taken, th)
	case !errors.Is(err, layout.ErrHeadAbsent):
		return NamedCreateResult{}, fmt.Errorf("reading the name %q before the start: %w", name, err)
	}
	id, err := newNamedID()
	if err != nil {
		return NamedCreateResult{}, err
	}
	if id == img.ID { // the draw returned the image's own id
		return NamedCreateResult{}, fmt.Errorf("%w (id %s)", ErrNamedIDInUse, id)
	}
	if used, err := c.namedIDInUse(ctx, id); err != nil {
		return NamedCreateResult{}, fmt.Errorf("checking the id drawn for %q: %w", name, err)
	} else if used {
		return NamedCreateResult{}, fmt.Errorf("%w (id %s)", ErrNamedIDInUse, id)
	}
	is, err := c.Store(img)
	if err != nil {
		return NamedCreateResult{}, err
	}
	rd, err := layout.NewNamedReader(path.Join(c.base, layout.NamedObjectsDir), img.ID, is.Fetch)
	if err != nil {
		return NamedCreateResult{}, err
	}
	manifest := map[uint64]layout.Ref{}
	if err := rd.EachRef(ctx, *ih.Current, layout.AllShards, func(i uint64, r layout.Ref) bool {
		manifest[i] = r
		return true
	}); err != nil {
		return NamedCreateResult{}, fmt.Errorf("reading the image %q: %w", image, err)
	}
	root, segs, err := layout.BuildAt(manifest, namedStartGen)
	if err != nil {
		return NamedCreateResult{}, err
	}
	rn, rb, err := layout.NameRootAt(root, namedStartGen)
	if err != nil {
		return NamedCreateResult{}, err
	}
	// The objects, in the order they are written: segments, then the root.
	type object struct {
		rel  string
		data []byte
	}
	objects := make([]object, 0, len(segs)+1)
	for n, b := range segs {
		objects = append(objects, object{n.Path(), b})
	}
	sort.Slice(objects, func(i, j int) bool { return objects[i].rel < objects[j].rel })
	objects = append(objects, object{rn.Path(), rb})

	ref := VolumeRef{Name: name, ID: id, named: true, geo: img.geo, base: img.ID}
	s, err := c.Store(ref)
	if err != nil {
		return NamedCreateResult{}, err
	}
	session := activityName("s-", namedStartGen)
	var size uint64
	for _, o := range objects {
		if err := layout.WriteObjectOnce(ctx, s, o.rel, o.data, session, nil); err != nil {
			return NamedCreateResult{}, fmt.Errorf("writing %s under the new id %s: %w", o.rel, id, err)
		}
		size += uint64(len(o.data))
	}
	for _, o := range objects {
		got, found, err := s.Fetch(ctx, path.Join(c.base, ref.Dir(), o.rel))
		if err != nil {
			return NamedCreateResult{}, fmt.Errorf("%w: %s under the new id %s: %w", ErrNamedStartUnconfirmed, o.rel, id, err)
		}
		if !found || !bytes.Equal(got, o.data) {
			return NamedCreateResult{}, fmt.Errorf("%w: %s under the new id %s is not there as written", ErrNamedStartUnconfirmed, o.rel, id)
		}
	}
	h, err := layout.NamedBirthOfImage(id, img.geo, img.ID, rn, ih.Position, size)
	if err != nil {
		return NamedCreateResult{}, err
	}
	return c.createNamedRecord(ctx, name, entry, h, ref)
}

// namedIDInUse reports whether id already belongs to a volume: something is
// under ids/<id>/, or a record under names/ carries it. A start writes
// objects under its id before a record names it, so it asks this of the id
// it drew before its first write. The id is 16 bytes of the system's random
// source (layout.NewVolumeID), the draw a plain create uses. This is a read,
// not a reservation: a volume that takes the same id after it is not seen.
func (c *BCatalog) namedIDInUse(ctx context.Context, id layout.VolumeID) (bool, error) {
	under, err := c.f.ListEntries(ctx, path.Join(c.base, layout.NamedObjectsDir, id.String()), "", "", 1)
	if err != nil || len(under) > 0 {
		return len(under) > 0, err
	}
	dir, after := path.Join(c.base, layout.NamedRecordDir), ""
	for {
		es, err := c.f.ListEntries(ctx, dir, "", after, 1000)
		if err != nil {
			return false, err
		}
		for _, e := range es {
			if string(e.Extended[layoutVolume]) == id.String() {
				return true, nil
			}
		}
		if len(es) < 1000 {
			return false, nil
		}
		if after, err = nextPageAfter(dir, after, es); err != nil {
			return false, err
		}
	}
}
