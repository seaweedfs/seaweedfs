package chunkstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"path"
	"sort"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// ErrNamedStartSource: a start names a source that is not a published image.
// Final; nothing written.
var ErrNamedStartSource = errors.New("chunkstore: a volume is started only from a published image")

// ErrNamedStartUnconfirmed: an object this start wrote, or found, under its
// id could not be read back as it must be; the record was not created.
var ErrNamedStartUnconfirmed = errors.New("chunkstore: an object of the start is not confirmed; no record created")

// ErrNamedStartID: the id computed for the new volume is no id, or the image's
// own. Final for this name and image; nothing written.
var ErrNamedStartID = errors.New("chunkstore: the id computed for the new volume cannot be used; nothing written: start it under another name")

// namedStartGen is the generation that names the objects a start writes: the
// born record's own generation.
const namedStartGen = 1

// namedStartID is the id of the volume that is started from image as name:
// the first 16 bytes of SHA-256 over three parts, each as its length (8
// bytes, big endian) and its bytes: a fixed text, the image's 16 id bytes,
// the name as given. THE RULE IS FIXED FOR EVER: a program that computes
// another id no longer goes on with the files of an earlier try. Tests
// replace it.
var namedStartID = func(image layout.VolumeID, name string) (id layout.VolumeID) {
	h := sha256.New()
	for _, part := range [][]byte{[]byte("seaweed-block named start v1"), image[:], []byte(name)} {
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(len(part)))
		h.Write(n[:])
		h.Write(part)
	}
	copy(id[:], h.Sum(nil))
	return id
}

// StartNamedFrom starts the named volume name FROM THE PUBLISHED IMAGE image
// Block 1.2: the new volume has the image's geometry and reads the image's
// data until it overwrites it. The image is taken BY NAME and is only read:
// nothing is written to its record or under its id, so any number of volumes
// start from one image.
//
// THE ORDER. (1) The image's record is read: anything but Published is
// refused, nothing written (ErrNamedStartSource). (2) THE TARGET NAME IS
// READ, before anything is written: a record there answers by THE ONE CLASSIFICATION OF A TAKEN NAME (namedRecordAnswer: a
// refusal for a volume being deleted, deleted or published; else EXISTS or
// CONFLICT by births), it is never taken for this call's own create, and
// nothing is sent to the store, so a rerun of a start
// that succeeded writes nothing; a read that fails stops the call; only an
// absent record lets it go on. THE NEW VOLUME'S ID IS COMPUTED from the
// image's id and the name (namedStartID): a start that is tried again has the
// same id and goes on with the files of the try before it; two names have two
// ids. That a computed id is never one that was computed for another pair, or
// drawn for another volume, is a PREMISE; no other record is looked at.
// (3) The image's root and segments are read and checked; this volume's
// segments, then its root, are created under ids/<its id>/, each by the exclusive
// create of an object, their chunk references unchanged (they name chunks
// under the image's id, or under the id of an image the image itself was
// started from). (4) Every object, written now or found there, is read back
// and compared: one that is not there as it must be, or a read that does not
// answer, stops the call with no record created (ErrNamedStartUnconfirmed). (5) The one record write:
// the exclusive create of names/<name>, whose birth carries the image's id
// and geometry and whose image is the root of step 3, at the image's
// position. THE NAME IS DECIDED THERE, with a plain create's answers:
// CREATED; EXISTS for a record of the same birth (the same image and
// geometry); CONFLICT for another birth. CREATED IS SAID ONLY WHEN THE STORE
// ACCEPTED THIS CALL'S CREATE: a record with this very id may be another
// try's, so after a lost reply the answer is EXISTS.
//
// THE LIMIT: a start that wrote its objects and is never tried again leaves
// them under an id no record names; so does one whose name was then taken by
// a volume with another id. A request of a dead try that arrives late can
// bring back files of the volume's first image, at any time: under a volume
// that is there it changes nothing that is read, under a deleted one the same
// delete asked again removes them.
func (c *BCatalog) StartNamedFrom(ctx context.Context, name, image string) (NamedCreateResult, error) {
	entry, err := layout.NamedRecordEntry(name)
	if err != nil {
		return NamedCreateResult{}, err
	}
	if err := c.newRecordSyncs(ctx, entry); err != nil {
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
	// THE TARGET NAME, before anything is written: a record there answers by
	// its own state and birth, whatever its id; it is never this call's own
	// create (nothing was sent).
	switch taken, th, err := c.OpenNamed(ctx, name); {
	case err == nil:
		return namedRecordAnswer(name, img.geo, img.ID, taken, th)
	case !errors.Is(err, layout.ErrHeadAbsent):
		return NamedCreateResult{}, fmt.Errorf("reading the name %q before the start: %w", name, err)
	}
	id := namedStartID(img.ID, name)
	if id.IsZero() || id == img.ID {
		return NamedCreateResult{}, fmt.Errorf("%w (id %s)", ErrNamedStartID, id)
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
			return NamedCreateResult{}, fmt.Errorf("writing %s under the id %s: %w", o.rel, id, err)
		}
		size += uint64(len(o.data))
	}
	for _, o := range objects {
		got, found, err := s.Fetch(ctx, path.Join(c.base, ref.Dir(), o.rel))
		if err != nil {
			return NamedCreateResult{}, fmt.Errorf("%w: %s under the id %s: %w", ErrNamedStartUnconfirmed, o.rel, id, err)
		}
		if !found || !bytes.Equal(got, o.data) {
			return NamedCreateResult{}, fmt.Errorf("%w: %s under the id %s is not there as written", ErrNamedStartUnconfirmed, o.rel, id)
		}
	}
	h, err := layout.NamedBirthOfImage(id, img.geo, img.ID, rn, ih.Position, size)
	if err != nil {
		return NamedCreateResult{}, err
	}
	return c.createNamedRecord(ctx, name, entry, h, ref)
}
