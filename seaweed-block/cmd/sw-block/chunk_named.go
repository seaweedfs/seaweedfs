package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// Named volumes (Block 1.2): created and deleted by this command against the
// store. Neither command calls the master, and neither looks at an unnamed
// volume of the same spelling: the two namespaces are never searched for
// each other.

// namedVolumeAnswer is what both commands print about the record at a name.
type namedVolumeAnswer struct {
	Outcome string `json:"outcome"`
	Name    string `json:"name"`
	ID      string `json:"id"`
	State   string `json:"state"`
	// Gen is the record's generation: with ID it is the exact version a
	// start or a delete names (--at <id>,<gen>).
	Gen        uint64   `json:"gen"`
	SizeBytes  uint64   `json:"size_bytes"`
	BlockSize  uint32   `json:"block_size"`
	ChunkBytes uint64   `json:"chunk_bytes"`
	Removed    []string `json:"removed,omitempty"`
	// Matched says what of the delete's --at was checked against the record:
	// "id and generation" when this call wrote the mark; "id only" when it
	// found the record already Deleting or Deleted.
	Matched string `json:"matched,omitempty"`
	// Note says what EXISTS does and does not mean.
	Note string `json:"note,omitempty"`
	// ImageID is the id of the published image the volume was started from.
	ImageID string `json:"image_id,omitempty"`
}

// namedExistsNote is the reader's warning with every EXISTS.
const namedExistsNote = "exists says only that a volume of the same birth is there, not that it is new or unused; a caller that needs its own volume uses a name nobody else uses"

func namedAnswer(outcome, name string, id layout.VolumeID, state string, gen uint64, g layout.Geometry) namedVolumeAnswer {
	if state == "" {
		state = "live"
	}
	return namedVolumeAnswer{Outcome: outcome, Name: name, ID: id.String(), State: state, Gen: gen, SizeBytes: g.SizeBytes, BlockSize: g.BlockSize, ChunkBytes: g.ChunkBytes}
}

// chunkNamedCreate: sw-block ops chunk named-create --name n --size-bytes N
// --chunk-filer host:port creates the named volume n: ONE exclusive create of
// its record. The answer's first word is CREATED (this call's create was
// accepted), EXISTS (a volume of that name and geometry is there: not claimed
// to be this caller's, not claimed empty; exit 0, so a rerun is idempotent)
// or CONFLICT (another birth is there: reported, exit non-zero). A name
// whose volume is being deleted or is deleted is refused. Only CREATED wrote.
// EXISTS says only that the birth is the same, not that the volume is new or
// unused: a caller that needs its own volume uses a name nobody else uses.
func chunkNamedCreate(args []string, stdout, stderr io.Writer) int {
	c := newBCommand("named-create", 30*time.Second, stdout, stderr)
	var name string
	var size uint64
	c.fs.StringVar(&name, "name", "", "the named volume's name; the answer EXISTS says only that a volume of the same birth is there, not that it is new or unused: a caller that needs its own volume uses a name nobody else uses")
	c.fs.Uint64Var(&size, "size-bytes", 0, "volume size in bytes (a multiple of 4096)")
	var geo layout.Geometry
	return c.run(args, true, func() error {
		geo = layout.Geometry{SizeBytes: size, BlockSize: 4096, ChunkBytes: 4 << 20}
		if _, err := layout.NamedRecordEntry(name); err != nil {
			return fmt.Errorf("--name: %w", err)
		}
		if err := geo.Check(); err != nil {
			return fmt.Errorf("--size-bytes: %w", err)
		}
		return nil
	}, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		res, err := cat.CreateNamed(ctx, name, geo)
		switch {
		case errors.Is(err, chunkstore.ErrNamedConflict):
			return nil, fmt.Errorf("CONFLICT: named volume %q exists with size_bytes=%d block_size=%d chunk_bytes=%d (id %s); asked size_bytes=%d; nothing written: %w",
				name, res.Geometry.SizeBytes, res.Geometry.BlockSize, res.Geometry.ChunkBytes, res.Ref.ID, geo.SizeBytes, err)
		case err != nil:
			return nil, err
		}
		out := namedAnswer(string(res.Outcome), name, res.Ref.ID, res.State, res.Gen, res.Geometry)
		if res.Outcome == chunkstore.NamedExists {
			out.Note = namedExistsNote
		}
		return out, nil
	})
}

// chunkNamedDelete: sw-block ops chunk named-delete --name n --at <id>,<gen>
// --chunk-filer host:port deletes the named volume n AT THAT EXACT VERSION,
// as a start names its version: the id is the create's, the generation the
// one the detach (or the create) answered. One write marks that Detached
// record Deleting; only then is everything under its id removed; one write
// makes it Deleted.
//
// THREE SUCCESSES, exit 0, each the Deleted record (id, gen, state) of this
// command's own write or of the record it found, never a later read of the
// name: DELETED (its own mark, its own sweep, its own Deleted write; matched
// by id and generation); FINISHED (it found the volume Deleting: it swept
// and wrote Deleted; matched by id only); ALREADY_DELETED (it found it
// Deleted: nothing written, swept again; matched by id only).
//
// THREE FAILURES. A REFUSAL, final for this command, nothing deleted,
// nothing swept, with what the record shows: no version named, the record
// moved on, is Live, is Published, is another volume, or another write won
// between this command's read and its mark. An UNKNOWN mark: nothing swept
// by this command; repeat with the same --at. A failure PAST THE MARK: it
// says what was swept and what the record shows, never "nothing deleted".
func chunkNamedDelete(args []string, stdout, stderr io.Writer) int {
	c := newBCommand("named-delete", 120*time.Second, stdout, stderr)
	var name, atText string
	c.fs.StringVar(&name, "name", "", "the named volume's name")
	c.fs.StringVar(&atText, "at", "", "the exact version to delete, <id>,<generation>: the id from the create's answer, the generation from the detach's (or the create's)")
	var at layout.At
	return c.run(args, true, func() error {
		if _, err := layout.NamedRecordEntry(name); err != nil {
			return fmt.Errorf("--name: %w", err)
		}
		if atText == "" {
			return nil // refused below, as every refusal: with what the record shows
		}
		var err error
		if at, err = parseNamedAt(atText); err != nil {
			return fmt.Errorf("--at: %w", err)
		}
		return nil
	}, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		ref, _, err := cat.OpenNamed(ctx, name)
		if err != nil {
			return nil, err
		}
		if atText == "" { // no delete by name alone: a refusal, nothing changed
			return nil, namedDeleteFailure(ctx, cat, name, at, 0, fmt.Errorf("%w: target not named: a delete names the exact version, --at <id>,<generation>", chunkstore.ErrNotAdmitted))
		}
		res, err := cat.DeleteNamedVolume(ctx, ref, at)
		if err != nil {
			return nil, namedDeleteFailure(ctx, cat, name, at, len(res.Removed), err)
		}
		// The answer is the Deleted record of this call's own write, or the
		// record it found Deleted: the name is not read again (a reused name
		// would splice this id with another volume's generation and state).
		// The notes name no generation: the only tuple is that record's.
		h := res.Record
		g, _ := h.Birth()
		outcome, matched, note := "DELETED", "id and generation", ""
		switch {
		case res.WroteMark && !res.WroteDeleted:
			note = "the record was already deleted when this call came to write it: another call of the same delete finished it"
		case res.WroteMark:
		case res.WroteDeleted:
			outcome, matched = "FINISHED", "id only"
			note = fmt.Sprintf("the volume was already deleting: the mark was not this call's; swept %d; wrote deleted", len(res.Removed))
		default:
			outcome, matched = "ALREADY_DELETED", "id only"
			note = fmt.Sprintf("the volume was already deleted; nothing written by this call; swept again: %d removed", len(res.Removed))
		}
		out := namedAnswer(outcome, name, h.VolumeID, h.State, h.Gen, g)
		out.Removed, out.Matched, out.Note = res.Removed, matched, note
		return out, nil
	})
}

// namedDeleteFailure keeps a failed delete's three answers apart, and EVERY
// one prints what the record shows now: its id, generation and state (a read
// to print, nothing more).
//
// PAST THE MARK (chunkstore.ErrNamedDeleteUnfinished): something may have
// been swept; it says how much, never "nothing deleted". A refused Deleted
// write there is another call of the SAME delete: nothing else writes on a
// Deleting record. UNKNOWN MARK (layout.ErrWriteUnknown): the mark was sent
// and its answer is unknown; this call swept nothing. Everything else
// happened at or before the mark and is final for this command: nothing
// deleted, nothing swept; a mark that lost its conditional write (a claim or
// another write landed between this command's read and its mark) is such a
// refusal, not an unknown.
func namedDeleteFailure(ctx context.Context, cat *chunkstore.BCatalog, name string, at layout.At, removed int, err error) error {
	shows := "the record cannot be read now"
	if ref, h, rerr := cat.OpenNamed(ctx, name); rerr == nil {
		state := h.State
		if state == layout.StateLive {
			state = "live"
		}
		shows = fmt.Sprintf("the record is at (id %s, generation %d), state %s", ref.ID, h.Gen, state)
	}
	same := fmt.Sprintf("--at %s,%d", at.VolumeID, at.Gen)
	switch {
	case errors.Is(err, chunkstore.ErrNamedDeleteUnfinished) && errors.Is(err, layout.ErrPrecondition):
		return fmt.Errorf("swept %d objects under the id, then this call's deleted write was refused: another call of the same delete changed the record (nothing else writes on a deleting record); %s; a call with the same version (%s) answers what it finds: %w", removed, shows, same, err)
	case errors.Is(err, chunkstore.ErrNamedDeleteUnfinished):
		return fmt.Errorf("the delete of %s is past its mark and did not finish: swept %d objects so far; %s; the same command (%s) finishes it: %w", name, removed, shows, same, err)
	case errors.Is(err, layout.ErrWriteUnknown):
		return fmt.Errorf("the mark's result is unknown: it was sent and no answer came; nothing was swept by this call; %s; repeat only with the same version (%s): %w", shows, same, err)
	case errors.Is(err, layout.ErrPrecondition):
		// %v: this is final for the command, not the store's retryable conflict.
		return fmt.Errorf("%w: refused, nothing deleted, nothing swept: another write landed between this command's read and its mark; %s (%v)", chunkstore.ErrNotAdmitted, shows, err)
	}
	for _, final := range []error{chunkstore.ErrNotAdmitted, layout.ErrNotAtVersion, layout.ErrIdentity, layout.ErrHolderActive, layout.ErrHasDependents} {
		if errors.Is(err, final) {
			return fmt.Errorf("refused, nothing deleted, nothing swept; %s: %w", shows, err)
		}
	}
	return fmt.Errorf("nothing deleted, nothing swept: the delete failed before its mark was sent; %s: %w", shows, err)
}

// chunkNamedPublish: sw-block ops chunk named-publish --name n --at
// <id>,<gen> --chunk-filer host:port publishes the named volume n AT THAT
// EXACT VERSION (the id the create answered, the generation the detach
// answered): one conditional write turns that Detached, idle record into a
// PUBLISHED IMAGE under the same name and id. The master is not called.
//
// ONE SUCCESS, exit 0: PUBLISHED, with the Published record (id, generation,
// state). A rerun of the same command answers the same and writes nothing.
// The image is permanent in 1.2: no holder opens it, nothing cuts, cleans or
// deletes it; volumes are started from it.
//
// A REFUSAL is final for this command, exit non-zero, NOTHING WRITTEN, with
// what the record shows: no version named; another volume's id; the record
// moved or was published by another read; it is Live or a session is open;
// no cut yet; a snapshot has dependents; another write landed between this
// command's read and its write. An UNKNOWN result (the write was sent and no
// answer came) is repeated only with the same version.
func chunkNamedPublish(args []string, stdout, stderr io.Writer) int {
	c := newBCommand("named-publish", 30*time.Second, stdout, stderr)
	var name, atText string
	c.fs.StringVar(&name, "name", "", "the named volume's name")
	c.fs.StringVar(&atText, "at", "", "the exact version to publish, <id>,<generation>: the id from the create's answer, the generation from the detach's")
	var at layout.At
	return c.run(args, true, func() error {
		if _, err := layout.NamedRecordEntry(name); err != nil {
			return fmt.Errorf("--name: %w", err)
		}
		if atText == "" {
			return nil // refused below, as every refusal: with what the record shows
		}
		var err error
		if at, err = parseNamedAt(atText); err != nil {
			return fmt.Errorf("--at: %w", err)
		}
		return nil
	}, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		ref, _, err := cat.OpenNamed(ctx, name)
		if err != nil {
			return nil, err
		}
		h, err := cat.PublishNamed(ctx, ref, at)
		if err != nil {
			return nil, namedPublishFailure(ctx, cat, name, at, err)
		}
		g, _ := h.Birth()
		out := namedAnswer("PUBLISHED", name, h.VolumeID, h.State, h.Gen, g)
		out.Note = "the volume is a published image at this id and generation; it is permanent: this version has no command that changes or deletes it; start volumes from it by its name"
		return out, nil
	})
}

// chunkNamedStartFrom: sw-block ops chunk named-start-from --name n --image
// img --chunk-filer host:port starts the named volume n FROM THE PUBLISHED
// IMAGE img: n has the image's geometry (the command takes none) and reads
// the image's data until it overwrites it. The image is named by its name;
// the answer prints its id (image_id) beside the new volume's own id. The
// image is only read: any number of volumes start from it.
//
// The answer's first word is a create's: CREATED (this call's exclusive
// create of the record was accepted: Detached, generation 1); EXISTS (a
// volume started from the same image is at the name: not claimed to be this
// caller's; exit 0, so a rerun is idempotent); CONFLICT (another birth is at
// the name: reported, exit non-zero). The name is read before anything is
// written: a name that is taken at that read is answered with nothing
// written. If another start takes it between that read and this call's
// create, EXISTS or CONFLICT comes after this call wrote its manifest
// objects. If the reply to this call's create was lost, EXISTS can come from
// its own record. A source that is not a published image is refused and
// nothing is written. The new volume's id is computed from the image's id and
// the name: a start that stopped before its create is run again and goes on
// with the manifest objects it wrote.
func chunkNamedStartFrom(args []string, stdout, stderr io.Writer) int {
	c := newBCommand("named-start-from", 120*time.Second, stdout, stderr)
	c.requireStoreSync = true // its segments and root are a named volume's objects
	var name, image string
	c.fs.StringVar(&name, "name", "", "the new named volume's name; the answer EXISTS says only that a volume started from the same image is there, not that it is new or unused")
	c.fs.StringVar(&image, "image", "", "the NAME of the published image to start from (see named-publish); the answer prints its id")
	return c.run(args, true, func() error {
		if _, err := layout.NamedRecordEntry(name); err != nil {
			return fmt.Errorf("--name: %w", err)
		}
		if _, err := layout.NamedRecordEntry(image); err != nil {
			return fmt.Errorf("--image: %w", err)
		}
		return nil
	}, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		res, err := cat.StartNamedFrom(ctx, name, image)
		switch {
		case errors.Is(err, chunkstore.ErrNamedConflict):
			from := "a plain volume"
			if b := res.Ref.Base(); !b.IsZero() {
				from = "started from the image of id " + b.String()
			}
			return nil, fmt.Errorf("CONFLICT: named volume %q exists with another birth (id %s, %s); asked a start from the image %q; nothing written at the name: %w",
				name, res.Ref.ID, from, image, err)
		case err != nil:
			return nil, err
		}
		out := namedAnswer(string(res.Outcome), name, res.Ref.ID, res.State, res.Gen, res.Geometry)
		out.ImageID = res.Ref.Base().String()
		if res.Outcome == chunkstore.NamedExists {
			out.Note = namedExistsNote
		}
		return out, nil
	})
}

// namedImage is one published image in named-images' answer.
type namedImage struct {
	Name       string `json:"name"`
	ID         string `json:"id"`
	Gen        uint64 `json:"gen"`
	SizeBytes  uint64 `json:"size_bytes"`
	BlockSize  uint32 `json:"block_size"`
	ChunkBytes uint64 `json:"chunk_bytes"`
}

// chunkNamedImages: sw-block ops chunk named-images --chunk-filer host:port
// lists the published images, in name order: each with its id, generation
// and geometry. A read of the records; nothing is written.
func chunkNamedImages(args []string, stdout, stderr io.Writer) int {
	c := newBCommand("named-images", 60*time.Second, stdout, stderr)
	return c.run(args, true, func() error { return nil }, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		imgs, err := cat.ListPublishedImages(ctx)
		if err != nil {
			return nil, err
		}
		out := struct {
			Images []namedImage `json:"images"`
		}{Images: []namedImage{}}
		for _, i := range imgs {
			out.Images = append(out.Images, namedImage{Name: i.Name, ID: i.ID.String(), Gen: i.Gen,
				SizeBytes: i.Geometry.SizeBytes, BlockSize: i.Geometry.BlockSize, ChunkBytes: i.Geometry.ChunkBytes})
		}
		return out, nil
	})
}

// namedPublishFailure says what a failed publish did and what the record
// shows now (a read to print, nothing more). An unknown result is the only
// failure that may have written; every other one wrote nothing.
func namedPublishFailure(ctx context.Context, cat *chunkstore.BCatalog, name string, at layout.At, err error) error {
	shows := "the record cannot be read now"
	if ref, h, rerr := cat.OpenNamed(ctx, name); rerr == nil {
		state := h.State
		if state == layout.StateLive {
			state = "live"
		}
		shows = fmt.Sprintf("the record is at (id %s, generation %d), state %s", ref.ID, h.Gen, state)
	}
	if errors.Is(err, layout.ErrWriteUnknown) {
		return fmt.Errorf("the publish's result is unknown: it was sent and no answer came; %s; repeat only with the same version (--at %s,%d): %w", shows, at.VolumeID, at.Gen, err)
	}
	if errors.Is(err, layout.ErrPrecondition) {
		// %v: final for this command, not the store's retryable conflict.
		return fmt.Errorf("%w: refused, nothing written: another write landed between this command's read and its write; %s (%v)", chunkstore.ErrNamedPublishRefused, shows, err)
	}
	return fmt.Errorf("refused, nothing written; %s: %w", shows, err)
}

// parseNamedAt parses "<id>,<generation>": a named volume's exact version.
func parseNamedAt(s string) (layout.At, error) { return layout.ParseAt(s) }
