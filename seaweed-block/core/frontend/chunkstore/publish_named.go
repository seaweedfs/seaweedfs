package chunkstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// ErrNamedPublishRefused: the publish names no target it can act on: no
// exact version, or a volume that is not a named one. Final; nothing written.
var ErrNamedPublishRefused = errors.New("chunkstore: the named publish is refused")

// PublishNamed is a named volume's publish as Block 1.2 says: ONE conditional
// write on the exact version at (the record's id and the generation the
// caller read: the detach's answer) turns that Detached, idle record into a
// PUBLISHED IMAGE under the same name and id. The image is the record's
// current image; its snapshots stay in the record and start nothing; the
// remembered holder is cleared. Nothing leaves Published, and every entry
// refuses it from then on (claim, start, cut, clean, retire, delete).
//
// The rule it keeps is the delete's: a command from outside the holder is
// authorised by the caller's exact (id, generation) and never builds a write
// on a newer one. It answers the Published record, at (id, generation + 1).
// A RERUN of the same command over the record it published writes nothing
// and answers the same record: the answer does not say which call's write
// made it (the transition decides both from one read; no caller compares
// generations). Refusals are final and write
// nothing: no exact version or not a named volume (ErrNamedPublishRefused);
// another volume's id (layout.ErrNotAtVersion); the record moved, or was
// published by another read (layout.ErrStalePublish); Live or a session open
// (layout.ErrHolderActive); no cut yet (layout.ErrNothingToPublish); a
// snapshot with dependents (layout.ErrHasDependents); another write between
// this call's read and its write (layout.ErrPrecondition). An unknown result
// (layout.ErrWriteUnknown) is repeated only with the same version.
func (c *BCatalog) PublishNamed(ctx context.Context, v VolumeRef, at layout.At) (layout.Head, error) {
	if !v.named {
		return layout.Head{}, fmt.Errorf("%w: %q is not a named volume: only a named volume is published", ErrNamedPublishRefused, v.Name)
	}
	if at.VolumeID.IsZero() || at.Gen == 0 {
		return layout.Head{}, fmt.Errorf("%w: target not named: a publish names the exact version, <id>,<generation>", ErrNamedPublishRefused)
	}
	if at.VolumeID != v.ID {
		return layout.Head{}, fmt.Errorf("%w: the name %q holds volume %s, the publish names volume %s", layout.ErrNotAtVersion, v.Name, v.ID, at.VolumeID)
	}
	s, err := c.Store(v)
	if err != nil {
		return layout.Head{}, err
	}
	return layout.RunPublish(ctx, s, at.VolumeID, at.Gen)
}
