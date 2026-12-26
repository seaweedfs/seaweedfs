package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strconv"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

var _ layout.NewVolumeStore = (*LayoutStore)(nil)
var _ layout.TargetStore = (*LayoutStore)(nil)

// CreateHead writes the volume's first HEAD (unclaimed) exclusively;
// layout.ErrExists if a HEAD is already there.
func (s *LayoutStore) CreateHead(ctx context.Context, h layout.Head, cause layout.HeadWriteCause) error {
	if cause != layout.CauseCreate {
		return fmt.Errorf("chunkstore: a first HEAD is written as %q, not %q", layout.CauseCreate, cause)
	}
	if h.State != layout.StateLive || h.Holder != "" {
		return errors.New("chunkstore: only an unclaimed live HEAD is created")
	}
	return s.createHead(ctx, h, cause)
}

// CreateDeletedHead writes a deleted HEAD (a tombstone) exclusively;
// layout.ErrExists if a HEAD is already there.
func (s *LayoutStore) CreateDeletedHead(ctx context.Context, h layout.Head, cause layout.HeadWriteCause) error {
	if cause != layout.CauseTombstone {
		return fmt.Errorf("chunkstore: a tombstone HEAD is written as %q, not %q", layout.CauseTombstone, cause)
	}
	if h.State != layout.StateDeleted {
		return errors.New("chunkstore: only a deleted HEAD is created as a tombstone")
	}
	return s.createHead(ctx, h, cause)
}

func (s *LayoutStore) createHead(ctx context.Context, h layout.Head, cause layout.HeadWriteCause) error {
	if s.rec != nil { // neither a first record nor a tombstone: the named create is the one creator
		return fmt.Errorf("%w: a named record is created by the named create only", ErrNamedVolume)
	}
	started := time.Now()
	if h.VolumeID != s.id {
		return layout.ErrIdentity
	}
	raw, err := h.Encode()
	if err != nil {
		return err
	}
	e := layoutEntry(layout.HeadName, raw)
	e.Extended = map[string][]byte{layoutKind: []byte("head"), layoutGen: []byte(strconv.FormatUint(1, 10)), layoutVolume: []byte(s.id.String())}
	err = s.f.CreateEntry(ctx, s.root, e, true)
	if err == nil {
		s.headWrites.record(cause)
		s.logHeadWrite(ctx, 0, h, cause, started)
	} else {
		s.observeUnknownHeadWrite(ctx, 0, h, cause, started, err)
	}
	if errors.Is(err, ErrExists) {
		return layout.ErrExists
	}
	return err
}

// ReadVolumeRecord reads the volume's VOLUME record.
func (s *LayoutStore) ReadVolumeRecord(ctx context.Context) (layout.Volume, bool, error) {
	e, err := s.f.LookupEntry(ctx, s.root, layout.VolumeName)
	if errors.Is(err, ErrNotFound) {
		return layout.Volume{}, false, nil
	}
	if err != nil {
		return layout.Volume{}, false, err
	}
	v, err := layout.DecodeVolume(e.Content)
	if err != nil {
		return layout.Volume{}, false, fmt.Errorf("%w: VOLUME: %v", layout.ErrCorrupt, err)
	}
	if v.ID != s.id {
		return layout.Volume{}, false, layout.ErrIdentity
	}
	return v, true, nil
}

// CreateVolumeRecord writes the VOLUME record exclusively; layout.ErrExists
// if one is already there.
func (s *LayoutStore) CreateVolumeRecord(ctx context.Context, v layout.Volume) error {
	if s.rec != nil { // a named volume has no VOLUME: nothing writes one under its id
		return fmt.Errorf("%w: a named volume has no volume object", ErrNamedVolume)
	}
	if v.ID != s.id {
		return layout.ErrIdentity
	}
	raw, err := v.Encode()
	if err != nil {
		return err
	}
	e := layoutEntry(layout.VolumeName, raw)
	e.Extended = map[string][]byte{layoutKind: []byte("volume"), layoutVolume: []byte(s.id.String())}
	err = s.f.CreateEntry(ctx, s.root, e, true)
	if errors.Is(err, ErrExists) {
		// Classify only the rejected exclusive VOLUME create, before any
		// HEAD write. An ordinary read keeps the full-identity refusal.
		existing, readErr := s.f.LookupEntry(ctx, s.root, layout.VolumeName)
		if readErr != nil {
			return readErr
		}
		got, decodeErr := layout.DecodeVolume(existing.Content)
		if decodeErr != nil {
			return fmt.Errorf("%w: VOLUME: %v", layout.ErrCorrupt, decodeErr)
		}
		if got.ID != v.ID && got.Name == v.Name && layout.VolumeDir(got.Name, got.ID) == path.Base(s.root) {
			return layout.ErrDirectoryCollision
		}
		return layout.ErrExists
	}
	return err
}
