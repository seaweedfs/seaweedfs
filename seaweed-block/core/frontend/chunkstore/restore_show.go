package chunkstore

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// NamedRestoreShow is what an operator is shown of a named volume's record
// before a restore (Block 1.2): the record as read by name, and the
// stamp on the entry of the record's current root object.
//
// RootStampNS is INFORMATION AND NOT A MEASUREMENT BY THE STORE: the entry's
// modification time is written by the process that uploaded the root (the
// holder, from its own clock, when it built the entry: before its commit
// named the root). It indicates when the image last changed (a cut that
// changed nothing writes no root) and proves nothing. No decision of the
// show, of the restore or of any later start uses it. 0: not known (the
// record names no root object of its own, or the entry carries no time).
type NamedRestoreShow struct {
	Ref         VolumeRef
	Head        layout.Head
	RootStampNS int64
}

// ShowNamedRestore reads the named volume's record by name and the stamp
// on its current root object's entry. It is a READ: it writes
// nothing, to the record or to any object.
func (c *BCatalog) ShowNamedRestore(ctx context.Context, name string) (NamedRestoreShow, error) {
	ref, h, err := c.OpenNamed(ctx, name)
	if err != nil {
		return NamedRestoreShow{}, err
	}
	out := NamedRestoreShow{Ref: ref, Head: h}
	if h.Current == nil {
		return out, nil
	}
	// The time is information: a root that cannot be read for it leaves the
	// time not known and the record shown.
	if s, serr := c.Store(ref); serr == nil {
		if ns, merr := s.objectModified(ctx, h.Current.Path()); merr == nil {
			out.RootStampNS = ns
		}
	}
	return out, nil
}

// objectModified reads the modification time carried by an object's entry
// (its writer's stamp), in nanoseconds; 0 when the entry is absent or carries no time. A read.
func (s *LayoutStore) objectModified(ctx context.Context, rel string) (int64, error) {
	dir, name, err := s.object(rel)
	if err != nil {
		return 0, err
	}
	e, err := s.f.LookupEntry(ctx, dir, name)
	if errors.Is(err, ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if sec := e.GetAttributes().GetMtime(); sec > 0 && sec <= math.MaxInt64/int64(1e9) {
		return sec * int64(1e9), nil
	}
	return 0, nil
}

// RootStamp is RootStampNS as it is printed: with whose clock it is.
func (s NamedRestoreShow) RootStamp() string {
	const only = "information only: it decides nothing"
	if s.RootStampNS <= 0 {
		return "its stamp is not known (the record names no root object of its own, or its entry carries no time); " + only
	}
	return "stamped " + time.Unix(0, s.RootStampNS).UTC().Format(time.RFC3339) + " by its writer's clock (the holder that uploaded this root stamped its entry before its commit; the store did not set it and it is not proof of when the image last changed; " + only + "; a cut that changed nothing writes no root)"
}
