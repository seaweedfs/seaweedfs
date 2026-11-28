package chunkstore

import (
	"context"
	"errors"
	"log"
	"path"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

func (s *LayoutStore) observeUnknownHeadWrite(ctx context.Context, gen uint64, h layout.Head, cause layout.HeadWriteCause, started time.Time, err error) {
	if errors.Is(err, ErrPrecondition) || errors.Is(err, ErrExists) || errors.Is(err, ErrNotFound) {
		return // A definite store refusal is not an unknown outcome.
	}
	s.headWrites.recordUnknown(cause)
	log.Printf("layout: HEAD write level=WARN outcome=unknown volume=%q volume_id=%s expected_gen=%d head_write=%s session=%q took_ms=%.3f err=%q",
		path.Base(s.root), h.VolumeID, gen, cause, layout.HeadWriteSession(ctx, gen, h), float64(time.Since(started))/float64(time.Millisecond), err.Error())
}

// Log only acknowledged writes: an error or a lost answer is not proof of a write.
func (s *LayoutStore) logHeadWrite(ctx context.Context, gen uint64, h layout.Head, cause layout.HeadWriteCause, started time.Time) {
	current := ""
	if h.Current != nil {
		current = h.Current.String()
	}
	dependents := 0
	for _, snapshot := range h.Snapshots {
		dependents += len(snapshot.Dependents)
	}
	log.Printf("layout: HEAD write level=INFO volume=%q volume_id=%s gen=%d->%d head_write=%s session=%q epoch=%d holder=%q claim=%q activity=%s state=%s current=%q position=%d snapshots=%d dependents=%d took_ms=%.3f",
		path.Base(s.root), h.VolumeID, gen, gen+1, cause, layout.HeadWriteSession(ctx, gen, h), h.Epoch, h.Holder, h.ClaimID, h.Activity.Kind, h.State, current, h.Position, len(h.Snapshots), dependents, float64(time.Since(started))/float64(time.Millisecond))
}
