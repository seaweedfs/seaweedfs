package durable

import (
	"context"
	"errors"
	"fmt"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// OpenAt opens a named volume on this host at the exact Detached version at:
// the meeting point with a process that has no master loop.
//
// The volume's storage must be open (EnsureStorage). OpenAt recovers the local
// copy, seeds a fresh copy at the record's position read at g, opens by rule 4
// first (this copy's restart) or by the claim of exactly at, binds on an
// accepted reply and only then admits I/O. A refused or unanswered opening
// stops (ErrOpeningStopped); a record not Detached at at is ErrNotAtVersion.
func (p *DurableProvider) OpenAt(ctx context.Context, volumeID string, at layout.At) error {
	p.mu.Lock()
	h := p.volumes[volumeID]
	if h != nil {
		atCopy := at
		h.openAt = &atCopy
	}
	p.mu.Unlock()
	if h == nil {
		return errors.New("durable: OpenAt: the volume's storage is not open")
	}
	if _, err := p.RecoverVolume(ctx, volumeID); err != nil {
		return err
	}
	if err := h.backend.AdmitsIO(); err != nil {
		return fmt.Errorf("durable: OpenAt: the volume did not open: %w", err)
	}
	return nil
}
