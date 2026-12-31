package main

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// durableProbeProvider gives the host of a volume a session with a replica that
// is not its primary, for the metadata of that path. Data commands fail there.
type durableProbeProvider struct {
	provider *durable.DurableProvider
	// standby reports whether another replica is known to be the primary. A
	// primary that has restarted is not ready either, until the master has
	// assigned it again, but its host can have a mounted filesystem on it: a
	// failed command is an I/O error there. When the connection ends instead,
	// the host keeps its commands and connects again.
	standby func() bool
}

var _ interface {
	ProbeBackend(context.Context, string) (frontend.Backend, error)
} = (*durableProbeProvider)(nil)

func (p *durableProbeProvider) ProbeBackend(_ context.Context, volumeID string) (frontend.Backend, error) {
	if p == nil || p.provider == nil {
		return nil, frontend.ErrNotReady
	}
	if !p.standby() {
		return nil, fmt.Errorf("%w: no other replica is known to be the primary", frontend.ErrNotReady)
	}
	if b := p.provider.Backend(volumeID); b != nil {
		return b, nil
	}
	if _, err := p.provider.EnsureStorage(volumeID); err != nil {
		return nil, err
	}
	if b := p.provider.Backend(volumeID); b != nil {
		return b, nil
	}
	return nil, fmt.Errorf("no probe backend for %s after EnsureStorage", volumeID)
}
