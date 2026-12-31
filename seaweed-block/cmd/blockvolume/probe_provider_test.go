package main

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// A replica that is not ready gives its host a session with the path's metadata
// only where another replica is known to be the primary. A primary that has
// restarted gives none.
func TestOnlyAStandbyGivesASessionWithoutData(t *testing.T) {
	prov, err := durable.NewDurableProvider(durable.ProviderConfig{
		Impl: durable.ImplWALStore, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 64,
	}, scheduleView{"v1"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = prov.Close() }()
	standby := false
	p := &durableProbeProvider{provider: prov, standby: func() bool { return standby }}
	if b, err := p.ProbeBackend(context.Background(), "v1"); b != nil || !errors.Is(err, frontend.ErrNotReady) {
		t.Errorf("a restarted primary: backend %v, error %v; want ErrNotReady", b, err)
	}
	standby = true
	if b, err := p.ProbeBackend(context.Background(), "v1"); b == nil || err != nil {
		t.Errorf("a standby: backend %v, error %v; want a backend", b, err)
	}
}
