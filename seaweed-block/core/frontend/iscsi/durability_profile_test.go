package iscsi_test

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/core/iolatency"
)

// profiledBackend exposes the durable backend's request profile seam.
type profiledBackend struct {
	frontend.Backend
	requests *iolatency.Requests
}

func (b profiledBackend) BeginDurabilityRequest(ctx context.Context, kind string) (context.Context, *iolatency.Request) {
	return b.requests.Begin(ctx, kind)
}

// iSCSI writes and SYNCHRONIZE CACHE are counted in the frontend request
// profile, as NVMe/TCP and ublk requests are (/status/durable
// WriteProfile.DurabilityLatency.Frontend).
func TestISCSIWritesAndFlushesAreProfiled(t *testing.T) {
	b := profiledBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v"}), requests: &iolatency.Requests{}}
	sh := iscsi.NewSCSIHandler(iscsi.HandlerConfig{Backend: b, VolumeSize: 1 << 20})
	var write [16]byte
	write[0] = iscsi.ScsiWrite10
	write[8] = 1
	for i := 0; i < 3; i++ {
		if r := sh.HandleCommand(context.Background(), write, make([]byte, 512)); r.Status != iscsi.StatusGood {
			t.Fatalf("write: %+v", r)
		}
	}
	if r := sh.HandleCommand(context.Background(), [16]byte{iscsi.ScsiSyncCache10}, nil); r.Status != iscsi.StatusGood {
		t.Fatalf("sync: %+v", r)
	}
	got := b.requests.Snapshot()
	if got.Writes != 3 || got.Flushes != 1 || got.Failed != 0 {
		t.Fatalf("frontend profile after 3 writes and 1 flush: writes %d flushes %d failed %d", got.Writes, got.Flushes, got.Failed)
	}
}
