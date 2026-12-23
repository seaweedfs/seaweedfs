package durable_test

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// Block 1.2, red first ("then I/O. Stop if anything on that
// path needs the directory"): after a same-disk restart with the master down, the
// holder serves on the record's authority, so a lapsed master lease must not withhold the guest's write or flush.
// Today leaseRunsAtCompletion refuses every completion once the lease lapsed (storage_adapter.go:875-885) - this
// test is expected to FAIL until step 1 is implemented.
// Stated limit: the healthy projection stands in for "the record names this host"; the record-authority view itself
// is not written (no new type before the Block12 model defines it).

// leaseLapsedView: the master is down, so the lease lapsed; the projection (standing in for the record) still
// names this host, healthy.
type leaseLapsedView struct{ *stubView }

func (leaseLapsedView) LeaseLapsed() bool { return true }

// A named volume's view has no lease (its record binds it): a write and a
// flush are served with the master down. A volume without a name keeps the
// public line's stop: once its lease has lapsed, a write or a flush that took
// effect is not acknowledged (the effect is uncertain to the guest).
func TestBlock12Step1_RestartedHolderServesWithTheMasterDown(t *testing.T) {
	for _, f := range logicalStorageFactories() {
		f := f
		for _, c := range []struct {
			kind  string
			serve bool
		}{
			{"named (record-bound, no lease)", true},
			{"without a name, lease lapsed", false},
		} {
			c := c
			t.Run(f.name+"/"+c.kind, func(t *testing.T) {
				s := f.make(t, 16, 4096)
				id := frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1}
				var view frontend.ProjectionView = newStubView(healthyProj(id))
				if !c.serve {
					view = leaseLapsedView{newStubView(healthyProj(id))}
				}
				b := durable.NewStorageBackend(s, view, id)
				b.SetOperational(true, "test")
				payload := make([]byte, 4096)
				payload[0] = 0x5a
				_, werr := b.Write(context.Background(), 0, payload)
				serr := b.Sync(context.Background())
				if c.serve && (werr != nil || serr != nil) {
					t.Fatalf("write %v, flush %v; want both served", werr, serr)
				}
				if !c.serve && (!errors.Is(werr, frontend.ErrStalePrimary) || !errors.Is(serr, frontend.ErrStalePrimary)) {
					t.Fatalf("write %v, flush %v after the lease lapsed; want both refused as a stale primary", werr, serr)
				}
			})
		}
	}
}
