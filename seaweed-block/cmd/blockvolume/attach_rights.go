package main

import (
	"errors"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/host/volume"
)

// useAttachRights gives a named volume's target its rights before it starts
// (--attach-rights). The right belongs to the local copy whose claim the
// volume's record names, so it runs after the opening.
func useAttachRights(f flags, target any, dp *durable.DurableProvider, status *volume.StatusServer, faults *diskFaults) error {
	if !f.attachRights {
		return nil
	}
	t, ok := target.(*nvme.Target)
	if !ok || dp == nil || status == nil {
		return errors.New("--attach-rights: this process has no target, local store or status listener for it")
	}
	store, ok := dp.LogicalStorage(f.volumeID).(interface {
		LayoutIdentity() (claimID string, fresh, ok bool)
	})
	if !ok {
		return errors.New("--attach-rights: the local store does not name its copy")
	}
	copyID, fresh, ok := store.LayoutIdentity()
	if !ok || fresh {
		return errors.New("--attach-rights: the local copy is not claimed")
	}
	gate := dp.ServingGate(f.volumeID)
	if faults != nil {
		gate.Fault = &faults.gate
	}
	t.UseRights(gate, f.durableRoot, f.namedOpen.VolumeID.String(), copyID)
	if f.nvmeLogin {
		t.NeedLogin()
	}
	f.note.use(t, dp.LogicalStorage(f.volumeID).NextLSN())
	status.SetVolumeRights(t)
	return nil
}

// leaveRestartNote: from here on a clean end of this process leaves a note. Call it
// when the target listens.
func leaveRestartNote(f flags, target any, dp *durable.DurableProvider) {
	if !f.note.on {
		return
	}
	t, store := target.(*nvme.Target), dp.LogicalStorage(f.volumeID)
	f.hold.OnCleanEnd(func() { f.note.leave(t, store.NextLSN()) })
}
