package replication

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A sync_quorum refusal and a sync_all barrier refusal, as both of their
// producers return them, classify as not ready (retryable) at the
// frontends, and so does the refusal of a volume that has no peer yet or whose
// replica set is replaced; a permanent storage fault joined to one still
// classifies as permanent.
func TestQuorumRefusalClassifiesRetryable(t *testing.T) {
	ctx := context.Background()
	coord := NewDurabilityCoordinator()
	_, quorumErr := coord.SyncLocalAndReplicas(ctx, DurabilitySyncQuorum, 100, successSync,
		[]*ReplicaPeer{newDeadPeer(t, "r-dead-1", 7, 3), newDeadPeer(t, "r-dead-2", 7, 3)})
	_, barrierErr := coord.SyncLocalAndReplicas(ctx, DurabilitySyncAll, 100, successSync,
		[]*ReplicaPeer{newDeadPeer(t, "r-dead-3", 7, 3)})
	peerErr := errors.New("peer r2 unreachable")
	v := volumeHarness(t, "v")
	v.SetDurabilityMode(DurabilitySyncQuorum)
	v.epochStartLSN, v.nextShipLSN = 1, 2 // the epoch-start entry was written and dispatched
	noPeerErr := v.Sync(ctx, 0)
	v.membershipUpdating = true
	movingSyncErr := v.Sync(ctx, 0)
	movingWriteErr := v.OnLocalWrite(ctx, LocalWrite{LSN: 2, Data: make([]byte, 4096)})
	for _, tc := range []struct {
		name string
		err  error
		kind error
	}{
		{"sync_quorum coordinator", quorumErr, ErrDurabilityQuorumLost},
		{"sync_quorum ack wait", durabilityAckError(ErrDurabilityQuorumLost, "sync target LSN 9", 1, 2, peerErr), ErrDurabilityQuorumLost},
		{"sync_all coordinator", barrierErr, ErrDurabilityBarrierFailed},
		{"sync_all ack wait", durabilityAckError(ErrDurabilityBarrierFailed, "sync target LSN 9", 2, 3, peerErr), ErrDurabilityBarrierFailed},
		{"no peer", noPeerErr, nil},
		{"sync while the replica set is replaced", movingSyncErr, nil},
		{"write while the replica set is replaced", movingWriteErr, nil},
	} {
		name, err := tc.name, tc.err
		if tc.kind != nil && !errors.Is(err, tc.kind) {
			t.Fatalf("%s: got %v, want %v", name, err, tc.kind)
		}
		if got := frontend.ClassifyBackendError(ctx, err); got != frontend.BackendErrorNotReady {
			t.Fatalf("%s: class %d, want not ready (%d): %v", name, got, frontend.BackendErrorNotReady, err)
		}
		if got := frontend.ClassifyBackendError(ctx, errors.Join(err, storage.ErrFsyncFailed)); got != frontend.BackendErrorPermanent {
			t.Fatalf("%s with an fsync fault: class %d, want permanent", name, got)
		}
	}
}
