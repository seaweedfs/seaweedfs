package replication

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A quorum refusal, as both of its producers return it, classifies as not
// ready (retryable) at the frontends; a permanent storage fault joined to
// it still classifies as permanent.
func TestQuorumRefusalClassifiesRetryable(t *testing.T) {
	ctx := context.Background()
	peers := []*ReplicaPeer{newDeadPeer(t, "r-dead-1", 7, 3), newDeadPeer(t, "r-dead-2", 7, 3)}
	_, coordErr := NewDurabilityCoordinator().SyncLocalAndReplicas(ctx, DurabilitySyncQuorum, 100, successSync, peers)
	ackErr := durabilityAckError(ErrDurabilityQuorumLost, "sync target LSN 9", 1, 2, errors.New("peer r2 unreachable"))
	for name, err := range map[string]error{"coordinator": coordErr, "ack wait": ackErr} {
		if !errors.Is(err, ErrDurabilityQuorumLost) {
			t.Fatalf("%s: got %v, want a quorum refusal", name, err)
		}
		if got := frontend.ClassifyBackendError(ctx, err); got != frontend.BackendErrorNotReady {
			t.Fatalf("%s: class %d, want not ready (%d): %v", name, got, frontend.BackendErrorNotReady, err)
		}
		if got := frontend.ClassifyBackendError(ctx, errors.Join(err, storage.ErrFsyncFailed)); got != frontend.BackendErrorPermanent {
			t.Fatalf("%s with an fsync fault: class %d, want permanent", name, got)
		}
	}
}
