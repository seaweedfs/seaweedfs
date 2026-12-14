package authority

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRevokingRenewalIsFinalOnlyAfterRecordedAck(t *testing.T) {
	for _, recorded := range []bool{false, true} {
		clock := newTestClock()
		store := &failingStore{}
		p := newLeasePublisher(t, store, time.Second, clock)
		bindAndGrant(t, p, "v", "r")
		ctx := context.Background()
		if e := p.BeginWorkspaceRevocation(ctx, "v", "r", 1); e != nil {
			t.Fatal(e)
		}
		if recorded {
			if e := p.AckWorkspaceRevocation(ctx, "v", WorkspaceRevokeAck{ReplicaID: "r", Epoch: 1, Holder: "host/r", HeadGen: 7}, WorkspaceHead{Detached: true, Epoch: 1, Holder: "host/r", RemoteLSN: 42}); e != nil {
				t.Fatal(e)
			}
		}
		for _, at := range []float64{0, 100} {
			clock.at(at)
			l, e := p.RenewWorkspaceLease(ctx, "v", "r", 1)
			if recorded && !errors.Is(e, ErrWorkspaceRevoked) {
				t.Fatalf("recorded ACK got another revoking grant at %.0f: %+v", at, l)
			}
			if !recorded && (e != nil || !l.Revoking) {
				t.Fatalf("unrecorded revoke changed its retryable drain answer: %+v %v", l, e)
			}
		}
		if recorded {
			disk := &failingStore{records: []DurableRecord{store.records[len(store.records)-1]}}
			again := newLeasePublisher(t, disk, time.Second, clock)
			if _, e := again.RenewWorkspaceLease(ctx, "v", "r", 1); !errors.Is(e, ErrWorkspaceRevoked) {
				t.Fatalf("reloaded ACK was not final: %v", e)
			}
		}
	}
}
