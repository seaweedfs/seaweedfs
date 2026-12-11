package authority

import (
	"context"
	"github.com/seaweedfs/seaweed-block/core/frontend"
	hostvolume "github.com/seaweedfs/seaweed-block/core/host/volume"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"reflect"
	"testing"
	"time"
)

// A successful write whose answer was lost is not a new ACK admission.
// Expiring the granted lease must not turn that retry into an exit-75 cycle.
func TestRecordedRevocationAckRetryAfterDeadline(t *testing.T) {
	clock := newTestClock()
	store := &failingStore{}
	p := newLeasePublisher(t, store, time.Second, clock)
	bindAndGrant(t, p, "v", "r")
	ctx := context.Background()
	if err := p.BeginWorkspaceRevocation(ctx, "v", "r", 1); err != nil {
		t.Fatal(err)
	}
	ack := WorkspaceRevokeAck{ReplicaID: "r", Epoch: 1, HeadGen: 7, Holder: "host/r", RemoteLSN: 42}
	head := WorkspaceHead{Gen: 7, Detached: true, Epoch: 1, Holder: "host/r", RemoteLSN: 42}
	if err := p.AckWorkspaceRevocation(ctx, "v", ack, head); err != nil {
		t.Fatal(err)
	}
	recorded := p.WorkspaceState("v")
	writes := len(store.records)
	clock.at(100) // the caller lost the answer and repeats after both deadlines
	if p.WorkspaceLeaseValidity(*recorded.Lease) != 0 {
		t.Fatal("fixture lease still valid")
	}
	if err := p.AckWorkspaceRevocation(ctx, "v", ack, head); err != nil {
		t.Fatalf("recorded ACK retry after deadline: %v", err)
	}
	// Replaying the witness must not persist or renew anything.
	if len(store.records) != writes {
		t.Fatal("retry wrote the authority store")
	}
	if !reflect.DeepEqual(recorded, p.WorkspaceState("v")) {
		t.Fatal("retry changed the recorded state")
	}
	for _, mutate := range []func(*WorkspaceRevokeAck, *WorkspaceHead){
		func(a *WorkspaceRevokeAck, h *WorkspaceHead) { a.ReplicaID = "other" },
		func(a *WorkspaceRevokeAck, h *WorkspaceHead) { a.Epoch++; h.Epoch++ },
		func(a *WorkspaceRevokeAck, h *WorkspaceHead) { a.Holder = "other/r"; h.Holder = a.Holder },
		func(a *WorkspaceRevokeAck, h *WorkspaceHead) { h.RemoteLSN++ },
	} {
		a, h := ack, head
		mutate(&a, &h)
		if err := p.AckWorkspaceRevocation(ctx, "v", a, h); err == nil {
			t.Fatalf("changed stop accepted: %+v %+v", a, h)
		}
	}
	if !reflect.DeepEqual(recorded, p.WorkspaceState("v")) {
		t.Fatal("changed retry modified the recorded state")
	}
}

// This adapter uses the production publisher for both operations; only the
// first committed ACK's answer is lost and the master clock is advanced.
type expiredRecordedAckClient struct {
	p     *Publisher
	clock *testClock
	calls int
}

func (c *expiredRecordedAckClient) RenewWorkspaceLease(ctx context.Context, id *control.WorkspaceIdentity, _ ...grpc.CallOption) (*control.WorkspaceLeaseFact, error) {
	l, e := c.p.RenewWorkspaceLease(ctx, id.VolumeId, id.ReplicaId, id.Epoch)
	if e != nil {
		return nil, e
	}
	return &control.WorkspaceLeaseFact{VolumeId: id.VolumeId, ReplicaId: l.ReplicaID, Epoch: l.Epoch, ValidForNs: int64(c.p.WorkspaceLeaseValidity(l)), Revoking: l.Revoking}, nil
}
func (c *expiredRecordedAckClient) AckWorkspaceRevoked(ctx context.Context, q *control.WorkspaceRevocationAck, _ ...grpc.CallOption) (*control.WorkspaceEmpty, error) {
	c.calls++
	id := q.Identity
	e := c.p.AckWorkspaceRevocation(ctx, id.VolumeId, WorkspaceRevokeAck{ReplicaID: id.ReplicaId, Epoch: id.Epoch, Holder: "host/r", HeadGen: q.HeadGen}, WorkspaceHead{Detached: true, Epoch: id.Epoch, Holder: "host/r", RemoteLSN: 42})
	if e != nil {
		return nil, status.Error(codes.FailedPrecondition, e.Error())
	}
	if c.calls == 1 {
		c.clock.at(100)
		return nil, status.Error(codes.DeadlineExceeded, "injected lost reply after ACK commit")
	}
	return &control.WorkspaceEmpty{}, nil
}

type recordedAckProjection struct{}

func (recordedAckProjection) Projection() frontend.Projection {
	return frontend.Projection{VolumeID: "v", ReplicaID: "r", Epoch: 1, Healthy: true}
}

func TestRecordedAckLostReplyAfterMasterDeadlineDrainsWithoutRetryExit(t *testing.T) {
	clock := newTestClock()
	p := newLeasePublisher(t, &failingStore{}, 30*time.Second, clock)
	bindAndGrant(t, p, "v", "r")
	c := &expiredRecordedAckClient{p: p, clock: clock}
	stops := 0
	g, e := hostvolume.NewWorkspaceLeaseGuard(recordedAckProjection{}, c, &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r", Epoch: 1, ServerId: "host"}, func(context.Context) (uint64, error) { stops++; return 7, nil }, nil)
	if e != nil {
		t.Fatal(e)
	}
	ctx := context.Background()
	if e = g.Refresh(ctx); e != nil {
		t.Fatal(e)
	}
	if e = p.BeginWorkspaceRevocation(ctx, "v", "r", 1); e != nil {
		t.Fatal(e)
	}
	if e = g.Refresh(ctx); e != nil {
		t.Fatalf("drain returned an error that would trigger exit 75: %v", e)
	}
	if c.calls != 2 || stops != 1 {
		t.Fatalf("ACK calls=%d stops=%d; want two calls and one drain", c.calls, stops)
	}
	st := p.WorkspaceState("v")
	if st.Ack == nil || p.WorkspaceLeaseValidity(*st.Lease) != 0 || g.Projection().Healthy {
		t.Fatal("fixture did not end ACKed, expired and stopped")
	}
}

func TestUnrecordedRevocationAckStillRefusesAfterDeadline(t *testing.T) {
	clock := newTestClock()
	store := &failingStore{}
	p := newLeasePublisher(t, store, time.Second, clock)
	bindAndGrant(t, p, "v", "r")
	ctx := context.Background()
	if e := p.BeginWorkspaceRevocation(ctx, "v", "r", 1); e != nil {
		t.Fatal(e)
	}
	writes := len(store.records)
	clock.at(100)
	if e := p.AckWorkspaceRevocation(ctx, "v", WorkspaceRevokeAck{ReplicaID: "r", Epoch: 1, Holder: "host/r", HeadGen: 7}, WorkspaceHead{Detached: true, Epoch: 1, Holder: "host/r", RemoteLSN: 42}); e == nil {
		t.Fatal("expired first ACK admitted")
	}
	if p.WorkspaceState("v").Ack != nil || len(store.records) != writes {
		t.Fatal("expired first ACK wrote state")
	}
}
