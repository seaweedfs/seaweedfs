package volume

import (
	"context"
	"testing"
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
)

// A holder attached at level 0 adopts the finalized level at its next lease
// renewal, with no restart: the renewal answer carries the cluster's level,
// and the host's level (the one /status FormatLevel and its snapshot and cut
// writes use) rises to it. A later answer at a lower level (an older master)
// never lowers it, and a level this binary does not read is never adopted.
// (Before, the level came only with an assignment fact, which a finalize does
// not send: the holder stayed at 0 until a restart.)
func TestARunningHolderAdoptsTheFinalizedLevelAtItsNextRenewal(t *testing.T) {
	h, _, _ := newStubbedHost(t, "vol1", "rB", &orderingRecorder{})
	view := &AdapterProjectionView{probe: h} // /status reads the level through this bridge
	h.applyFact(selfFact(2))                 // attached while the cluster is at level 0
	if got := view.formatLevel(); got != 0 {
		t.Fatalf("at attach: format level %d, want 0", got)
	}
	masterLevel := uint32(0)
	renew := func(_ context.Context, id *control.WorkspaceIdentity, _ ...grpc.CallOption) (*control.WorkspaceLeaseFact, error) {
		return &control.WorkspaceLeaseFact{VolumeId: id.VolumeId, ReplicaId: id.ReplicaId, Epoch: id.Epoch, ValidForNs: int64(20 * time.Second), FormatLevel: masterLevel}, nil
	}
	g, err := NewWorkspaceLeaseGuard(workspaceTestView{}, funcLeaseClient(renew), &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r", Epoch: 1}, func(context.Context) (uint64, error) { return 7, nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	g.adoptLevel = h.adoptFormatLevel // as the workspace runtime wires it
	refresh := func(step string) {
		t.Helper()
		if err := g.Refresh(context.Background()); err != nil {
			t.Fatalf("%s: renewal: %v", step, err)
		}
	}
	refresh("before the finalize")
	if got := view.formatLevel(); got != 0 {
		t.Fatalf("a renewal at level 0: format level %d, want 0", got)
	}
	masterLevel = 1 // sw-block cluster finalize-format
	refresh("after the finalize")
	if got := view.formatLevel(); got != 1 || h.FormatLevel() != 1 {
		t.Fatalf("the first renewal after the finalize: format level %d (host %d), want 1 with no restart", got, h.FormatLevel())
	}
	masterLevel = 0 // an answer without the level (an older master)
	refresh("an answer at level 0")
	if got := h.FormatLevel(); got != 1 {
		t.Fatalf("a renewal answering level 0 lowered the adopted level to %d", got)
	}
	masterLevel = ReadsFormatLevel + 1 // a level this binary does not read
	refresh("an answer above this binary's level")
	if got := h.FormatLevel(); got != 1 {
		t.Fatalf("adopted level %d, which this binary does not read", got)
	}
}

// The master re-delivers the serving assignment fact, which still carries the
// grant's level 0 after a finalize. Once a renewal adopted level 1, that
// same-epoch fact leaves the level at 1: /status and the level the provider's
// snapshot and cut writes read stay at 1. Racing re-deliveries against the
// renewal never lower it once it is 1. (A fact that stored its level undid the
// adoption about 2 s later, at the next re-delivery.)
func TestAReDeliveredFactDoesNotUndoTheAdoptedLevel(t *testing.T) {
	h, _, _ := newStubbedHost(t, "vol1", "rB", &orderingRecorder{})
	view := &AdapterProjectionView{probe: h}
	h.applyFact(selfFact(2)) // the grant, at level 0
	renew := func(_ context.Context, id *control.WorkspaceIdentity, _ ...grpc.CallOption) (*control.WorkspaceLeaseFact, error) {
		return &control.WorkspaceLeaseFact{VolumeId: id.VolumeId, ReplicaId: id.ReplicaId, Epoch: id.Epoch, ValidForNs: int64(20 * time.Second), FormatLevel: 1}, nil
	}
	g, err := NewWorkspaceLeaseGuard(workspaceTestView{}, funcLeaseClient(renew), &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r", Epoch: 1}, func(context.Context) (uint64, error) { return 7, nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	g.adoptLevel = h.adoptFormatLevel
	if err := g.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := view.formatLevel(); got != 1 {
		t.Fatalf("after the renewal: format level %d, want 1", got)
	}
	h.applyFact(selfFact(2)) // the serving fact re-delivered: same epoch, the grant's level 0
	if got := view.formatLevel(); got != 1 || h.FormatLevel() != 1 {
		t.Fatalf("a re-delivered level-0 fact lowered the adopted level to %d (host %d)", got, h.FormatLevel())
	}

	// The interleaving: re-deliveries race the adoption; once 1, never lower.
	h2, _, _ := newStubbedHost(t, "vol1", "rB", &orderingRecorder{})
	h2.applyFact(selfFact(2))
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				h2.applyFact(selfFact(2))
			}
		}
	}()
	seenOne := false
	for i := 0; i < 2000; i++ {
		if i == 100 {
			h2.adoptFormatLevel(1)
		}
		lvl := h2.FormatLevel()
		if lvl == 1 {
			seenOne = true
		} else if seenOne {
			close(stop)
			<-done
			t.Fatalf("iteration %d: format level fell to %d after it was 1", i, lvl)
		}
	}
	close(stop)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the re-delivery goroutine did not stop")
	}
	if !seenOne || h2.FormatLevel() != 1 {
		t.Fatalf("racing re-deliveries: final level %d (seen 1: %v), want 1", h2.FormatLevel(), seenOne)
	}
}
