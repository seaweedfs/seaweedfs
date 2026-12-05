package master

import (
	"bytes"
	"testing"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// GetReplicaStore answers a holder from the master's own creation fact,
// read separately from the id lookup. Driven through the real RPCs: the RF1
// primary's heartbeat attests its store at its line, and from then on the
// replica's store has ended creation (it is the replica's data) whatever the
// volume's first-ready state, so a wiped holder can never be told
// "creating". The record twins: no record on a bound volume (ended, no id),
// a replica still awaited (creating), a replica past the initial set without
// a store (ended, no id), and an invalid recorded id (unreadable: an error,
// never "creating").
func TestGetReplicaStoreAnswersFromTheMastersCreationFact(t *testing.T) {
	h, c, ctx := reviewBindingHost(t)
	reviewLegacyBind(t, h, c, ctx, "vol")
	cli := control.NewLifecycleServiceClient(c)
	ask := func(volume string) (*control.GetReplicaStoreResponse, error) {
		return cli.GetReplicaStore(ctx, &control.GetReplicaStoreRequest{ServerId: "node-a", VolumeId: volume, ReplicaId: "r1"})
	}
	if r, err := ask("nope"); err != nil || r.GetListed() || r.GetCreationEnded() {
		t.Fatalf("an unknown volume: %+v %v", r, err)
	}
	line, ok := h.Publisher().VolumeAuthorityLine("vol")
	if !ok || !line.Assigned {
		t.Fatalf("no line for vol: %+v", line)
	}

	// The RF1 primary attests its store through its heartbeat.
	store := []byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}
	if _, err := control.NewObservationServiceClient(c).ReportHeartbeat(ctx, &control.HeartbeatReport{ReadsLevel: 1, ServerId: "node-a", SentAt: timestamppb.Now(), Reachable: true, Eligible: true,
		Slots:            []*control.HeartbeatSlot{{VolumeId: "vol", ReplicaId: "r1", DataAddr: "127.0.0.1:10000", CtrlAddr: "127.0.0.1:10001"}},
		StoreAttestation: &control.StoreAttestation{VolumeId: "vol", ReplicaId: line.ReplicaID, Epoch: line.Epoch, Stores: []*control.AttestedStore{{ReplicaId: "r1", StoreId: store}}}}); err != nil {
		t.Fatal(err)
	}
	if r, err := ask("vol"); err != nil || !r.GetListed() || !r.GetCreationEnded() || !bytes.Equal(r.GetStoreId(), store) {
		t.Fatalf("after the RF1 primary attested its store: %+v %v, want ended with its store", r, err)
	}

	seed := func(rec *attestedStores) {
		h.attest.mu.Lock()
		defer h.attest.mu.Unlock()
		if rec == nil {
			delete(h.attest.vols, "vol")
			return
		}
		h.attest.vols["vol"] = *rec
	}
	seed(nil)
	if r, err := ask("vol"); err != nil || !r.GetCreationEnded() || len(r.GetStoreId()) != 0 {
		t.Fatalf("a bound volume without a record: %+v %v, want ended with no id", r, err)
	}
	seed(&attestedStores{Stores: map[string]string{}, Initial: []string{"r1"}})
	if r, err := ask("vol"); err != nil || r.GetCreationEnded() {
		t.Fatalf("a replica still awaited: %+v %v, want creating", r, err)
	}
	seed(&attestedStores{Stores: map[string]string{"r2": "00112233445566778899aabbccddeeff"}})
	if r, err := ask("vol"); err != nil || !r.GetCreationEnded() || len(r.GetStoreId()) != 0 {
		t.Fatalf("a replica past the initial set without a store: %+v %v, want ended with no id", r, err)
	}
	for _, bad := range []string{"zz", "00000000000000000000000000000000"} {
		seed(&attestedStores{Stores: map[string]string{"r1": bad}})
		if r, err := ask("vol"); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("an invalid recorded id %q: %+v %v, want FailedPrecondition (an answer, never creating)", bad, r, err)
		}
	}
}
