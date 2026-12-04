package master

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/auth"
	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A replicated volume's line primary is answered from its own store record,
// never as "replicated": once its store is recorded, a wiped primary is told
// its store must exist (and refuses), so it never serves an empty store
// while the gate can fail over to a survivor that holds the data. A
// non-primary replica keeps the replicated answer (its peer rebuild). While
// the primary is still among the initial stores it may create.
func TestGetReplicaStoreAnswersAReplicatedPrimaryFromItsOwnStore(t *testing.T) {
	h, err := New(Config{AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(), Listen: "127.0.0.1:0",
		ControllerConfig: authority.TopologyControllerConfig{ExpectedSlotsPerVolume: 3}})
	if err != nil {
		t.Fatal(err)
	}
	h.Start()
	t.Cleanup(func() { closeTestMaster(t, h) })
	line := rf3Primary(t, h)
	ask := func(server, replica string) *control.GetReplicaStoreResponse {
		t.Helper()
		r, err := (&services{host: h}).GetReplicaStore(auth.DevCall(context.Background()),
			&control.GetReplicaStoreRequest{ServerId: server, VolumeId: "vol-rf3", ReplicaId: replica})
		if err != nil {
			t.Fatalf("GetReplicaStore %s: %v", replica, err)
		}
		return r
	}
	if r := ask("node-a", "r1"); !r.GetListed() || r.GetReplicated() || r.GetCreationEnded() {
		t.Fatalf("the primary while its store is awaited: %+v, want listed and creating, not replicated", r)
	}
	s1 := storeID(0x11)
	if err := h.ingestStoreAttestation("node-a", attestation("vol-rf3", "r1", line.Epoch,
		map[string]storage.StoreID{"r1": s1, "r2": storeID(0x22), "r3": storeID(0x33)})); err != nil {
		t.Fatal(err)
	}
	if r := ask("node-a", "r1"); r.GetReplicated() || !r.GetCreationEnded() || !bytes.Equal(r.GetStoreId(), s1[:]) {
		t.Fatalf("the primary with its store recorded: %+v, want ended with %x (must exist), not replicated", r, s1)
	}
	if r := ask("node-b", "r2"); !r.GetListed() || !r.GetReplicated() {
		t.Fatalf("a non-primary replica: %+v, want replicated (its peer rebuild)", r)
	}
}

// INV-WS-SERVE-AFTER-OWN-STORE-001: a new single-replica volume's primary
// serves nothing until the master has recorded its own store. Its slot is
// one of the volume's replica slots, so its first assignment awaits one
// store of one, and only its own attestation ends the wait. A recorded
// store therefore precedes every acknowledged write.
func TestAnRF1PrimaryAwaitsItsOwnStoreBeforeServing(t *testing.T) {
	h, err := New(Config{AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(), Listen: "127.0.0.1:0",
		ControllerConfig: authority.TopologyControllerConfig{ExpectedSlotsPerVolume: 1}})
	if err != nil {
		t.Fatal(err)
	}
	h.Start()
	t.Cleanup(func() { closeTestMaster(t, h) })
	ensureProductVolume(t, h, "vol-rf1", 1)
	if _, err := h.Lifecycle().Placements.ApplyPlan(lifecycle.PlacementPlan{VolumeID: "vol-rf1", DesiredRF: 1,
		Candidates: []lifecycle.PlacementCandidate{{VolumeID: "vol-rf1", ServerID: "node-a", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}}); err != nil {
		t.Fatal(err)
	}
	if err := ingestV11(h, authority.Observation{ServerID: "node-a", ObservedAt: time.Now().UTC(),
		Server: authority.ServerFact{Reachable: true, Eligible: true},
		Slots: []authority.SlotFact{{VolumeID: "vol-rf1", ReplicaID: "r1", DataAddr: "127.0.0.1:19101", CtrlAddr: "127.0.0.1:19102",
			Reachable: true, ReadyForPrimary: true, Eligible: true, EvidenceScore: 10}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatal(err)
	}
	line := waitAuthorityLine(t, h.Publisher(), "vol-rf1")
	fact := func() *control.AssignmentFact {
		return (&services{host: h}).assignmentFact(adapter.AssignmentInfo{VolumeID: "vol-rf1", ReplicaID: line.ReplicaID,
			Epoch: line.Epoch, EndpointVersion: line.EndpointVersion, DataAddr: line.DataAddr, CtrlAddr: line.CtrlAddr})
	}
	if f := fact(); f.GetReplicaStoresAwaited() != 1 || f.GetReplicaStoresInitial() != 1 {
		t.Fatalf("a new RF1 volume's first assignment awaits %d of %d stores; want its own (1 of 1)", f.GetReplicaStoresAwaited(), f.GetReplicaStoresInitial())
	}
	if err := h.ingestStoreAttestation("node-a", attestation("vol-rf1", line.ReplicaID, line.Epoch, map[string]storage.StoreID{line.ReplicaID: storeID(0x44)})); err != nil {
		t.Fatal(err)
	}
	if f := fact(); f.GetReplicaStoresAwaited() != 0 {
		t.Fatalf("after its own attestation the assignment still awaits %d stores; want 0", f.GetReplicaStoresAwaited())
	}
}
