package master

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// roundNode is a node on the hub that answers its rounds with answer(round).
func roundNode(t *testing.T, hub *probeHub, serverID string, answer func(*control.ProbeRound) *control.ProbeAnswer) {
	t.Helper()
	rounds, cancel := hub.subscribe(serverID, "")
	done := make(chan struct{})
	t.Cleanup(func() { cancel(); close(done) })
	go func() {
		for {
			select {
			case <-done:
				return
			case r := <-rounds:
				if a := answer(r); a != nil {
					hub.deliver(a)
				}
			}
		}
	}()
}

// storeOf is the store id a replica's node answers with in these tests.
func storeOf(replicaID string) storage.StoreID {
	return storage.StoreID{'s', byte(len(replicaID)), replicaID[len(replicaID)-1]}
}

// attestedAs is the primary's attestation: each replica on storeOf(replica).
func attestedAs(_, replicaID string) (storage.StoreID, bool) { return storeOf(replicaID), true }

func readyAnswer(server string) func(*control.ProbeRound) *control.ProbeAnswer {
	return func(r *control.ProbeRound) *control.ProbeAnswer {
		id := storeOf(r.ReplicaId)
		return &control.ProbeAnswer{ServerId: server, VolumeId: r.VolumeId, ReplicaId: r.ReplicaId, RoundId: r.RoundId, StoreId: id[:],
			DurableEnd: 9, LastDataEpoch: 2, LastDataFirstLsn: 5, TablePresent: true, TableValid: true, ReplicaReady: true}
	}
}

func TestProbeRound_CountsOnlyThisRoundsAnswersFromTheAskedNode(t *testing.T) {
	hub := newProbeHub()
	servers := map[string]string{"r2": "s2", "r3": "s3"}
	p := &roundEvidenceProvider{hub: hub, serverOf: func(_, r string) string { return servers[r] }, ackProfile: "sync-quorum", wait: 300 * time.Millisecond, attested: attestedAs}

	roundNode(t, hub, "s2", readyAnswer("s2"))
	// s3 answers with an OLD round id (a report from before this decision),
	// and also for r2 from the wrong node: neither may count.
	roundNode(t, hub, "s3", func(r *control.ProbeRound) *control.ProbeAnswer {
		old := readyAnswer("s3")(r)
		old.RoundId = r.RoundId + 1
		r2store := storeOf("r2")
		hub.deliver(&control.ProbeAnswer{ServerId: "s3", VolumeId: r.VolumeId, ReplicaId: "r2", RoundId: r.RoundId, StoreId: r2store[:], DurableEnd: 99, TablePresent: true, TableValid: true, ReplicaReady: true})
		return old
	})

	res, err := p.ProbePromotionCandidates("v1", authority.AuthorityBasis{}, []authority.ReplicaCandidate{{ReplicaID: "r2", ServerID: "s2"}, {ReplicaID: "r3", ServerID: "s3"}})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]PromotionCandidateEvidence{}
	for _, c := range res.Candidates {
		got[c.ReplicaID] = c
	}
	if c := got["r2"]; !c.Ready || c.DurableLSN != 9 || c.LastDataEpoch != 2 || c.LastDataFirstLSN != 5 || c.StoreID != storeOf("r2") {
		t.Fatalf("r2 answered this round from its node: %+v", c)
	}
	if c := got["r3"]; c.Ready || c.DurableLSN != 0 {
		t.Fatalf("r3 answered only with another round's id: counted %+v", c)
	}
}

func TestProbeRound_InvalidTableOrNoAnswerIsNotReady(t *testing.T) {
	hub := newProbeHub()
	p := &roundEvidenceProvider{hub: hub, serverOf: func(_, r string) string { return map[string]string{"r2": "s2", "r3": "s3"}[r] }, wait: 200 * time.Millisecond, attested: attestedAs}
	roundNode(t, hub, "s2", func(r *control.ProbeRound) *control.ProbeAnswer {
		a := readyAnswer("s2")(r)
		a.TableValid = false // a recovery left its table invalid
		return a
	})
	// s3 has no round stream at all.
	res, _ := p.ProbePromotionCandidates("v1", authority.AuthorityBasis{}, []authority.ReplicaCandidate{{ReplicaID: "r2", ServerID: "s2"}, {ReplicaID: "r3", ServerID: "s3"}})
	for _, c := range res.Candidates {
		if c.Ready {
			t.Fatalf("%s is ready: %+v", c.ReplicaID, c)
		}
		if c.ReplicaID == "r2" && !c.TableInvalid {
			t.Fatalf("r2's invalid table is not reported: %+v", c)
		}
	}
}

// A candidate is ready only on the store its primary attested (the store
// counted toward its write ACKs): another store (a replaced disk), no store id,
// or a replica never attested is not.
func TestProbeRound_OnlyTheAttestedStoreIsReady(t *testing.T) {
	servers := map[string]string{"r2": "s2", "r3": "s3", "r4": "s4"}
	for name, c := range map[string]struct {
		attested func(string, string) (storage.StoreID, bool)
		answer   func(*control.ProbeAnswer)
		ready    bool
	}{
		"the attested store":    {attestedAs, func(*control.ProbeAnswer) {}, true},
		"another store":         {attestedAs, func(a *control.ProbeAnswer) { a.StoreId = []byte("another-store-16") }, false},
		"no store id":           {attestedAs, func(a *control.ProbeAnswer) { a.StoreId = nil }, false},
		"never attested":        {func(string, string) (storage.StoreID, bool) { return storage.StoreID{}, false }, func(*control.ProbeAnswer) {}, false},
		"no attestation source": {nil, func(*control.ProbeAnswer) {}, false},
	} {
		t.Run(name, func(t *testing.T) {
			hub := newProbeHub()
			p := &roundEvidenceProvider{hub: hub, serverOf: func(_, r string) string { return servers[r] }, wait: 300 * time.Millisecond, attested: c.attested}
			roundNode(t, hub, "s2", func(r *control.ProbeRound) *control.ProbeAnswer {
				a := readyAnswer("s2")(r)
				c.answer(a)
				return a
			})
			res, err := p.ProbePromotionCandidates("v1", authority.AuthorityBasis{}, []authority.ReplicaCandidate{{ReplicaID: "r2", ServerID: "s2"}})
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Candidates) != 1 || res.Candidates[0].Ready != c.ready {
				t.Fatalf("candidates=%+v; want ready=%t", res.Candidates, c.ready)
			}
		})
	}
}

func TestProbeRound_ALateAnswerAfterTheRoundClosedIsDropped(t *testing.T) {
	hub := newProbeHub()
	r := hub.open(7, "v1")
	hub.ask(7, r, "s2", "r2")
	hub.close(7)
	if hub.deliver(&control.ProbeAnswer{ServerId: "s2", VolumeId: "v1", ReplicaId: "r2", RoundId: 7}) {
		t.Fatal("an answer after its round closed was delivered")
	}
}

// The primary's own report crosses the wire into the gate's evidence: a
// current primary that answers not ready because its assignment at epoch 3
// awaits replica stores is carried as such (and only from this round's
// answer of the asked node).
func TestProbeRound_CarriesThePrimarysAwaitingStoresEpoch(t *testing.T) {
	hub := newProbeHub()
	servers := map[string]string{"r1": "s1", "r2": "s2"}
	p := &roundEvidenceProvider{hub: hub, serverOf: func(_, r string) string { return servers[r] }, ackProfile: "sync-quorum", wait: 300 * time.Millisecond, attested: attestedAs}
	roundNode(t, hub, "s1", func(r *control.ProbeRound) *control.ProbeAnswer {
		a := readyAnswer("s1")(r)
		a.ReplicaReady, a.PrimaryReady, a.AwaitingReplicaStoresEpoch = false, false, 3
		return a
	})
	roundNode(t, hub, "s2", readyAnswer("s2"))
	res, err := p.ProbePromotionCandidates("v1", authority.AuthorityBasis{ReplicaID: "r1", Epoch: 3}, []authority.ReplicaCandidate{{ReplicaID: "r2", ServerID: "s2"}})
	if err != nil {
		t.Fatal(err)
	}
	if !res.CurrentKnown || res.Current.Ready || res.Current.AwaitingReplicaStoresEpoch != 3 {
		t.Fatalf("current %+v known=%t; want not ready, awaiting replica stores at epoch 3", res.Current, res.CurrentKnown)
	}
}

// Many volumes have a replica on one node, each with a process and a round
// stream of its own: a round goes to the process it asks, and the rounds of
// the other volumes do not fill that one's stream. A process of an older
// release names no volume and gets every round of the node.
func TestARoundGoesToTheProcessOfItsVolume(t *testing.T) {
	h := newTestMaster(t, t.TempDir())
	defer closeTestMaster(t, h)
	conn, err := grpc.NewClient(h.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := waits.Deadline(t, t.Context(), 30*time.Second)
	defer cancel()
	stream := func(volumeID string) func() uint64 {
		s, err := control.NewAssignmentServiceClient(conn).SubscribeProbeRounds(ctx, &control.ProbeRoundSubscription{ServerId: "s1", VolumeId: volumeID})
		if err != nil {
			t.Fatal(err)
		}
		return func() uint64 {
			t.Helper()
			r, err := s.Recv()
			if err != nil {
				t.Fatal(err)
			}
			return r.GetRoundId()
		}
	}
	v1, v2, older := stream("v1"), stream("v2"), stream("")
	if err := waits.Poll(ctx, "the three streams", time.Millisecond, func(context.Context) (bool, error) {
		h.probeHub.mu.Lock()
		defer h.probeHub.mu.Unlock()
		return len(h.probeHub.subs["s1"]) == 3, nil
	}); err != nil {
		t.Fatal(err)
	}
	ask := func(round uint64, volumeID string) {
		t.Helper()
		if !h.probeHub.ask(round, h.probeHub.open(round, volumeID), "s1", "r1") {
			t.Fatalf("round %d of %s was sent to no process", round, volumeID)
		}
	}
	for round := uint64(1); round <= 40; round++ {
		ask(round, "v1")
		if a, b := v1(), older(); a != round || b != round {
			t.Fatalf("round %d of v1: its process got round %d, the older one %d", round, a, b)
		}
	}
	ask(100, "v2")
	if got := v2(); got != 100 {
		t.Fatalf("v2's process got round %d, of v1, before its own", got)
	}
}
