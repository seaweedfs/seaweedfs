package master

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// lineOf subscribes replica on server to vol-rf3. Each call of the result
// receives its next assignment, written as "<primary>@<epoch>/<endpoint
// version> <peer>...", which must be want.
func lineOf(t *testing.T, h *Host, replica, server string) func(want string) {
	t.Helper()
	conn, err := grpc.NewClient(h.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(func() { cancel(); _ = conn.Close() })
	stream, err := control.NewAssignmentServiceClient(conn).SubscribeAssignments(ctx, &control.SubscribeRequest{VolumeId: "vol-rf3", ReplicaId: replica, ServerId: server})
	if err != nil {
		t.Fatal(err)
	}
	return func(want string) {
		t.Helper()
		fact, err := stream.Recv()
		if err != nil {
			t.Fatalf("%s waits for the assignment %q: %v", replica, want, err)
		}
		got := fmt.Sprintf("%s@%d/%d", fact.ReplicaId, fact.Epoch, fact.EndpointVersion)
		for _, p := range fact.Peers {
			got += " " + p.ReplicaId
		}
		if got != want {
			t.Fatalf("%s got the assignment %q, want %q", replica, got, want)
		}
	}
}

// A replica without a fresh heartbeat is left out of the assignment's peers,
// also of the one that it gets itself: it takes that for its exclusion. Once
// it reports, every subscriber gets the same line again with it. Its further
// heartbeats send nothing, nor does one that is too old to count.
func TestAReplicaThatReportsLateIsAddedToTheAssignment(t *testing.T) {
	h := newBootGraceMaster(t, Config{Freshness: authority.FreshnessConfig{FreshnessWindow: 2 * time.Second}}) // no heartbeat is fresh
	defer closeTestMaster(t, h)
	report := func(sentAt time.Time) (sentAgain bool) {
		t.Helper()
		again := h.attest.watch("vol-rf3")
		if err := h.ingestHeartbeatRecordingHealth(authority.HeartbeatMessage{ServerID: "node-c", SentAt: sentAt, Reachable: true, Eligible: true,
			Slots: []authority.HeartbeatSlot{{VolumeID: "vol-rf3", ReplicaID: "r3", DataAddr: "127.0.0.1:19301", CtrlAddr: "127.0.0.1:19302", Reachable: true, Eligible: true}}}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-again:
			return true
		default:
			return false
		}
	}
	primary, late := lineOf(t, h, "r1", "node-a"), lineOf(t, h, "r3", "node-c")
	primary("r1@1/1")
	late("r1@1/1")

	if report(time.Now().Add(-time.Minute)) {
		t.Fatal("a heartbeat that is not fresh sent the assignment again")
	}
	if !report(time.Now()) {
		t.Fatal("r3 reports, and nothing sends the assignment that left it out again")
	}
	if report(time.Now()) {
		t.Fatal("a heartbeat of a replica that the assignment names sent it again")
	}
	primary("r1@1/1 r3")
	late("r1@1/1 r3")
}
