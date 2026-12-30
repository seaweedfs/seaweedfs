package recovery

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// closingFloor runs one rebuild over real frames and returns what the recycle
// gate reads while the host handles the close, and after it returned. handle
// runs in the close callback.
func closingFloor(t *testing.T, fail bool, handle func(*PeerShipCoordinator, uint64)) (during, after uint64, heldDuring, heldAfter bool, achieved uint64) {
	t.Helper()
	const blockSize = 4096
	primary, replica := storage.NewBlockStore(8, blockSize), storage.NewBlockStore(8, blockSize)
	for lba := uint32(0); lba < 3; lba++ {
		if _, err := primary.Write(lba, formulaPayload(lba, 0xD0, blockSize)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := primary.Sync(); err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	if fail {
		_ = server.Close()
	} else {
		go func() { _, _ = NewReplicaBridge(replica).Serve(context.Background(), server) }()
	}

	coord := NewPeerShipCoordinator()
	closed := make(chan error, 1)
	bridge := NewPrimaryBridge(primary, coord, nil, func(_ ReplicaID, _, got uint64, err error) {
		achieved = got
		during, heldDuring = coord.MinPinAcrossActiveSessions()
		if phase := coord.Phase("r1"); phase != PhaseIdle {
			t.Errorf("phase %s while the close is handled; want idle (the next session may start)", phase)
		}
		if handle != nil {
			handle(coord, got)
		}
		closed <- err
	})
	_, _, head := primary.Boundaries()
	if err := bridge.StartRebuildSession(context.Background(), client, "r1", 7, 0, head); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-closed:
		if (err != nil) != fail {
			t.Fatalf("the session closed with %v; want a failure: %v", err, fail)
		}
	case <-time.After(5 * time.Second):
		t.Fatal(errors.New("the session did not close in 5s"))
	}
	bridge.StopAndWait()
	after, heldAfter = coord.MinPinAcrossActiveSessions()
	return during, after, heldDuring, heldAfter, achieved
}

// A completed session proved the replica through its cut. The host still has
// to hand the replica what the guest wrote after it, from the log: the recycle
// floor stays at the cut until the host has handled the close.
func TestACompletedSessionHoldsTheLogUntilItsCloseIsHandled(t *testing.T) {
	during, _, heldDuring, heldAfter, achieved := closingFloor(t, false, nil)
	if !heldDuring || during != achieved || achieved != 3 {
		t.Fatalf("floor %d (held %v) while the close is handled; want the replica's end %d", during, heldDuring, achieved)
	}
	if heldAfter {
		t.Fatal("the floor is still held after the close was handled")
	}
}

// A failed session proved nothing: the next recovery starts from the replica's
// own end.
func TestAFailedSessionHoldsNoLog(t *testing.T) {
	if _, _, heldDuring, heldAfter, _ := closingFloor(t, true, nil); heldDuring || heldAfter {
		t.Fatalf("a failed session holds the log (during its close %v, after %v)", heldDuring, heldAfter)
	}
}

// The next session of the replica may start while the last one's close is
// handled. Its floor is its own.
func TestTheNextSessionsFloorOutlivesTheLastClose(t *testing.T) {
	_, after, _, heldAfter, _ := closingFloor(t, false, func(c *PeerShipCoordinator, achieved uint64) {
		if err := c.StartSession("r1", 8, 1, achieved); err != nil {
			t.Errorf("StartSession while the last close is handled: %v", err)
		}
		if floor, held := c.MinPinAcrossActiveSessions(); !held || floor != 1 {
			t.Errorf("floor %d (held %v) with both; want the lower, 1", floor, held)
		}
	})
	if !heldAfter || after != 1 {
		t.Fatalf("floor %d (held %v) after the last close; want the next session's 1", after, heldAfter)
	}
}
