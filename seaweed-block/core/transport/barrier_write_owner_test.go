package transport

import (
	"fmt"
	"net"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// No other goroutine uses the write mutex in this fixture, so a successful
// TryLock at the wire boundary proves this request bypassed the shipper owner.
type barrierWriteOwnerConn struct {
	net.Conn
	owner *sync.Mutex
}

func TestAnAttestationBarrierDoesNotConsumeUnsentWAL(t *testing.T) {
	_, _, listener := setupPrimaryReplica(t)
	primary := memorywal.NewStore(64, 4096)
	e := NewBlockExecutor(primary, listener.Addr())
	defer e.Stop()
	lineage := shipTestLineage()
	if err := e.registerShipSessionForTest(lineage); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Barrier("r1", lineage, 0); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 4096)
	data[0] = 0x5a
	lsn, err := primary.Write(0, data)
	if err != nil {
		t.Fatal(err)
	}
	// Force the timer's causal drain opportunity before the first Ship
	// installs an emit connection. A barrier must not start such a sender.
	e.walShipperMu.Lock()
	entry := e.walShippers["r1"]
	e.walShipperMu.Unlock()
	if entry != nil {
		entry.shipper.drainOpportunity()
	}
	if err := e.Ship("r1", lineage, 0, lsn, data); err != nil {
		t.Fatal(err)
	}
	ack, err := e.Barrier("r1", lineage, lsn)
	if err != nil {
		t.Fatal(err)
	}
	if ack.AchievedLSN < lsn {
		t.Fatalf("barrier-created sender consumed unsent WAL: replica end %d, wanted %d", ack.AchievedLSN, lsn)
	}
}

func (c *barrierWriteOwnerConn) Write(p []byte) (int, error) {
	if c.owner.TryLock() {
		c.owner.Unlock()
		return 0, fmt.Errorf("barrier request bypassed the shipper write owner")
	}
	return c.Conn.Write(p)
}

func TestBarrierRequestUsesTheShippersWriteOwner(t *testing.T) {
	_, _, listener := setupPrimaryReplica(t)
	e := NewBlockExecutor(storage.NewBlockStore(64, 4096), listener.Addr())
	defer e.Stop()
	lineage := shipTestLineage()
	if err := e.registerShipSessionForTest(lineage); err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", listener.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	e.WalShipperFor("r1")
	owner := e.WalShipperWriteMu("r1")
	guarded := &barrierWriteOwnerConn{Conn: conn, owner: owner}
	if err := e.attachConn(e.sessions[lineage.SessionID], guarded); err != nil {
		t.Fatal(err)
	}
	// This is also the steady shipper's emit connection, as FeedLiveWrite
	// installs it in production. A timer drain can emit outside the peer queue.
	e.updateWalShipperEmitContext("r1", guarded, lineage, EmitProfileSteadyMsgShip)
	if _, err := e.Barrier("r1", lineage, 0); err != nil {
		t.Fatal(err)
	}
}
