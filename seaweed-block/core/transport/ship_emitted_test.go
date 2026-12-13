package transport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// FeedLiveWrite answers LiveWriteEmitted only for an entry that reached the
// wire. The resident shipper skips an entry at or below its cursor (and
// drops one while it has no connection) without writing it; a caller that
// logs such an entry as shipped then meets a replica barrier below the entry
// with nothing to explain it.
func TestExecutor_FeedLiveWrite_EmittedOnlyWhenWritten(t *testing.T) {
	primary := storage.NewBlockStore(8, 4096)
	exec := NewBlockExecutor(primary, "127.0.0.1:1")
	defer exec.Stop()
	exec.WalShipperFor("r1").Stop() // the test drives the shipper
	lineage := shipTestLineage()
	session, err := exec.registerSession(lineage)
	if err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	session.conn = client
	var frames atomic.Int32
	go func() {
		for {
			msgType, _, err := ReadMsg(server)
			if err != nil {
				return
			}
			if msgType == MsgShipEntry {
				frames.Add(1)
			}
		}
	}()
	written := func(want int32) bool {
		deadline := time.Now().Add(2 * time.Second)
		for frames.Load() != want && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		return frames.Load() == want
	}
	data := make([]byte, 4096)

	// Recovery carried the replica through LSN 5; a live entry at 3 is not
	// written again.
	exec.AdvanceLiveShipCursor("r1", 5)
	disposition, err := exec.FeedLiveWrite("r1", lineage, true, 1, 3, data)
	if err != nil {
		t.Fatal(err)
	}
	if disposition == LiveWriteEmitted {
		t.Fatalf("lsn 3 under cursor 5: disposition=LiveWriteEmitted, wire frames=%d", frames.Load())
	}
	if !written(0) {
		t.Fatalf("lsn 3 under cursor 5 reached the wire: frames=%d", frames.Load())
	}

	// The next entry is written and reported so.
	disposition, err = exec.FeedLiveWrite("r1", lineage, true, 1, 6, data)
	if err != nil {
		t.Fatal(err)
	}
	if disposition != LiveWriteEmitted || !written(1) {
		t.Fatalf("lsn 6 after cursor 5: disposition=%v frames=%d, want emitted and one frame", disposition, frames.Load())
	}

	// The skipped entry offered again after a later one was written is
	// still not written by this call.
	disposition, err = exec.FeedLiveWrite("r1", lineage, true, 1, 3, data)
	if err != nil {
		t.Fatal(err)
	}
	if disposition == LiveWriteEmitted || !written(1) {
		t.Fatalf("lsn 3 again after lsn 6: disposition=%v frames=%d, want not emitted and still one frame", disposition, frames.Load())
	}
}

// An entry replaced after the shipper wrote the write (here from the
// post-emit hook, the last step of the write) does not turn the written
// write into a not-emitted one: the answer reads the instance that took it.
func TestExecutor_FeedLiveWrite_EmittedReadsTheInstanceThatTookIt(t *testing.T) {
	primary := storage.NewBlockStore(8, 4096)
	exec := NewBlockExecutor(primary, "127.0.0.1:1")
	lineage := shipTestLineage()
	session, err := exec.registerSession(lineage)
	if err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	session.conn = client
	go func() {
		for {
			if _, _, err := ReadMsg(server); err != nil {
				return
			}
		}
	}()
	exec.WalShipperFor("r1").Stop() // the hook below drops it from the registry
	exec.SetWalShipperPostEmitHook("r1", func(uint64) {
		exec.walShipperMu.Lock()
		exec.walShippers["r1"] = &walShipperEntry{}
		exec.walShipperMu.Unlock()
	})
	disposition, err := exec.FeedLiveWrite("r1", lineage, true, 1, 1, make([]byte, 4096))
	if err != nil {
		t.Fatal(err)
	}
	if disposition != LiveWriteEmitted {
		t.Fatalf("a written write whose entry was replaced after the write: disposition=%v, want LiveWriteEmitted", disposition)
	}
}

// The recovery route answers from the session sink's own call: the
// result travels back from the call that wrote (or skipped) the entry, so
// a duplicate push of the same LSN between a push and its read cannot
// change the first push's answer.
func TestRecoverySink_NotifyAppendWroteIsPerCall(t *testing.T) {
	primary := memorywal.NewStore(8, 64)
	e := NewBlockExecutor(primary, "127.0.0.1:0")
	defer e.Stop()
	const replicaID = "r1"
	data := bytes.Repeat([]byte{0x5a}, 64)
	for lba := uint32(0); lba < 2; lba++ {
		if _, err := primary.Write(lba, data); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := primary.Sync(); err != nil {
		t.Fatal(err)
	}
	sessionConn, sessionPeer := net.Pipe()
	steadyConn, steadyPeer := net.Pipe()
	for _, c := range []net.Conn{sessionConn, sessionPeer, steadyConn, steadyPeer} {
		t.Cleanup(func() { _ = c.Close() })
	}
	for _, c := range []net.Conn{sessionPeer, steadyPeer} {
		go func() { _, _ = io.Copy(io.Discard, c) }()
	}
	e.WalShipperFor(replicaID).Stop() // a timer tick must not send lsn 3 before the push does
	sink := NewRecoverySink(e, replicaID,
		sessionConn, RecoveryLineage{SessionID: 77, Epoch: 1, EndpointVersion: 1, TargetLSN: 2},
		steadyConn, RecoveryLineage{SessionID: 1, Epoch: 1, EndpointVersion: 1, TargetLSN: 1},
	)
	if err := sink.StartSession(0); err != nil {
		t.Fatal(err)
	}
	if err := sink.DrainBacklog(context.Background()); err != nil {
		t.Fatal(err)
	}

	// LSN 2 went out in the drain; offered again, this call writes nothing.
	if wrote, err := sink.NotifyAppend(1, 2, data); err != nil || wrote {
		t.Fatalf("lsn 2 offered again after the drain sent it: wrote=%v err=%v, want false", wrote, err)
	}

	// The next write goes out on this call; a duplicate push of it before
	// the first caller looks does not change the first answer.
	lsn, err := primary.Write(2, data)
	if err != nil {
		t.Fatal(err)
	}
	first, err := sink.NotifyAppend(2, lsn, data)
	if err != nil {
		t.Fatal(err)
	}
	dup, err := sink.NotifyAppend(2, lsn, data)
	if err != nil {
		t.Fatal(err)
	}
	if !first || dup {
		t.Fatalf("lsn %d: first push wrote=%v, duplicate wrote=%v; want true then false", lsn, first, dup)
	}
	sink.EndSession()
}

// A shipper's timer tick that runs before the first live write installs
// the connection must not move the cursor over the entry it could not
// send: the live write that follows would be skipped as already sent,
// and the replica's barrier would stop below it.
func TestExecutor_TickWithoutConnectionDoesNotPassTheEntry(t *testing.T) {
	primary := storage.NewBlockStore(8, 4096)
	exec := NewBlockExecutor(primary, "127.0.0.1:1")
	defer exec.Stop()
	lineage := shipTestLineage()
	session, err := exec.registerSession(lineage)
	if err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	session.conn = client
	var frames atomic.Int32
	go func() {
		for {
			msgType, _, err := ReadMsg(server)
			if err != nil {
				return
			}
			if msgType == MsgShipEntry {
				frames.Add(1)
			}
		}
	}()

	data := make([]byte, 4096)
	lsn, err := primary.Write(1, data)
	if err != nil {
		t.Fatal(err)
	}
	// The tick finds the appended entry before any emit context exists.
	shipper := exec.WalShipperFor("r1")
	shipper.Stop() // the test drives the ticks
	shipper.drainOpportunity()
	if c := shipper.Cursor(); c >= lsn {
		t.Fatalf("tick without a connection moved the cursor to %d over unsent lsn %d", c, lsn)
	}

	disposition, err := exec.FeedLiveWrite("r1", lineage, true, 1, lsn, data)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for frames.Load() != 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if disposition != LiveWriteEmitted || frames.Load() != 1 {
		t.Fatalf("live write after the tick: disposition=%v frames=%d, want emitted and one frame", disposition, frames.Load())
	}
}

// Ticks while the shipper has entries to send and no connection do not
// read the WAL: a scan would send nothing and stop at its first entry.
func TestExecutor_TickWithoutConnectionDoesNotScan(t *testing.T) {
	primary := &observedScanStore{LogicalStorage: storage.NewBlockStore(8, 4096)}
	exec := NewBlockExecutor(primary, "127.0.0.1:1")
	defer exec.Stop()
	if _, err := primary.Write(1, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	shipper := exec.WalShipperFor("r1")
	shipper.Stop() // the test drives the ticks
	before := len(primary.fromLSNs)
	for i := 0; i < 3; i++ {
		shipper.drainOpportunity()
	}
	if n := len(primary.fromLSNs) - before; n != 0 {
		t.Fatalf("%d WAL scans by ticks without a connection, want 0", n)
	}
	if c := shipper.Cursor(); c != 0 {
		t.Fatalf("cursor=%d without a connection, want 0", c)
	}
}

// The double-failover shape on real WAL stores at both ends: the promotion
// seed creates the replica's shipper (cursor at the acknowledged end, no
// connection yet), the primary appends, a timer tick runs before the first
// live write, and the live write follows. The barrier must find the replica
// at the new LSN.
func TestPromotionSeededShipperTickBeforeFirstLiveWriteReachesTheReplica(t *testing.T) {
	dir := t.TempDir()
	primary, err := storage.CreateWALStore(dir+"/primary.wal", 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = primary.Close() })
	replica, err := storage.CreateWALStore(dir+"/replica.wal", 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = replica.Close() })
	listener, err := NewReplicaListener("127.0.0.1:0", replica)
	if err != nil {
		t.Fatal(err)
	}
	listener.Serve()
	t.Cleanup(listener.Stop)

	e := NewBlockExecutor(primary, listener.Addr())
	defer e.Stop()
	lineage := shipTestLineage()
	if err := e.registerShipSessionForTest(lineage); err != nil {
		t.Fatal(err)
	}
	e.WalShipperFor("r1").Stop() // the test drives the tick
	ack, err := e.Barrier("r1", lineage, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Promotion seed: the cursor moves to the replica's acknowledged end.
	e.AdvanceLiveShipCursor("r1", ack.AchievedLSN)

	data := make([]byte, 4096)
	data[0] = 0x5a
	lsn, err := primary.Write(2, data)
	if err != nil {
		t.Fatal(err)
	}
	e.WalShipperFor("r1").drainOpportunity()

	disposition, err := e.FeedLiveWrite("r1", lineage, true, 2, lsn, data)
	if err != nil {
		t.Fatal(err)
	}
	if disposition != LiveWriteEmitted {
		t.Fatalf("live write after the tick: disposition=%v, want emitted", disposition)
	}
	ack, err = e.Barrier("r1", lineage, lsn)
	if err != nil {
		t.Fatal(err)
	}
	if ack.AchievedLSN < lsn {
		t.Fatalf("replica barrier end %d below the live write's lsn %d", ack.AchievedLSN, lsn)
	}
}

// halfWriteConn writes half of its first frame and fails; later writes
// succeed, as a stream that took a partial frame might accept more bytes.
type halfWriteConn struct {
	net.Conn
	mu     sync.Mutex
	failed bool
	closed bool
}

func (c *halfWriteConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.failed {
		c.failed = true
		n := len(p) / 2
		return n, fmt.Errorf("half write: %w", io.ErrShortWrite)
	}
	return len(p), nil
}

func (c *halfWriteConn) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return c.Conn.Close()
}

// A failed write leaves its stream mid-frame: the executor retires that
// connection, nothing more is written on it, and the entry goes out whole
// on the next connection installed.
func TestExecutor_FailedWriteRetiresTheConnection(t *testing.T) {
	primary := storage.NewBlockStore(8, 4096)
	exec := NewBlockExecutor(primary, "127.0.0.1:1")
	defer exec.Stop()
	lineage := shipTestLineage()
	data := make([]byte, 4096)
	lsn, err := primary.Write(1, data)
	if err != nil {
		t.Fatal(err)
	}
	broken, brokenPeer := net.Pipe()
	t.Cleanup(func() { _ = broken.Close(); _ = brokenPeer.Close() })
	go func() { _, _ = io.Copy(io.Discard, brokenPeer) }()
	bad := &halfWriteConn{Conn: broken}

	shipper := exec.WalShipperFor("r1")
	shipper.Stop() // the test drives the ticks
	exec.updateWalShipperEmitContext("r1", bad, lineage, EmitProfileSteadyMsgShip)
	shipper.drainOpportunity() // half a frame, then the error
	shipper.drainOpportunity() // must not write a fresh frame after it
	bad.mu.Lock()
	closed := bad.closed
	bad.mu.Unlock()
	if c := shipper.Cursor(); c != 0 || !closed {
		t.Fatalf("after a failed write: cursor=%d closed=%v, want cursor 0 and the connection retired", c, closed)
	}

	fresh, freshPeer := net.Pipe()
	t.Cleanup(func() { _ = fresh.Close(); _ = freshPeer.Close() })
	got := make(chan uint64, 1)
	go func() {
		msgType, payload, err := ReadMsg(freshPeer)
		if err != nil || msgType != MsgShipEntry {
			got <- 0
			return
		}
		entry, err := DecodeShipEntry(payload)
		if err != nil {
			got <- 0
			return
		}
		got <- entry.LSN
	}()
	exec.updateWalShipperEmitContext("r1", fresh, lineage, EmitProfileSteadyMsgShip)
	shipper.drainOpportunity()
	select {
	case l := <-got:
		if l != lsn {
			t.Fatalf("fresh connection got lsn %d, want %d", l, lsn)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("entry not sent on the fresh connection")
	}
	if c := shipper.Cursor(); c != lsn {
		t.Fatalf("cursor=%d after the fresh send, want %d", c, lsn)
	}
}

// A timer write that fails on a recovery session's connection ends the
// session's drain with that failure: the session never installs another
// connection, so a drain that waited for one would never return.
func TestExecutor_FailedWriteEndsTheRecoveryDrain(t *testing.T) {
	primary := memorywal.NewStore(8, 64)
	e := NewBlockExecutor(primary, "127.0.0.1:0")
	defer e.Stop()
	const replicaID = "r1"
	data := bytes.Repeat([]byte{0x5a}, 64)
	for lba := uint32(0); lba < 2; lba++ {
		if _, err := primary.Write(lba, data); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := primary.Sync(); err != nil {
		t.Fatal(err)
	}
	broken, brokenPeer := net.Pipe()
	steadyConn, steadyPeer := net.Pipe()
	for _, c := range []net.Conn{broken, brokenPeer, steadyConn, steadyPeer} {
		t.Cleanup(func() { _ = c.Close() })
	}
	for _, c := range []net.Conn{brokenPeer, steadyPeer} {
		go func() { _, _ = io.Copy(io.Discard, c) }()
	}
	shipper := e.WalShipperFor(replicaID)
	shipper.Stop() // the test drives the tick
	sink := NewRecoverySink(e, replicaID,
		&halfWriteConn{Conn: broken}, RecoveryLineage{SessionID: 77, Epoch: 1, EndpointVersion: 1, TargetLSN: 2},
		steadyConn, RecoveryLineage{SessionID: 1, Epoch: 1, EndpointVersion: 1, TargetLSN: 1},
	)
	if err := sink.StartSession(0); err != nil {
		t.Fatal(err)
	}
	defer sink.EndSession()
	shipper.drainOpportunity() // half a frame on the session connection, then the error

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := sink.DrainBacklog(ctx)
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain after a failed write on the session connection: err=%v, want that write's failure", err)
	}
	if c := shipper.Cursor(); c != 0 {
		t.Fatalf("cursor=%d after the failed write, want 0", c)
	}
}

// After a timer write fails on a recovery session's connection, a live
// push above the unsent entry returns that write's failure, and timer ticks
// still do not read the WAL.
func TestExecutor_FailedWriteFailsTheNextLivePush(t *testing.T) {
	primary := &observedScanStore{LogicalStorage: memorywal.NewStore(8, 64)}
	e := NewBlockExecutor(primary, "127.0.0.1:0")
	defer e.Stop()
	const replicaID = "r1"
	data := bytes.Repeat([]byte{0x5a}, 64)
	if _, err := primary.Write(0, data); err != nil {
		t.Fatal(err)
	}
	if _, err := primary.Sync(); err != nil {
		t.Fatal(err)
	}
	broken, brokenPeer := net.Pipe()
	steadyConn, steadyPeer := net.Pipe()
	for _, c := range []net.Conn{broken, brokenPeer, steadyConn, steadyPeer} {
		t.Cleanup(func() { _ = c.Close() })
	}
	for _, c := range []net.Conn{brokenPeer, steadyPeer} {
		go func() { _, _ = io.Copy(io.Discard, c) }()
	}
	shipper := e.WalShipperFor(replicaID)
	shipper.Stop() // the test drives the ticks
	sink := NewRecoverySink(e, replicaID,
		&halfWriteConn{Conn: broken}, RecoveryLineage{SessionID: 77, Epoch: 1, EndpointVersion: 1, TargetLSN: 1},
		steadyConn, RecoveryLineage{SessionID: 1, Epoch: 1, EndpointVersion: 1, TargetLSN: 1},
	)
	if err := sink.StartSession(0); err != nil {
		t.Fatal(err)
	}
	defer sink.EndSession()
	shipper.drainOpportunity() // half a frame on the session connection, then the error

	before := len(primary.fromLSNs)
	for i := 0; i < 3; i++ {
		shipper.drainOpportunity()
	}
	if n := len(primary.fromLSNs) - before; n != 0 {
		t.Fatalf("%d WAL scans by ticks after the connection was retired, want 0", n)
	}

	lsn, err := primary.Write(1, data)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := primary.Sync(); err != nil {
		t.Fatal(err)
	}
	wrote, err := sink.NotifyAppend(1, lsn, data)
	if wrote || !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("live push after a failed write on the session connection: wrote=%v err=%v, want that write's failure", wrote, err)
	}
	if c := shipper.Cursor(); c != 0 {
		t.Fatalf("cursor=%d after the failed write, want 0", c)
	}
}
