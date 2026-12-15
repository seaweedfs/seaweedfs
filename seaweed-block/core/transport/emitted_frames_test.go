package transport

import (
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// EmittedFrames counts frames written on the wire, and only those: an emit
// with no connection writes nothing (dropped or refused, the entry stays in
// the substrate for the next drain) and must not count, so a peer with no
// connection makes no progress; a frame written on a connection counts.
func TestEmittedFramesCountsOnlyWireWrites(t *testing.T) {
	s, err := storage.CreateWALStore(filepath.Join(t.TempDir(), "p.wal"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	e := NewBlockExecutor(s, "127.0.0.1:1")
	t.Cleanup(e.Stop) // joins the shipper's timer before the store closes
	sh := e.WalShipperFor("r2")
	_ = sh.emit(EmitKindLive, 0, 1, make([]byte, 4096)) // no connection: nothing is written
	if n := e.EmittedFrames("r2").Load(); n != 0 {
		t.Fatalf("EmittedFrames = %d after an emit with no connection; want 0 (nothing reached the wire)", n)
	}
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	go func() { _, _ = io.Copy(io.Discard, server) }()
	e.updateWalShipperEmitContext("r2", client, RecoveryLineage{SessionID: 1, Epoch: 1}, EmitProfileSteadyMsgShip)
	if err := sh.emit(EmitKindLive, 0, 1, make([]byte, 4096)); err != nil {
		t.Fatalf("an emit on a connection: %v", err)
	}
	if n := e.EmittedFrames("r2").Load(); n != 1 {
		t.Fatalf("EmittedFrames = %d after one frame written on the wire; want 1", n)
	}
}

// Reading a replica's frame count takes no lock a shipper's work can hold:
// with walShipperMu held (as by a worker waiting behind a slow wire write),
// EmittedFrames still answers at once. The peer queue reads it while it
// holds its own lock, which must never wait on the executor's.
func TestEmittedFramesTakesNoShipperLock(t *testing.T) {
	s, err := storage.CreateWALStore(filepath.Join(t.TempDir(), "p.wal"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	e := NewBlockExecutor(s, "127.0.0.1:1")
	t.Cleanup(e.Stop)
	_ = e.WalShipperFor("r2")
	e.walShipperMu.Lock()
	done := make(chan uint64, 1)
	go func() { done <- e.EmittedFrames("r2").Load() }()
	select {
	case <-done:
		e.walShipperMu.Unlock()
	case <-time.After(100 * time.Millisecond):
		e.walShipperMu.Unlock()
		<-done
		t.Fatal("EmittedFrames waited on walShipperMu")
	}
}
