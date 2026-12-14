package transport

import (
	"io"
	"net"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// EmittedFrames counts frames written on the wire, and only those: an emit
// with no connection is dropped (it returns nil, the entry stays in the
// substrate for the next drain) and must not count, so a peer with no
// connection makes no progress; a frame written on a connection counts.
func TestEmittedFramesCountsOnlyWireWrites(t *testing.T) {
	s, err := storage.CreateWALStore(filepath.Join(t.TempDir(), "p.wal"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	e := NewBlockExecutor(s, "127.0.0.1:1")
	sh := e.WalShipperFor("r2")
	if err := sh.emit(EmitKindLive, 0, 1, make([]byte, 4096)); err != nil {
		t.Fatalf("an emit with no connection: %v; want it dropped (nil)", err)
	}
	if n := e.EmittedFrames("r2"); n != 0 {
		t.Fatalf("EmittedFrames = %d after an emit with no connection; want 0 (nothing reached the wire)", n)
	}
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	go func() { _, _ = io.Copy(io.Discard, server) }()
	e.updateWalShipperEmitContext("r2", client, RecoveryLineage{SessionID: 1, Epoch: 1}, EmitProfileSteadyMsgShip)
	if err := sh.emit(EmitKindLive, 0, 1, make([]byte, 4096)); err != nil {
		t.Fatalf("an emit on a connection: %v", err)
	}
	if n := e.EmittedFrames("r2"); n != 1 {
		t.Fatalf("EmittedFrames = %d after one frame written on the wire; want 1", n)
	}
}
