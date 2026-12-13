package transport

import (
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// FeedLiveWrite answers LiveWriteEmitted only for an entry that reached the
// wire. The resident shipper skips an entry at or below its cursor (and
// drops one while it has no connection) without writing it; a caller that
// logs such an entry as shipped then meets a replica barrier below the entry
// with nothing to explain it.
func TestExecutor_FeedLiveWrite_EmittedOnlyWhenWritten(t *testing.T) {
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
}
