package transport

import (
	"bytes"
	"context"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/recovery"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/logging"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

type skippingSessionSink struct{ *recordingSessionSink }

func (skippingSessionSink) NotifyAppend(uint32, uint64, []byte) (bool, error) { return false, nil }

// A live write that a replica gets from another call, or that waits in the log
// for a recovery, is not logged: the guest makes thousands of them per second.
// --log-level debug logs each.
func TestExecutor_FeedLiveWrite_LogsNoWrite(t *testing.T) {
	var mu sync.Mutex
	var buf bytes.Buffer
	prev, flags := log.Writer(), log.Flags()
	log.SetOutput(lockedWriter{&mu, &buf})
	t.Cleanup(func() {
		_ = logging.Configure("info")
		log.SetOutput(prev)
		log.SetFlags(flags)
	})
	lines := func() int {
		mu.Lock()
		defer mu.Unlock()
		return strings.Count(buf.String(), "live write")
	}

	starting, cut := newRecordingSessionSink(), newRecordingSessionSink()
	release := make(chan struct{})
	starting.startBlocksUntil = release
	cut.notifyErr = ErrSinkBarrierSealed
	for _, c := range []struct {
		name   string
		sink   recovery.WalShipperSink // nil: no recovery session
		steady bool
		want   LiveWriteDisposition
	}{
		{"below the cursor", nil, true, LiveWriteNotEmitted},
		{"degraded", nil, false, LiveWriteRetained},
		{"the session starts", starting, true, LiveWriteRetained},
		{"below the cursor of the session", skippingSessionSink{newRecordingSessionSink()}, true, LiveWriteNotEmitted},
		{"after the cut of the session", cut, true, LiveWriteRetained},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
			t.Cleanup(cancel)
			conn := func() net.Conn {
				client, server := net.Pipe()
				t.Cleanup(func() { _, _ = client.Close(), server.Close() })
				go func() { _, _ = io.Copy(io.Discard, server) }()
				return client
			}
			exec := NewBlockExecutorWithDualLane(storage.NewBlockStore(8, 4096), "127.0.0.1:1", "127.0.0.1:2", recovery.NewPeerShipCoordinator(), "r1")
			t.Cleanup(exec.Stop)
			if c.sink == starting {
				t.Cleanup(func() { close(release) }) // Stop waits for the session's sender
			}
			lineage := shipTestLineage()
			session, err := exec.registerSession(lineage)
			if err != nil {
				t.Fatal(err)
			}
			session.conn = conn()
			exec.AdvanceLiveShipCursor("r1", 5)
			if c.sink != nil {
				if err := exec.dualLane.Bridge.StartRebuildSessionWithSink(ctx, conn(), "r1", 77, 10, 10, c.sink); err != nil {
					t.Fatal(err)
				}
				if err := waits.Poll(ctx, "the session has started, or is at its start", time.Millisecond, func(context.Context) (bool, error) {
					return exec.dualLane.Bridge.HasActiveSession("r1") || c.sink == starting && exec.dualLane.Bridge.HasRegisteredSession("r1"), nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			for _, level := range []string{"info", "debug"} {
				if err := logging.Configure(level); err != nil {
					t.Fatal(err)
				}
				before := lines()
				got, err := exec.FeedLiveWrite("r1", lineage, c.steady, 1, 3, make([]byte, 4096))
				if err != nil || got != c.want {
					t.Fatalf("disposition %v: %v, want %v", got, err, c.want)
				}
				if n := lines() - before; (level == "info") != (n == 0) {
					t.Fatalf("%d lines for a live write at %s", n, level)
				}
			}
		})
	}
}
