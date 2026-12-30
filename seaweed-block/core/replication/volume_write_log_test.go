package replication

import (
	"bytes"
	"context"
	"log"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/logging"
)

type writeLogBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (w *writeLogBuffer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}

func (w *writeLogBuffer) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.String()
}

// Issue #204: at RF=1 every local write logged one INFO line on the write
// path ("replication: OnLocalWrite volume=... lba=... lsn=... peers=0"). Under
// sustained writes that filled the volume's log (162 MB in 13 minutes) and
// buried the useful lines. Per-write detail belongs in the counters (Stats),
// not the log.
func TestReplicationVolume_LocalWritesDoNotLogPerWrite(t *testing.T) {
	buf := &writeLogBuffer{}
	prev, flags := log.Writer(), log.Flags()
	log.SetOutput(buf)
	t.Cleanup(func() { log.SetOutput(prev); log.SetFlags(flags) })

	store := storage.NewBlockStore(8, 4096)
	v := NewReplicationVolume("rf1", store)
	t.Cleanup(func() { _ = v.Close() })

	const writes = 100
	data := make([]byte, 4096)
	for i := 0; i < writes; i++ {
		lsn, err := store.Write(uint32(i%8), data)
		if err != nil {
			t.Fatal(err)
		}
		if err := v.OnLocalWrite(context.Background(), LocalWrite{LBA: uint32(i % 8), LSN: lsn, Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	if n := strings.Count(buf.String(), "OnLocalWrite"); n != 0 {
		t.Fatalf("%d local writes produced %d per-write log lines; first: %q", writes, n, firstLine(buf.String()))
	}
	if got := v.Stats().WriteOps; got != writes {
		t.Fatalf("Stats().WriteOps = %d, want %d (the counters keep per-write evidence)", got, writes)
	}
}

// The same with a replica: a write or a sync that it acknowledges logs nothing,
// and neither does each write that a degraded one misses. A sync that it fails
// is logged, and --log-level debug logs each of them.
func TestReplicationVolume_ReplicatedWritesAndSyncsDoNotLogEach(t *testing.T) {
	buf := &writeLogBuffer{}
	prev, flags := log.Writer(), log.Flags()
	log.SetOutput(buf)
	t.Cleanup(func() {
		_ = logging.Configure("info")
		log.SetOutput(prev)
		log.SetFlags(flags)
	})
	_, _, listener := setupPeerWithRealReplica(t)
	store := storage.NewBlockStore(64, 4096)
	v := NewReplicationVolume("rf2", store)
	t.Cleanup(func() { _ = v.Close() })
	if err := v.UpdateReplicaSet(1, []ReplicaTarget{targetFor("r1", listener.Addr(), 1, 1)}); err != nil {
		t.Fatal(err)
	}

	const writes = 20
	logged := func(level string) string {
		t.Helper()
		if err := logging.Configure(level); err != nil {
			t.Fatal(err)
		}
		before := len(buf.String())
		var last uint64
		for i := range writes {
			lsn, err := store.Write(uint32(i%8), make([]byte, 4096))
			if err != nil {
				t.Fatal(err)
			}
			if err := v.OnLocalWrite(context.Background(), LocalWrite{LBA: uint32(i % 8), LSN: lsn, Data: make([]byte, 4096)}); err != nil {
				t.Fatal(err)
			}
			last = lsn
		}
		if err := v.Sync(context.Background(), last); err != nil {
			t.Fatal(err)
		}
		// The replica runs in this process too; only the primary's lines count.
		var own strings.Builder
		for _, line := range strings.SplitAfter(buf.String()[before:], "\n") {
			if !strings.Contains(line, " replica: ") {
				own.WriteString(line)
			}
		}
		return own.String()
	}
	logged("info") // the first ones connect
	for _, state := range []string{"healthy", "degraded"} {
		if state == "degraded" {
			v.mu.Lock()
			peer := v.peers["r1"]
			v.mu.Unlock()
			peer.Invalidate("test")
		}
		if got := logged("info"); got != "" {
			t.Fatalf("%s: %d writes and a sync logged %d lines; first: %q", state, writes, strings.Count(got, "\n"), firstLine(got))
		}
		got := logged("debug")
		if n := strings.Count(got, "replication: ship "); n != writes {
			t.Fatalf("%s: %d writes logged %d lines at debug", state, writes, n)
		}
		// The barrier's request and its answer. A degraded peer gets none.
		if n := strings.Count(got, "replication: barrier "); state == "healthy" && n != 2 {
			t.Fatalf("a sync logged %d lines at debug; want 2:\n%s", n, got)
		}
	}
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}
