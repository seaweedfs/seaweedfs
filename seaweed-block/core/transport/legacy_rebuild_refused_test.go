package transport

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// The legacy (single-lane) rebuild builds its base from the primary's live
// disk with no pin and skips all-zero blocks, so a replica it rebuilds can
// answer an LSN with bytes the primary never had there, or keep old bytes in
// a block the primary has zeroed. A legacy executor refuses the rebuild: no
// session, nothing sent, the replica is never declared complete.
func TestLegacyRebuildIsRefused(t *testing.T) {
	newStore := func(name string) *storage.WALStore {
		s, err := storage.CreateWALStore(filepath.Join(t.TempDir(), name), 64, 4096)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	primary, replica := newStore("primary"), newStore("replica")
	if _, err := primary.Write(1, bytes.Repeat([]byte{0xA1}, 4096)); err != nil {
		t.Fatal(err)
	}
	pin, err := primary.Sync()
	if err != nil {
		t.Fatal(err)
	}
	old := bytes.Repeat([]byte{0x77}, 4096)
	if _, err := replica.Write(5, old); err != nil {
		t.Fatal(err)
	}
	if _, err := replica.Sync(); err != nil {
		t.Fatal(err)
	}
	_, _, replicaH := replica.Boundaries()

	listener, err := NewReplicaListener("127.0.0.1:0", replica)
	if err != nil {
		t.Fatal(err)
	}
	listener.Serve()
	t.Cleanup(func() { listener.Stop() })

	exec := NewBlockExecutor(primary, listener.Addr())
	closed := make(chan adapter.SessionCloseResult, 1)
	exec.SetOnSessionClose(func(r adapter.SessionCloseResult) { closed <- r })
	started := make(chan adapter.SessionStartResult, 1)
	exec.SetOnSessionStart(func(r adapter.SessionStartResult) { started <- r })

	for _, start := range []struct {
		name string
		call func() error
	}{
		{"StartRebuild", func() error { return exec.StartRebuild("r1", 1, 1, 1, pin) }},
		{"StartRebuildPinned", func() error { return exec.StartRebuildPinned("r1", 2, 1, 1, pin, pin) }},
	} {
		if err := start.call(); !errors.Is(err, ErrLegacyRebuildRefused) {
			t.Fatalf("%s: err = %v, want ErrLegacyRebuildRefused", start.name, err)
		}
	}
	select {
	case r := <-started:
		t.Fatalf("a refused rebuild started a session: %+v", r)
	case r := <-closed:
		t.Fatalf("a refused rebuild closed a session: %+v", r)
	case <-time.After(300 * time.Millisecond):
	}
	if _, _, h := replica.Boundaries(); h != replicaH {
		t.Fatalf("replica H moved %d -> %d under a refused rebuild", replicaH, h)
	}
	got, err := replica.Read(5)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, old) {
		t.Fatalf("replica LBA 5 changed under a refused rebuild")
	}
	if got, err := replica.Read(1); err != nil || !bytes.Equal(got, make([]byte, 4096)) {
		t.Fatalf("replica LBA 1 received rebuild bytes (err %v)", err)
	}
	if got := exec.RebuildRefusal(); got != LegacyRebuildRefusedReason {
		t.Fatalf("RebuildRefusal() = %q, want %q", got, LegacyRebuildRefusedReason)
	}
}

// startLegacyRebuild drives the refused legacy rebuild directly, as
// StartRebuild did before the refusal (the pin is a local sync), so the
// replica's install of a legacy BASE stream stays under test.
func startLegacyRebuild(e *BlockExecutor, replicaID string, sessionID, epoch, endpointVersion, frontierHint uint64) error {
	pin, err := e.primaryStore.Sync()
	if err != nil {
		return err
	}
	return e.startLegacyRebuildPinned(replicaID, sessionID, epoch, endpointVersion, pin, frontierHint)
}
