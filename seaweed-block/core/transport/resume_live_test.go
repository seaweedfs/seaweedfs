package transport

import (
	"errors"
	"net"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// resumeRig is a shipper with no timer over a store with lsns 1..n.
func resumeRig(t *testing.T, n int) (*WalShipper, *recyclingStore, *recordingEmit) {
	t.Helper()
	store := &recyclingStore{Store: memorywal.NewStore(16, 64)}
	for i := 0; i < n; i++ {
		if _, err := store.Write(uint32(i), make([]byte, 64)); err != nil {
			t.Fatal(err)
		}
	}
	emit := newRecordingEmit()
	cfg := DefaultWalShipperConfig()
	cfg.DisableTimerDrain = true
	s := NewWalShipperWithOptions("r1", HeadSourceFromStorage(store), store, emit.Func(), cfg)
	t.Cleanup(s.Stop)
	return s, store, emit
}

func sentLSNs(e *recordingEmit) (out []uint64) {
	for _, r := range e.Snapshot() {
		out = append(out, r.LSN)
	}
	return out
}

// A replica answered that it ends at 3 of 6 while the shipper was already at 5.
// What went to the connection that is still there arrives by itself, and a
// replica closes a connection that repeats an entry; what went to another one
// may be lost.
func TestResumeSteadySendsAgainOnlyWhatALostConnectionCarried(t *testing.T) {
	for _, tc := range []struct {
		name     string
		cursor   uint64
		replaced bool
		head     uint64
		want     []uint64
	}{
		{"the same connection", 5, false, 6, []uint64{6}},
		{"a new connection", 5, true, 6, []uint64{4, 5, 6}},
		{"a shipper behind the replica", 1, false, 6, []uint64{4, 5, 6}},
		{"an entry above the head that was asked for", 1, false, 5, []uint64{4, 5}},
		{"a replica that lacks nothing", 1, false, 3, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _, emit := resumeRig(t, 6)
			if err := s.Activate(tc.cursor); err != nil {
				t.Fatal(err)
			}
			if err := s.resumeSteady(3, tc.head, func() bool { return tc.replaced }); err != nil {
				t.Fatal(err)
			}
			if got := sentLSNs(emit); !slices.Equal(got, tc.want) {
				t.Fatalf("sent %v; want %v", got, tc.want)
			}
			if got := s.Cursor(); got != tc.head {
				t.Fatalf("cursor %d; want the head, %d", got, tc.head)
			}
		})
	}
}

// A lane that could not be put right behind the replica is no lane: its caller
// must hear so, and not take the peer for one that follows.
func TestResumeSteadyFailsWhenAnEntryIsNotSent(t *testing.T) {
	t.Run("recycled", func(t *testing.T) {
		s, store, _ := resumeRig(t, 6)
		_ = s.Activate(0)
		store.recycled.Store(true)
		if err := s.resumeSteady(3, 6, func() bool { return true }); err == nil {
			t.Fatal("resumed over entries the log no longer holds")
		}
	})
	t.Run("no connection", func(t *testing.T) {
		s, _, _ := resumeRig(t, 6)
		_ = s.Activate(0)
		s.emit = func(EmitKind, uint32, uint64, []byte) error { return errEmitNoContext }
		if err := s.resumeSteady(3, 6, func() bool { return true }); err == nil {
			t.Fatal("resumed without a connection")
		}
	})
	t.Run("a failed write", func(t *testing.T) {
		s, _, emit := resumeRig(t, 6)
		_ = s.Activate(0)
		emit.failAt, emit.failWith = 2, errors.New("broken pipe")
		if err := s.resumeSteady(3, 6, func() bool { return true }); !errors.Is(err, emit.failWith) {
			t.Fatalf("err %v; want the write's", err)
		}
	})
	t.Run("a recovery session", func(t *testing.T) {
		s, _, emit := resumeRig(t, 6)
		if err := s.StartSession(0); err != nil {
			t.Fatal(err)
		}
		if err := s.resumeSteady(3, 6, func() bool { t.Error("the session's connection was replaced"); return true }); err == nil {
			t.Fatal("resumed under a recovery session")
		}
		if got := sentLSNs(emit); len(got) != 0 {
			t.Fatalf("sent %v under a recovery session", got)
		}
	})
}

// What the lane sent on another connection says nothing of the replica that a
// barrier asks on its session's, and a session with no connection has no lane.
func TestLiveLaneOnIsTheSessionsConnection(t *testing.T) {
	e := NewBlockExecutor(memorywal.NewStore(16, 64), "127.0.0.1:1")
	t.Cleanup(func() { e.Stop() })
	ours, other := net.Pipe()
	t.Cleanup(func() { _ = ours.Close(); _ = other.Close() })
	lineage := RecoveryLineage{SessionID: 7, Epoch: 1, EndpointVersion: 1, TargetLSN: 1}
	if err := e.RegisterLiveShipSession(lineage); err != nil {
		t.Fatal(err)
	}
	want := func(on bool, when string) {
		t.Helper()
		if got := e.LiveLaneOn("r1", lineage); got != on {
			t.Fatalf("%s: on the lane %v; want %v", when, got, on)
		}
	}
	want(false, "no connection")
	if err := e.attachConn(e.sessions[lineage.SessionID], ours); err != nil {
		t.Fatal(err)
	}
	want(false, "the lane has none")
	e.updateWalShipperEmitContext("r1", other, lineage, EmitProfileSteadyMsgShip)
	want(false, "the lane has another one")
	e.updateWalShipperEmitContext("r1", ours, lineage, EmitProfileSteadyMsgShip)
	want(true, "the lane has the session's")
}
