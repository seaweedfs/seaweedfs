package transport

import (
	"bytes"
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/recovery"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// The legacy rebuild is refused because its base read the primary's live
// disk with no pin and skipped all-zero blocks. These tests hold the
// dual-lane rebuild, the one that still runs, to the two shapes that made
// the legacy one wrong, on real WALStores, and compare every block after the
// writer has stopped and the session has closed.

const gateBlocks, gateBlockSize = 64, 4096

func gateStore(t *testing.T, name string) *storage.WALStore {
	t.Helper()
	s, err := storage.CreateWALStore(filepath.Join(t.TempDir(), name), gateBlocks, gateBlockSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func gateFill(b byte) []byte { return bytes.Repeat([]byte{b}, gateBlockSize) }

// gatePauseRead holds the base lane's read of one LBA until released, so a
// test can write while the base has sent the LBAs below it and not the ones
// at or above it.
type gatePauseRead struct {
	storage.LogicalStorage
	at          uint32
	entered     chan struct{}
	release     chan struct{}
	enterOnce   sync.Once
	releaseOnce sync.Once
}

func (s *gatePauseRead) Read(lba uint32) ([]byte, error) {
	if lba == s.at {
		s.enterOnce.Do(func() {
			close(s.entered)
			<-s.release
		})
	}
	return s.LogicalStorage.Read(lba)
}

func (s *gatePauseRead) unblock() { s.releaseOnce.Do(func() { close(s.release) }) }

// gateRebuild runs one dual-lane rebuild of replica from primary (read
// through base). During runs while the base lane is held (when base pauses)
// or right after the session starts. It returns the close result.
func gateRebuild(t *testing.T, base storage.LogicalStorage, replica storage.LogicalStorage, pause *gatePauseRead, during func(exec *BlockExecutor)) adapter.SessionCloseResult {
	t.Helper()
	addr, stop := runDualLaneListener(t, replica)
	t.Cleanup(stop)
	const rid = "r1"
	exec := NewBlockExecutorWithDualLane(base, "127.0.0.1:0", addr, recovery.NewPeerShipCoordinator(), recovery.ReplicaID(rid))
	t.Cleanup(func() {
		if pause != nil {
			pause.unblock()
		}
		exec.Stop()
	})
	started := make(chan adapter.SessionStartResult, 1)
	closed := make(chan adapter.SessionCloseResult, 1)
	exec.SetOnSessionStart(func(r adapter.SessionStartResult) { started <- r })
	exec.SetOnSessionClose(func(r adapter.SessionCloseResult) { closed <- r })
	_, _, h := base.Boundaries()
	if err := exec.StartRebuild(rid, 7, 1, 1, h); err != nil {
		t.Fatalf("StartRebuild: %v", err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("dual-lane rebuild did not start")
	}
	if during != nil {
		waitDualLaneLiveReady(t, exec.dualLane.Bridge, recovery.ReplicaID(rid))
		if pause != nil {
			select {
			case <-pause.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("base lane never reached the paused LBA")
			}
		}
		during(exec)
	}
	if pause != nil {
		pause.unblock()
	}
	select {
	case r := <-closed:
		if !r.Success {
			t.Fatalf("dual-lane rebuild failed: %+v", r)
		}
		return r
	case <-time.After(20 * time.Second):
		t.Fatal("dual-lane rebuild did not close")
	}
	return adapter.SessionCloseResult{}
}

// gateCompare compares every block of replica with primary.
func gateCompare(t *testing.T, label string, primary, replica storage.LogicalStorage) {
	t.Helper()
	for lba := uint32(0); lba < gateBlocks; lba++ {
		want, err := primary.Read(lba)
		if err != nil {
			t.Fatal(err)
		}
		got, err := replica.Read(lba)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s: LBA %d: replica holds 0x%02x, primary 0x%02x", label, lba, got[0], want[0])
		}
	}
}

// (a) Writes while the base runs, to LBAs the base has already sent and to
// LBAs it has not reached (new bytes and zeroes on each side): after the
// session closes the replica equals the primary, and it answers the
// primary's head.
func TestDualLaneRebuildUnderWritesConverges(t *testing.T) {
	primary := gateStore(t, "primary")
	for lba := uint32(0); lba < 16; lba++ {
		if _, err := primary.Write(lba, gateFill(byte(0x40|lba))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := primary.Sync(); err != nil {
		t.Fatal(err)
	}
	replica := gateStore(t, "replica")
	pause := &gatePauseRead{LogicalStorage: primary, at: 8, entered: make(chan struct{}), release: make(chan struct{})}
	writes := []struct {
		lba  uint32
		data []byte
		side string
	}{
		{2, gateFill(0xB2), "sent"},
		{3, make([]byte, gateBlockSize), "sent, zeroed"},
		{12, gateFill(0xBC), "not reached"},
		{13, make([]byte, gateBlockSize), "not reached, zeroed"},
		{40, gateFill(0xE8), "not reached, never written"},
	}
	res := gateRebuild(t, pause, replica, pause, func(exec *BlockExecutor) {
		for _, w := range writes {
			lsn, err := primary.Write(w.lba, w.data)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := exec.dualLane.Bridge.PushLiveWrite(recovery.ReplicaID("r1"), w.lba, lsn, w.data); err != nil {
				t.Fatalf("live write LBA %d (%s): %v", w.lba, w.side, err)
			}
		}
	})
	_, _, h := primary.Boundaries()
	if res.AchievedLSN != h {
		t.Errorf("replica answered %d, primary head %d", res.AchievedLSN, h)
	}
	gateCompare(t, "(a) writes on both sides of the base", primary, replica)
}

// (b) A replica rebuilt in place holds old non-zero bytes in X, where the
// primary holds zeroes: after the rebuild X is zero on the replica. X is
// left in the replica's WAL in one case and checkpointed into its extent in
// the other.
func TestDualLaneRebuildClearsZeroedBlock(t *testing.T) {
	for _, flushed := range []bool{false, true} {
		t.Run(map[bool]string{false: "X in the WAL", true: "X in the extent"}[flushed], func(t *testing.T) {
			const x = uint32(5)
			replica := gateStore(t, "replica")
			if !flushed {
				replica.DisableAutoFlushForRecoveryTest()
			}
			xl, err := replica.Write(x, gateFill(0x77))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := replica.Sync(); err != nil {
				t.Fatal(err)
			}
			if flushed {
				deadline := time.Now().Add(20 * time.Second)
				for replica.CheckpointLSN() < xl && time.Now().Before(deadline) {
					time.Sleep(20 * time.Millisecond)
				}
				if replica.CheckpointLSN() < xl {
					t.Fatalf("precondition: replica checkpoint %d never passed X's LSN %d", replica.CheckpointLSN(), xl)
				}
			}
			primary := gateStore(t, "primary")
			for _, w := range []struct {
				lba  uint32
				data []byte
			}{{x, gateFill(0x77)}, {1, gateFill(0xA1)}, {x, make([]byte, gateBlockSize)}} {
				if _, err := primary.Write(w.lba, w.data); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := primary.Sync(); err != nil {
				t.Fatal(err)
			}
			gateRebuild(t, primary, replica, nil, nil)
			gateCompare(t, "(b) zeroed block", primary, replica)
		})
	}
}

// The dual-lane close bounds the replica's image to every write the shipper
// accepted before the barrier because the seal is legal only once the
// backlog has drained to the head (Realtime): a session still in backlog
// cannot seal.
func TestWalShipperSealRequiresRealtime(t *testing.T) {
	primary := memorywal.NewStore(8, 64)
	for lba := uint32(0); lba < 3; lba++ {
		if _, err := primary.Write(lba, bytes.Repeat([]byte{byte(lba + 1)}, 64)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := primary.Sync(); err != nil {
		t.Fatal(err)
	}
	emit := newRecordingEmit()
	cfg := DefaultWalShipperConfig()
	cfg.IdleSleep = time.Hour // no timer drain: the test owns the backlog
	s := NewWalShipperWithOptions("r1", HeadSourceFromStorage(primary), primary, emit.Func(), cfg)
	defer s.Stop()
	if err := s.StartSession(0); err != nil {
		t.Fatal(err)
	}
	_, _, h := primary.Boundaries()
	if err := s.SealSession(); err == nil {
		t.Fatalf("sealed in backlog mode with cursor %d below head %d", s.Cursor(), h)
	}
	if err := s.DrainBacklog(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := s.Cursor(); got != h {
		t.Fatalf("drained cursor %d, head %d", got, h)
	}
	if err := s.SealSession(); err != nil {
		t.Fatalf("seal after drain to the head: %v", err)
	}
}
