package transport

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

func retainedBaseStore(t *testing.T, name string) *storage.WALStore {
	t.Helper()
	s, err := storage.CreateWALStoreWithOptions(filepath.Join(t.TempDir(), name), 64, 4096, storage.WALStoreOptions{ChunkBlocks: 16})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func retainedBaseRebuild(t *testing.T, primary storage.LogicalStorage, l *ReplicaListener, session uint64) bool {
	t.Helper()
	_, _, pH := primary.Boundaries()
	exec := NewBlockExecutor(primary, l.Addr())
	done := make(chan adapter.SessionCloseResult, 1)
	exec.SetOnSessionClose(func(r adapter.SessionCloseResult) { done <- r })
	if err := startLegacyRebuild(exec, "r2", session, 1, 1, pH); err != nil {
		return false
	}
	select {
	case r := <-done:
		return r.Success
	case <-time.After(30 * time.Second):
		t.Fatal("rebuild did not close")
		return false
	}
}

// A replica that was rebuilt once is rebuilt again, with no write to its
// volume in between: the base of the first rebuild is no obstacle.
func TestAReplicaIsRebuiltASecondTime(t *testing.T) {
	primary, replica := retainedBaseStore(t, "primary"), retainedBaseStore(t, "replica")
	l := g1Listener(t, replica, "")
	if err := l.AdmitAsReplica(1); err != nil {
		t.Fatal(err)
	}
	for round := byte(0); round < 3; round++ {
		for lba := uint32(0); lba < 8; lba++ {
			if _, err := primary.Write(lba, bytes.Repeat([]byte{0x40 + round*0x10 + byte(lba)}, 4096)); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := primary.Sync(); err != nil {
			t.Fatal(err)
		}
		if !retainedBaseRebuild(t, primary, l, uint64(round)+7) {
			t.Fatalf("rebuild %d failed", round+1)
		}
		if got := l.RebuildRetainedBase(); got != "" {
			t.Fatalf("after rebuild %d: %q; want none", round+1, got)
		}
		for lba := uint32(0); lba < 8; lba++ {
			got, err := replica.Read(lba)
			if err != nil {
				t.Fatal(err)
			}
			if want := 0x40 + round*0x10 + byte(lba); got[0] != want || got[4095] != want {
				t.Fatalf("after rebuild %d: block %d is %x; want %x", round+1, lba, got[0], want)
			}
		}
	}
}

// keepsItsBase is a store that defers the retirement of an installed BASE.
type keepsItsBase struct{ *storage.WALStore }

func (keepsItsBase) BeginBaseInstall(uint64, [16]byte) (storage.InstallHandle, error) {
	return nil, storage.ErrRebuildRetainedBase
}

// A rebuild that the store refuses for the base it keeps is reported with
// the typed reason rebuild_retained_base, so the operator sees which replica
// to wipe and re-add.
func TestReplicaReportsARetainedBaseRebuildRefusal(t *testing.T) {
	primary := retainedBaseStore(t, "primary")
	if _, err := primary.Write(0, bytes.Repeat([]byte{0x77}, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := primary.Sync(); err != nil {
		t.Fatal(err)
	}
	l, err := NewReplicaListener("127.0.0.1:0", keepsItsBase{retainedBaseStore(t, "replica")})
	if err != nil {
		t.Fatal(err)
	}
	l.Serve()
	t.Cleanup(l.Stop)
	if retainedBaseRebuild(t, primary, l, 8) {
		t.Fatal("setup: the rebuild was not refused")
	}
	if got := l.RebuildRetainedBase(); got != RebuildRetainedBaseReason {
		t.Fatalf("after the refused rebuild: %q; want %s", got, RebuildRetainedBaseReason)
	}
}
