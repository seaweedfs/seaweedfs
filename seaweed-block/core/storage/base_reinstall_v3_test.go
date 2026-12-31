package storage

import (
	"bytes"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

// rebuiltStoreV3 is a replica after a rebuild at BaseLSN 4, with one entry of
// the primary above it (LSN 5 at LBA 5). No checkpoint has covered the base
// since; one that was made during the rebuild may.
func rebuiltStoreV3(t *testing.T, checkpointed bool) (*WALStore, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mapped.v3")
	s, err := createMappedWALStoreV3ForTest(path, 64, v3TestBlock, v3TestWAL, WModeLagged, 4)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	h := beginV3(t, s, 4, idA)
	if err := h.WriteBase(3, blk(3)); err != nil {
		t.Fatal(err)
	}
	if err := h.ApplyInstallEntry(5, blk(5), 5); err != nil {
		t.Fatal(err)
	}
	if checkpointed {
		if _, err := s.SyncInstallLog(idA); err != nil {
			t.Fatal(err)
		}
		if err := s.flusher.flushOnceInternal(false); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.MarkBaseComplete(); err != nil {
		t.Fatal(err)
	}
	if d := s.v3.pub.current(); d.BaseState != BaseInstalled || (d.CheckpointLSN >= 4) != checkpointed {
		t.Fatalf("setup: state %d checkpoint %d after the completion", d.BaseState, d.CheckpointLSN)
	}
	return s, path
}

func reopenMappedV3(t *testing.T, s *WALStore, path string) *WALStore {
	t.Helper()
	crashRecoveryHardeningStore(t, s)
	r, err := OpenWALStore(path)
	if err != nil {
		t.Fatal(err)
	}
	r.DisableAutoFlushForRecoveryTest()
	if _, err := r.Recover(); err != nil {
		t.Fatal(err)
	}
	return r
}

// A replica that was rebuilt can be rebuilt again, also when the volume took
// no write since: the begin retires the earlier base. Mutant: a retirement
// that waits for the flusher, or that a hold stops, is refused here.
func TestBaseInstallV3BeginsOverTheBaseOfAnEarlierInstall(t *testing.T) {
	same := func(_ *testing.T, s *WALStore, _ string) *WALStore { return s }
	for _, tc := range []struct {
		name         string
		checkpointed bool
		then         func(t *testing.T, s *WALStore, path string) *WALStore
	}{
		{"idle since", false, same},
		{"checkpointed during the install", true, same},
		{"a primary's hold is left", false, func(_ *testing.T, s *WALStore, _ string) *WALStore {
			s.HoldCheckpointBelow(2)
			return s
		}},
		{"restarted since", false, reopenMappedV3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, path := rebuiltStoreV3(t, tc.checkpointed)
			s = tc.then(t, s, path)
			t.Cleanup(func() { crashRecoveryHardeningStore(t, s) })
			if d := s.v3.pub.current(); d.BaseState != BaseInstalled {
				t.Fatalf("setup: state %d, want the earlier base installed", d.BaseState)
			}
			hold := s.ckptHoldBelow.Load()
			h := beginV3(t, s, 9, idB)
			if got := s.ckptHoldBelow.Load(); got != hold {
				t.Fatalf("the begin left a hold below %d; it was %d", got, hold)
			}
			a, b := slotsV3(t, path)
			for i, d := range []descriptorV3{a, b} {
				if d.BaseState != BaseInstalling || d.BaseInstallID != idB || d.BaseLSN != 9 {
					t.Fatalf("slot %d: state %d id %x BaseLSN %d, want installing %x 9", i, d.BaseState, d.BaseInstallID[0], d.BaseLSN, idB[0])
				}
			}
			for lba := uint32(3); lba <= 5; lba++ {
				if err := h.WriteBase(lba, blk(byte(lba)+0x40)); err != nil {
					t.Fatal(err)
				}
			}
			if err := h.ApplyInstallEntry(6, blk(0x46), 10); err != nil {
				t.Fatal(err)
			}
			if err := h.MarkBaseComplete(); err != nil {
				t.Fatal(err)
			}
			for lba := uint32(3); lba <= 6; lba++ {
				if got := readV3(t, s, lba); !bytes.Equal(got, blk(byte(lba)+0x40)) {
					t.Errorf("LBA %d = %x..., want %x", lba, got[0], byte(lba)+0x40)
				}
			}
		})
	}
}

// A begin that does not come further than the retirement leaves the store as
// a checkpoint would: a crash there serves the earlier image and the entry
// above it.
func TestBaseInstallV3ACrashBetweenTheRetirementAndTheBeginServesTheImage(t *testing.T) {
	s, path := rebuiltStoreV3(t, false)
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	s.v3.testBeforeSlotWrite = func() error {
		if s.v3.pub.cur.BaseState == BaseNone {
			return errors.New("the disk is gone")
		}
		return nil
	}
	if _, err := s.beginBaseInstallV3(9, idB); err == nil {
		t.Fatal("setup: the begin was not stopped")
	}
	r := reopenMappedV3(t, s, path)
	t.Cleanup(func() { crashRecoveryHardeningStore(t, r) })
	if d := r.v3.pub.current(); d.BaseState != BaseNone || d.CheckpointLSN != 4 {
		t.Fatalf("after the crash: state %d checkpoint %d, want the base retired at 4", d.BaseState, d.CheckpointLSN)
	}
	readAllV3(t, r, 3, 3)
	readAllV3(t, r, 5, 5)
}

// A store that defers the retirement keeps its base, and refuses the begin.
func TestBaseInstallV3ADeferredRetirementRefusesTheNextBegin(t *testing.T) {
	s, _ := rebuiltStoreV3(t, false)
	t.Cleanup(func() { crashRecoveryHardeningStore(t, s) })
	s.v3.pub.retireGate.Store(retireDeferredV3)
	writes := countSlotWritesV3(s)
	if _, err := s.beginBaseInstallV3(9, idB); !errors.Is(err, ErrRebuildRetainedBase) || writes.Load() != 0 {
		t.Fatalf("begin: %v with %d slot writes; want %v and none", err, writes.Load(), ErrRebuildRetainedBase)
	}
}

// A begin on a closed store says so. The retirement does not write to its
// file first, which would end as a disk fault.
func TestBaseInstallV3NoRetirementOnAClosedStore(t *testing.T) {
	s, _ := rebuiltStoreV3(t, false)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if s.v3.pub.current().BaseState != BaseInstalled {
		t.Fatal("setup: the close retired the base")
	}
	writes := countSlotWritesV3(s)
	if _, err := s.beginBaseInstallV3(9, idB); err == nil || !strings.Contains(err.Error(), "after Close") || writes.Load() != 0 {
		t.Fatalf("begin: %v with %d slot writes; want the refusal of a closed store and none", err, writes.Load())
	}
}
