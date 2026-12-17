package storage

// The never-enrolled boundary: a store with no cell bit in either slot and a
// cell page that is all zero (or past EOF) opens as before, unprotected by
// the intent cell. Cell bytes on an un-fenced store mean an enrollment was
// started, which still refuses.

import (
	"bytes"
	"errors"
	"os"
	"testing"
)

// An enrollment that wrote its cell and crashed before the fence: refused.
func TestAStartedEnrollmentStillRefuses(t *testing.T) {
	path := makePreDStore(t)
	if err := writeIntentCellForTest(path, cellRecord{Boot: mustCellBoot(t), Kind: "none", Dst: int(slotA)}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		open func() error
	}{
		{"normal", func() error {
			s, err := OpenWALStore(path)
			if err == nil {
				_ = s.Close()
			}
			return err
		}},
		{"read-only", func() error {
			r, err := OpenReadOnly(path)
			if err == nil {
				_ = r.Close()
			}
			return err
		}},
	} {
		if err := tc.open(); !errors.Is(err, ErrDescriptorIntentAbsent) {
			t.Fatalf("%s open of a started enrollment: %v; want ErrDescriptorIntentAbsent", tc.name, err)
		}
	}
}

// A never-enrolled store needs no boot identity, as before: it writes no
// intent records.
func TestANeverEnrolledStoreOpensWithAnUnknownBoot(t *testing.T) {
	path := makePreDStore(t)
	old := bootIDSource
	bootIDSource = func() (string, error) { return "", errors.New("injected: boot_id unreadable") }
	t.Cleanup(func() { bootIDSource = old })
	s, err := OpenWALStore(path)
	if err != nil {
		t.Fatalf("a never-enrolled store with an unknown boot: %v", err)
	}
	_ = s.Close()
}

// Serving a never-enrolled store never writes its cell page or a cell bit,
// so it stays never-enrolled (and is never mistaken for a started
// enrollment on the next open).
func TestServingANeverEnrolledStoreLeavesItNeverEnrolled(t *testing.T) {
	path := makePreDStore(t)
	_, off, err := storeUUIDAndCellOffset(path)
	if err != nil {
		t.Fatal(err)
	}
	s, err := OpenWALStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	for i := uint32(0); i < 8; i++ {
		if _, err := s.Write(i, makeBlock(4096, byte(0x30+i))); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(raw)) > off {
		end := off + int64(slotSizeV3)
		if end > int64(len(raw)) {
			end = int64(len(raw))
		}
		if !bytes.Equal(raw[off:end], make([]byte, end-off)) {
			t.Fatal("serving a never-enrolled store wrote its cell page")
		}
	}
	if got := slotsCarryCellBit(t, path); got[0] || got[1] {
		t.Fatalf("serving a never-enrolled store set the cell bit %v", got)
	}
	s2, err := OpenWALStore(path)
	if err != nil {
		t.Fatalf("the never-enrolled store does not reopen: %v", err)
	}
	_ = s2.Close()
}

// "No cell bit in any VALID slot": a valid peer slot that is not selectable
// (a prepared migration phase) but carries the cell bit counts. The store is
// not never-enrolled, and the open refuses. A slot that does not decode is
// ignored (its bit is unknown).
func TestAValidNonNormalPeerWithTheCellBitIsNotNeverEnrolled(t *testing.T) {
	path := makePreDStore(t)
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	raw := make([]byte, slotSizeV3)
	if _, err := f.ReadAt(raw, slotBOffsetV3); err != nil {
		t.Fatal(err)
	}
	d, err := decodeSlotV3(raw, ossSlotImplAcceptor)
	if err != nil {
		t.Fatalf("setup: slot B does not decode: %v", err)
	}
	d.MigrationPhase = MigrationPrepared
	d.SlotGen = 1 // a prepared slot is the first generation of a migration
	d.ChunkStateFormat |= chunkStateCellBit
	img := d.encode()
	if _, err := decodeSlotV3(img, ossSlotImplAcceptor); err != nil {
		t.Fatalf("setup: a prepared slot with the cell bit does not decode, so this case cannot occur here: %v", err)
	}
	if _, err := f.WriteAt(img, slotBOffsetV3); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	s, err := OpenWALStore(path)
	if err == nil {
		_ = s.Close()
		t.Fatal("a store whose valid (prepared) peer slot carries the cell bit opened as never-enrolled")
	}
	if !errors.Is(err, ErrDescriptorIntentAbsent) {
		t.Fatalf("open: %v; want ErrDescriptorIntentAbsent", err)
	}
}

// A slot that does not decode is ignored: a never-enrolled store with one torn
// slot still opens from the other.
func TestATornPeerSlotIsIgnoredByTheNeverEnrolledRule(t *testing.T) {
	path := makePreDStore(t)
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(bytes.Repeat([]byte{0x5a}, slotSizeV3), slotBOffsetV3); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	s, err := OpenWALStore(path)
	if err != nil {
		t.Fatalf("a never-enrolled store with a torn peer slot: %v", err)
	}
	_ = s.Close()
}

// The same-boot dirty-mark rule is independent of enrollment: a never-enrolled
// store whose dirty mark is of this boot refuses (wal_unclean), as any store.
func TestTheSameBootDirtyMarkRuleAppliesToANeverEnrolledStore(t *testing.T) {
	path := makePreDStore(t)
	markers := t.TempDir()
	if err := os.WriteFile(DirtyMarkPath(markers, path), []byte(mustCellBootSource(t)), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markers})
	if err == nil {
		_ = s.Close()
	}
	if !errors.Is(err, ErrWALUnclean) {
		t.Fatalf("a never-enrolled store with this boot's dirty mark: %v; want ErrWALUnclean", err)
	}
}

// mustCellBootSource is this boot's raw identity as the dirty mark records it.
func mustCellBootSource(t *testing.T) string {
	t.Helper()
	id, err := currentBootID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}
