package storage

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/seaweedfs/seaweed-block/internal/faultseam"
)

// The clear's generation change and a v1.1.4 downgrade. The identity
// generation lives at slot bytes 320..328, which v1.1.4 requires to be zero.
// A clear that publishes it into ONE slot leaves the other slot a valid
// v1.1.4 descriptor: v1.1.4 then refuses the new slot and silently selects
// the older one (a rolled-back descriptor). A store the clear changed must be
// refused by v1.1.4 in BOTH slots before the clear reports success.

// v114SlotAccepts is the v1.1.4 slot decode's acceptance, as shipped at the
// seaweed-block/v1.1.4 tag (core/storage/superblock_v3.go decodeSlotV3): the
// magic, version 3, the CRC32C, zero flags, a chunk-state format of at most 1,
// and its reserved ranges zero, 320 up to the CRC included.
func v114SlotAccepts(b []byte) bool {
	le := binary.LittleEndian
	if len(b) != slotSizeV3 || string(b[0:4]) != superblockMagic || le.Uint16(b[4:]) != superblockVersionV3 {
		return false
	}
	if le.Uint32(b[slotCRCOffsetV3:]) != crc32.Checksum(b[:slotCRCOffsetV3], crc32cTable) || le.Uint16(b[6:]) != 0 {
		return false
	}
	if le.Uint16(b[306:]) > 1 {
		return false
	}
	for _, r := range [][2]int{{9, 12}, {122, 128}, {164, 168}, {240, 256}, {273, 280}, {308, 312}, {320, slotCRCOffsetV3}} {
		if firstNonZero(b[r[0]:r[1]]) >= 0 {
			return false
		}
	}
	return true
}

// faultedV114Store opens the real v1.1.4 store (never enrolled) with this
// build in boot A, writes, and faults its WAL fsync: the fault marker is
// recorded. It returns in boot B, after the fault boot.
func faultedV114Store(t *testing.T) (path, markerDir string) {
	t.Helper()
	path, markerDir = v114StoreForTest(t), t.TempDir()
	inBoot(t, bootA)
	defer inBoot(t, bootB)
	for slot, off := range []int64{slotAOffsetV3, slotBOffsetV3} {
		if raw := readSlotForTest(t, path, off); !v114SlotAccepts(raw) {
			t.Fatalf("setup: slot %d of the v1.1.4 store is not a valid v1.1.4 descriptor", slot)
		}
	}
	s, err := OpenWALStoreWithOptions(path, WALStoreOptions{WMode: WModeStrict, FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	// The WAL fsync of both durability modes (the WAL file's, and the
	// descriptor slot's of the lagged mode) fails.
	faultseam.WALFsync = func(string) error { return syscall.EIO }
	defer func() { faultseam.WALFsync = nil }()
	if _, err := s.Write(9, makeBlock(4096, 0x71)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err == nil {
		t.Fatal("setup: Sync succeeded with a failing fsync")
	}
	_ = s.Close()
	if !markerPresent(t, markerDir, path) {
		t.Fatal("setup: no fault marker")
	}
	return path, markerDir
}

func readSlotForTest(t *testing.T, path string, off int64) []byte {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	b := make([]byte, slotSizeV3)
	if _, err := f.ReadAt(b, off); err != nil {
		t.Fatal(err)
	}
	return b
}

// After a clear has reported success on a v1.1.4 store, neither slot may be
// a valid v1.1.4 descriptor: v1.1.4 must refuse the store, never select an
// older slot.
func TestAClearedV114StoreIsRefusedByV114InBothSlots(t *testing.T) {
	path, markerDir := faultedV114Store(t)
	res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
	if err != nil || !res.Cleared {
		t.Fatalf("ClearFault: cleared=%v err=%v", res.Cleared, err)
	}
	for slot, off := range []int64{slotAOffsetV3, slotBOffsetV3} {
		if raw := readSlotForTest(t, path, off); v114SlotAccepts(raw) {
			t.Errorf("after the clear, slot %d is still a valid v1.1.4 descriptor (generation bytes 320..328 = %x): v1.1.4 would select it instead of refusing the store",
				slot, raw[320:328])
		}
	}
	keepClearedForV114(t, path, "cleared.bin")
}

// keepClearedForV114: with SW_BLOCK_CLEARED_OUT set (read by this test file
// only), the cleared store is kept under name for the real v1.1.4 decoder.
func keepClearedForV114(t *testing.T, path, name string) {
	t.Helper()
	out := os.Getenv("SW_BLOCK_CLEARED_OUT")
	if out == "" {
		return
	}
	for _, sfx := range []string{"", ".chunkmap"} {
		raw, err := os.ReadFile(path + sfx)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(out, name+sfx), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// The pairing must not depend on the quiesce: its Sync republishes the
// descriptor only when something is left to publish. With nothing left (here
// the quiesce publishes nothing), the clear still reports success only once
// both slots carry the new generation.
func TestAClearPairsTheGenerationInBothSlotsWithoutAQuiescePublication(t *testing.T) {
	path, markerDir := faultedV114Store(t)
	old := clearQuiesceSync
	clearQuiesceSync = func(*WALStore) error { return nil }
	t.Cleanup(func() { clearQuiesceSync = old })
	res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
	if err != nil || !res.Cleared {
		t.Fatalf("ClearFault: cleared=%v err=%v", res.Cleared, err)
	}
	for slot, off := range []int64{slotAOffsetV3, slotBOffsetV3} {
		raw := readSlotForTest(t, path, off)
		if v114SlotAccepts(raw) {
			t.Errorf("after the clear, slot %d is still a valid v1.1.4 descriptor (generation bytes 320..328 = %x): v1.1.4 would select it instead of refusing the store",
				slot, raw[320:328])
		}
		if d, err := decodeSlotV3(raw, ossSlotImplAcceptor); err != nil || d.ClearGeneration == 0 {
			t.Errorf("after the clear, slot %d does not carry the new generation (%v, generation %d)", slot, err, d.ClearGeneration)
		}
	}
	keepClearedForV114(t, path, "cleared-noquiesce.bin")
}
