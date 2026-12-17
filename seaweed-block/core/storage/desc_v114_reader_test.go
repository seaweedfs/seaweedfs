package storage

// Replacement controls for the retired half-fence/legacy-allocator test.

import (
	"encoding/binary"
	"errors"
	"os"
	"sync/atomic"
	"testing"
)

// shippedV114ChunkStateKnown and shippedV114RefusesSlot transcribe the
// shipped v1.1.4 slot decode (tag seaweed-block/v1.1.4,
// core/storage/superblock_v3.go:224-225): a chunk-state format above 1 is
// ErrStoreFormatNewer. The same check was run against the real v1.1.4
// decoder built from the tag (see the commit message).
const shippedV114ChunkStateKnown = 1

func shippedV114RefusesSlot(slot []byte) bool {
	return binary.LittleEndian.Uint16(slot[306:]) > shippedV114ChunkStateKnown
}

// Every slot of an enrolled store carries the cell bit, so the shipped
// v1.1.4 reader refuses BOTH (it refuses a store only if both slots fail):
// no older binary or allocator can use either slot.
func TestShippedV114ReaderRefusesBothEnrolledSlots(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	if err := s.FenceChunkStateUpgrade(7); err != nil { // a confirmed format-1 pair, then enrolled bits
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, off := range []int{slotAOffsetV3, slotBOffsetV3} {
		slot := raw[off : off+slotSizeV3]
		if _, err := decodeSlotV3(slot, ossSlotImplAcceptor); err != nil {
			t.Fatalf("this binary cannot decode its own slot at %d: %v", off, err)
		}
		if !shippedV114RefusesSlot(slot) {
			t.Fatalf("the shipped v1.1.4 reader would accept the enrolled slot at %d (chunk-state %d)", off, binary.LittleEndian.Uint16(slot[306:]))
		}
	}
}

// A pre-(D) store whose format-1 upgrade stopped after its first slot (the
// second slot write refused before any I/O): enrollment refuses with a named
// reason and changes nothing.
func TestEnrollRefusesAHalfDoneChunkStateUpgrade(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	var n atomic.Int64
	s.v3.testBeforeSlotWrite = func() error {
		if n.Add(1) == 2 {
			return errors.New("injected: the upgrade's second slot write")
		}
		return nil
	}
	if err := s.FenceChunkStateUpgrade(7); err == nil {
		t.Fatal("setup: the upgrade should stop after its first slot")
	}
	crashRecoveryHardeningStore(t, s)
	// Make it a pre-(D) store: no cell bit, zero cell page.
	clearCellBit(t, path, slotAOffsetV3, slotBOffsetV3)
	if err := eraseIntentCellForTest(path); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	a := binary.LittleEndian.Uint16(raw[slotAOffsetV3+306:]) & chunkStateChunkBit
	b := binary.LittleEndian.Uint16(raw[slotBOffsetV3+306:]) & chunkStateChunkBit
	if a == b {
		t.Fatalf("setup: the slots agree on bit0 (%d/%d); want a half-done upgrade", a, b)
	}
	if err := EnrollIntentCell(t.TempDir(), path); !errors.Is(err, errEnrollChunkUpgradeIncomplete) {
		t.Fatalf("enroll of a half-done format-1 upgrade: %v; want errEnrollChunkUpgradeIncomplete", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(raw) {
		t.Fatal("the refused enrollment changed the store")
	}
}
