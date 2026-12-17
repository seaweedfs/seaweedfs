package storage

// The chunk-state field as BITS:
// bit0 = chunk-state format 1 (today's meaning), bit1 = intent cell enrolled.
// Values 0..3 are known; any other bit is a newer format. Chunk predicates
// test bit0; no transition clears a bit.

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
)

// freshSlot returns slot A of a fresh plain store, with its chunk-state field
// set to f and the CRC resealed.
func freshSlot(t *testing.T, f uint16) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "v1.bin")
	s, err := CreateWALStore(path, 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b := append([]byte(nil), raw[slotAOffsetV3:slotAOffsetV3+slotSizeV3]...)
	binary.LittleEndian.PutUint16(b[306:], f)
	binary.LittleEndian.PutUint32(b[slotCRCOffsetV3:], crc32.Checksum(b[:slotCRCOffsetV3], crc32cTable))
	return b
}

func TestChunkStateFieldDecodesAsBits(t *testing.T) {
	d, err := decodeSlotV3(freshSlot(t, chunkStateCellBit), nil)
	if err != nil {
		t.Fatalf("a plain store with the cell bit (2) does not decode: %v", err)
	}
	if err := d.validate(nil); err != nil {
		t.Fatalf("a plain store with the cell bit (2) does not validate: %v", err)
	}
	for _, f := range []uint16{4, 8, 0x8000} {
		if _, err := decodeSlotV3(freshSlot(t, f), nil); !errors.Is(err, ErrStoreFormatNewer) {
			t.Fatalf("chunk-state field %#x: %v; want ErrStoreFormatNewer (an unknown bit)", f, err)
		}
	}
}

func TestChunkPredicatesTestBit0(t *testing.T) {
	if !chunkStateSlotMatches(descriptorV3{ChunkStateFormat: 1 | chunkStateCellBit, LocalWorkEpoch: 7}, 7) {
		t.Fatal("a chunk store with the cell bit (3) does not match its chunk-state epoch")
	}
	if chunkStateSlotMatches(descriptorV3{ChunkStateFormat: chunkStateCellBit, LocalWorkEpoch: 7}, 7) {
		t.Fatal("a plain store with the cell bit (2) matched a chunk-state epoch")
	}
}

func TestNoTransitionClearsAChunkStateBit(t *testing.T) {
	for _, tc := range []struct {
		cur, next uint16
		ok        bool
	}{
		{1 | chunkStateCellBit, 1, false},                 // the cell bit cleared
		{1 | chunkStateCellBit, chunkStateCellBit, false}, // the chunk bit cleared
		{1, chunkStateCellBit, false},                     // the chunk bit cleared (numerically larger)
		{chunkStateCellBit, 1 | chunkStateCellBit, true},  // the chunk bit added
		{1, 1 | chunkStateCellBit, true},                  // the cell bit added
	} {
		cur := descriptorV3{ChunkStateFormat: tc.cur, LocalWorkEpoch: 1}
		next := cur
		next.ChunkStateFormat = tc.next
		err := mergeDescriptorV3(&cur, &next)
		if moved := errors.Is(err, errDescriptorTransition); moved == tc.ok {
			t.Fatalf("chunk-state %d -> %d: %v; want allowed=%v", tc.cur, tc.next, err, tc.ok)
		}
	}
}

func TestCoverageFallbackJudgesBit0(t *testing.T) {
	sel := descriptorV3{ChunkStateFormat: 1 | chunkStateCellBit, MapFormatID: mapFormatIDCoverage, SlotGen: 5}
	other := descriptorV3{ChunkStateFormat: chunkStateCellBit, MapFormatID: mapFormatIDV1, SlotGen: 4}
	if !coverageHalfFenceFallbackEligible(sel, &other, ErrMapInvalid) {
		t.Fatal("the coverage half-fence fallback refused an other slot whose chunk bit is 0 (cell bit set)")
	}
}
