package storage

// A NEW store is created already enrolled. Both
// descriptor slots carry bit1 of the chunk-state field (the cell is
// enrolled), and the cell page holds a VALID retired record, seq 0, of this
// store. No earlier writer exists, so no fresh-boot precondition applies.

import (
	"os"
	"path/filepath"
	"testing"
)

func TestNewStoreIsCreatedEnrolled(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v1.bin")
	s, err := CreateWALStore(path, 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var uuid [16]byte
	for _, off := range []int64{slotAOffsetV3, slotBOffsetV3} {
		b := make([]byte, slotSizeV3)
		if _, err := f.ReadAt(b, off); err != nil {
			t.Fatalf("read slot at %d: %v", off, err)
		}
		d, err := decodeSlotV3(b, nil)
		if err != nil {
			t.Fatalf("slot at %d does not decode: %v", off, err)
		}
		if d.ChunkStateFormat&chunkStateCellBit == 0 {
			t.Fatalf("slot at %d has chunk-state field %d: the cell bit is not set", off, d.ChunkStateFormat)
		}
		uuid = d.UUID
	}
	off, err := intentCellOffset(path)
	if err != nil {
		t.Fatalf("cell offset: %v", err)
	}
	page := make([]byte, slotSizeV3)
	if _, err := f.ReadAt(page, off); err != nil {
		t.Fatalf("read the cell page at %d: %v", off, err)
	}
	rec, st, err := decodeIntentCell(page, uuid)
	if err != nil || st != cellValid {
		t.Fatalf("cell at %d: state %v, %v; want VALID", off, st, err)
	}
	// Created retired at seq 0; the create's own Recover then publishes its
	// head through the bracket, so the cell is retired at a later seq.
	if rec.Kind != "none" {
		t.Fatalf("cell %+v; want a retired record", rec)
	}
}
