package storage

// Offline enrollment of a PRE-(D) store (D2 PLACE/FENCE r5): write the cell
// (retired, seq 0) and sync, then publish the cell bit into BOTH slots
// through the bracket, then confirm the pair. Refused: a store held by a
// writer, an already-enrolled store, and a cell page holding bytes that are
// not this store's cell (untouched). A rerun completes a crashed enrollment.

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
)

// makePreDStore returns a store as a pre-(D) binary left it: both slots
// without the cell bit (resealed) and the cell page zero.
func makePreDStore(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "v1.bin")
	s, err := CreateWALStore(path, 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	clearCellBit(t, path, slotAOffsetV3, slotBOffsetV3)
	if err := eraseIntentCellForTest(path); err != nil {
		t.Fatal(err)
	}
	return path
}

// clearCellBit removes the cell bit from the given slots and reseals them.
func clearCellBit(t *testing.T, path string, offs ...int64) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, off := range offs {
		b := make([]byte, slotSizeV3)
		if _, err := f.ReadAt(b, off); err != nil {
			t.Fatal(err)
		}
		v := binary.LittleEndian.Uint16(b[306:]) &^ chunkStateCellBit
		binary.LittleEndian.PutUint16(b[306:], v)
		binary.LittleEndian.PutUint32(b[slotCRCOffsetV3:], crc32.Checksum(b[:slotCRCOffsetV3], crc32cTable))
		if _, err := f.WriteAt(b, off); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
}

func slotsCarryCellBit(t *testing.T, path string) [2]bool {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out [2]bool
	for i, off := range []int{slotAOffsetV3, slotBOffsetV3} {
		out[i] = binary.LittleEndian.Uint16(raw[off+306:])&chunkStateCellBit != 0
	}
	return out
}

func TestEnrollPreDStoreFencesBothSlotsThenOpens(t *testing.T) {
	path := makePreDStore(t)
	// A never-enrolled store opens as before (unprotected by the cell), and
	// that open leaves it never-enrolled: it writes no cell and no bit.
	s0, err := OpenWALStore(path)
	if err != nil {
		t.Fatalf("a never-enrolled store does not open: %v", err)
	}
	if _, err := s0.Recover(); err != nil {
		t.Fatal(err)
	}
	_ = s0.Close()
	if got := slotsCarryCellBit(t, path); got[0] || got[1] {
		t.Fatalf("opening a never-enrolled store set the cell bit %v", got)
	}
	if err := EnrollIntentCell(t.TempDir(), path); err != nil {
		t.Fatalf("enroll: %v", err)
	}
	if got := slotsCarryCellBit(t, path); !got[0] || !got[1] {
		t.Fatalf("after enrollment the slots carry the cell bit %v; want both", got)
	}
	s, err := OpenWALStore(path)
	if err != nil {
		t.Fatalf("open after enrollment: %v", err)
	}
	_ = s.Close()
}

func TestEnrollRefusesAnEnrolledStore(t *testing.T) {
	path, s := newPlainStore(t)
	_ = s.Close()
	before, _ := os.ReadFile(path)
	if err := EnrollIntentCell(t.TempDir(), path); !errors.Is(err, ErrAlreadyEnrolled) {
		t.Fatalf("enroll of an enrolled store: %v; want ErrAlreadyEnrolled", err)
	}
	if after, _ := os.ReadFile(path); !bytes.Equal(before, after) {
		t.Fatal("the refused enrollment changed the store")
	}
}

func TestEnrollRefusesForeignBytesInTheCellPageUntouched(t *testing.T) {
	path := makePreDStore(t)
	_, off, err := storeUUIDAndCellOffset(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeCellPageForTest(path, off, bytes.Repeat([]byte{0x7e}, slotSizeV3)); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(path)
	if err := EnrollIntentCell(t.TempDir(), path); !errors.Is(err, ErrDescriptorIntentInvalid) {
		t.Fatalf("enroll over foreign bytes: %v; want ErrDescriptorIntentInvalid", err)
	}
	if after, _ := os.ReadFile(path); !bytes.Equal(before, after) {
		t.Fatal("the refused enrollment changed the store")
	}
}

// A crash after the cell sync, before any fence write: the store is still
// un-enrolled (no slot carries the bit), the cell holds this store's record,
// and a rerun completes.
func TestEnrollRerunAfterACrashBeforeTheFence(t *testing.T) {
	path := makePreDStore(t)
	if err := writeIntentCellForTest(path, cellRecord{Boot: mustCellBoot(t), Kind: "none", Dst: int(slotA)}); err != nil {
		t.Fatal(err)
	}
	if err := EnrollIntentCell(t.TempDir(), path); err != nil {
		t.Fatalf("rerun after a crash before the fence: %v", err)
	}
	if got := slotsCarryCellBit(t, path); !got[0] || !got[1] {
		t.Fatalf("the slots carry the cell bit %v; want both", got)
	}
}

// A half-fence (one valid slot with the bit) is not enrolled: it refuses to
// open, and a rerun completes the pair.
func TestEnrollRerunCompletesAHalfFence(t *testing.T) {
	path, s := newPlainStore(t)
	_ = s.Close()
	clearCellBit(t, path, slotBOffsetV3) // slot B loses the bit: valid slots disagree
	if x, err := OpenWALStore(path); err == nil {
		_ = x.Close()
		t.Fatal("a half-fenced store opened")
	} else if !errors.Is(err, ErrDescriptorIntentAbsent) {
		t.Fatalf("half-fence open: %v; want ErrDescriptorIntentAbsent", err)
	}
	if err := EnrollIntentCell(t.TempDir(), path); err != nil {
		t.Fatalf("rerun over a half-fence: %v", err)
	}
	if got := slotsCarryCellBit(t, path); !got[0] || !got[1] {
		t.Fatalf("the slots carry the cell bit %v; want both", got)
	}
}

func TestEnrollRefusesAHeldStore(t *testing.T) {
	path := makePreDStore(t)
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := LockWALStoreFile(f); err != nil {
		t.Fatal(err)
	}
	if err := EnrollIntentCell(t.TempDir(), path); !errors.Is(err, ErrWALStoreLocked) {
		t.Fatalf("enroll of a held store: %v; want ErrWALStoreLocked", err)
	}
}
