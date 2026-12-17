package storage

import (
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// formatNewerStore is a closed store whose descriptor slots are rewritten by
// mutate (each decoded, changed, and re-sealed with its CRC), plus a planted
// cut COW side file.
func formatNewerStore(t *testing.T, mutate func(slot int, d *descriptorV3)) (path, side string) {
	t.Helper()
	path = filepath.Join(t.TempDir(), "volume")
	s, err := CreateWALStoreWithOptions(path, 64, 4096, WALStoreOptions{ChunkBlocks: 4})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	for i, off := range []int64{slotAOffsetV3, slotBOffsetV3} {
		raw := make([]byte, slotSizeV3)
		if _, err := f.ReadAt(raw, off); err != nil {
			t.Fatal(err)
		}
		d, err := decodeSlotV3(raw, nil)
		if err != nil {
			t.Fatalf("setup: slot %d: %v", i, err)
		}
		mutate(i, &d)
		if _, err := f.WriteAt(d.encode(), off); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	side = path + ".cut-cow-planted"
	if err := os.WriteFile(side, []byte("side"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path, side
}

func fileSum(t *testing.T, path string) [32]byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return sha256.Sum256(b)
}

// A store written by a newer format (its descriptor slots intact, sealed,
// naming a chunk-state format this binary does not know) is refused with the
// typed ErrStoreFormatNewer, not reported as an invalid slot, and the open
// changes nothing: the file's bytes and the directory's cut COW side files
// stay as they were. A half-fence (one slot newer, the other at a known
// format) opens on the known slot, as before; a slot invalid otherwise is
// still invalid, not newer.
func TestANewerStoreFormatIsRefusedTypedAndUntouched(t *testing.T) {
	t.Run("both slots newer", func(t *testing.T) {
		path, side := formatNewerStore(t, func(_ int, d *descriptorV3) {
			d.ChunkStateFormat, d.LocalWorkEpoch = 4, 1 // bit2: a bit this binary does not know (bits 0-1 are known)
		})
		before := fileSum(t, path)
		s, err := OpenWALStore(path)
		if err == nil {
			_ = s.Close()
		}
		if !errors.Is(err, ErrStoreFormatNewer) {
			t.Fatalf("open of a newer-format store: %v, want ErrStoreFormatNewer", err)
		}
		if fileSum(t, path) != before {
			t.Fatal("the refused open changed the store's bytes")
		}
		if _, err := os.Stat(side); err != nil {
			t.Fatalf("the refused open removed a cut COW side file: %v", err)
		}
	})
	t.Run("half-fence opens on the known slot", func(t *testing.T) {
		path, _ := formatNewerStore(t, func(slot int, d *descriptorV3) {
			if slot == 0 {
				d.ChunkStateFormat, d.LocalWorkEpoch = 4, 1 // bit2: a bit this binary does not know (bits 0-1 are known)
			}
		})
		s, err := OpenWALStore(path)
		if err != nil {
			t.Fatalf("open with one slot newer and one known: %v", err)
		}
		_ = s.Close()
	})
	t.Run("control: an invalid slot is not newer", func(t *testing.T) {
		path, side := formatNewerStore(t, func(_ int, d *descriptorV3) {
			d.ChunkStateFormat, d.LocalWorkEpoch = 0, 5 // epoch without a format: invalid
		})
		s, err := OpenWALStore(path)
		if err == nil {
			_ = s.Close()
			t.Fatal("an invalid descriptor opened")
		}
		if errors.Is(err, ErrStoreFormatNewer) {
			t.Fatalf("an invalid descriptor reported as a newer format: %v", err)
		}
		if _, err := os.Stat(side); err != nil {
			t.Fatalf("a refused open removed a cut COW side file: %v", err)
		}
	})
}
