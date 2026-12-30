package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// One header that says it is enough, whichever of the two is selected.
func TestTheCopyOfAStoredVolumeIsRefusedByEitherHeader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "volume")
	s, err := CreateWALStoreWithOptions(path, 64, 4096, WALStoreOptions{ChunkBlocks: 8})
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(s.SetLayoutIdentity("k-1", true), s.SetLayoutIdentity("k-1", false), s.Close()); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	off := [2]int64{slotAOffsetV3, slotBOffsetV3}
	raw := [2][]byte{make([]byte, slotSizeV3), make([]byte, slotSizeV3)}
	var gen [2]uint64
	for i := range raw {
		if _, err := f.ReadAt(raw[i], off[i]); err != nil {
			t.Fatal(err)
		}
		d, err := decodeSlotV3(raw[i], nil)
		if err != nil || !d.LayoutSet {
			t.Fatalf("setup: header %d: %v, says it: %t", i, err, d.LayoutSet)
		}
		gen[i] = d.SlotGen
	}
	newer := 0
	if gen[1] > gen[0] {
		newer = 1
	}
	silent := func(b []byte) []byte {
		d, err := decodeSlotV3(b, nil)
		if err != nil {
			t.Fatal(err)
		}
		d.LayoutSet, d.LayoutFresh, d.LayoutClaimID = false, false, ""
		return d.encode()
	}
	torn := make([]byte, slotSizeV3)
	for _, c := range []struct {
		name         string
		newer, older []byte
		refused      bool
	}{
		{"both say it", raw[newer], raw[1-newer], true},
		{"the newer is torn", torn, raw[1-newer], true},
		{"the older is torn", raw[newer], torn, true},
		{"only the newer says it", raw[newer], silent(raw[1-newer]), true},
		{"only the older says it", silent(raw[newer]), raw[1-newer], true},
		{"none says it", silent(raw[newer]), silent(raw[1-newer]), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, nerr := f.WriteAt(c.newer, off[newer])
			_, oerr := f.WriteAt(c.older, off[1-newer])
			if err := errors.Join(nerr, oerr); err != nil {
				t.Fatal(err)
			}
			for _, refuse := range []bool{true, false} {
				s, err := OpenWALStoreWithOptions(path, WALStoreOptions{RefuseLayoutCopy: refuse})
				if s != nil {
					_ = s.Close()
				}
				if want := c.refused && refuse; errors.Is(err, ErrLayoutCopy) != want || !want && err != nil {
					t.Errorf("refuse %t: %v", refuse, err)
				}
			}
		})
	}
}
