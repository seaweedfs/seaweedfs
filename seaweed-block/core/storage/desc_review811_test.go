package storage

// Review of 811d7e182: the read-only open
// applies the cell rule; a factory OPEN refuses before its callback on both
// entry points; a pending intent of unknown origin (zero boot) or under an
// unknown current boot refuses and is never read as an earlier boot.

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestDescReadOnlyOpenAppliesTheCellRule(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T, path string)
		want  error
	}{
		{"erased cell (pair + ABSENT)", func(t *testing.T, path string) {
			if err := eraseIntentCellForTest(path); err != nil {
				t.Fatal(err)
			}
		}, ErrDescriptorIntentLost},
		{"torn cell", func(t *testing.T, path string) {
			if err := tearIntentCellForTest(path); err != nil {
				t.Fatal(err)
			}
		}, ErrDescriptorIntentInvalid},
		{"half fence", func(t *testing.T, path string) {
			clearCellBit(t, path, slotBOffsetV3)
		}, ErrDescriptorIntentAbsent},
		{"pending intent of unknown origin", func(t *testing.T, path string) {
			if err := writeIntentCellForTest(path, cellRecord{Boot: cellZeroBoot, Kind: "intent", Dst: int(slotB), Q: 9}); err != nil {
				t.Fatal(err)
			}
		}, ErrBootIdentityUnknown},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, path := newMappedCheckpointStoreV3(t)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			c.setup(t, path)
			r, err := OpenReadOnly(path)
			if err == nil {
				_ = r.Close()
				t.Fatalf("a read-only open served a store the cell rule refuses (%s)", c.name)
			}
			if !errors.Is(err, c.want) {
				t.Fatalf("read-only open: %v; want %v", err, c.want)
			}
		})
	}
}

// A current-boot intent naming the selected slot: the read-only open serves
// the OTHER slot and never the excluded destination.
func TestDescReadOnlyOpenServesTheOtherSlotUnderACurrentBootIntent(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	cur, curSlot := s.v3.pub.current(), s.v3.pub.curSlot
	if !s.v3.pub.otherValid {
		t.Fatal("setup: the store has no second valid slot")
	}
	otherGen := s.v3.pub.other.SlotGen
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := writeIntentCellForTest(path, cellRecord{Boot: mustCellBoot(t), Kind: "intent", Dst: int(curSlot), Q: 9}); err != nil {
		t.Fatal(err)
	}
	r, err := OpenReadOnly(path)
	if err != nil {
		t.Fatalf("read-only open with the other slot trusted: %v", err)
	}
	defer r.Close()
	if g := r.v3.descriptor.SlotGen; g != otherGen || g == cur.SlotGen {
		t.Fatalf("the read-only open served slot generation %d; want the other slot's %d, never the excluded %d", g, otherGen, cur.SlotGen)
	}
}

func TestFactoryOpenRefusesBeforeTheCallbackOnBothEntryPoints(t *testing.T) {
	path, s := newPlainStore(t)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	called := 0
	opts := WALStoreOptions{MetadataFactory: func(BlockMetadataFile, BlockMetadataLayout) (BlockMetadataBinding, error) {
		called++
		return BlockMetadataBinding{ImplVersion: WALStoreImplVersion}, nil
	}}
	if x, err := OpenWALStoreWithOptions(path, opts); !errors.Is(err, errIntentCellFactory) {
		if err == nil {
			_ = x.Close()
		}
		t.Fatalf("factory open: %v; want errIntentCellFactory", err)
	}
	if x, err := OpenReadOnlyWithOptions(path, opts); !errors.Is(err, errIntentCellFactory) {
		if err == nil {
			_ = x.Close()
		}
		t.Fatalf("factory read-only open: %v; want errIntentCellFactory", err)
	}
	if called != 0 {
		t.Fatalf("the factory callback ran %d times before the refusal", called)
	}
}

func TestDescZeroBootPendingIntentRefusesAndIsNeverEarlier(t *testing.T) {
	path, s := newPlainStore(t)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := writeIntentCellForTest(path, cellRecord{Boot: cellZeroBoot, Kind: "intent", Dst: int(slotA), Q: 9}); err != nil {
		t.Fatal(err)
	}
	if x, err := OpenWALStore(path); !errors.Is(err, ErrBootIdentityUnknown) {
		if err == nil {
			_ = x.Close()
		}
		t.Fatalf("open with a zero-boot pending intent: %v; want ErrBootIdentityUnknown", err)
	}
}

// The boot identity is one verified read and never zero: a source that
// yields the zero id or a non-canonical id is UNKNOWN.
func TestCellBootIdentityNeverYieldsZero(t *testing.T) {
	for _, id := range []string{cellZeroBoot, "not-a-boot-id", ""} {
		old := bootIDSource
		bootIDSource = func() (string, error) { return id, nil }
		b, err := cellBootIdentity()
		bootIDSource = old
		if err == nil || b != "" {
			t.Fatalf("boot source %q: identity %q err %v; want unknown", id, b, err)
		}
		if !errors.Is(err, ErrBootIdentityUnknown) {
			t.Fatalf("boot source %q: %v; want ErrBootIdentityUnknown", id, err)
		}
	}
}

// Review item 1: an unknown boot refuses a CREATE before the file
// exists, so a same-path retry with a known boot succeeds.
func TestCreateWithAnUnknownBootLeavesNoFileAndARetrySucceeds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store")
	old := bootIDSource
	bootIDSource = func() (string, error) { return "", errors.New("injected: boot id unreadable") }
	s, err := CreateWALStore(path, 64, 4096)
	bootIDSource = old
	if err == nil {
		_ = s.Close()
		t.Fatal("a create with an unknown boot succeeded")
	}
	if !errors.Is(err, ErrBootIdentityUnknown) {
		t.Fatalf("create with an unknown boot: %v; want ErrBootIdentityUnknown", err)
	}
	if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("the refused create left a file: %v", statErr)
	}
	s, err = CreateWALStore(path, 64, 4096)
	if err != nil {
		t.Fatalf("same-path retry with a known boot: %v", err)
	}
	_ = s.Close()
}

// Review item 2: the fixed development identity and a real boot id
// are not comparable; a pending intent of the other kind refuses (it is
// neither this boot's nor provably an earlier one's).
func TestDescMixedBootProvenancePendingIntentRefuses(t *testing.T) {
	cases := []struct{ name, recorded, current string }{
		{"development intent read under a real boot", devCellBoot, gateBootA},
	}
	if devBootSentinel != "" { // a development host can read its own identity
		cases = append(cases, struct{ name, recorded, current string }{"real intent read under the development boot", gateBootA, devBootSentinel})
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			path, s := newPlainStore(t)
			curSlot := s.v3.pub.curSlot
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if err := writeIntentCellForTest(path, cellRecord{Boot: c.recorded, Kind: "intent", Dst: int(curSlot), Q: 9}); err != nil {
				t.Fatal(err)
			}
			useBootForTest(t, c.current)
			x, err := OpenWALStore(path)
			if err == nil {
				_ = x.Close()
				t.Fatal("a mixed-provenance pending intent opened with no gate")
			}
			if !errors.Is(err, ErrBootIdentityUnknown) {
				t.Fatalf("open: %v; want ErrBootIdentityUnknown", err)
			}
		})
	}
}
