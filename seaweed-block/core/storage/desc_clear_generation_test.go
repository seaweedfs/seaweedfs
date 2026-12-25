package storage

// The identity generation in the descriptor: encoded at slot offset 320, and no publication may
// move it backwards.

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"
)

func TestDescClearGenerationRoundTripsAtItsOffset(t *testing.T) {
	_, s := newPlainStore(t)
	d := s.v3.pub.current()
	_ = s.Close()
	d.ClearGeneration = 0x0102030405060708
	b := d.encode()
	if got := binary.LittleEndian.Uint64(b[320:]); got != d.ClearGeneration {
		t.Fatalf("encoded generation at 320 = %#x, want %#x", got, d.ClearGeneration)
	}
	back, err := decodeSlotV3(b, ossSlotImplAcceptor)
	if err != nil {
		t.Fatal(err)
	}
	if back.ClearGeneration != d.ClearGeneration {
		t.Fatalf("decoded generation %#x, want %#x", back.ClearGeneration, d.ClearGeneration)
	}
	// The bytes after it stay reserved: a nonzero byte there is refused.
	b[328] = 1
	if _, err := decodeSlotV3(resealSlotForTest(b), ossSlotImplAcceptor); err == nil {
		t.Fatal("a nonzero byte at 328 (reserved) decoded")
	}
}

func TestDescClearGenerationNeverMovesBack(t *testing.T) {
	_, s := newPlainStore(t)
	defer s.Close()
	if _, err := s.v3.pub.publish(nil, nil, func(n *descriptorV3) error { n.ClearGeneration = 5; return nil }); err != nil {
		t.Fatal(err)
	}
	_, err := s.v3.pub.publish(nil, nil, func(n *descriptorV3) error { n.ClearGeneration = 4; return nil })
	if !errors.Is(err, errDescriptorTransition) {
		t.Fatalf("a publication lowering the generation: %v; want errDescriptorTransition", err)
	}
	if g := s.v3.pub.current().ClearGeneration; g != 5 {
		t.Fatalf("generation after the refused rollback = %d, want 5", g)
	}
}

func resealSlotForTest(b []byte) []byte {
	binary.LittleEndian.PutUint32(b[slotCRCOffsetV3:], crc32.Checksum(b[:slotCRCOffsetV3], crc32cTable))
	return b
}
