package storage

import (
	"bytes"
	"testing"
)

// The default WAL codec already has 64-bit addresses. Keep that format stable
// while the public storage contract and the volume admission are widened.
// This is codec coverage, not a claim that a 64-TiB volume can serve today.
func TestWALV3AddressWidthCovers64TiB(t *testing.T) {
	const blocks uint64 = (64 << 40) / 4096
	for _, lba := range []uint64{(1 << 32) - 1, 1 << 32, blocks - 1} {
		e := v3TestBarrier()
		e.Type, e.LBA, e.Length = walEntryWrite, lba, 4096
		e.Data = bytes.Repeat([]byte{0x6d}, 4096)
		raw, err := encodeWALEntryV3(e, 4096, blocks)
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeWALEntryV3(raw, 4096, blocks)
		if err != nil || got.LBA != lba || !bytes.Equal(got.Data, e.Data) {
			t.Fatalf("64-bit address changed: want=%d got=%d err=%v", lba, got.LBA, err)
		}
	}
	e := v3TestBarrier()
	e.Type, e.LBA, e.BatchCount = walEntryWriteBatch, (1<<32)-1, 2
	e.Data = bytes.Repeat([]byte{0x91}, 8192)
	e.Length = uint32(len(e.Data))
	raw, err := encodeWALEntryV3(e, 4096, blocks)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeWALEntryV3(raw, 4096, blocks)
	if err != nil || got.LBA != e.LBA || got.BatchCount != 2 {
		t.Fatalf("batch crossing uint32 changed: %+v err=%v", got, err)
	}
	e.LBA = blocks - 1
	if _, err := encodeWALEntryV3(e, 4096, blocks); err == nil {
		t.Fatal("batch beyond volume admitted")
	}
}
