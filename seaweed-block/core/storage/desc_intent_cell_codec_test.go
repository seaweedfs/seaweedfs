package storage

// The (D) cell codec: a fixed
// 4096-byte unit checked like the slots. All zero = ABSENT; any nonzero page
// with a bad magic, version, CRC, reserved byte, state, destination or store
// UUID = INVALID; otherwise VALID.

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"
)

var testCellUUID = [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

func testCell() cellRecord {
	return cellRecord{
		UUID: "0102030405060708090a0b0c0d0e0f10",
		Boot: "aaaaaaaa-0000-4000-8000-00000000000a",
		Q:    42, Dst: int(slotB), Kind: "intent",
		CV: sha256.Sum256(bytes.Repeat([]byte{7}, slotSizeV3)),
	}
}

func TestIntentCellRoundTrip(t *testing.T) {
	for _, kind := range []string{"intent", "none"} {
		rec := testCell()
		rec.Kind = kind
		b, err := encodeIntentCell(rec)
		if err != nil {
			t.Fatalf("encode %s: %v", kind, err)
		}
		if len(b) != slotSizeV3 {
			t.Fatalf("encoded %d bytes; want %d", len(b), slotSizeV3)
		}
		got, st, err := decodeIntentCell(b, testCellUUID)
		if err != nil || st != cellValid || got != rec {
			t.Fatalf("decode %s: %+v %v %v; want %+v valid", kind, got, st, err, rec)
		}
	}
}

func TestIntentCellAllZeroIsAbsent(t *testing.T) {
	_, st, err := decodeIntentCell(make([]byte, slotSizeV3), testCellUUID)
	if err != nil || st != cellAbsent {
		t.Fatalf("all-zero page: %v %v; want ABSENT", st, err)
	}
}

func TestIntentCellCorruptionIsInvalid(t *testing.T) {
	good, err := encodeIntentCell(testCell())
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	reseal := func(b []byte) []byte {
		binary.LittleEndian.PutUint32(b[slotCRCOffsetV3:], crc32.Checksum(b[:slotCRCOffsetV3], crc32cTable))
		return b
	}
	cases := map[string]func([]byte) []byte{
		"bad CRC":           func(b []byte) []byte { b[100] ^= 1; return b },
		"bad magic":         func(b []byte) []byte { b[0] ^= 0xff; return reseal(b) },
		"bad version":       func(b []byte) []byte { b[8] = 9; return reseal(b) },
		"nonzero reserved":  func(b []byte) []byte { b[2000] = 1; return reseal(b) },
		"unknown state":     func(b []byte) []byte { b[10] = 7; return reseal(b) },
		"unknown dst":       func(b []byte) []byte { b[12] = 5; return reseal(b) },
		"one byte past CRC": func(b []byte) []byte { b[slotCRCOffsetV3] ^= 1; return b },
	}
	for name, corrupt := range cases {
		b := corrupt(append([]byte(nil), good...))
		if _, st, _ := decodeIntentCell(b, testCellUUID); st != cellInvalid {
			t.Fatalf("%s: state %v; want INVALID", name, st)
		}
	}
	other := testCellUUID
	other[0] ^= 1
	if _, st, _ := decodeIntentCell(good, other); st != cellInvalid {
		t.Fatalf("another store's UUID: state %v; want INVALID", st)
	}
	if _, st, _ := decodeIntentCell(good[:100], testCellUUID); st != cellInvalid {
		t.Fatalf("a short read: state %v; want INVALID", st)
	}
	if _, err := encodeIntentCell(cellRecord{Kind: "bogus"}); !errors.Is(err, errDescIntentEncode) {
		t.Fatalf("encode of a bad record: %v; want errDescIntentEncode", err)
	}
}
