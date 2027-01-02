package iscsi

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

func TestCDBExpectedWriteBytes_Write16UsesUint64(t *testing.T) {
	var cdb [16]byte
	cdb[0] = ScsiWrite16
	cdb[10], cdb[11], cdb[12], cdb[13] = 0xff, 0xff, 0xff, 0xff

	got, ok := cdbExpectedWriteBytes(cdb, DefaultBlockSize)
	if !ok {
		t.Fatal("WRITE(16) expected-byte calculation not recognized")
	}
	want := uint64(0xffffffff) * uint64(DefaultBlockSize)
	if got != want {
		t.Fatalf("expected bytes=%d want %d", got, want)
	}
	if got <= uint64(^uint32(0)) {
		t.Fatalf("expected bytes=%d should exceed uint32 max", got)
	}
}

func TestSessionValidateWriteTransferLimitsAcceptsEDTLAboveMaxBurst(t *testing.T) {
	s := &Session{
		negResult: LoginResult{
			MaxBurstLength:   64 * 1024,
			FirstBurstLength: 16 * 1024,
		},
	}
	req := &PDU{}
	req.DataSegment = make([]byte, 4*1024)

	result, ok := s.validateWriteTransferLimits(req, 128*1024)
	if !ok {
		t.Fatalf("EDTL above MaxBurst should be chunked via R2T, got status=0x%02x asc=0x%02x",
			result.Status, result.ASC)
	}
}

func TestSessionValidateWriteTransferLimitsRejectsTargetBufferLimit(t *testing.T) {
	s := &Session{
		negResult: LoginResult{
			MaxBurstLength:   64 * 1024,
			FirstBurstLength: 16 * 1024,
		},
	}
	req := &PDU{}
	req.DataSegment = make([]byte, 4*1024)

	result, ok := s.validateWriteTransferLimits(req, MaxDataSegmentLength+1)
	if ok {
		t.Fatal("write above target buffer limit accepted")
	}
	if result.Status != StatusCheckCondition || result.ASC != ASCInvalidFieldInCDB {
		t.Fatalf("unexpected result: status=0x%02x asc=0x%02x", result.Status, result.ASC)
	}
}

func TestSessionValidateWriteTransferLimitsRejectsOversizedImmediateData(t *testing.T) {
	s := &Session{
		negResult: LoginResult{
			MaxBurstLength:   64 * 1024,
			FirstBurstLength: 4 * 1024,
		},
	}
	req := &PDU{}
	req.DataSegment = make([]byte, 8*1024)

	result, ok := s.validateWriteTransferLimits(req, 8*1024)
	if ok {
		t.Fatal("oversized immediate data accepted")
	}
	if result.Status != StatusCheckCondition || result.ASC != ASCInvalidFieldInCDB {
		t.Fatalf("unexpected result: status=0x%02x asc=0x%02x", result.Status, result.ASC)
	}
}

func TestSessionValidateWriteTransferLimitsAcceptsNegotiatedWrite(t *testing.T) {
	s := &Session{
		negResult: LoginResult{
			MaxBurstLength:   64 * 1024,
			FirstBurstLength: 16 * 1024,
		},
	}
	req := &PDU{}
	req.DataSegment = make([]byte, 8*1024)

	if result, ok := s.validateWriteTransferLimits(req, 32*1024); !ok {
		t.Fatalf("valid write rejected: status=0x%02x asc=0x%02x", result.Status, result.ASC)
	}
}

// An initiator splits its commands by the Block Limits page. To a target that
// names no limit QEMU sends the hole of an image as WRITEs of 16 MiB.
func TestBlockLimitsNameTheLongestWriteTheTargetTakes(t *testing.T) {
	h := NewSCSIHandler(HandlerConfig{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), BlockSize: 4096})
	r := h.HandleCommand(context.Background(), [16]byte{ScsiInquiry, 0x01, 0xB0, 0x00, 0xFF}, nil)
	if r.Status != StatusGood || len(r.Data) != 64 || r.Data[1] != 0xB0 || binary.BigEndian.Uint16(r.Data[2:4]) != 60 {
		t.Fatalf("Block Limits page: status=0x%02x asc=0x%02x data=%x", r.Status, r.ASC, r.Data)
	}
	longest := binary.BigEndian.Uint32(r.Data[8:12]) * h.BlockSize()
	s := &Session{}
	if _, ok := s.validateWriteTransferLimits(&PDU{}, longest); !ok {
		t.Errorf("the page names %d bytes, and a WRITE of that length is refused", longest)
	}
	if _, ok := s.validateWriteTransferLimits(&PDU{}, longest+h.BlockSize()); ok {
		t.Errorf("the page names %d bytes, and a longer WRITE is taken", longest)
	}
	if longest > maxReadBytes {
		t.Errorf("the page names %d bytes, and a READ of that length is refused", longest)
	}
}
