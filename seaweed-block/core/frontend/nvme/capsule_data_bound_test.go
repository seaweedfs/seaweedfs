package nvme

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"runtime"
	"testing"
)

// capsuleWithData is a CapsuleCmd PDU header (HLEN 72, PDO 72) declaring
// n bytes of in-capsule data, followed by its 64-byte command and NO data.
func capsuleWithData(n uint32) []byte {
	b := []byte{pduCapsuleCmd, 0, 72, 72, 0, 0, 0, 0}
	binary.LittleEndian.PutUint32(b[4:], 72+n)
	return append(b, make([]byte, capsuleCmdSize)...)
}

// In-capsule data above the advertised in-capsule
// size (IOCCSZ*16-64) is refused BEFORE it is allocated or read, with the
// typed error, on an I/O queue (qid 1, no controller). The bound itself is
// admitted. The admin queue's own limit is TestParseCapsuleDataBounds'.
func TestNVMeCapsuleDataAboveIOCCSZIsRefused(t *testing.T) {
	bound := ioccszForMaxH2CDataLength(DefaultMaxH2CDataLength)*16 - capsuleCmdSize
	if bound != DefaultMaxH2CDataLength {
		t.Fatalf("the advertised in-capsule size is %d; want %d", bound, DefaultMaxH2CDataLength)
	}
	parse := func(raw []byte) (*Request, error) {
		s := &Session{qid: 1, wire: newTCPPDUTransport(struct {
			io.Reader
			io.Writer
		}{bytes.NewReader(raw), io.Discard})}
		if _, err := s.wire.Dequeue(); err != nil {
			return nil, err
		}
		return s.parseCapsule()
	}

	exact := append(capsuleWithData(bound), bytes.Repeat([]byte{7}, int(bound))...)
	if req, err := parse(exact); err != nil || len(req.payload) != int(bound) {
		t.Fatalf("in-capsule data at the bound (%d): %v; want admitted", bound, err)
	}
	if _, err := parse(append(capsuleWithData(bound+1), bytes.Repeat([]byte{7}, int(bound)+1)...)); !errors.Is(err, ErrInCapsuleData) {
		t.Fatalf("in-capsule data of %d bytes (bound %d): %v; want ErrInCapsuleData", bound+1, bound, err)
	}

	const declared = 256 << 20 // a peer's PLEN: 256 MiB it never sends
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err := parse(capsuleWithData(declared))
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("256 MiB of declared in-capsule data: admitted; want refused")
	}
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
		t.Fatalf("refusing 256 MiB of declared in-capsule data allocated %d bytes first; want it refused before the allocation", grew)
	}
}
