package nvme

import (
	"bytes"
	"testing"
)

// A peer picks HeaderLength. Every value must be refused or decoded; a panic
// in the session goroutine ends the whole process.
func TestReaderHeaderLengthBounds(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  uint8
		pdu  PDU
		want int
	}{
		{"ICReq", pduICReq, &ICRequest{}, 128},
		{"ICResp", pduICResp, &ICResponse{}, 128},
		{"CapsuleCmd", pduCapsuleCmd, &CapsuleCommand{}, 72},
		{"CapsuleResp", pduCapsuleResp, &CapsuleResponse{}, 24},
		{"H2CData", pduH2CData, &H2CDataHeader{}, 24},
		{"C2HData", pduC2HData, &C2HDataHeader{}, 24},
		{"R2T", pduR2T, &R2THeader{}, 24},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for hlen := 0; hlen <= 255; hlen++ {
				buf := make([]byte, 256)
				buf[0], buf[2], buf[4] = tc.typ, uint8(hlen), uint8(hlen)
				r := NewReader(bytes.NewReader(buf))
				_, err := r.Dequeue()
				if err == nil {
					err = r.Receive(tc.pdu)
				}
				if (err == nil) != (hlen == tc.want) {
					t.Fatalf("HeaderLength %d: err=%v", hlen, err)
				}
			}
		})
	}
}
