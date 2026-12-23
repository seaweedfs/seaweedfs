package protocol

import (
	"encoding/binary"
	"testing"
)

// Produce v0-v2 carry legacy message sets (magic 0/1); only record batches are parsed.
func TestProduceOnlyAcceptsRecordBatchVersions(t *testing.T) {
	h := &Handler{}
	for v := uint16(0); v <= 7; v++ {
		if err := h.validateAPIVersion(uint16(APIKeyProduce), v); (err == nil) != (v >= 3) {
			t.Errorf("produce v%d: validateAPIVersion = %v", v, err)
		}
	}

	response, err := h.handleApiVersions(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	count := int(binary.BigEndian.Uint32(response[2:6]))
	for i := 0; i < count; i++ {
		entry := response[6+i*6:]
		if APIKey(binary.BigEndian.Uint16(entry)) != APIKeyProduce {
			continue
		}
		if minVer, maxVer := binary.BigEndian.Uint16(entry[2:]), binary.BigEndian.Uint16(entry[4:]); minVer != 3 || maxVer != 7 {
			t.Fatalf("ApiVersions advertises Produce v%d-v%d, want v3-v7", minVer, maxVer)
		}
		return
	}
	t.Fatal("ApiVersions does not advertise Produce")
}
