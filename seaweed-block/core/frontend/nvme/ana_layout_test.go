package nvme_test

import (
	"encoding/binary"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// The ANA fields sit where the Linux host reads them (include/linux/nvme.h):
// the ANA log page is a 16-byte header (chgcnt, ngrps) and one 32-byte group
// descriptor (grpid, nnsids, chgcnt, state, 15 reserved bytes) followed by its
// namespace ids: 52 bytes with one namespace, the id at byte 48. In Identify
// Controller, ANATT is byte 342 and ANACAP byte 343 (endgidmax ends at 341).
func TestNVMeANALayoutIsTheLinuxHeaders(t *testing.T) {
	_, cli := newANAHarness(t, testANAProvider{state: nvme.ANAOptimized, groupID: 1, changeCount: 7})
	status, log := cli.adminGetLogPage(t, 0x0C, 12) // 13 dwords: what Linux asks for
	expectStatusSuccess(t, status, "GetLogPage(ANA)")
	if len(log) != 52 {
		t.Fatalf("ANA log length %d; want 52 (16-byte header, 32-byte descriptor, one 4-byte namespace id)", len(log))
	}
	fields := []struct {
		name string
		got  uint64
		want uint64
	}{
		{"chgcnt [0:8]", binary.LittleEndian.Uint64(log[0:8]), 7},
		{"ngrps [8:10]", uint64(binary.LittleEndian.Uint16(log[8:10])), 1},
		{"grpid [16:20]", uint64(binary.LittleEndian.Uint32(log[16:20])), 1},
		{"nnsids [20:24]", uint64(binary.LittleEndian.Uint32(log[20:24])), 1},
		{"group chgcnt [24:32]", binary.LittleEndian.Uint64(log[24:32]), 7},
		{"state [32]", uint64(log[32]), uint64(nvme.ANAOptimized)},
		{"nsids[0] [48:52]", uint64(binary.LittleEndian.Uint32(log[48:52])), 1},
	}
	for _, f := range fields {
		if f.got != f.want {
			t.Errorf("ANA log %s = %d; want %d", f.name, f.got, f.want)
		}
	}
	for i := 33; i < 48; i++ {
		if log[i] != 0 {
			t.Errorf("ANA log reserved byte %d = 0x%02x; want 0", i, log[i])
		}
	}
	_, id := cli.adminIdentify(t, 0x01, 0)
	if id[341] != 0 || id[342] != 10 || id[343] != 0x17 {
		t.Fatalf("Identify bytes 341/342/343 = 0x%02x/%d/0x%02x; want 0 (endgidmax), ANATT 10, ANACAP 0x17", id[341], id[342], id[343])
	}
}
