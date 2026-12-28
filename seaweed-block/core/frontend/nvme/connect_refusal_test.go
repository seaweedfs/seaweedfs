package nvme_test

import (
	"net"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

const (
	refusalSubNQN  = "nqn.2026-04.example.v3:subsys"
	refusalHostNQN = "nqn.2026-04.example.host:1"
)

// refusalTarget serves one volume; an empty subNQN accepts every volume name.
func refusalTarget(t *testing.T, subNQN string) string {
	t.Helper()
	ln := waits.Listen(t)
	tg := nvme.NewTarget(nvme.TargetConfig{
		ListenerFactory: func(nvme.Transport, string) (net.Listener, error) { return ln, nil },
		SubsysNQN:       subNQN,
		VolumeID:        "v1",
		Provider:        testback.NewStaticProvider(testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1", ReplicaID: "r1"})),
	})
	addr, err := tg.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { tg.Close() })
	return addr
}

// wantStatus compares a completion with numbers from the NVMe specifications,
// never with this package's names for them.
func wantStatus(t *testing.T, resp nvme.CapsuleResponse, sct, sc uint16, result uint32) {
	t.Helper()
	gotSCT, gotSC, dnr := resp.Status>>9&0x7, resp.Status>>1&0xff, resp.Status>>15
	if gotSCT != sct || gotSC != sc || dnr != 1 || resp.DW0 != result {
		t.Errorf("status type %#x code %#x, do not retry %d, result %#x; want type %#x code %#x, do not retry 1, result %#x",
			gotSCT, gotSC, dnr, resp.DW0, sct, sc, result)
	}
}

// A refused Connect answers Connect Invalid Parameters (command specific,
// 82h), and its result names the parameter: bit 16 says it is in the Connect
// data, the low half is its byte offset there (16 the controller number, 256
// the volume's name). The Linux initiator prints that name; for 80h it prints
// "incompatible format".
func TestARefusedConnectNamesTheParameter(t *testing.T) {
	const cntlID, subNQN = 0x00010000 + 16, 0x00010000 + 256
	addr := refusalTarget(t, refusalSubNQN)
	cli := dialAndConnectOpts(t, addr, connectOptions{SkipIOQueue: true})
	defer cli.close()
	anyName := refusalTarget(t, "")
	other := dialAndConnectOpts(t, anyName, connectOptions{SkipIOQueue: true})
	defer other.close()
	for _, c := range []struct {
		name   string
		addr   string
		qid    uint32
		data   nvme.ConnectData
		result uint32
	}{
		{"admin queue, another volume's name", addr, 0, nvme.ConnectData{CNTLID: 0xFFFF, SubNQN: refusalSubNQN + "x", HostNQN: refusalHostNQN}, subNQN},
		{"I/O queue, another volume's name", addr, 1, nvme.ConnectData{CNTLID: cli.cntlID, SubNQN: refusalSubNQN + "x", HostNQN: refusalHostNQN}, subNQN},
		{"admin queue, a controller number given", addr, 0, nvme.ConnectData{CNTLID: 42, SubNQN: refusalSubNQN, HostNQN: refusalHostNQN}, cntlID},
		{"I/O queue, no such controller", addr, 1, nvme.ConnectData{CNTLID: 9999, SubNQN: refusalSubNQN, HostNQN: refusalHostNQN}, cntlID},
		{"I/O queue, another host's controller", addr, 1, nvme.ConnectData{CNTLID: cli.cntlID, SubNQN: refusalSubNQN, HostNQN: refusalHostNQN + "x"}, cntlID},
		{"I/O queue, another volume's controller", anyName, 1, nvme.ConnectData{CNTLID: other.cntlID, SubNQN: refusalSubNQN + "x", HostNQN: refusalHostNQN}, cntlID},
	} {
		t.Run(c.name, func(t *testing.T) {
			conn := dialAndHandshake(t, c.addr)
			defer conn.Close()
			buf := make([]byte, 1024)
			c.data.Marshal(buf)
			cmd := nvme.CapsuleCommand{OpCode: 0x7F, FCType: 0x01, CID: 1, D10: c.qid << 16}
			if err := nvme.NewWriter(conn).SendWithData(0x4, 0, &cmd, 64, buf); err != nil {
				t.Fatal(err)
			}
			wantStatus(t, recvCapsuleResp(t, nvme.NewReader(conn)), 1, 0x82, c.result)
		})
	}
}

// A refused property command is no Connect: it answers Invalid Field in
// Command (generic, 02h), as the Linux target does.
func TestARefusedPropertyCommandAnswersInvalidField(t *testing.T) {
	addr := refusalTarget(t, refusalSubNQN)
	cli := dialAndConnectOpts(t, addr, connectOptions{SkipIOQueue: true})
	defer cli.close()
	const get, set = 0x04, 0x00
	for _, c := range []struct {
		name      string
		connected bool
		fctype    uint8
		size8     uint32
		offset    uint32
	}{
		{"get before Connect", false, get, 1, 0x00},
		{"get of an unknown offset", true, get, 0, 0x40},
		{"get of CAP with 4 bytes", true, get, 0, 0x00},
		{"set before Connect", false, set, 0, 0x14},
		{"set of CC with 8 bytes", true, set, 1, 0x14},
		{"set of CAP", true, set, 1, 0x00},
		{"set of VS", true, set, 0, 0x08},
		{"set of CSTS", true, set, 0, 0x1C},
		{"set of an unknown offset", true, set, 0, 0x40},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, w := cli.adminR, cli.adminW
			if !c.connected {
				conn := dialAndHandshake(t, addr)
				defer conn.Close()
				r, w = nvme.NewReader(conn), nvme.NewWriter(conn)
			}
			cmd := nvme.CapsuleCommand{OpCode: 0x7F, FCType: c.fctype, CID: 77, D10: c.size8, D11: c.offset}
			if err := w.SendHeaderOnly(0x4, &cmd, 64); err != nil {
				t.Fatal(err)
			}
			wantStatus(t, recvCapsuleResp(t, r), 0, 0x02, 0)
		})
	}
}
