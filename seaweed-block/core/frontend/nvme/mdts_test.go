package nvme_test

import (
	"fmt"
	"net"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

func TestTransferAboveMDTSIsRefused(t *testing.T) {
	for _, limit := range []uint32{0, 64 * 1024} {
		t.Run(fmt.Sprintf("limit-%d", limit), func(t *testing.T) {
			rec := testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})
			ln := waits.Listen(t)
			tg := nvme.NewTarget(nvme.TargetConfig{
				ListenerFactory:  func(nvme.Transport, string) (net.Listener, error) { return ln, nil },
				SubsysNQN:        "nqn.2026-04.example.v3:subsys",
				VolumeID:         "v1",
				Provider:         testback.NewStaticProvider(rec),
				MaxH2CDataLength: limit,
			})
			addr, err := tg.Start()
			if err != nil {
				t.Fatal(err)
			}
			defer tg.Close()
			cli := dialAndConnect(t, addr)
			defer cli.close()

			status, ctrl := cli.adminIdentify(t, 0x01, 0)
			expectStatusSuccess(t, status, "Identify")
			mdts := 4096 << ctrl[77]
			blocks := uint16(mdts / int(nvme.DefaultBlockSize))

			// The commands above the limit go first: the connection must survive them.
			refused := nvme.MakeStatusField(nvme.SCTGeneric, nvme.SCInvalidField, true)
			if status, _ := cli.readCmd(t, 0, blocks+1, 0); status != refused {
				t.Errorf("read above MDTS: status=0x%04x want 0x%04x", status, refused)
			}
			// The answer to the write is the refusal, not an R2T for its data.
			write := nvme.CapsuleCommand{OpCode: 0x01, CID: uint16(cli.cid.Add(1)), NSID: 1, D12: uint32(blocks)}
			if err := cli.ioW.SendHeaderOnly(0x4, &write, 64); err != nil {
				t.Fatal(err)
			}
			if resp := recvCapsuleResp(t, cli.ioR); resp.CID != write.CID || resp.Status != refused {
				t.Errorf("write above MDTS: CID=%d status=0x%04x want CID=%d status=0x%04x", resp.CID, resp.Status, write.CID, refused)
			}
			if r, w := rec.ReadCount(), rec.WriteCount(); r != 0 || w != 0 {
				t.Errorf("the backend saw %d reads and %d writes above MDTS", r, w)
			}

			expectStatusSuccess(t, cli.writeCmd(t, 0, blocks, make([]byte, mdts)), "write of MDTS bytes")
			status, data := cli.readCmd(t, 0, blocks, 0)
			expectStatusSuccess(t, status, "read of MDTS bytes")
			if len(data) != mdts {
				t.Errorf("read %d bytes, want %d", len(data), mdts)
			}
		})
	}
}
