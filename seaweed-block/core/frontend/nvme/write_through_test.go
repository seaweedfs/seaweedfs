package nvme_test

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

type writeThroughBackend struct{ *testback.RecordingBackend }

func (writeThroughBackend) WriteThrough() bool { return true }

// A volume whose writes are durable once they are answered has no volatile
// write cache: Identify Controller says so, and the feature of such a cache is
// not supported (NVMe 1.3d 5.21.1.6).
func TestAVolumeThatWritesThroughHasNoVolatileWriteCache(t *testing.T) {
	const get, set, fid = 0x0A, 0x09, 0x06
	tg, cli := newFeaturesHarnessOn(t, writeThroughBackend{newWriteCacheBackend()})
	defer tg.Close()
	defer cli.close()
	if vwc := identifiedWriteCache(t, cli); vwc != 0 {
		t.Errorf("VWC=0x%02x; want no volatile write cache", vwc)
	}
	want := nvme.MakeStatusField(nvme.SCTGeneric, nvme.SCInvalidField, true)
	for name, cmd := range map[string]nvme.CapsuleCommand{
		"get":     {OpCode: get, D10: fid},
		"enable":  {OpCode: set, D10: fid, D11: 1},
		"disable": {OpCode: set, D10: fid},
	} {
		if status, value := cli.adminFeature(t, cmd); status != want || value != 0 {
			t.Errorf("%s the volatile write cache: status=0x%04x value=0x%x, want 0x%04x 0", name, status, value, want)
		}
	}
}

// Its writes are synced when the backend returns, so a FUA write adds no Sync.
func TestAFUAWriteOfAVolumeThatWritesThroughAddsNoSync(t *testing.T) {
	b := writeThroughBackend{newWriteCacheBackend()}
	h := nvme.NewIOHandler(nvme.HandlerConfig{Backend: b})
	r := h.Handle(context.Background(), nvme.IOCommand{Opcode: 0x01, NSID: 1, NLB: 1, FUA: true, Data: make([]byte, nvme.DefaultBlockSize)})
	if r.SC != nvme.SCSuccess || b.WriteCount() != 1 || b.SyncCount() != 0 {
		t.Errorf("status 0x%02x (%s), %d writes, %d Syncs; want success, 1 and 0", r.SC, r.Reason, b.WriteCount(), b.SyncCount())
	}
}

// Any other volume says that it has one: without it a host sends no Flush, and
// a write that it took for durable is lost with the machine.
func TestAVolumeThatDoesNotWriteThroughHasAVolatileWriteCache(t *testing.T) {
	tg, cli := newFeaturesHarnessOn(t, newWriteCacheBackend())
	defer tg.Close()
	defer cli.close()
	if vwc := identifiedWriteCache(t, cli); vwc != 1 {
		t.Errorf("VWC=0x%02x; want a volatile write cache", vwc)
	}
}

func newWriteCacheBackend() *testback.RecordingBackend {
	return testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})
}

// identifiedWriteCache is the VWC byte of Identify Controller.
func identifiedWriteCache(t *testing.T, cli *nvmeClient) byte {
	t.Helper()
	status, id := cli.adminIdentify(t, 0x01, 0)
	if status != 0 || len(id) != 4096 {
		t.Fatalf("Identify Controller: status 0x%04x, %d bytes", status, len(id))
	}
	return id[525]
}
