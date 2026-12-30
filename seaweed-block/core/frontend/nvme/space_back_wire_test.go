package nvme_test

// A guest discard on the wire: what Identify says about it, and how the range
// list arrives. What a discard does to the volume is tested in the durable
// package.

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"slices"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// sbBackend records the discards it gets. unit 0: it takes none.
type sbBackend struct {
	frontend.Backend
	unit uint32
	fail error
	mu   sync.Mutex
	got  [][]frontend.ByteRange
}

func (b *sbBackend) DiscardUnit() uint32 { return b.unit }
func (b *sbBackend) Discard(_ context.Context, r []frontend.ByteRange) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.got = append(b.got, r)
	return b.fail
}

func sbWire(t *testing.T, unit uint32) (*sbBackend, *nvmeClient) {
	t.Helper()
	b := &sbBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), unit: unit}
	ln := waits.Listen(t)
	tg := nvme.NewTarget(nvme.TargetConfig{
		ListenerFactory: func(nvme.Transport, string) (net.Listener, error) { return ln, nil },
		SubsysNQN:       "nqn.2026-04.example.v3:subsys",
		VolumeID:        "v1",
		Provider:        testback.NewStaticProvider(b),
		Handler:         nvme.HandlerConfig{BlockSize: 4096, VolumeSize: 1 << 30},
	})
	addr, err := tg.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tg.Close() })
	c := dialAndConnect(t, addr)
	t.Cleanup(c.close)
	return b, c
}

func sbList(ranges ...[2]uint64) []byte {
	d := make([]byte, 16*len(ranges))
	for i, r := range ranges {
		binary.LittleEndian.PutUint32(d[16*i+4:], uint32(r[1]))
		binary.LittleEndian.PutUint64(d[16*i+8:], r[0])
	}
	return d
}

// sbSend sends one Dataset Management command for n ranges with data, in the
// capsule or on the target's request.
func sbSend(t *testing.T, c *nvmeClient, n int, attributes uint32, data []byte, inCapsule bool) uint16 {
	t.Helper()
	cmd := nvme.CapsuleCommand{OpCode: 0x09, CID: uint16(c.cid.Add(1)), NSID: 1, D10: uint32(n - 1), D11: attributes}
	binary.LittleEndian.PutUint32(cmd.DPTR[8:], uint32(len(data)))
	if inCapsule {
		if err := c.ioW.SendWithData(0x4, 0, &cmd, 64, data); err != nil {
			t.Fatal(err)
		}
		return recvCapsuleResp(t, c.ioR).Status
	}
	if err := c.ioW.SendHeaderOnly(0x4, &cmd, 64); err != nil {
		t.Fatal(err)
	}
	h, err := c.ioR.Dequeue()
	if err != nil {
		t.Fatal(err)
	}
	if h.Type == 0x5 { // answered without asking for the data
		var resp nvme.CapsuleResponse
		if err := c.ioR.Receive(&resp); err != nil {
			t.Fatal(err)
		}
		return resp.Status
	}
	var r2t nvme.R2THeader
	if err := c.ioR.Receive(&r2t); err != nil {
		t.Fatal(err)
	}
	if r2t.DATAL != uint32(len(data)) {
		t.Fatalf("the target asks for %d bytes, the host has %d", r2t.DATAL, len(data))
	}
	if err := c.ioW.SendWithData(0x6, 0, &nvme.H2CDataHeader{CCCID: cmd.CID, TAG: r2t.TAG, DATAL: r2t.DATAL}, 16, data); err != nil {
		t.Fatal(err)
	}
	return recvCapsuleResp(t, c.ioR).Status
}

func TestSpaceBackWire_IdentifySaysWhatIsServed(t *testing.T) {
	const unit = 4 << 20
	for _, on := range []bool{false, true} {
		b := uint32(0)
		if on {
			b = unit
		}
		_, c := sbWire(t, b)
		st, ctrl := c.adminIdentify(t, 0x01, 0)
		expectStatusSuccess(t, st, "Identify Controller")
		st, ns := c.adminIdentify(t, 0x00, 1)
		expectStatusSuccess(t, st, "Identify Namespace")
		st, lim := c.adminIdentify(t, 0x06, 0)
		le := binary.LittleEndian
		if ns[28] != 0 {
			t.Errorf("on=%v: DLFEAT=%#x: zeros after a discard are not promised", on, ns[28])
		}
		if !on {
			if le.Uint16(ctrl[520:]) != 0 || ctrl[111] != 0 || ns[24] != 0 || le.Uint32(ns[68:]) != 0 {
				t.Errorf("off: ONCS=%#x CNTRLTYPE=%d NSFEAT=%#x NPDG/NPDA=%#x, want all 0", le.Uint16(ctrl[520:]), ctrl[111], ns[24], le.Uint32(ns[68:]))
			}
			if want := nvme.MakeStatusField(nvme.SCTGeneric, nvme.SCInvalidField, true); st != want {
				t.Errorf("off: the limits of the command set: status %#x, want %#x", st, want)
			}
			continue
		}
		expectStatusSuccess(t, st, "Identify, limits of the command set")
		if le.Uint16(ctrl[520:]) != 1<<2 || ctrl[111] != 1 {
			t.Errorf("ONCS=%#x CNTRLTYPE=%d, want 0x4 and 1", le.Uint16(ctrl[520:]), ctrl[111])
		}
		if ns[24] != 1<<4 || le.Uint16(ns[68:]) != 1023 || le.Uint16(ns[70:]) != 1023 {
			t.Errorf("NSFEAT=%#x NPDG=%d NPDA=%d, want 0x10, 1023, 1023", ns[24], le.Uint16(ns[68:]), le.Uint16(ns[70:]))
		}
		if lim[3] != 1 || le.Uint32(lim[4:]) != frontend.DiscardLimit/4096 || le.Uint64(lim[8:]) != frontend.DiscardLimit/4096 {
			t.Errorf("DMRL=%d DMRSL=%d DMSL=%d, want 1, %d, %d", lim[3], le.Uint32(lim[4:]), le.Uint64(lim[8:]), frontend.DiscardLimit/4096, frontend.DiscardLimit/4096)
		}
	}
}

func TestSpaceBackWire_RangesReachTheBackend(t *testing.T) {
	const deallocate = 1 << 2
	list := sbList([2]uint64{1024, 2048}, [2]uint64{8192, 1024})
	linux := append(slices.Clone(list), make([]byte, 4096-len(list))...) // Linux always sends 4 KiB
	want := []frontend.ByteRange{{Offset: 4 << 20, Length: 8 << 20}, {Offset: 32 << 20, Length: 4 << 20}}
	b, c := sbWire(t, 4<<20)
	for _, inCapsule := range []bool{true, false} {
		for _, data := range [][]byte{list, linux} {
			b.got = nil
			expectStatusSuccess(t, sbSend(t, c, 2, deallocate, data, inCapsule), "discard")
			if len(b.got) != 1 || !slices.Equal(b.got[0], want) {
				t.Fatalf("in capsule %v, %d bytes: the backend got %v, want %v once", inCapsule, len(data), b.got, want)
			}
		}
		// Without the attribute the ranges are a hint: nothing to give back.
		b.got = nil
		expectStatusSuccess(t, sbSend(t, c, 2, 0, linux, inCapsule), "ranges without Deallocate")
		if len(b.got) != 1 || len(b.got[0]) != 0 {
			t.Fatalf("in capsule %v: without Deallocate the backend got %v, want a command without ranges", inCapsule, b.got)
		}
		// Fewer bytes than ranges, or more than a list can have: refused, and
		// the connection lives.
		b.got = nil
		refused := nvme.MakeStatusField(nvme.SCTGeneric, nvme.SCInvalidField, true)
		for _, data := range [][]byte{list[:16], make([]byte, 4096+16)} {
			if st := sbSend(t, c, 2, deallocate, data, inCapsule); st != refused {
				t.Errorf("in capsule %v, %d bytes for 2 ranges: status %#x, want %#x", inCapsule, len(data), st, refused)
			}
		}
		if len(b.got) != 0 {
			t.Errorf("a refused discard reached the backend: %v", b.got)
		}
	}
	b.fail = errors.New("injected")
	if st := sbSend(t, c, 2, deallocate, linux, true); st != nvme.MakeStatusField(nvme.SCTGeneric, nvme.SCInternalError, true) {
		t.Errorf("a failed discard: status %#x", st)
	}
	expectStatusSuccess(t, c.writeCmd(t, 0, 1, make([]byte, 4096)), "a write after all of it")
}

func TestSpaceBackWire_OffIsAnUnknownCommand(t *testing.T) {
	b, c := sbWire(t, 0)
	want := nvme.MakeStatusField(nvme.SCTGeneric, nvme.SCInvalidOpcode, true)
	for _, inCapsule := range []bool{true, false} {
		if st := sbSend(t, c, 1, 1<<2, sbList([2]uint64{0, 1024}), inCapsule); st != want {
			t.Errorf("in capsule %v: status %#x, want %#x", inCapsule, st, want)
		}
	}
	if len(b.got) != 0 {
		t.Errorf("the backend got %v", b.got)
	}
}
