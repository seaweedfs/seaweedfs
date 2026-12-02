package nvme

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

type readyReadBackend struct {
	frontend.Backend
	err error
}

func (b *readyReadBackend) Read(context.Context, int64, []byte) (int, error) { return 0, b.err }

func TestSessionReadNotReadyIsRetryable(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		sct, sc uint8
		dnr     bool
	}{
		{"attach-pending", fmt.Errorf("awaiting HEAD attach: %w", frontend.ErrNotReady), SCTGeneric, SCNamespaceNotReady, false},
		{"not-ready-closed", errors.Join(frontend.ErrNotReady, frontend.ErrBackendClosed), SCTPathRelated, SCPathAsymAccessInaccessible, true},
		{"not-ready-stale", errors.Join(frontend.ErrNotReady, frontend.ErrStalePrimary), SCTPathRelated, SCPathAsymAccessTransition, true},
		{"physical-fault", errors.New("physical read failure"), SCTGeneric, SCInternalError, true},
		{"closed", frontend.ErrBackendClosed, SCTPathRelated, SCPathAsymAccessInaccessible, true},
		{"stale", frontend.ErrStalePrimary, SCTPathRelated, SCPathAsymAccessTransition, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := &readyReadBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), err: tc.err}
			s := &Session{handler: NewIOHandler(HandlerConfig{Backend: backend}), respCh: make(chan *response, 1), done: make(chan struct{})}
			req := &Request{}
			req.capsule.OpCode = ioRead
			req.capsule.NSID = 1
			s.handleRead(context.Background(), req)
			resp := <-s.respCh
			if want := MakeStatusField(tc.sct, tc.sc, tc.dnr); resp.resp.Status != want {
				t.Fatalf("wire status=%#x want=%#x", resp.resp.Status, want)
			}
		})
	}
}

func TestReadinessRetryDelayNegotiation(t *testing.T) {
	s := &Session{target: &Target{cfg: TargetConfig{VolumeID: "v1"}}, handler: &IOHandler{}, ctrl: &adminController{}, respCh: make(chan *response, 1), done: make(chan struct{})}
	id := s.buildIdentifyController()
	if binary.LittleEndian.Uint16(id[128:130]) != 1 || binary.LittleEndian.Uint16(id[130:132]) != 10 || binary.LittleEndian.Uint16(id[132:134]) != 0 {
		t.Fatalf("CRDT bytes=%v", id[128:134])
	}
	for _, enable := range []byte{1, 0} {
		req := &Request{payload: make([]byte, 512)}
		req.capsule.D10 = 0x16
		req.payload[0] = enable
		if err := s.handleSetFeatures(req); err != nil {
			t.Fatal(err)
		}
		if got := (<-s.respCh).resp.Status; got != 0 {
			t.Fatalf("ACRE=%d status=%#x", enable, got)
		}
		get := &Request{}
		get.capsule.D10 = 0x16
		if err := s.handleGetFeatures(get); err != nil {
			t.Fatal(err)
		}
		answer := <-s.respCh
		if answer.resp.Status != 0 || len(answer.c2hData) != 512 || answer.c2hData[0] != enable {
			t.Fatalf("ACRE Get=%+v", answer)
		}
	}
}

type retryDelayBackend struct {
	frontend.Backend
	err error
}

func (b *retryDelayBackend) Read(ctx context.Context, offset int64, data []byte) (int, error) {
	if b.err == nil {
		return b.Backend.Read(ctx, offset, data)
	}
	return 0, b.err
}
func (b *retryDelayBackend) Write(ctx context.Context, offset int64, data []byte) (int, error) {
	if b.err == nil {
		return b.Backend.Write(ctx, offset, data)
	}
	return 0, b.err
}
func (b *retryDelayBackend) Sync(context.Context) error { return b.err }

func TestSessionRetryDelayOnEveryRetryableIO(t *testing.T) {
	for _, opcode := range []uint8{ioRead, ioWrite, ioFlush} {
		for _, enable := range []bool{false, true} {
			for _, cause := range []error{nil, frontend.ErrNotReady, frontend.ErrBackendBusy, frontend.ErrStalePrimary, frontend.ErrBackendClosed, errors.New("disk fault")} {
				t.Run(fmt.Sprintf("opcode=%d/acre=%t/%v", opcode, enable, cause), func(t *testing.T) {
					b := &retryDelayBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), err: cause}
					s := &Session{handler: NewIOHandler(HandlerConfig{Backend: b}), ctrl: &adminController{}, respCh: make(chan *response, 1), done: make(chan struct{})}
					if enable {
						req := &Request{payload: make([]byte, 512)}
						req.payload[0] = 1
						req.capsule.D10 = 0x16
						s.handleSetFeatures(req)
						if got := (<-s.respCh).resp.Status; got != 0 {
							t.Fatalf("ACRE enable=%#x", got)
						}
					}
					req := &Request{payload: make([]byte, 4096)}
					req.capsule.OpCode = opcode
					req.capsule.NSID = 1
					s.dispatchIO(context.Background(), req)
					status := (<-s.respCh).resp.Status
					if cause == nil && status != 0 {
						t.Fatalf("successful IO has status=%#x", status)
					}
					crd := (status >> 12) & 3
					transient := cause == frontend.ErrNotReady || cause == frontend.ErrBackendBusy
					want := uint16(0)
					if enable && transient {
						want = 2
					}
					if crd != want {
						t.Fatalf("status=%#x CRD=%d want%d", status, crd, want)
					}
					if transient && (status&0x8000 != 0 || status&0xffe != 0x0104) {
						t.Fatalf("retryable status changed=%#x", status)
					}
				})
			}
		}
	}
}

func TestHostBehaviorRejectsUnsupportedPayloadWithoutChangingACRE(t *testing.T) {
	for _, initial := range []byte{0, 1} {
		t.Run(fmt.Sprintf("initial=%d", initial), func(t *testing.T) {
			s := &Session{ctrl: &adminController{}, respCh: make(chan *response, 1), done: make(chan struct{})}
			for _, tc := range []struct {
				name     string
				size     int
				offset   int
				value    byte
				d10, d11 uint32
			}{
				{"empty", 0, 0, 0, 0, 0}, {"short", 511, 0, 0, 0, 0}, {"long", 513, 0, 0, 0, 0},
				{"bad-acre", 512, 0, 2, 0, 0}, {"etdas", 512, 1, 1, 0, 0}, {"lbafee", 512, 2, 1, 0, 0}, {"reserved", 512, 511, 1, 0, 0},
				{"save", 512, 0, 1, 1 << 31, 0}, {"cdw11", 512, 0, 1, 0, 1},
			} {
				t.Run(tc.name, func(t *testing.T) {
					enable := &Request{payload: make([]byte, 512)}
					enable.payload[0] = initial
					enable.capsule.D10 = 0x16
					s.handleSetFeatures(enable)
					if (<-s.respCh).resp.Status != 0 {
						t.Fatal("enable failed")
					}
					req := &Request{payload: make([]byte, tc.size)}
					req.capsule.D10 = 0x16 | tc.d10
					req.capsule.D11 = tc.d11
					if tc.size > tc.offset {
						req.payload[tc.offset] = tc.value
					}
					s.handleSetFeatures(req)
					if got := (<-s.respCh).resp.Status; got != MakeStatusField(SCTGeneric, SCInvalidField, true) {
						t.Fatalf("invalid payload accepted: %#x", got)
					}
					get := &Request{}
					get.capsule.D10 = 0x16
					s.handleGetFeatures(get)
					if got := (<-s.respCh).c2hData; len(got) != 512 || got[0] != initial {
						t.Fatalf("refusal changed ACRE=%v", got)
					}
				})
			}
		})
	}
}

func TestRetryDelayControllerIsolationAndReset(t *testing.T) {
	admin := &Session{ctrl: newAdminController(1, "test", "host-a", "v1"), respCh: make(chan *response, 1), done: make(chan struct{})}
	io := &Session{ctrl: admin.ctrl}
	other := &Session{ctrl: newAdminController(2, "test", "host-b", "v1")}
	res := IOResult{SCT: SCTGeneric, SC: SCNamespaceNotReady, retryable: true}
	req := &Request{payload: make([]byte, 512)}
	req.payload[0] = 1
	req.capsule.D10 = 0x16
	admin.handleSetFeatures(req)
	if (<-admin.respCh).resp.Status != 0 {
		t.Fatal("enable failed")
	}
	if io.completionStatus(res) != (res.completionStatus()|2<<12) || other.completionStatus(res) != res.completionStatus() {
		t.Fatal("negotiation not controller-scoped")
	}
	get := &Request{}
	get.capsule.D10 = 0x16 | 1<<8
	admin.handleGetFeatures(get)
	if got := (<-admin.respCh).c2hData; len(got) != 512 || got[0] != 0 {
		t.Fatal("default ACRE not zero")
	}
	admin.ctrl.setCC(1)
	admin.ctrl.setCC(0)
	if io.completionStatus(res) != res.completionStatus() {
		t.Fatal("controller reset retained ACRE")
	}
}
