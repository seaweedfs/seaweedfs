package nvme

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

func TestNormalShutdownCompletesOnlyAfterTheBackendSync(t *testing.T) {
	const enabled, normal, abrupt = 0x00460001, 1 << 14, 2 << 14
	var logs bytes.Buffer
	b := &flushErrorBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), syncErr: errors.New("injected Sync failure")}
	counted := &syncCountingBackend{Backend: b}
	s := &Session{
		ctrl:    newAdminController(1, "nqn.test", "nqn.host", "v1"),
		handler: NewIOHandler(HandlerConfig{Backend: counted}),
		logger:  log.New(&logs, "", 0),
		respCh:  make(chan *response, 8),
		done:    make(chan struct{}),
	}
	s.ctrl.noteWrite()
	setCC := func(cc uint32) uint32 {
		req := &Request{}
		req.capsule.D11 = propCC
		req.capsule.D12 = cc
		if err := s.handlePropertySet(context.Background(), req); err != nil {
			t.Fatalf("PropertySet(CC=0x%x): %v", cc, err)
		}
		s.cmdWg.Wait()
		if resp := <-s.respCh; resp.resp.Status != 0 {
			t.Fatalf("PropertySet(CC=0x%x) status=%#x", cc, resp.resp.Status)
		}
		return s.ctrl.getCSTS()
	}
	setCC(enabled)
	if csts := setCC(enabled | normal); csts != 0x5 {
		t.Fatalf("normal shutdown with a failed Sync: CSTS=0x%x want 0x5 (processing)", csts)
	}
	if !strings.Contains(logs.String(), "injected Sync failure") {
		t.Fatalf("log %q misses the Sync failure", logs.String())
	}
	b.syncErr = nil
	if csts := setCC(enabled | normal); csts != 0x9 {
		t.Fatalf("normal shutdown after a Sync: CSTS=0x%x want 0x9 (complete)", csts)
	}
	setCC(0)
	setCC(enabled)
	s.ctrl.noteWrite()
	syncs := counted.syncs.Load()
	if csts := setCC(enabled | abrupt); csts != 0x9 || counted.syncs.Load() != syncs {
		t.Fatalf("abrupt shutdown: CSTS=0x%x Syncs=%d, want 0x9 without a Sync", csts, counted.syncs.Load()-syncs)
	}
}

func TestShutdownSyncCompletesOnlyAShutdownStillAskedFor(t *testing.T) {
	const enabled, normal = 0x00460001, 1 << 14
	c := newAdminController(1, "nqn.test", "nqn.host", "v1")
	c.noteWrite()
	c.setCC(enabled)
	c.setCC(enabled | normal)
	if !c.beginShutdownSync(true) {
		t.Fatal("a shutdown with an unsynced write runs no Sync")
	}
	acked, _ := c.unsyncedWrites()
	c.setCC(0)
	if !c.endShutdownSync(acked, true) || c.getCSTS() != 0 {
		t.Fatalf("Sync of a shutdown reset since: CSTS=0x%x want 0", c.getCSTS())
	}

	c.setCC(enabled)
	c.noteWrite()
	c.setCC(enabled | normal)
	if !c.beginShutdownSync(true) {
		t.Fatal("a shutdown with an unsynced write runs no Sync")
	}
	acked, _ = c.unsyncedWrites()
	c.setCC(0)
	c.setCC(enabled)
	c.noteWrite()
	c.setCC(enabled | normal)
	if c.beginShutdownSync(true) {
		t.Fatal("a second shutdown Sync runs beside the first")
	}
	if c.endShutdownSync(acked, true) || c.getCSTS() != 0x5 {
		t.Fatalf("Sync that misses a write acknowledged since: CSTS=0x%x want 0x5 and another Sync", c.getCSTS())
	}
	acked, _ = c.unsyncedWrites()
	if !c.endShutdownSync(acked, true) || c.getCSTS() != 0x9 {
		t.Fatalf("Sync that covers every write: CSTS=0x%x want 0x9", c.getCSTS())
	}

	c.setCC(0)
	c.setCC(enabled)
	c.noteWrite()
	c.setCC(enabled | normal)
	if !c.beginShutdownSync(true) {
		t.Fatal("a shutdown with an unsynced write runs no Sync")
	}
	c.setCC(enabled | normal)
	if c.beginShutdownSync(true) {
		t.Fatal("a second shutdown Sync runs beside the first")
	}
	if c.endShutdownSync(0, false) {
		t.Fatal("a failed Sync is not retried for a shutdown asked for again")
	}
	c.setCC(enabled | normal)
	c.beginShutdownSync(true)
	c.setCC(enabled | 2<<14)
	if !c.endShutdownSync(0, false) || c.getCSTS() != 0x9 {
		t.Fatalf("a failed Sync after an abrupt shutdown: CSTS=0x%x, want 0x9 and no retry", c.getCSTS())
	}
}

type blockingSyncBackend struct {
	frontend.Backend
	started chan struct{}
}

func (b *blockingSyncBackend) Sync(ctx context.Context) error {
	close(b.started)
	<-ctx.Done()
	return ctx.Err()
}

func TestShutdownSyncLeavesTheReceiveLoopFree(t *testing.T) {
	const enabled, normal = 0x00460001, 1 << 14
	b := &blockingSyncBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), started: make(chan struct{})}
	s := &Session{
		ctrl:    newAdminController(1, "nqn.test", "nqn.host", "v1"),
		handler: NewIOHandler(HandlerConfig{Backend: b}),
		respCh:  make(chan *response, 8),
		done:    make(chan struct{}),
	}
	s.ctrl.noteWrite()
	ctx, disconnect := context.WithCancel(context.Background())
	for _, cc := range []uint32{enabled, enabled | normal} {
		answered := make(chan error, 1)
		go func() {
			req := &Request{}
			req.capsule.D11 = propCC
			req.capsule.D12 = cc
			answered <- s.handlePropertySet(ctx, req)
		}()
		select {
		case err := <-answered:
			if err != nil {
				t.Fatalf("PropertySet(CC=0x%x): %v", cc, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("PropertySet(CC=0x%x) waits for the Sync", cc)
		}
		<-s.respCh
	}
	<-b.started
	if csts := s.ctrl.getCSTS(); csts != 0x5 {
		t.Fatalf("Sync running: CSTS=0x%x want 0x5 (processing)", csts)
	}
	disconnect()
	s.cmdWg.Wait()
	if csts := s.ctrl.getCSTS(); csts != 0x5 {
		t.Fatalf("Sync stopped by a disconnect: CSTS=0x%x want 0x5 (processing)", csts)
	}
}

func TestShutdownSyncDoesNotStartAfterADisconnect(t *testing.T) {
	const enabled, normal = 0x00460001, 1 << 14
	b := &syncCountingBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})}
	s := &Session{
		ctrl:    newAdminController(1, "nqn.test", "nqn.host", "v1"),
		handler: NewIOHandler(HandlerConfig{Backend: b}),
		respCh:  make(chan *response, 8),
		done:    make(chan struct{}),
	}
	s.ctrl.noteWrite()
	ctx, disconnect := context.WithCancel(context.Background())
	disconnect()
	for _, cc := range []uint32{enabled, enabled | normal} {
		req := &Request{}
		req.capsule.D11 = propCC
		req.capsule.D12 = cc
		if err := s.handlePropertySet(ctx, req); err != nil {
			t.Fatalf("PropertySet(CC=0x%x): %v", cc, err)
		}
		<-s.respCh
	}
	s.cmdWg.Wait()
	if csts, n := s.ctrl.getCSTS(), b.syncs.Load(); csts != 0x5 || n != 0 {
		t.Fatalf("after a disconnect: CSTS=0x%x Syncs=%d, want 0x5 (processing) and no Sync", csts, n)
	}
}

func TestPropertySetOnAnIOQueueIsRefused(t *testing.T) {
	const enabled, normal = 0x00460001, 1 << 14
	ctrl := newAdminController(1, "nqn.test", "nqn.host", "v1")
	ctrl.setCC(enabled)
	s := &Session{ctrl: ctrl, qid: 1, respCh: make(chan *response, 1), done: make(chan struct{})}
	req := &Request{}
	req.capsule.D11 = propCC
	req.capsule.D12 = enabled | normal
	if err := s.handlePropertySet(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if status, want := (<-s.respCh).resp.Status, MakeStatusField(SCTGeneric, SCInvalidOpcode, true); status != want {
		t.Fatalf("PropertySet on an I/O queue: status=%#x want %#x (Invalid Command Opcode)", status, want)
	}
	if csts := ctrl.getCSTS(); csts != 0x1 {
		t.Fatalf("PropertySet on an I/O queue changed CSTS to 0x%x", csts)
	}
}

// gatedSyncBackend holds each Sync until release or the end of its context.
type gatedSyncBackend struct {
	frontend.Backend
	syncs   atomic.Int32
	release chan struct{}
}

func (b *gatedSyncBackend) Sync(ctx context.Context) error {
	b.syncs.Add(1)
	select {
	case <-b.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestRepeatedShutdownsShareOneSync(t *testing.T) {
	const enabled, normal = 0x00460001, 1 << 14
	synctest.Test(t, func(t *testing.T) {
		b := &gatedSyncBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), release: make(chan struct{})}
		s := &Session{
			ctrl:    newAdminController(1, "nqn.test", "nqn.host", "v1"),
			handler: NewIOHandler(HandlerConfig{Backend: b}),
			respCh:  make(chan *response, 8),
			done:    make(chan struct{}),
		}
		s.ctrl.noteWrite()
		for _, cc := range []uint32{enabled, enabled | normal, enabled | normal, enabled | normal} {
			req := &Request{}
			req.capsule.D11 = propCC
			req.capsule.D12 = cc
			if err := s.handlePropertySet(context.Background(), req); err != nil {
				t.Fatalf("PropertySet(CC=0x%x): %v", cc, err)
			}
			<-s.respCh
			synctest.Wait()
		}
		if n := b.syncs.Load(); n != 1 {
			t.Fatalf("three shutdowns during a stalled Sync run %d Syncs, want 1", n)
		}
		close(b.release)
		s.cmdWg.Wait()
		if csts, n := s.ctrl.getCSTS(), b.syncs.Load(); csts != 0x9 || n != 1 {
			t.Fatalf("after the Sync: CSTS=0x%x Syncs=%d, want 0x9 after one Sync", csts, n)
		}
	})
}

func TestShutdownSyncEndsWithTheSession(t *testing.T) {
	const enabled, normal = 0x00460001, 1 << 14
	b := &gatedSyncBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), release: make(chan struct{})}
	conn, target := net.Pipe()
	defer conn.Close()
	s := newSession(target, NewIOHandler(HandlerConfig{Backend: b}), nil, "", nil)
	s.ctrl = newAdminController(1, "nqn.test", "nqn.host", "v1")
	s.ctrl.noteWrite()
	s.connected.Store(true)
	h := &ioQueueHost{Conn: conn, r: NewReader(conn), w: NewWriter(conn), ended: make(chan error, 1)}
	go func() { h.ended <- s.serve(context.Background()) }()
	if err := h.w.SendHeaderOnly(pduICReq, &ICRequest{}, icBodySize); err != nil {
		t.Fatal(err)
	}
	h.receive(t, pduICResp, &ICResponse{})
	for _, cc := range []uint32{enabled, enabled | normal} {
		if err := h.w.SendHeaderOnly(pduCapsuleCmd, &CapsuleCommand{OpCode: adminFabric, FCType: fcPropertySet, D11: propCC, D12: cc}, capsuleCmdSize); err != nil {
			t.Fatal(err)
		}
		h.receive(t, pduCapsuleResp, &CapsuleResponse{})
	}
	ctx, cancel := waits.Deadline(t, t.Context(), 5*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "the shutdown starts its Sync", time.Millisecond, func(context.Context) (bool, error) { return b.syncs.Load() != 0, nil }); err != nil {
		t.Fatal(err)
	}
	h.Close()
	select {
	case <-h.ended:
	case <-time.After(5 * time.Second):
		t.Fatal("the session waits for the shutdown Sync after the host disconnected")
	}
}

type syncCountingBackend struct {
	frontend.Backend
	syncs atomic.Int32
}

func (b *syncCountingBackend) Sync(ctx context.Context) error {
	b.syncs.Add(1)
	return b.Backend.Sync(ctx)
}

type standbyANA struct{}

func (standbyANA) ANAState() ANAState     { return ANANonOptimized }
func (standbyANA) ANAGroupID() uint32     { return 1 }
func (standbyANA) ANAChangeCount() uint64 { return 0 }

func TestShutdownSyncCoversTheWritesOfEveryQueue(t *testing.T) {
	const enabled, normal = 0x00460001, 1 << 14
	b := &syncCountingBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})}
	ctrl := newAdminController(1, "nqn.test", "nqn.host", "v1")
	session := func(cfg HandlerConfig, qid uint16) *Session {
		cfg.Backend = b
		return &Session{ctrl: ctrl, handler: NewIOHandler(cfg), qid: qid, respCh: make(chan *response, 8), done: make(chan struct{})}
	}
	io := session(HandlerConfig{}, 1)
	admin := session(HandlerConfig{ANA: standbyANA{}, MetadataOnly: true}, 0)
	expectSuccess := func(s *Session, what string) {
		if status := (<-s.respCh).resp.Status; status != 0 {
			t.Fatalf("%s status=%#x", what, status)
		}
	}
	write := func() {
		io.handleWrite(context.Background(), &Request{payload: make([]byte, 512), receivedAt: time.Now(), capsule: CapsuleCommand{OpCode: ioWrite, NSID: 1}})
		expectSuccess(io, "Write")
	}
	shutdown := func() uint32 {
		for _, cc := range []uint32{0, enabled, enabled | normal} {
			req := &Request{}
			req.capsule.D11 = propCC
			req.capsule.D12 = cc
			if err := admin.handlePropertySet(context.Background(), req); err != nil {
				t.Fatalf("PropertySet(CC=0x%x): %v", cc, err)
			}
			admin.cmdWg.Wait()
			expectSuccess(admin, "PropertySet")
		}
		return ctrl.getCSTS()
	}

	write()
	if csts, syncs := shutdown(), b.syncs.Load(); csts != 0x9 || syncs != 1 {
		t.Fatalf("shutdown on a standby path after a write on an IO queue: CSTS=0x%x Syncs=%d, want 0x9 after one Sync", csts, syncs)
	}
	if csts, syncs := shutdown(), b.syncs.Load(); csts != 0x9 || syncs != 1 {
		t.Fatalf("shutdown with every write synced: CSTS=0x%x Syncs=%d, want 0x9 and no other Sync", csts, syncs)
	}
	write()
	io.dispatchIO(context.Background(), &Request{capsule: CapsuleCommand{OpCode: ioFlush, NSID: 1}})
	expectSuccess(io, "Flush")
	if csts, syncs := shutdown(), b.syncs.Load(); csts != 0x9 || syncs != 2 {
		t.Fatalf("shutdown after a Flush: CSTS=0x%x Syncs=%d, want 0x9 and no Sync after the Flush", csts, syncs)
	}
}

func TestReleasingAnOldControllerKeepsItsSuccessor(t *testing.T) {
	rec := testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})
	tg := NewTarget(TargetConfig{VolumeID: "v1", Provider: testback.NewStaticProvider(rec)})
	old := tg.allocAdminController("nqn.test", "nqn.host", "v1")
	tg.nextCntlID = old.cntlID
	successor := tg.allocAdminController("nqn.test", "nqn.host", "v1")
	tg.releaseAdminController(old)
	if got := tg.lookupAdminController(successor.cntlID); got != successor {
		t.Fatalf("releasing the old controller %d removed its successor with the same ID", old.cntlID)
	}
	tg.releaseAdminController(successor)
	if got := tg.lookupAdminController(successor.cntlID); got != nil {
		t.Fatalf("controller %d still registered after its release", successor.cntlID)
	}
}
