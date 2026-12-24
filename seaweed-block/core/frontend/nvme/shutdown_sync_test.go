package nvme

import (
	"bytes"
	"context"
	"errors"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

func TestNormalShutdownCompletesOnlyAfterTheBackendSync(t *testing.T) {
	const enabled, normal, abrupt = 0x00460001, 1 << 14, 2 << 14
	var logs bytes.Buffer
	b := &flushErrorBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), syncErr: errors.New("injected Sync failure")}
	s := &Session{
		ctrl:    newAdminController(1, "nqn.test", "nqn.host", "v1"),
		handler: NewIOHandler(HandlerConfig{Backend: b}),
		logger:  log.New(&logs, "", 0),
		respCh:  make(chan *response, 8),
		done:    make(chan struct{}),
	}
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
	b.syncErr = errors.New("injected Sync failure")
	if csts := setCC(enabled | abrupt); csts != 0x9 {
		t.Fatalf("abrupt shutdown: CSTS=0x%x want 0x9 (complete without a Sync)", csts)
	}
}

func TestShutdownSyncCompletesOnlyTheShutdownItBeganFor(t *testing.T) {
	const enabled, normal = 0x00460001, 1 << 14
	c := newAdminController(1, "nqn.test", "nqn.host", "v1")
	c.setCC(enabled)
	_, first := c.setCC(enabled | normal)
	c.setCC(0)
	c.setCC(enabled)
	_, second := c.setCC(enabled | normal)
	if csts := c.completeShutdown(first); csts != 0x5 {
		t.Fatalf("Sync of an earlier shutdown: CSTS=0x%x want 0x5 (processing)", csts)
	}
	if csts := c.completeShutdown(second); csts != 0x9 {
		t.Fatalf("Sync of the current shutdown: CSTS=0x%x want 0x9 (complete)", csts)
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
