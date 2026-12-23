package volume

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// suspendableClock is a host's two clocks: the one Go's time.Time compares
// (CLOCK_MONOTONIC on Linux, which stops while the host is suspended) and the
// time since boot, which counts suspended time.
type suspendableClock struct {
	now    time.Time
	boot   time.Duration
	broken bool // the boot clock cannot be read
}

func (c *suspendableClock) readBoot() (time.Duration, error) {
	if c.broken {
		return 0, errors.New("test: clock_gettime failed")
	}
	return c.boot, nil
}

func newSuspendableClock() *suspendableClock {
	return &suspendableClock{now: time.Now(), boot: time.Hour}
}

func (c *suspendableClock) awake(d time.Duration)   { c.now, c.boot = c.now.Add(d), c.boot+d }
func (c *suspendableClock) suspend(d time.Duration) { c.boot += d }

// pausingStore runs during in the middle of an operation, after its admission.
type pausingStore struct {
	*memorywal.Store
	during func()
}

func (s *pausingStore) pause() {
	if s.during != nil {
		s.during()
	}
}

func (s *pausingStore) Write(lba uint32, data []byte) (uint64, error) {
	defer s.pause()
	return s.Store.Write(lba, data)
}

func (s *pausingStore) Read(lba uint32) ([]byte, error) {
	defer s.pause()
	return s.Store.Read(lba)
}

func (s *pausingStore) Sync() (uint64, error) {
	defer s.pause()
	return s.Store.Sync()
}

// pausingObserver replicates nothing; its Sync is the whole flush.
type pausingObserver struct{ store *pausingStore }

func (pausingObserver) Observe(context.Context, uint32, uint64, []byte) error { return nil }
func (o pausingObserver) Sync(context.Context, uint64) error {
	defer o.store.pause()
	return nil
}

type leasedHolder struct {
	guard   *WorkspaceLeaseGuard
	backend *durable.StorageBackend
	store   *pausingStore
	revoke  bool         // the next renewals answer Revoking
	renew   func()       // runs during a renewal call, before its reply
	drain   func()       // runs while the guard stops the frontend
	acks    int          // clean revocation ACKs sent
	acked   func() error // the master's answer to an ACK
}

// newLeasedHolder is a workspace primary behind the host's own projection
// view, with a lease of the given validity granted.
func newLeasedHolder(t *testing.T, clock *suspendableClock, validity time.Duration) *leasedHolder {
	t.Helper()
	h := newHolder(t, clock, validity)
	if err := h.guard.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := h.write(); err != nil {
		t.Fatalf("fixture: a write under a held lease: %v", err)
	}
	return h
}

// newHolder is newLeasedHolder before its first grant.
func newHolder(t *testing.T, clock *suspendableClock, validity time.Duration) *leasedHolder {
	t.Helper()
	h := &leasedHolder{renew: func() {}, drain: func() {}, acked: func() error { return nil }}
	client := workspaceTestClient{renew: func() (*control.WorkspaceLeaseFact, error) {
		h.renew()
		return &control.WorkspaceLeaseFact{VolumeId: "v", ReplicaId: "r", Epoch: 1, ValidForNs: int64(validity), Revoking: h.revoke}, nil
	}, ack: func() error { h.acks++; return h.acked() }}
	var err error
	h.guard, err = NewWorkspaceLeaseGuard(workspaceTestView{}, client, &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r", Epoch: 1},
		func(context.Context) (uint64, error) { h.drain(); return 7, nil }, func() time.Time { return clock.now })
	if err != nil {
		t.Fatal(err)
	}
	h.guard.boot = clock.readBoot
	view := NewAdapterProjectionView(&mutableProjector{p: engine.ReplicaProjection{Mode: engine.ModeHealthy, Epoch: 1}}, "v", "r", nil)
	view.workspaceRequired = true
	view.workspaceGuard.Store(h.guard)
	h.store = &pausingStore{Store: memorywal.NewStore(8, 4096)}
	t.Cleanup(func() { _ = h.store.Close() })
	h.backend = durable.NewStorageBackend(h.store, view, frontend.Identity{VolumeID: "v", ReplicaID: "r", Epoch: 1})
	h.backend.SetOperational(true, "test: attached")
	return h
}

func (h *leasedHolder) write() error {
	_, err := h.backend.Write(context.Background(), 0, make([]byte, 4096))
	return err
}

const (
	testLease = 20 * time.Second
	testPast  = 2 * time.Minute // beyond the lease, the skew and a forced move
)

// M-BLK-REPL-020 r1.2, A-HOLDER-LAG (row t_lag_beyond_margin): the holder's
// lease runs on a clock that counts suspended time. Admission.
func TestWorkspaceLeaseEndsDuringAHostSuspend(t *testing.T) {
	for name, pass := range map[string]func(*suspendableClock, time.Duration){
		"control: awake": (*suspendableClock).awake,
		"suspended":      (*suspendableClock).suspend,
	} {
		t.Run(name, func(t *testing.T) {
			clock := newSuspendableClock()
			h := newLeasedHolder(t, clock, testLease)
			pass(clock, testLease-time.Second)
			if err := h.write(); err != nil {
				t.Fatalf("a write within the lease: %v", err)
			}
			pass(clock, testPast)
			if err := h.write(); !errors.Is(err, frontend.ErrStalePrimary) {
				t.Errorf("a write after the lease: %v, want ErrStalePrimary", err)
			}
			if err := h.guard.Refresh(context.Background()); err == nil || h.guard.Held() {
				t.Errorf("a renewal after the lease reopened the guard (err=%v)", err)
			}
		})
	}
}

// NoOldAck at completion: an operation admitted under the lease and finished
// after it is not acknowledged. A revocation inside the lease is the control:
// the drain finishes admitted work, and a planned move fails no write.
func TestWorkspaceLeaseIsCheckedBeforeAnAdmittedOperationIsAcknowledged(t *testing.T) {
	for _, tc := range []struct {
		name   string
		during func(*leasedHolder, *suspendableClock)
		acked  bool
	}{
		{"control: revoked within the lease", func(h *leasedHolder, _ *suspendableClock) {
			h.revoke = true
			_ = h.guard.Refresh(context.Background())
		}, true},
		{"control: a suspend within the lease", func(_ *leasedHolder, c *suspendableClock) { c.suspend(time.Second) }, true},
		{"the lease ends awake", func(_ *leasedHolder, c *suspendableClock) { c.awake(testPast) }, false},
		{"the lease ends in a suspend", func(_ *leasedHolder, c *suspendableClock) { c.suspend(testPast) }, false},
		{"the clock fails after a suspend", func(_ *leasedHolder, c *suspendableClock) { c.suspend(testPast); c.broken = true }, false},
		{"the clock failed once meanwhile", func(h *leasedHolder, c *suspendableClock) {
			c.broken = true
			_ = h.guard.Held()
			c.broken = false
		}, false},
	} {
		for op, run := range map[string]func(*leasedHolder) error{
			"write": (*leasedHolder).write,
			"flush": func(h *leasedHolder) error { return h.backend.Sync(context.Background()) },
			"replicated flush": func(h *leasedHolder) error {
				if err := h.backend.SetWriteObserver(pausingObserver{h.store}); err != nil {
					return fmt.Errorf("fixture: %w", err)
				}
				return h.backend.Sync(context.Background())
			},
			"read": func(h *leasedHolder) error {
				_, err := h.backend.Read(context.Background(), 0, make([]byte, 4096))
				return err
			},
		} {
			t.Run(tc.name+"/"+op, func(t *testing.T) {
				clock := newSuspendableClock()
				h := newLeasedHolder(t, clock, testLease)
				paused := false
				h.store.during = func() { paused = true; tc.during(h, clock) }
				err := run(h)
				if !paused {
					t.Fatal("the operation never reached the store: nothing was tested")
				}
				if acked := err == nil; acked != tc.acked {
					t.Errorf("acknowledged=%v, want %v (err=%v)", acked, tc.acked, err)
				}
				if err != nil && (!errors.Is(err, frontend.ErrStalePrimary) || !errors.Is(err, frontend.ErrEffectUncertain)) {
					t.Errorf("err=%v, want ErrStalePrimary that says the effect is uncertain", err)
				}
			})
		}
	}
}

// A grant, a renewal and a clean revocation ACK each need a boot clock that
// reads, and a lease that did not end while the host was suspended in between.
func TestWorkspaceLeaseNeedsTheBootClockToGrantRenewAndAck(t *testing.T) {
	past := func(c *suspendableClock) { c.suspend(testPast) }
	fail := func(c *suspendableClock) { c.broken = true }
	for _, tc := range []struct {
		name        string
		granted     bool
		before      func(*suspendableClock)
		during      func(*suspendableClock)
		wantServing bool
	}{
		{name: "control: first grant", wantServing: true},
		{name: "control: renewal", granted: true, wantServing: true},
		{name: "first grant, the clock fails before the call", before: fail},
		{name: "first grant, the clock fails during the call", during: fail},
		{name: "first grant, a suspend during the call outlasts it", during: past},
		{name: "renewal, the clock fails before the call", granted: true, before: fail},
		{name: "renewal, the clock fails during the call", granted: true, during: fail},
		{name: "renewal, a suspend during the call outlasts both leases", granted: true, during: past},
		{name: "control: renewal, a suspend during the call within the old lease", granted: true,
			before: func(c *suspendableClock) { c.awake(testLease - 5*time.Second) },
			during: func(c *suspendableClock) { c.suspend(4 * time.Second) }, wantServing: true},
		{name: "renewal, a suspend during the call outlasts the old lease only", granted: true,
			before: func(c *suspendableClock) { c.awake(testLease - 5*time.Second) },
			during: func(c *suspendableClock) { c.suspend(6 * time.Second) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newSuspendableClock()
			h := newHolder(t, clock, testLease)
			if tc.granted {
				h = newLeasedHolder(t, clock, testLease)
			}
			if tc.before != nil {
				tc.before(clock)
			}
			if tc.during != nil {
				h.renew = func() { tc.during(clock) }
			}
			err := h.guard.Refresh(context.Background())
			clock.broken = false // a later good reading must not reopen the guard
			if (err == nil) != tc.wantServing || h.guard.Held() != tc.wantServing {
				t.Errorf("renewal err=%v, held=%v, want serving=%v", err, h.guard.Held(), tc.wantServing)
			}
			if werr := h.write(); (werr == nil) != tc.wantServing {
				t.Errorf("a write after it: %v, want acknowledged=%v", werr, tc.wantServing)
			}
		})
	}
	for _, tc := range []struct {
		name  string
		drain func(*suspendableClock)
		acks  int
	}{
		{"control: revoked, drained in time", func(*suspendableClock) {}, 1},
		{"revoked, the clock fails in the drain", fail, 0},
		{"revoked, a suspend in the drain", past, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newSuspendableClock()
			h := newLeasedHolder(t, clock, testLease)
			h.revoke, h.drain = true, func() { tc.drain(clock) }
			err := h.guard.Refresh(context.Background())
			clock.broken = false
			_ = h.guard.Refresh(context.Background())
			if tc.acks == 0 && (err == nil || h.acks != 0) || tc.acks > 0 && (err != nil || h.acks == 0) {
				t.Errorf("clean ACKs=%d err=%v, want a clean ACK: %v", h.acks, err, tc.acks > 0)
			}
		})
	}
}

// An ACK without an answer is not sent again once the lease ended in a suspend.
func TestWorkspaceLeaseEndsInASuspendBetweenTwoAcks(t *testing.T) {
	for name, pass := range map[string]time.Duration{"control: within the lease": time.Second, "past the lease": testPast} {
		t.Run(name, func(t *testing.T) {
			clock := newSuspendableClock()
			clock.now = time.Now() // leaseCtx is on the real clock
			h := newLeasedHolder(t, clock, testLease)
			h.revoke = true
			h.acked = func() error {
				if h.acks > 1 {
					return nil
				}
				clock.suspend(pass)
				return status.Error(codes.Unavailable, "test: no answer")
			}
			err := h.guard.Refresh(context.Background())
			want := 1
			if pass < testLease {
				want = 2
			}
			if h.acks != want || (err == nil) != (want == 2) {
				t.Errorf("ACK calls=%d err=%v after a suspend of %s, want %d calls", h.acks, err, pass, want)
			}
		})
	}
}

// What the boot clock adds to one lease check, on the host's real clocks. Every
// operation asks at its admission and again before it is acknowledged.
func BenchmarkWorkspaceLeaseCheck(b *testing.B) {
	for name, boot := range map[string]func() (time.Duration, error){
		"boot clock":     hostBootTime,
		"monotonic only": func() (time.Duration, error) { return 0, nil },
	} {
		b.Run(name, func(b *testing.B) {
			started, err := boot()
			if err != nil {
				b.Fatal(err)
			}
			g := &WorkspaceLeaseGuard{now: time.Now, boot: boot, until: time.Now().Add(time.Hour), untilBoot: started + time.Hour}
			for b.Loop() {
				if !g.Held() {
					b.Fatal("not held")
				}
			}
		})
	}
}
