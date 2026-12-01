package authority

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// GREEN-gating controls for the #205 fix (design r1 section 8).

// hookStore runs before (an error is a known no-write) and after (an error
// after the real Put is an unknown outcome: the record landed) hooks.
type hookStore struct {
	AuthorityStore
	before atomic.Pointer[func(DurableRecord) error]
	after  atomic.Pointer[func(DurableRecord) error]
}

func (s *hookStore) Put(r DurableRecord) error {
	if f := s.before.Load(); f != nil {
		if err := (*f)(r); err != nil {
			return err
		}
	}
	if err := s.AuthorityStore.Put(r); err != nil {
		return err
	}
	if f := s.after.Load(); f != nil {
		return (*f)(r)
	}
	return nil
}

func (s *hookStore) setBefore(f func(DurableRecord) error) { s.before.Store(&f) }
func (s *hookStore) setAfter(f func(DurableRecord) error)  { s.after.Store(&f) }

type testClock struct{ ns atomic.Int64 }

func newTestClock() *testClock {
	c := &testClock{}
	c.ns.Store(time.Unix(1000, 0).UnixNano())
	return c
}
func (c *testClock) now() time.Time { return time.Unix(0, c.ns.Load()) }
func (c *testClock) at(sec float64) {
	c.ns.Store(time.Unix(1000, 0).Add(time.Duration(sec * float64(time.Second))).UnixNano())
}
func (c *testClock) sec(sec float64) time.Time {
	return time.Unix(1000, 0).Add(time.Duration(sec * float64(time.Second)))
}

// newLeasePublisher joins extenders on cleanup, before the store closes
// (newTempStore registers its Close first, so it runs later).
func newLeasePublisher(t *testing.T, store AuthorityStore, ttl time.Duration, c *testClock) *Publisher {
	t.Helper()
	p := NewPublisher(nil, WithStore(store), WithWorkspaceLeaseConfig(ttl, c.now))
	return p
}

func bindAndGrant(t *testing.T, p *Publisher, volume, replica string) WorkspaceLease {
	t.Helper()
	if err := p.apply(AssignmentAsk{VolumeID: volume, ReplicaID: replica, DataAddr: "d", CtrlAddr: "c", Intent: IntentBind}); err != nil {
		t.Fatal(err)
	}
	l, err := p.RenewWorkspaceLease(context.Background(), volume, replica, 1)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// assertLeaseViewMatches checks INV-LEASE-VIEW-001: with p.mu held, every
// volume's view equals derive(published state).
func assertLeaseViewMatches(t *testing.T, p *Publisher, what string) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	vols := map[string]bool{}
	for k := range p.state {
		vols[k.volumeID] = true
	}
	for v := range p.workspace {
		vols[v] = true
	}
	for v := range p.workspaceUncertain {
		vols[v] = true
	}
	p.leaseMu.Lock()
	for v := range p.leaseViews {
		vols[v] = true
	}
	p.leaseMu.Unlock()
	for v := range vols {
		want := p.deriveLeaseLocked(v)
		p.leaseMu.Lock()
		var got leaseDerived
		if lv := p.leaseViews[v]; lv != nil {
			got = lv.d
		}
		p.leaseMu.Unlock()
		if got != want {
			t.Fatalf("%s: INV-LEASE-VIEW-001 broken for %s:\n view   %+v\n derive %+v", what, v, got, want)
		}
	}
}

func forcedMove(volume, id string) (WorkspaceMoveRequest, WorkspaceHead) {
	return WorkspaceMoveRequest{RequestID: id, VolumeID: volume, ExpectedReplicaID: "r", TargetReplicaID: "r", ExpectedHost: "old", TargetHost: "new", ExpectedEpoch: 1, TargetDataAddr: "nd", TargetCtrlAddr: "nc", Kind: "forced", Force: true},
		WorkspaceHead{Gen: 7, Epoch: 1, Holder: "old/r", RemoteLSN: 42}
}

// The view equals derive(published) after every writer kind: bind, first
// grant, extension, endpoint refresh, revocation, ACK, clean move issue, a
// move reservation whose issue write fails (uncertain via apply), a failed
// extension (uncertain via persistWorkspaceLocked), reload and close.
func TestWorkspaceLeaseViewMatchesDeriveAfterEveryWriter(t *testing.T) {
	disk, _ := newTempStore(t)
	hs := &hookStore{AuthorityStore: disk}
	c := newTestClock()
	p := newLeasePublisher(t, hs, 30*time.Second, c)
	check := func(what string) { t.Helper(); assertLeaseViewMatches(t, p, what) }
	ctx := context.Background()
	check("empty")
	for _, v := range []string{"v", "w", "x"} {
		if err := p.apply(AssignmentAsk{VolumeID: v, ReplicaID: "r", DataAddr: "d", CtrlAddr: "c", Intent: IntentBind}); err != nil {
			t.Fatal(err)
		}
	}
	check("bind")
	if err := p.apply(AssignmentAsk{VolumeID: "x", ReplicaID: "r", DataAddr: "d1", CtrlAddr: "c", Intent: IntentRefreshEndpoint}); err != nil {
		t.Fatal(err)
	}
	check("endpoint refresh, not enrolled")
	for _, v := range []string{"v", "w", "x"} {
		if _, err := p.RenewWorkspaceLease(ctx, v, "r", 1); err != nil {
			t.Fatal(err)
		}
	}
	check("first grants")
	firstH := p.WorkspaceState("v").Lease.ExpiresAtNS
	c.at(10)
	if _, err := p.RenewWorkspaceLease(ctx, "v", "r", 1); err != nil {
		t.Fatal(err)
	}
	if got := p.WorkspaceState("v").Lease.ExpiresAtNS; got != c.sec(55).UnixNano() || got <= firstH {
		t.Fatalf("extension did not publish trigger+1.5*TTL: %d", got)
	}
	check("extension")
	if err := p.apply(AssignmentAsk{VolumeID: "v", ReplicaID: "r", DataAddr: "d2", CtrlAddr: "c", Intent: IntentRefreshEndpoint}); err != nil {
		t.Fatal(err)
	}
	check("endpoint refresh, enrolled")
	if err := p.BeginWorkspaceRevocation(ctx, "v", "r", 1); err != nil {
		t.Fatal(err)
	}
	check("revocation")
	if err := p.AckWorkspaceRevocation(ctx, "v", WorkspaceRevokeAck{ReplicaID: "r", Epoch: 1, HeadGen: 7, Holder: "old/r", RemoteLSN: 42}, WorkspaceHead{Detached: true, Epoch: 1, Holder: "old/r", RemoteLSN: 42}); err != nil {
		t.Fatal(err)
	}
	check("ack")
	clean := WorkspaceMoveRequest{RequestID: "clean", VolumeID: "v", ExpectedReplicaID: "r", TargetReplicaID: "r", ExpectedHost: "old", TargetHost: "new", ExpectedEpoch: 1, TargetDataAddr: "nd", TargetCtrlAddr: "nc", Kind: "clean"}
	if _, err := p.MoveWorkspace(ctx, clean, WorkspaceHead{Gen: 7, Epoch: 1, Holder: "old/r", RemoteLSN: 42, Detached: true}); err != nil {
		t.Fatal(err)
	}
	check("clean move issued")
	// The issue replaces the old holder's deadline with the new holder's
	// first grant: issue time (10 s) + TTL.
	if got := p.leaseDeadlineLockedForTest("v"); !got.Equal(c.sec(40)) {
		t.Fatalf("move issue deadline %s; want the new holder's issue+TTL %s", got, c.sec(40))
	}
	// w: forced move whose issue write fails after the reservation persisted.
	c.at(30 + 15 + 20 + 1) // past w's horizon (45) + skew (20)
	hs.setBefore(func(r DurableRecord) error {
		if r.VolumeID == "w" && r.Workspace != nil && len(r.Workspace.Moves) > 0 && r.Workspace.Moves[len(r.Workspace.Moves)-1].Issued {
			return errors.New("injected issue write failure")
		}
		return nil
	})
	q, h := forcedMove("w", "forced-w")
	if _, err := p.MoveWorkspace(ctx, q, h); err == nil {
		t.Fatal("injected issue failure ignored")
	}
	check("move reservation, failed issue (uncertain via apply)")
	if st := p.WorkspaceState("w"); len(st.Moves) != 1 || st.Moves[0].Issued {
		t.Fatalf("reservation not published: %+v", st)
	}
	check("close")
	reloaded := newLeasePublisher(t, disk, 30*time.Second, c)
	assertLeaseViewMatches(t, reloaded, "reload")
}

func (p *Publisher) leaseDeadlineLockedForTest(v string) time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.leaseDeadlineLocked(v)
}

func (p *Publisher) workspaceUncertainForTest(v string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.workspaceUncertain[v]
}

// Control 5: a renewal of the same volume during a held revocation write sees
// the last published state (a grant under the horizon), then the revoking
// lease with the granted expiry and no extension. During a held forced-move
// write (barrier passed) a renewal is refused.
func TestWorkspaceSameVolumeRenewalDuringHeldWrite(t *testing.T) {
	t.Run("revocation", func(t *testing.T) {
		disk, _ := newTempStore(t)
		hs := &hookStore{AuthorityStore: disk}
		c := newTestClock()
		p := newLeasePublisher(t, hs, 30*time.Second, c)
		bindAndGrant(t, p, "v", "r")
		horizon := p.WorkspaceState("v").Lease.ExpiresAtNS
		entered, release := make(chan struct{}), make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
		hs.setBefore(func(r DurableRecord) error {
			if r.VolumeID == "v" && r.Workspace != nil && r.Workspace.Lease != nil && r.Workspace.Lease.Revoking {
				enterOnce.Do(func() { close(entered) })
				<-release
			}
			return nil
		})
		done := make(chan error, 1)
		go func() { done <- p.BeginWorkspaceRevocation(context.Background(), "v", "r", 1) }()
		t.Cleanup(func() {
			releaseFn()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("revocation did not settle")
			}
		})
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatal("revocation write never reached the store")
		}
		c.at(5)
		l, err := p.RenewWorkspaceLease(context.Background(), "v", "r", 1)
		if err != nil || l.Revoking || l.ExpiresAtNS != c.sec(35).UnixNano() || l.ExpiresAtNS > horizon {
			t.Fatalf("renewal during the held revocation write: %+v %v", l, err)
		}
		releaseFn()
		select {
		case err := <-done:
			done <- err
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("revocation did not finish after the release")
		}
		for _, at := range []float64{6, 7} {
			c.at(at)
			l, err = p.RenewWorkspaceLease(context.Background(), "v", "r", 1)
			if err != nil || !l.Revoking || l.ExpiresAtNS != c.sec(35).UnixNano() {
				t.Fatalf("revoking renewal at %v: %+v %v; want the granted expiry, never extended", at, l, err)
			}
		}
	})
	t.Run("forced-move", func(t *testing.T) {
		disk, _ := newTempStore(t)
		hs := &hookStore{AuthorityStore: disk}
		c := newTestClock()
		p := newLeasePublisher(t, hs, 30*time.Second, c)
		bindAndGrant(t, p, "v", "r")
		entered, release := make(chan struct{}), make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
		hs.setBefore(func(r DurableRecord) error {
			if r.VolumeID == "v" && r.Workspace != nil && len(r.Workspace.Moves) > 0 && !r.Workspace.Moves[len(r.Workspace.Moves)-1].Issued {
				enterOnce.Do(func() { close(entered) })
				<-release
			}
			return nil
		})
		c.at(66) // past horizon 1045 + skew 20
		q, h := forcedMove("v", "forced")
		done := make(chan error, 1)
		go func() { _, err := p.MoveWorkspace(context.Background(), q, h); done <- err }()
		t.Cleanup(func() {
			releaseFn()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("forced move did not settle")
			}
		})
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatal("move reservation write never reached the store")
		}
		start := time.Now()
		if _, err := p.RenewWorkspaceLease(context.Background(), "v", "r", 1); err == nil {
			t.Fatal("renewal granted during a forced move past the barrier")
		}
		if took := time.Since(start); took > time.Second {
			t.Fatalf("renewal waited %s on the held move", took)
		}
		releaseFn()
		select {
		case err := <-done:
			done <- err
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("forced move did not finish after the release")
		}
		if _, err := p.RenewWorkspaceLease(context.Background(), "v", "r", 1); err == nil {
			t.Fatal("old-epoch renewal after the move")
		}
	})
}

// leaseTestClock is a test publisher clock: real time plus an offset, or a
// frozen instant. Now, Freeze, Resume and SetOffset are each one transaction
// under mu, and Now never returns an earlier time than a previous Now.
type leaseTestClock struct {
	mu     sync.Mutex
	off    time.Duration
	frozen time.Time // zero = running
	last   time.Time
}

func (c *leaseTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.frozen
	if t.IsZero() {
		t = time.Now().Add(c.off)
	}
	if t.Before(c.last) {
		t = c.last
	}
	c.last = t
	return t
}

// Freeze stops the clock at its current reading.
func (c *leaseTestClock) Freeze() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.frozen.IsZero() {
		c.frozen = time.Now().Add(c.off)
		if c.frozen.Before(c.last) {
			c.frozen = c.last
		}
	}
}

// Resume restarts a frozen clock from its frozen instant.
func (c *leaseTestClock) Resume() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.frozen.IsZero() {
		c.off = c.frozen.Sub(time.Now())
		c.frozen = time.Time{}
	}
}

func (c *leaseTestClock) SetOffset(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.off = d
}

func underHoldCounts(u *[8]atomic.Int64, eligible []int) []int64 {
	out := make([]int64, 0, len(eligible))
	for _, i := range eligible {
		out = append(out, u[i].Load())
	}
	return out
}

// Readers running across freeze/resume transitions never see the test clock
// go backwards, and a resume does not jump forward over the frozen interval.
func TestLeaseTestClockMonotonicAcrossFreezeResume(t *testing.T) {
	c := &leaseTestClock{}
	var stop atomic.Bool
	var wg sync.WaitGroup
	errs := make(chan string, 8)
	// Registered before launch: every exit, a Fatal included, stops and joins
	// the readers (bounded).
	t.Cleanup(func() {
		stop.Store(true)
		joined := make(chan struct{})
		go func() { wg.Wait(); close(joined) }()
		select {
		case <-joined:
		case <-time.After(10 * time.Second):
			t.Error("clock readers did not settle")
		}
	})
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			prev := c.Now()
			for !stop.Load() {
				now := c.Now()
				if now.Before(prev) {
					select {
					case errs <- fmt.Sprintf("clock went backwards: %v after %v", now, prev):
					default:
					}
					return
				}
				prev = now
			}
		}()
	}
	for k := 0; k < 50; k++ {
		c.Freeze()
		at := c.Now()
		time.Sleep(2 * time.Millisecond)
		if got := c.Now(); !got.Equal(at) {
			t.Fatalf("frozen clock moved: %v -> %v", at, got)
		}
		r0 := time.Now()
		c.Resume()
		got := c.Now()
		// After a resume the clock advances by at most the real time since the
		// resume began (no jump over the frozen interval), and never backwards.
		if got.Before(at) || got.Sub(at) > time.Since(r0) {
			t.Fatalf("resume moved the clock by %v (real time since resume %v)", got.Sub(at), time.Since(r0))
		}
		time.Sleep(time.Millisecond)
	}
	stop.Store(true)
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
}

// allGoroutineStacks returns the stack of every goroutine on a new line, so
// that a stall reported by a test shows where each party is blocked.
func allGoroutineStacks() string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return string('\n') + string(buf[:n])
		}
		buf = make([]byte, 2*len(buf))
	}
}
