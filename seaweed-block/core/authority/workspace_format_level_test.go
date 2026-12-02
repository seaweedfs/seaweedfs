package authority

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// level0Publisher is a publisher at format level 0 over store, joining its
// extenders on cleanup before the store closes.
func level0Publisher(t *testing.T, store AuthorityStore, ttl time.Duration, c *testClock) *Publisher {
	t.Helper()
	p := NewPublisher(nil, WithStore(store), WithWorkspaceLeaseConfig(ttl, c.now), WithWorkspaceMaxClockSkew(4*time.Second), WithFormatLevel(0))
	t.Cleanup(p.CloseWorkspaceExtenders)
	return p
}

// awaitHorizon waits (bounded) until v's persisted horizon is want: an
// admitted extender writes it in the background.
func awaitHorizon(t *testing.T, p *Publisher, v string, want time.Time) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if st := p.WorkspaceState(v); st != nil && st.Lease != nil && st.Lease.ExpiresAtNS == want.UnixNano() {
			return
		}
	}
	st := p.WorkspaceState(v)
	t.Fatalf("the horizon of %s stayed %d, want %d", v, st.Lease.ExpiresAtNS, want.UnixNano())
}

// recordVersion is the envelope version of v's record on disk.
func recordVersion(t *testing.T, dir, v string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, v+".v3auth.json"))
	if err != nil {
		t.Fatal(err)
	}
	switch {
	case bytes.HasPrefix(b, []byte(`{"v":1,`)):
		return "1"
	case bytes.HasPrefix(b, []byte(`{"v":2,`)):
		return "2"
	}
	return string(b[:min(len(b), 12)])
}

// At format level 0 the master's records are v1.0's (envelope version 1);
// after the finalize they are version 2 (FormatGateMaster: the one durable
// step; a v1.0.x master reads version 1 only).
func TestRecordEnvelopeVersionFollowsTheFormatLevel(t *testing.T) {
	disk, dir := newTempStore(t)
	c := newTestClock()
	p := level0Publisher(t, disk, 30*time.Second, c)
	bindAndGrant(t, p, "v", "r")
	if got := recordVersion(t, dir, "v"); got != "1" {
		t.Fatalf("level 0 wrote record envelope version %s, want 1", got)
	}
	p.FinalizeFormatLevel()
	if err := p.BeginWorkspaceRevocation(context.Background(), "v", "r", 1); err != nil {
		t.Fatal(err)
	}
	if got := recordVersion(t, dir, "v"); got != "2" {
		t.Fatalf("level 1 wrote record envelope version %s, want 2", got)
	}
}

// At format level 0 a renewal keeps the persisted horizon current (v1.0's
// extender writes trigger + 1.5 TTL once the horizon is less than 1.25 TTL
// ahead) and a grant never passes it; at level 1 a renewal writes nothing
// (FormatGateMaster level0_no_horizon: without it a v1.0.x master started
// on the store trusts a stale horizon).
func TestALevel0RenewalKeepsTheHorizonCurrent(t *testing.T) {
	disk, _ := newTempStore(t)
	c := newTestClock()
	p := level0Publisher(t, disk, 30*time.Second, c)
	bindAndGrant(t, p, "v", "r") // t=0: horizon 45
	if h := p.WorkspaceState("v").Lease.ExpiresAtNS; h != c.sec(45).UnixNano() {
		t.Fatalf("first grant's horizon %d, want t=45", h)
	}
	c.at(10) // horizon 45 < 10 + 37.5: an extension to 10 + 45 = 55
	l, err := p.RenewWorkspaceLease(context.Background(), "v", "r", 1)
	if err != nil || l.ExpiresAtNS != c.sec(40).UnixNano() {
		t.Fatalf("renewal at t=10: %+v %v, want the grant t=40", l, err)
	}
	awaitHorizon(t, p, "v", c.sec(55))

	// Level 1: the same renewal writes nothing.
	disk1, _ := newTempStore(t)
	c1 := newTestClock()
	p1 := newLeasePublisher(t, disk1, 30*time.Second, c1)
	bindAndGrant(t, p1, "v", "r")
	c1.at(10)
	if _, err := p1.RenewWorkspaceLease(context.Background(), "v", "r", 1); err != nil {
		t.Fatal(err)
	}
	p1.CloseWorkspaceExtenders()
	if h := p1.WorkspaceState("v").Lease.ExpiresAtNS; h != c1.sec(45).UnixNano() {
		t.Fatalf("level 1: a renewal changed the persisted lease to t=%v", time.Unix(0, h).Sub(c1.sec(0)))
	}
}

// At format level 0 a grant is clamped to the persisted horizon.
func TestALevel0GrantIsClampedToTheHorizon(t *testing.T) {
	disk, _ := newTempStore(t)
	c := newTestClock()
	p := level0Publisher(t, disk, 30*time.Second, c)
	p.CloseWorkspaceExtenders() // no extension: the horizon stays t=45
	bindAndGrant(t, p, "v", "r")
	c.at(20)
	l, err := p.RenewWorkspaceLease(context.Background(), "v", "r", 1)
	if err != nil || l.ExpiresAtNS != c.sec(45).UnixNano() {
		t.Fatalf("renewal at t=20 with horizon t=45: %+v %v, want the grant clamped to t=45", l, err)
	}
}

// At format level 0 the forced-move barrier is v1.0's (the later of the
// horizon and the deadline, plus skew); after the finalize it is the
// deadline plus skew, and the deadline covers the last level-0 grant
// (condition 3: a forced move right after the finalize still waits for it).
func TestTheForcedBarrierFollowsTheFormatLevel(t *testing.T) {
	disk, _ := newTempStore(t)
	c := newTestClock()
	p := level0Publisher(t, disk, 30*time.Second, c)
	p.CloseWorkspaceExtenders()  // horizon stays t=45
	bindAndGrant(t, p, "v", "r") // deadline t=30, horizon t=45, skew 4
	c.at(40)
	if err := p.WorkspaceForcedMoveAdmitted(context.Background(), "v", "f", "r", 1); err == nil {
		t.Fatal("level 0: a forced move admitted at t=40, before the horizon t=45 plus skew")
	}
	c.at(48.9)
	if err := p.WorkspaceForcedMoveAdmitted(context.Background(), "v", "f", "r", 1); err == nil {
		t.Fatal("level 0: a forced move admitted at t=48.9, before t=49")
	}
	p.FinalizeFormatLevel()
	if err := p.WorkspaceForcedMoveAdmitted(context.Background(), "v", "f", "r", 1); err != nil {
		t.Fatalf("level 1 at t=48.9, past the deadline t=30 plus skew: %v", err)
	}

	// The last level-0 grant at t=20 (deadline t=50): right after the
	// finalize a forced move still waits for t=54. The first renewal at
	// t=20 is clamped to the horizon t=45 and admits an extension to t=65;
	// once it is written, the renewal at t=20 grants t=50.
	disk2, _ := newTempStore(t)
	c2 := newTestClock()
	p2 := level0Publisher(t, disk2, 30*time.Second, c2)
	bindAndGrant(t, p2, "v", "r")
	c2.at(20)
	if l, err := p2.RenewWorkspaceLease(context.Background(), "v", "r", 1); err != nil || l.ExpiresAtNS != c2.sec(45).UnixNano() {
		t.Fatalf("renewal at t=20 under horizon t=45: %+v %v, want t=45", l, err)
	}
	awaitHorizon(t, p2, "v", c2.sec(65))
	if l, err := p2.RenewWorkspaceLease(context.Background(), "v", "r", 1); err != nil || l.ExpiresAtNS != c2.sec(50).UnixNano() {
		t.Fatalf("renewal at t=20 under horizon t=65: %+v %v, want t=50", l, err)
	}
	p2.FinalizeFormatLevel()
	c2.at(53.9)
	if err := p2.WorkspaceForcedMoveAdmitted(context.Background(), "v", "f", "r", 1); err == nil {
		t.Fatal("after the finalize a forced move was admitted before the last level-0 grant (t=50) plus skew")
	}
	c2.at(54)
	if err := p2.WorkspaceForcedMoveAdmitted(context.Background(), "v", "f", "r", 1); err != nil {
		t.Fatalf("after the finalize at t=54 (level 0 would wait for the horizon t=65 plus skew): %v", err)
	}
}

// A clamped level-0 grant raises the deadline with this process's monotonic
// reading, so the level-1 barrier after a finalize (with no renewal after
// it) cannot be moved by a wall-clock step (codex01's AMEND P1 1).
func TestAClampedLevel0GrantKeepsTheMonotonicReading(t *testing.T) {
	disk, _ := newTempStore(t)
	base := time.Now() // monotonic
	var offset atomic.Int64
	clock := func() time.Time { return base.Add(time.Duration(offset.Load())) }
	p := NewPublisher(nil, WithStore(disk), WithWorkspaceLeaseConfig(30*time.Second, clock), WithWorkspaceMaxClockSkew(4*time.Second), WithFormatLevel(0))
	p.CloseWorkspaceExtenders() // no extension: the horizon stays first grant + 45 s
	bindAndGrant(t, p, "v", "r")
	offset.Store(int64(20 * time.Second))
	l, err := p.RenewWorkspaceLease(context.Background(), "v", "r", 1)
	if err != nil {
		t.Fatal(err)
	}
	if want := base.Add(45 * time.Second).UnixNano(); l.ExpiresAtNS != want {
		t.Fatalf("renewal at +20 s: grant %d, want the horizon %d (clamped)", l.ExpiresAtNS, want)
	}
	p.FinalizeFormatLevel()
	p.mu.Lock()
	d := p.leaseDeadlineLocked("v")
	p.mu.Unlock()
	if !strings.Contains(d.String(), "m=") {
		t.Fatalf("the clamped deadline %s has no monotonic reading: a wall-clock step after the finalize would move the barrier", d)
	}
	if !d.Equal(base.Add(45 * time.Second)) {
		t.Fatalf("the clamped deadline %s, want base + 45 s", d)
	}
}
