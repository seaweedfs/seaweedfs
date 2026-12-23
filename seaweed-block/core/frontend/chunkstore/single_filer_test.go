package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/masterpb"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

type configFiler struct {
	filerpb.UnimplementedSeaweedFilerServer
	mu           sync.Mutex
	masters      []string
	group        string
	signature    int32
	capabilities []string
	err          error
	errN         int // only the first errN calls answer err (0: every call)
	calls        int
}

func (f *configFiler) GetFilerConfiguration(context.Context, *filerpb.GetFilerConfigurationRequest) (*filerpb.GetFilerConfigurationResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil && (f.errN == 0 || f.calls <= f.errN) {
		return nil, f.err
	}
	return &filerpb.GetFilerConfigurationResponse{Masters: f.masters, FilerGroup: f.group, Signature: f.signature, Capabilities: f.capabilities}, nil
}

type nodesMaster struct {
	masterpb.UnimplementedSeaweedServer
	mu     sync.Mutex
	filers []string
	emptyN int      // the first emptyN calls list only others (the target is not registered yet)
	others []string // nil: no filer
	stall  bool     // never answers (until the caller's deadline)
	// early, with stall: answers DeadlineExceeded this long BEFORE its own
	// deadline, as a gRPC server whose deadline (from the client's
	// grpc-timeout) runs out ahead of the client's context does.
	leaderCalls  int
	early        time.Duration
	calls        int
	got          *masterpb.ListClusterNodesRequest
	leader       string
	leaderOnList string
}

func (m *nodesMaster) GetMasterConfiguration(ctx context.Context, _ *masterpb.GetMasterConfigurationRequest) (*masterpb.GetMasterConfigurationResponse, error) {
	m.mu.Lock()
	m.leaderCalls++
	leader, stall, early := m.leader, m.stall, m.early
	m.mu.Unlock()
	if stall {
		if dl, ok := ctx.Deadline(); ok && early > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(time.Until(dl) - early):
			}
			return nil, status.Error(codes.DeadlineExceeded, "context deadline exceeded")
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return &masterpb.GetMasterConfigurationResponse{Leader: leader}, nil
}

func (m *nodesMaster) ListClusterNodes(ctx context.Context, r *masterpb.ListClusterNodesRequest) (*masterpb.ListClusterNodesResponse, error) {
	m.mu.Lock()
	m.got = r
	m.calls++
	if m.leaderOnList != "" {
		m.leader = m.leaderOnList
	}
	calls, stall, early := m.calls, m.stall, m.early
	filers := append([]string(nil), m.filers...)
	m.mu.Unlock()
	if stall {
		if dl, ok := ctx.Deadline(); ok && early > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(time.Until(dl) - early):
			}
			return nil, status.Error(codes.DeadlineExceeded, "context deadline exceeded")
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	resp := &masterpb.ListClusterNodesResponse{}
	if calls <= m.emptyN {
		filers = m.others
	}
	for _, a := range filers {
		resp.ClusterNodes = append(resp.ClusterNodes, &masterpb.ListClusterNodesResponse_ClusterNode{Address: a})
	}
	return resp, nil
}

func (m *nodesMaster) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

// startMaster serves a fake master and returns its address in SeaweedFS's
// "host:httpPort.grpcPort" form.
func startMaster(t *testing.T, m *nodesMaster) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	masterpb.RegisterSeaweedServer(srv, m)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	_, port, _ := net.SplitHostPort(lis.Addr().String())
	addr := "127.0.0.1:9333." + port
	m.mu.Lock()
	m.leader = addr
	m.mu.Unlock()
	return addr
}

// deadAddress is a gRPC port nothing listens on.
func deadAddress(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(lis.Addr().String())
	_ = lis.Close()
	return "127.0.0.1:9333." + port
}

// startConfigFiler serves a fake filer and dials it. It returns the client
// and the filer's address as a master lists it ("host:httpPort.grpcPort").
func startConfigFiler(t *testing.T, f *configFiler) (*SWFS, string) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	filerpb.RegisterSeaweedFilerServer(srv, f)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	c, err := DialSWFS(SWFSConfig{FilerGRPC: lis.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	_, port, _ := net.SplitHostPort(lis.Addr().String())
	return c, "127.0.0.1:8888." + port
}

// cluster starts a fake filer and one fake master per entry of masters; each
// master's listing is built from the filer's own listed address (self).
func cluster(t *testing.T, group string, masters ...func(self string) *nodesMaster) (*SWFS, []*nodesMaster) {
	t.Helper()
	f := &configFiler{group: group}
	c, self := startConfigFiler(t, f)
	var ms []*nodesMaster
	var addrs []string
	for _, mk := range masters {
		m := mk(self)
		ms = append(ms, m)
		addrs = append(addrs, startMaster(t, m))
	}
	for _, m := range ms {
		m.mu.Lock()
		m.leader = addrs[0]
		m.mu.Unlock()
	}
	f.mu.Lock()
	f.masters = addrs
	f.mu.Unlock()
	return c, ms
}

func lists(filers ...string) func(string) *nodesMaster {
	return func(self string) *nodesMaster {
		var out []string
		for _, a := range filers {
			if a == "self" {
				a = self
			}
			out = append(out, a)
		}
		return &nodesMaster{filers: out}
	}
}

func shortBounds(t *testing.T) {
	t.Helper()
	w, r, a := singleFilerWait, singleFilerRetry, singleFilerAttempt
	singleFilerWait, singleFilerRetry, singleFilerAttempt = 1500*time.Millisecond, 100*time.Millisecond, 300*time.Millisecond
	t.Cleanup(func() { singleFilerWait, singleFilerRetry, singleFilerAttempt = w, r, a })
}

func refusedAtOnce(t *testing.T, what string, c *SWFS, want string) {
	t.Helper()
	start := time.Now()
	err := c.CheckSingleFiler(context.Background())
	if !errors.Is(err, ErrNotSingleFiler) || !strings.Contains(err.Error(), want) || time.Since(start) > 700*time.Millisecond {
		t.Fatalf("%s: %v after %s; want ErrNotSingleFiler naming %q, at once", what, err, time.Since(start), want)
	}
}

func refusedAtBound(t *testing.T, what string, c *SWFS) {
	t.Helper()
	start := time.Now()
	err := c.CheckSingleFiler(context.Background())
	if !errors.Is(err, ErrNotSingleFiler) || time.Since(start) < singleFilerWait {
		t.Fatalf("%s: %v after %s; want a refusal only at the %s bound", what, err, time.Since(start), singleFilerWait)
	}
}

// The configured filer passes only as the one filer of its group, listed by
// a master, in a round where every master answered; also when it registers
// only after a few rounds, or serves only after the census began.
func TestCheckSingleFilerPasses(t *testing.T) {
	shortBounds(t)
	c, ms := cluster(t, "g1", lists("self"))
	if err := c.CheckSingleFiler(context.Background()); err != nil {
		t.Fatalf("the target as the one filer: %v", err)
	}
	if ms[0].got.GetClientType() != "filer" || ms[0].got.GetFilerGroup() != "g1" {
		t.Fatalf("master asked for %q in group %q; want filer in g1", ms[0].got.GetClientType(), ms[0].got.GetFilerGroup())
	}
	c, ms = cluster(t, "", func(self string) *nodesMaster { return &nodesMaster{filers: []string{self}, emptyN: 3} })
	if err := c.CheckSingleFiler(context.Background()); err != nil || ms[0].callCount() != 4 {
		t.Fatalf("target registered on the 4th round: %v after %d calls; want a pass", err, ms[0].callCount())
	}
	// Two masters, both listing the target: a pass (every master answered).
	c, _ = cluster(t, "", lists("self"), lists("self"))
	if err := c.CheckSingleFiler(context.Background()); err != nil {
		t.Fatalf("two masters, both favourable: %v", err)
	}
	// The filer may still be starting: its configuration is read again
	// until it serves. The port stays held throughout, so no other process
	// can take it; until the filer serves, each connection is closed at once.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gate := &startingListener{Listener: lis, serving: make(chan struct{})}
	filer := lis.Addr().String()
	if squatter, err := net.Listen("tcp", filer); err == nil {
		_ = squatter.Close()
		t.Fatalf("another process could bind the late filer's port %s", filer)
	}
	_, port, _ := net.SplitHostPort(filer)
	late := &configFiler{masters: []string{startMaster(t, &nodesMaster{filers: []string{"127.0.0.1:8888." + port}})}}
	srv := grpc.NewServer()
	filerpb.RegisterSeaweedFilerServer(srv, late)
	go func() { _ = srv.Serve(gate) }()
	t.Cleanup(srv.Stop)
	if c, err = DialSWFS(SWFSConfig{FilerGRPC: filer}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	result := make(chan error, 1)
	go func() { result <- c.CheckSingleFiler(context.Background()) }()
	for deadline := time.Now().Add(singleFilerWait); gate.closed.Load() == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the census never reached the filer before it served")
		}
	}
	close(gate.serving)
	if err := <-result; err != nil {
		t.Fatalf("a filer that serves only after the census began: %v", err)
	}
	// Every configured master must answer; a healthy leader cannot hide
	// an unreachable or partitioned former leader.
	c, _ = cluster(t, "", func(string) *nodesMaster { return &nodesMaster{stall: true} }, lists("self"))
	refusedAtBound(t, "stalled first master", c)
	f := &configFiler{}
	c, self := startConfigFiler(t, f)
	f.mu.Lock()
	f.masters = []string{deadAddress(t), startMaster(t, &nodesMaster{filers: []string{self}})}
	f.mu.Unlock()
	refusedAtBound(t, "dead first master", c)

}

// startingListener holds a filer's port while the filer is still starting:
// until serving is closed it closes every connection it accepts, so a
// client sees the filer as not yet serving, and no other process can bind
// the port in the meantime.
type startingListener struct {
	net.Listener
	serving chan struct{}
	closed  atomic.Int32 // connections closed before serving
}

func (l *startingListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		select {
		case <-l.serving:
			return conn, nil
		default:
			l.closed.Add(1)
			_ = conn.Close()
		}
	}
}

// Only the agreed leader's list decides, regardless of master order.
func TestCheckSingleFilerRefusesAnotherOrSeveralFilers(t *testing.T) {
	shortBounds(t)
	c, _ := cluster(t, "", lists("self", "10.0.0.2:8888"))
	refusedAtOnce(t, "two filers", c, "10.0.0.2:8888")
	c, _ = cluster(t, "", lists("10.9.9.9:8888"))
	refusedAtOnce(t, "another sole filer", c, "10.9.9.9:8888")
	c, ms := cluster(t, "", lists(), lists("self", "10.0.0.2:8888"))
	cfg, err := c.fc.GetFilerConfiguration(context.Background(), &filerpb.GetFilerConfigurationRequest{})
	if err != nil {
		t.Fatal(err)
	}
	leader := cfg.Masters[1]
	ms[1].mu.Lock()
	ms[1].leader = leader
	ms[1].mu.Unlock()
	ms[0].mu.Lock()
	ms[0].leader = leader
	ms[0].mu.Unlock()
	refusedAtOnce(t, "second master is the leader and lists two", c, "10.0.0.2:8888")
}

// onStore is a filer whose store, named by id, checks conditional writes.
func onStore(id int32) *configFiler {
	return &configFiler{signature: id, capabilities: []string{"append-conditions", "store-checks-conditions"}}
}

// filerGroup serves the filers, which one master lists as one group. It
// returns a client of the first, the filers' listed addresses and the master.
func filerGroup(t *testing.T, filers ...*configFiler) (c *SWFS, listed []string, m *nodesMaster) {
	t.Helper()
	m = &nodesMaster{}
	masters := []string{startMaster(t, m)}
	for _, f := range filers {
		f.masters, f.group = masters, "g1"
		cl, addr := startConfigFiler(t, f)
		if c == nil {
			c = cl
		}
		listed = append(listed, addr)
	}
	m.mu.Lock()
	m.filers = slices.Clone(listed)
	m.mu.Unlock()
	return c, listed, m
}

// Several filers stand in for one when each of them reports the same store
// and that this store checks conditional writes. A listed filer that does not
// answer yet is asked again, and a configured one that is not listed yet, as
// after a restart, is waited for.
func TestCheckSingleFilerPassesSeveralFilersOnOneStore(t *testing.T) {
	shortBounds(t)
	c, _, _ := filerGroup(t, onStore(7), onStore(7), onStore(7))
	if err := c.CheckSingleFiler(context.Background()); err != nil {
		t.Fatalf("three filers on one store: %v", err)
	}
	starting := onStore(7)
	starting.err, starting.errN = status.Error(codes.Unavailable, "starting"), 3
	c, _, _ = filerGroup(t, onStore(7), starting)
	if err := c.CheckSingleFiler(context.Background()); err != nil || starting.calls != 4 {
		t.Fatalf("a filer that answers in the 4th round: %v after %d calls; want a pass", err, starting.calls)
	}
	for others := 1; others <= 2; others++ {
		c, listed, m := filerGroup(t, onStore(7), onStore(7), onStore(7))
		m.mu.Lock()
		m.emptyN, m.others = 3, listed[1:1+others]
		m.mu.Unlock()
		if err := c.CheckSingleFiler(context.Background()); err != nil || m.callCount() != 4 {
			t.Fatalf("target registered on the 4th round, %d others before: %v after %d calls; want a pass", others, err, m.callCount())
		}
	}
}

// Every listed filer has to answer for itself: one that reports another store,
// or no store that checks conditional writes (another kind of store, or an
// older filer), refuses the group at once whichever filer is configured, also
// while that one is not listed. A filer that does not answer, or a configured
// one that never gets listed, refuses the group at the bound, by name.
func TestCheckSingleFilerRefusesSeveralFilersWithoutOneStore(t *testing.T) {
	shortBounds(t)
	other := &configFiler{signature: 7, capabilities: []string{"append-conditions"}}
	c, _, _ := filerGroup(t, other, onStore(7))
	refusedAtOnce(t, "the configured filer reports no such store", c, c.cfg.FilerGRPC+" does not report such a store")

	reports := func(listed, what string) string {
		addr, err := grpcAddress(listed)
		if err != nil {
			t.Fatal(err)
		}
		return addr + what
	}
	c, listed, _ := filerGroup(t, onStore(7), onStore(7), &configFiler{signature: 7})
	refusedAtOnce(t, "the last filer reports no such store", c, reports(listed[2], " does not report such a store"))
	c, listed, _ = filerGroup(t, onStore(7), onStore(7), onStore(8))
	refusedAtOnce(t, "the last filer is on another store", c, reports(listed[2], " is on another store (id 8) than "+c.cfg.FilerGRPC+" (id 7)"))

	c, listed, m := filerGroup(t, onStore(7), onStore(8))
	m.mu.Lock()
	m.filers = m.filers[1:]
	m.mu.Unlock()
	refusedAtOnce(t, "only a filer on another store is listed", c, reports(listed[1], " is on another store (id 8) than "+c.cfg.FilerGRPC+" (id 7)"))
	c, _, m = filerGroup(t, onStore(7), onStore(7))
	m.mu.Lock()
	m.filers = append(m.filers, "f3:8888.notaport")
	m.mu.Unlock()
	refusedAtOnce(t, "a listed address does not parse", c, "f3:8888.notaport")

	c, _, m = filerGroup(t, onStore(7), onStore(7))
	down := deadAddress(t)
	m.mu.Lock()
	m.filers = append(m.filers, down)
	m.mu.Unlock()
	refusedAtBound(t, "a listed filer is down", c)
	if err := c.CheckSingleFiler(context.Background()); !strings.Contains(err.Error(), "filer "+reports(down, ":")) {
		t.Fatalf("a listed filer is down: %v; want a refusal naming it", err)
	}
	c, listed, m = filerGroup(t, onStore(7), onStore(8))
	m.mu.Lock()
	m.filers = []string{listed[0], down, listed[1]}
	m.mu.Unlock()
	refusedAtOnce(t, "a filer that is down is listed before one on another store", c, reports(listed[1], " is on another store"))
	c, listed, m = filerGroup(t, onStore(7), onStore(7))
	m.mu.Lock()
	m.filers = m.filers[1:]
	m.mu.Unlock()
	refusedAtBound(t, "the configured filer is not listed", c)
	if err := c.CheckSingleFiler(context.Background()); !strings.Contains(err.Error(), "["+listed[1]+`] in group "g1", not `+c.cfg.FilerGRPC+" yet") {
		t.Fatalf("the configured filer is not listed: %v; want a refusal naming it", err)
	}
}

// Distinct scoped IPv6 addresses are different filers; the zone counts, and
// an address that does not parse never matches.
func TestIsTargetComparesScopedAddresses(t *testing.T) {
	for _, c := range []struct {
		configured, listed string
		want               bool
	}{
		{"[fe80::2%eth0]:18888", "[fe80::1%eth0]:8888.18888", false},
		{"[fe80::1%eth0]:18888", "[fe80::1%eth1]:8888.18888", false},
		{"[fe80::1%eth0]:18888", "[fe80::1%eth0]:8888.18888", true},
		{"127.0.0.1:18888", "127.0.0.1:8888", true},
		{"127.0.0.1:18888", "127.0.0.2:8888", false},
		{"127.0.0.1:18888", "127.0.0.1:8889", false},
		{"[::ffff:127.0.0.1]:18888", "127.0.0.1:8888", true},
	} {
		s := &SWFS{cfg: SWFSConfig{FilerGRPC: c.configured}}
		if got := s.isTarget(context.Background(), c.listed); got != c.want {
			t.Errorf("configured %s, listed %s: isTarget %v, want %v", c.configured, c.listed, got, c.want)
		}
	}
}

// A round passes only when every master answered: with one favourable
// master, any other master that does not answer (it stalls past its attempt,
// answers DeadlineExceeded before its deadline, is down, or its address does
// not parse), in either order, leaves every round unconfirmed, and the start
// is refused at the bound naming it. No clock decides: the same master is a
// refusal whenever it does not answer.
func TestCheckSingleFilerNeedsEveryMasterToAnswer(t *testing.T) {
	shortBounds(t)
	for _, c := range []struct {
		name  string
		other func(t *testing.T) (string, func(string) *nodesMaster)
	}{
		{"stalled", func(t *testing.T) (string, func(string) *nodesMaster) {
			return "", func(string) *nodesMaster { return &nodesMaster{stall: true} }
		}},
		{"deadline answer before its deadline", func(t *testing.T) (string, func(string) *nodesMaster) {
			return "", func(string) *nodesMaster { return &nodesMaster{stall: true, early: 100 * time.Millisecond} }
		}},
		{"down", func(t *testing.T) (string, func(string) *nodesMaster) { return deadAddress(t), nil }},
		{"address does not parse", func(t *testing.T) (string, func(string) *nodesMaster) { return "m1:9333.notaport", nil }},
	} {
		for _, otherFirst := range []bool{false, true} {
			f := &configFiler{}
			cl, self := startConfigFiler(t, f)
			good := startMaster(t, &nodesMaster{filers: []string{self}})
			bad, mk := c.other(t)
			if mk != nil {
				bad = startMaster(t, mk(self))
			}
			masters := []string{good, bad}
			if otherFirst {
				masters = []string{bad, good}
			}
			f.mu.Lock()
			f.masters = masters
			f.mu.Unlock()
			err := cl.CheckSingleFiler(context.Background())
			// It names the master that did not answer (its gRPC address, or
			// the address as given when it does not parse) among those that
			// did not answer in the last round (the bound may also cut the
			// favourable master's last call).
			want := bad
			if g, gerr := grpcAddress(bad); gerr == nil {
				want = g
			}
			const lead = "every master must answer, these did not: "
			msg := ""
			if err != nil {
				msg = err.Error()
			}
			i, j := strings.Index(msg, lead), strings.Index(msg, " (rerun when they answer)")
			if !errors.Is(err, ErrNotSingleFiler) || i < 0 || j < i || !slices.Contains(strings.Split(msg[i+len(lead):j], ", "), want) {
				t.Errorf("%s (other first %v): %v; want a refusal naming %s among the masters that did not answer", c.name, otherFirst, err, want)
			}
		}
	}
}

// Fail closed at the bound, after retrying: no filer listed, an unreachable
// master; and at once: a filer without configuration or without a master.
func TestCheckSingleFilerFailsClosed(t *testing.T) {
	shortBounds(t)
	c, ms := cluster(t, "", lists())
	refusedAtBound(t, "no filer listed", c)
	if n := ms[0].callCount(); n < 3 {
		t.Fatalf("no filer listed: %d rounds; want retries until the bound", n)
	}
	f := &configFiler{}
	c, _ = startConfigFiler(t, f)
	f.mu.Lock()
	f.masters = []string{deadAddress(t)}
	f.mu.Unlock()
	refusedAtBound(t, "unreachable master", c)
	c, _ = startConfigFiler(t, &configFiler{err: status.Error(codes.Unimplemented, "no")})
	if err := c.CheckSingleFiler(context.Background()); !errors.Is(err, ErrNotSingleFiler) {
		t.Fatalf("filer without configuration: %v; want a refusal", err)
	}
	c, _ = startConfigFiler(t, &configFiler{})
	if err := c.CheckSingleFiler(context.Background()); !errors.Is(err, ErrNotSingleFiler) {
		t.Fatalf("filer with no master: %v; want a refusal", err)
	}
}

func TestGRPCAddress(t *testing.T) {
	for in, want := range map[string]string{
		"m1:9333":          "m1:19333",
		"m1:9333.19555":    "m1:19555",
		"10.0.0.5:9333":    "10.0.0.5:19333",
		"[::1]:9333":       "[::1]:19333",
		"m1:9333.notaport": "",
		"m1":               "",
		"m1:60000":         "",
	} {
		got, err := grpcAddress(in)
		if want == "" {
			if err == nil {
				t.Errorf("%q: got %q, want an error", in, got)
			}
			continue
		}
		if err != nil || got != want {
			t.Errorf("%q: got %q %v, want %q", in, got, err, want)
		}
	}
}

// Followers keep no authoritative filer list; their reported leader decides.
func TestSingleFilerCensusUsesTheAgreedLeader(t *testing.T) {
	shortBounds(t)
	t.Run("leader-changes-during-list", func(t *testing.T) {
		c, ms := cluster(t, "", lists("self"))
		ms[0].mu.Lock()
		ms[0].leaderOnList = deadAddress(t)
		ms[0].mu.Unlock()
		refusedAtBound(t, "selected master stopped being leader while listing", c)
	})
	t.Run("one-leader-two-empty-followers", func(t *testing.T) {
		c, ms := cluster(t, "", lists("self"), lists(), lists())
		if err := c.CheckSingleFiler(context.Background()); err != nil {
			t.Fatal(err)
		}
		if ms[1].callCount() != 0 || ms[2].callCount() != 0 {
			t.Fatal("queried follower lists")
		}
	})
	for _, agrees := range []bool{true, false} {
		t.Run(fmt.Sprintf("leader-outside-seed-list/agrees=%t", agrees), func(t *testing.T) {
			f := &configFiler{}
			c, self := startConfigFiler(t, f)
			leader := &nodesMaster{filers: []string{self}}
			leaderAddr := startMaster(t, leader)
			follower := &nodesMaster{}
			followerAddr := startMaster(t, follower)
			follower.mu.Lock()
			follower.leader = leaderAddr
			follower.mu.Unlock()
			if !agrees {
				leader.mu.Lock()
				leader.leader = followerAddr
				leader.mu.Unlock()
			}
			f.mu.Lock()
			f.masters = []string{followerAddr}
			f.mu.Unlock()
			if agrees {
				if err := c.CheckSingleFiler(context.Background()); err != nil {
					t.Fatal(err)
				}
			} else {
				refusedAtBound(t, "leader does not confirm itself", c)
			}
		})
	}
	t.Run("leader-two-followers-empty", func(t *testing.T) {
		c, _ := cluster(t, "", lists("self", "10.0.0.2:8888"), lists(), lists())
		refusedAtOnce(t, "leader lists two", c, "10.0.0.2:8888")
	})
	t.Run("follower-list-is-not-authority", func(t *testing.T) {
		c, ms := cluster(t, "", lists("self"), lists("10.0.0.2:8888"))
		if err := c.CheckSingleFiler(context.Background()); err != nil {
			t.Fatal(err)
		}
		if ms[1].callCount() != 0 {
			t.Fatal("queried follower's non-authoritative list")
		}
	})
	t.Run("empty-leader-favourable-follower", func(t *testing.T) {
		c, _ := cluster(t, "", lists(), lists("self"))
		refusedAtBound(t, "leader has no filer", c)
	})
	t.Run("disagreement", func(t *testing.T) {
		c, ms := cluster(t, "", lists("self"), lists())
		ms[1].mu.Lock()
		ms[1].leader = "127.0.0.1:9333.19999"
		ms[1].mu.Unlock()
		refusedAtBound(t, "masters disagree", c)
	})
	t.Run("missing-report", func(t *testing.T) {
		c, ms := cluster(t, "", lists("self"), lists())
		ms[1].mu.Lock()
		ms[1].leader = ""
		ms[1].mu.Unlock()
		refusedAtBound(t, "missing leader", c)
	})
	t.Run("unreachable-follower", func(t *testing.T) {
		c, _ := cluster(t, "", lists("self"), func(string) *nodesMaster { return &nodesMaster{stall: true} })
		refusedAtBound(t, "master never answers", c)
	})
}

func TestCheckSingleFilerKeepsTransportCause(t *testing.T) {
	shortBounds(t)
	t.Run("configuration", func(t *testing.T) {
		c, _ := startConfigFiler(t, &configFiler{err: status.Error(codes.Unavailable, "filer unavailable")})
		start := time.Now()
		err := c.CheckSingleFiler(context.Background())
		// The filer answered: its own Unavailable is not read again.
		if !errors.Is(err, ErrNotSingleFiler) || status.Code(err) != codes.Unavailable || time.Since(start) >= singleFilerWait {
			t.Fatalf("lost configuration failure provenance: %v after %s; want the filer's answer at once", err, time.Since(start))
		}
	})
	t.Run("master-round", func(t *testing.T) {
		c, _ := startConfigFiler(t, &configFiler{masters: []string{deadAddress(t)}})
		err := c.CheckSingleFiler(context.Background())
		code := status.Code(err)
		if !errors.Is(err, ErrNotSingleFiler) || (code != codes.Unavailable && code != codes.DeadlineExceeded) {
			t.Fatalf("lost master failure provenance: %v", err)
		}
	})
}

// Use a real failed connection, not a health RPC returning a status code:
// the census's own read of the filer fails (nothing can be dialed at the
// address), then the caller's context or the internal window ends while the
// census waits to read again.
func TestCheckSingleFilerTransientFailureKeepsCallerCause(t *testing.T) {
	retry := singleFilerRetry
	singleFilerRetry = time.Minute
	defer func() { singleFilerRetry = retry }()
	const after = 100 * time.Millisecond
	for _, mode := range []string{"cancel", "deadline", "marked progress window", "internal window"} {
		t.Run(mode, func(t *testing.T) {
			c, err := DialSWFS(SWFSConfig{FilerGRPC: deadAddress(t)})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			var want error
			switch mode {
			case "cancel":
				time.AfterFunc(after, func() { cancel(context.Canceled) })
				want = context.Canceled
			case "deadline":
				next, stop := context.WithTimeout(ctx, after)
				defer stop()
				ctx = next
				want = context.DeadlineExceeded
			case "marked progress window":
				time.AfterFunc(after, func() { cancel(ErrSingleFilerWindowExpired) })
			case "internal window":
				old := singleFilerWait
				singleFilerWait = after
				defer func() { singleFilerWait = old }()
			}
			err = c.CheckSingleFiler(ctx)
			if !errors.Is(err, ErrNotSingleFiler) {
				t.Fatalf("lost census refusal: %v", err)
			}
			if want != nil {
				if !errors.Is(err, want) {
					t.Fatalf("lost caller cause %v: %v", want, err)
				}
			} else if status.Code(err) != codes.Unavailable {
				t.Fatalf("lost transport: %v", err)
			}
		})
	}
}

func TestDialBCatalogKeepsCallerCause(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		want := context.Canceled
		if deadline {
			cancel()
			ctx, cancel = context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			want = context.DeadlineExceeded
		} else {
			cancel()
		}
		cat, client, err := DialBCatalog(ctx, SWFSConfig{FilerGRPC: deadAddress(t)})
		cancel()
		if cat != nil || client != nil || !errors.Is(err, want) {
			t.Fatalf("deadline=%v cat=%v client=%v cause=%v want=%v", deadline, cat, client, err, want)
		}
	}
}

// Hold the census's own gRPC dial in Connecting until after the
// configuration RPC ends: the filer accepts the TCP connection but never
// sends its HTTP/2 preface, and the dial cannot fail before its 20 s connect
// deadline. No TransientFailure transition can rescue the classification.
func TestCheckSingleFilerSlowDialOrdering(t *testing.T) {
	old := singleFilerWait
	singleFilerWait = 400 * time.Millisecond
	defer func() { singleFilerWait = old }()
	for _, mode := range []string{"internal window", "progress window", "caller cancel", "caller deadline", "caller custom deadline"} {
		t.Run(mode, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer lis.Close()
			held := make(chan net.Conn, 1)
			go func() {
				if conn, err := lis.Accept(); err == nil {
					held <- conn
				}
			}()
			c, err := DialSWFS(SWFSConfig{FilerGRPC: lis.Addr().String()})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			bound, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			var want error
			customDeadline := errors.New("caller-chosen absolute expiry")
			if mode == "caller deadline" || mode == "caller custom deadline" {
				cause := error(context.DeadlineExceeded)
				if mode == "caller custom deadline" {
					cause = customDeadline
				}
				next, stop := context.WithTimeoutCause(ctx, 200*time.Millisecond, cause)
				defer stop()
				ctx = next
				want = context.DeadlineExceeded
			}
			result := make(chan error, 1)
			go func() { result <- c.CheckSingleFiler(ctx) }()
			select {
			case conn := <-held:
				defer conn.Close()
			case <-bound.Done():
				t.Fatal("dial did not start")
			}
			switch mode {
			case "progress window":
				cancel(ErrSingleFilerWindowExpired)
			case "caller cancel":
				cancel(context.Canceled)
				want = context.Canceled
			}
			select {
			case err = <-result:
			case <-bound.Done():
				t.Fatal("configuration call did not end")
			}
			if !errors.Is(err, ErrNotSingleFiler) {
				t.Fatalf("lost census refusal: %v", err)
			}
			if want != nil {
				if !errors.Is(err, want) {
					t.Fatalf("lost caller cause %v: %v", want, err)
				}
			} else if status.Code(err) != codes.Unavailable {
				t.Fatalf("internal expiry lost remote provenance: %v", err)
			}
			if mode == "caller custom deadline" && !errors.Is(err, customDeadline) {
				t.Fatalf("lost custom deadline cause: %v", err)
			}
		})
	}
}

// Expiring the context on an Err read lets the test check that the deadline
// and its cause are returned together without sleeps or a production hook.
type deadlineAtErr struct {
	context.Context
	finish context.CancelCauseFunc
	cause  error
}

func (c deadlineAtErr) Err() error {
	c.finish(c.cause)
	return context.DeadlineExceeded
}
func TestSingleFilerConfigurationErrorDeadlineBetweenReads(t *testing.T) {
	for _, phase := range []string{"configuration", "master observation"} {
		t.Run(phase, func(t *testing.T) {
			custom := errors.New("caller absolute deadline")
			base, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			ctx := deadlineAtErr{Context: base, finish: cancel, cause: custom}
			observation := status.Error(codes.Unavailable, phase+" failed before expiry")
			err := singleFilerContextError(ctx, observation)
			if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, custom) || !strings.Contains(err.Error(), observation.Error()) {
				t.Fatalf("lost caller deadline/cause or %s diagnostics: %v", phase, err)
			}
		})
	}
}

func TestSingleFilerWindowWinsBeforeLaterCallerDeadline(t *testing.T) {
	parent, stop := context.WithCancelCause(context.Background())
	defer stop(nil)
	ctx, cancel := context.WithTimeoutCause(parent, time.Millisecond, ErrSingleFilerWindowExpired)
	defer cancel()
	<-ctx.Done()
	stop(context.DeadlineExceeded)
	err := singleFilerContextError(ctx, status.Error(codes.DeadlineExceeded, "RPC ended"))
	if status.Code(err) != codes.Unavailable || !errors.Is(err, ErrSingleFilerWindowExpired) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("late caller expiry overwrote internal winner: %v", err)
	}
}

func TestDialBCatalogKeepsCustomCallerDeadline(t *testing.T) {
	custom := errors.New("caller-chosen catalog deadline")
	ctx, stop := context.WithDeadlineCause(context.Background(), time.Now().Add(-time.Second), custom)
	defer stop()
	cat, client, err := DialBCatalog(ctx, SWFSConfig{FilerGRPC: deadAddress(t)})
	if cat != nil || client != nil || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, custom) {
		t.Fatalf("lost direct caller deadline: cat=%v client=%v err=%v", cat, client, err)
	}
}

type failedCensusMaster struct {
	masterpb.UnimplementedSeaweedServer
	stall bool
	calls atomic.Int32
}

func (m *failedCensusMaster) GetMasterConfiguration(ctx context.Context, _ *masterpb.GetMasterConfigurationRequest) (*masterpb.GetMasterConfigurationResponse, error) {
	m.calls.Add(1)
	if m.stall {
		<-ctx.Done()
		return nil, status.Error(codes.Canceled, "master census call canceled")
	}
	return nil, status.Error(codes.Unavailable, "master census offline")
}

// Configuration succeeds. The caller then expires after a master observation,
// either in the retry pause or inside the master RPC, through both public APIs.
func TestMasterCensusKeepsCustomCallerDeadline(t *testing.T) {
	old := singleFilerRetry
	singleFilerRetry = time.Hour
	defer func() { singleFilerRetry = old }()
	for _, direct := range []bool{false, true} {
		for _, stall := range []bool{false, true} {
			t.Run(fmt.Sprintf("catalog=%v/inflight=%v", direct, stall), func(t *testing.T) {
				m := &failedCensusMaster{stall: stall}
				lis, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				server := grpc.NewServer()
				masterpb.RegisterSeaweedServer(server, m)
				go func() { _ = server.Serve(lis) }()
				t.Cleanup(server.Stop)
				_, port, _ := net.SplitHostPort(lis.Addr().String())
				c, _ := startConfigFiler(t, &configFiler{masters: []string{"127.0.0.1:9333." + port}})
				warm, stopWarm := context.WithTimeout(context.Background(), 5*time.Second)
				_, err = c.fc.GetFilerConfiguration(warm, &filerpb.GetFilerConfigurationRequest{})
				stopWarm()
				if err != nil {
					t.Fatal(err)
				}
				custom := errors.New("caller-chosen master census deadline")
				ctx, stop := context.WithTimeoutCause(context.Background(), 500*time.Millisecond, custom)
				defer stop()
				if direct {
					cat, client, e := DialBCatalog(ctx, c.cfg)
					err = e
					if cat != nil || client != nil {
						t.Fatal("incomplete census admitted a catalog")
					}
				} else {
					err = c.CheckSingleFiler(ctx)
				}
				if m.calls.Load() != 1 || !errors.Is(err, ErrNotSingleFiler) || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, custom) || !strings.Contains(err.Error(), "leader report") {
					t.Fatalf("calls=%d caller deadline/cause or master diagnostics lost: %v", m.calls.Load(), err)
				}
				if !stall && !strings.Contains(err.Error(), "master census offline") {
					t.Fatalf("lost stored Unavailable observation: %v", err)
				}
			})
		}
	}
}

// A malformed configured address is known before any census request. An
// earlier unavailable master must not hide it behind the startup window.
func TestCheckSingleFilerValidatesAllMasterAddressesBeforeCensus(t *testing.T) {
	m := &nodesMaster{stall: true}
	valid := startMaster(t, m)
	f := &configFiler{masters: []string{valid, "m1:9333.notaport"}}
	c, _ := startConfigFiler(t, f)
	// Keep the cold gRPC handshake outside the check's short window.
	setup, cancelSetup := context.WithTimeout(context.Background(), 5*time.Second)
	_, setupErr := c.fc.GetFilerConfiguration(setup, &filerpb.GetFilerConfigurationRequest{}, grpc.WaitForReady(true))
	cancelSetup()
	if setupErr != nil {
		t.Fatalf("warm filer configuration: %v", setupErr)
	}
	oldWait, oldAttempt := singleFilerWait, singleFilerAttempt
	singleFilerWait, singleFilerAttempt = 100*time.Millisecond, 50*time.Millisecond
	defer func() { singleFilerWait, singleFilerAttempt = oldWait, oldAttempt }()
	err := c.CheckSingleFiler(context.Background())
	m.mu.Lock()
	calls := m.leaderCalls
	m.mu.Unlock()
	if calls != 0 {
		t.Fatalf("invalid configured master reached census: %d master requests", calls)
	}
	if !errors.Is(err, ErrNotSingleFiler) || errors.Is(err, ErrSingleFilerWindowExpired) || status.Code(err) == codes.Unavailable || !strings.Contains(err.Error(), "m1:9333.notaport") || !strings.Contains(err.Error(), "rerun when they answer") {
		t.Fatalf("invalid configured master must refuse before census: %v", err)
	}
}

func TestSingleFilerReviewPreservesDefiniteAndCallerWinner(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(ErrSingleFilerWindowExpired)
	got := singleFilerContextError(ctx, answer.Record(answer.PossiblyAdmitted, status.Error(codes.Unimplemented, "wrong service")))
	p, check := answer.PolicyOf(got)
	if check != nil || p.Code != "unsupported" || p.Retryable {
		t.Errorf("definite refusal lost: %+v %v", p, check)
	}
	ctx, cancel = context.WithCancelCause(context.Background())
	custom := errors.New("caller canceled census")
	cancel(custom)
	got = singleFilerContextError(ctx, answer.Record(answer.Unsent, status.Error(codes.Unavailable, "earlier network error")))
	p, check = answer.PolicyOf(got)
	if check != nil || p.Code != "canceled" || !errors.Is(got, custom) {
		t.Errorf("caller winner lost: %+v %v %v", p, check, got)
	}
}
