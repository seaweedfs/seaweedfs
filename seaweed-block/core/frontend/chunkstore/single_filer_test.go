package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/masterpb"
)

type configFiler struct {
	filerpb.UnimplementedSeaweedFilerServer
	mu      sync.Mutex
	masters []string
	group   string
	err     error
}

func (f *configFiler) GetFilerConfiguration(context.Context, *filerpb.GetFilerConfigurationRequest) (*filerpb.GetFilerConfigurationResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	return &filerpb.GetFilerConfigurationResponse{Masters: f.masters, FilerGroup: f.group}, nil
}

type nodesMaster struct {
	masterpb.UnimplementedSeaweedServer
	mu     sync.Mutex
	filers []string
	emptyN int  // the first emptyN calls list no filer (not registered yet)
	stall  bool // never answers (until the caller's deadline)
	// early, with stall: answers DeadlineExceeded this long BEFORE its own
	// deadline, as a gRPC server whose deadline (from the client's
	// grpc-timeout) runs out ahead of the client's context does.
	early        time.Duration
	calls        int
	got          *masterpb.ListClusterNodesRequest
	leader       string
	leaderOnList string
}

func (m *nodesMaster) GetMasterConfiguration(ctx context.Context, _ *masterpb.GetMasterConfigurationRequest) (*masterpb.GetMasterConfigurationResponse, error) {
	m.mu.Lock()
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
		return resp, nil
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
// only after a few rounds.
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
		err := c.CheckSingleFiler(context.Background())
		if !errors.Is(err, ErrNotSingleFiler) || status.Code(err) != codes.Unavailable {
			t.Fatalf("lost configuration failure provenance: %v", err)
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
