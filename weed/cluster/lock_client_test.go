package cluster

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// The gateway must resolve a lock key to the same primary the filers do,
// otherwise it dials the wrong filer and the lock still gets forwarded. Both
// sides use the same HashRing over the same server set, so for every key the
// client's hostForKey must equal the filer ring's GetPrimary.
func TestLockClientHostMatchesFilerRing(t *testing.T) {
	servers := []pb.ServerAddress{
		"filer-a:8888", "filer-b:8888", "filer-c:8888", "filer-d:8888",
	}

	filerRing := lock_manager.NewHashRing(lock_manager.DefaultVnodeCount)
	filerRing.SetServers(servers)

	lc := NewLockClient(nil, "seed:8888")
	lc.SetRing(servers, 1)

	for _, key := range []string{
		"s3.object.write:/buckets/b/obj-0",
		"s3.object.write:/buckets/b/obj-1",
		"s3.object.write:/buckets/b/obj-2",
		"s3.object.write:/buckets/gosbench-0/w0obj-kilo-0877",
		"some/other/key",
	} {
		if got, want := lc.hostForKey(key), filerRing.GetPrimary(key); got != want {
			t.Errorf("key %q: client host %q != filer primary %q", key, got, want)
		}
	}
}

// Without a ring view, the client falls back to the seed filer (which the filer
// forwards from), preserving the pre-optimization behavior.
func TestLockClientHostFallsBackToSeed(t *testing.T) {
	lc := NewLockClient(nil, "seed:8888")
	if got := lc.hostForKey("any-key"); got != "seed:8888" {
		t.Errorf("expected seed fallback, got %q", got)
	}

	// An empty ring (no members yet) also falls back to the seed.
	lc.SetRing(nil, 1)
	if got := lc.hostForKey("any-key"); got != "seed:8888" {
		t.Errorf("expected seed fallback on empty ring, got %q", got)
	}
}

// A stale (older-version) update must not regress a newer ring view, while
// version 0 always applies as a bootstrap.
func TestLockClientSetRingVersionGuard(t *testing.T) {
	lc := NewLockClient(nil, "seed:8888")

	newer := []pb.ServerAddress{"filer-a:8888", "filer-b:8888"}
	lc.SetRing(newer, 10)
	primaryAt10 := lc.hostForKey("k")

	// Older version is ignored.
	lc.SetRing([]pb.ServerAddress{"filer-z:8888"}, 5)
	if got := lc.hostForKey("k"); got != primaryAt10 {
		t.Errorf("stale update applied: host changed to %q", got)
	}

	// version 0 is always accepted.
	lc.SetRing([]pb.ServerAddress{"filer-z:8888"}, 0)
	if got := lc.hostForKey("k"); got != "filer-z:8888" {
		t.Errorf("bootstrap update not applied, got %q", got)
	}
}

// A filer is dropped from when the masters take it out of the ring until they put it
// back. One that never was in the ring is not dropped: the seed filer may be given by a
// name that the masters do not use.
func TestLockClientRingDropped(t *testing.T) {
	lc := NewLockClient(nil, "seed:8888")
	check := func(want ...bool) {
		t.Helper()
		for i, filer := range []pb.ServerAddress{"filer-a:8888.18888", "filer-b:8888", "seed:8888"} {
			if got := lc.ringDropped(filer); got != want[i] {
				t.Errorf("%s: dropped=%v, want %v", filer, got, want[i])
			}
		}
	}
	check(false, false, false)
	lc.SetRing([]pb.ServerAddress{"filer-a:8888", "filer-b:8888"}, 1)
	check(false, false, false)
	lc.SetRing([]pb.ServerAddress{"filer-b:8888"}, 2)
	check(true, false, false)
	lc.SetRing([]pb.ServerAddress{"filer-c:8888"}, 3)
	check(true, true, false)
	lc.SetRing([]pb.ServerAddress{"filer-a:8888", "filer-c:8888"}, 4)
	check(false, true, false)
}

// PrimaryForKey returns "" before any ring is received (so a route-by-key
// caller falls back to the distributed lock) and the ring owner afterwards,
// unlike hostForKey which falls back to the seed.
func TestLockClientPrimaryForKey(t *testing.T) {
	lc := NewLockClient(nil, "seed:8888")
	if got := lc.PrimaryForKey("k"); got != "" {
		t.Errorf("expected empty before ring, got %q", got)
	}

	lc.SetRing([]pb.ServerAddress{"filer-a:8888", "filer-b:8888"}, 1)
	got := lc.PrimaryForKey("k")
	if got == "" {
		t.Fatal("expected an owner after ring set")
	}
	if got != lc.hostForKey("k") {
		t.Errorf("PrimaryForKey %q disagrees with hostForKey %q", got, lc.hostForKey("k"))
	}
}

// A moved key reports its previous owner within the cooling-off window; an unmoved
// key reports none.
func TestLockClientPriorOwnerForKey(t *testing.T) {
	lc := NewLockClient(nil, "seed:8888")

	setA := []pb.ServerAddress{"filer-a:8888", "filer-b:8888", "filer-c:8888"}
	lc.SetRing(setA, 1)
	// One ring: nothing to fall back to.
	if got := lc.PriorOwnerForKey("any"); got != "" {
		t.Fatalf("single ring should have no prior owner, got %q", got)
	}

	priorRing := lock_manager.NewHashRing(lock_manager.DefaultVnodeCount)
	priorRing.SetServers(setA)

	// Add a server so some keys' ownership moves.
	setB := []pb.ServerAddress{"filer-a:8888", "filer-b:8888", "filer-c:8888", "filer-d:8888"}
	lc.SetRing(setB, 2)

	var moved, stable string
	for i := 0; i < 2000 && (moved == "" || stable == ""); i++ {
		key := fmt.Sprintf("key-%d", i)
		if lc.PrimaryForKey(key) != priorRing.GetPrimary(key) {
			if moved == "" {
				moved = key
			}
		} else if stable == "" {
			stable = key
		}
	}
	if moved == "" || stable == "" {
		t.Skip("could not find both a moved and a stable key")
	}

	if got, want := lc.PriorOwnerForKey(moved), priorRing.GetPrimary(moved); got != want {
		t.Fatalf("PriorOwnerForKey(moved)=%q, want %q", got, want)
	}
	if got := lc.PriorOwnerForKey(stable); got != "" {
		t.Fatalf("unmoved key should have no prior owner, got %q", got)
	}
}

// The prior owner is only offered within the cooling-off window.
func TestLockClientPriorOwnerForKeyExpires(t *testing.T) {
	lc := NewLockClient(nil, "seed:8888")
	lc.priorWindow = 20 * time.Millisecond

	lc.SetRing([]pb.ServerAddress{"filer-a:8888", "filer-b:8888", "filer-c:8888"}, 1)
	lc.SetRing([]pb.ServerAddress{"filer-a:8888", "filer-b:8888", "filer-c:8888", "filer-d:8888"}, 2)

	time.Sleep(40 * time.Millisecond)
	for i := 0; i < 2000; i++ {
		if got := lc.PriorOwnerForKey(fmt.Sprintf("key-%d", i)); got != "" {
			t.Fatalf("prior owner should expire after the cooling window, got %q", got)
		}
	}
}

// A master change clears the version gate so the new leader's (lower-versioned)
// snapshot applies — versions are only comparable within one master's stream.
func TestLockClientResetRing(t *testing.T) {
	lc := NewLockClient(nil, "seed:8888")

	lc.SetRing([]pb.ServerAddress{"filer-a:8888", "filer-b:8888"}, 100)
	lc.ResetRing()

	// The last ring keeps routing during the gap; only version acceptance
	// is reset so the new leader's (lower-versioned) snapshot applies.
	if got := lc.hostForKey("k"); got == "seed:8888" {
		t.Fatal("expected the previous ring to keep routing after reset")
	}
	lc.SetRing([]pb.ServerAddress{"filer-z:8888"}, 50)
	if got := lc.hostForKey("k"); got != "filer-z:8888" {
		t.Fatalf("lower version from new master not applied, got %q", got)
	}
}

type noLockServerFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (s *noLockServerFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	return &filer_pb.LockResponse{Error: lock_manager.NoLockServerError.Error()}, nil
}

// When every filer reports an empty lock ring, lock acquisition must fail
// after a bounded period instead of hanging the write forever.
func TestNewShortLivedLockFailsFastOnNoLockServer(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, &noLockServerFiler{})
	go grpcServer.Serve(listener)
	defer grpcServer.Stop()

	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	// "host:httpPort.grpcPort" dials the fake filer's port directly.
	lc := NewLockClient(dialOption, pb.ServerAddress(fmt.Sprintf("%s:0.%s", host, port)))
	lc.noLockServerRetryPeriod = 200 * time.Millisecond

	start := time.Now()
	lock := lc.NewShortLivedLock("test-key", "test-owner", 5*time.Second)
	elapsed := time.Since(start)

	if lock != nil {
		t.Fatal("expected nil lock when no lock server exists")
	}
	if elapsed > 10*time.Second {
		t.Fatalf("lock acquisition took %v, expected fail-fast", elapsed)
	}
}

// The pause after a failed attempt is part of NoServerWait.
func TestNoServerWaitIncludesTheRetryPause(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, &noLockServerFiler{})
	go grpcServer.Serve(listener)
	defer grpcServer.Stop()

	lc := NewLockClient(grpc.WithTransportCredentials(insecure.NewCredentials()),
		pb.ServerAddress(fmt.Sprintf("127.0.0.1:0.%d", listener.Addr().(*net.TCPAddr).Port)))
	lc.NoServerWait = 200 * time.Millisecond
	start := time.Now()
	if _, err := lc.NewBlockingLongLivedLockContext(context.Background(), "test-key", "test-owner", 0, 0); err == nil {
		t.Fatal("got a lock where no lock server exists")
	}
	if elapsed := time.Since(start); elapsed >= lockRetryPause {
		t.Errorf("gave up after %v, want %v", elapsed, lc.NoServerWait)
	}
}

type contendedLockFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (s *contendedLockFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	return &filer_pb.LockResponse{Error: "lock already owned by someone"}, nil
}

func newContendedLockClient(t *testing.T) *LockClient {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, &contendedLockFiler{})
	go grpcServer.Serve(listener)
	t.Cleanup(grpcServer.Stop)

	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	return NewLockClient(grpc.WithTransportCredentials(insecure.NewCredentials()), pb.ServerAddress(fmt.Sprintf("%s:0.%s", host, port)))
}

// A lock held by another owner is ordinary contention: acquisition waits it
// out rather than failing on the unavailability bound.
func TestNewShortLivedLockWaitsOutContention(t *testing.T) {
	lc := newContendedLockClient(t)
	lc.noLockServerRetryPeriod = 200 * time.Millisecond

	done := make(chan *LiveLock, 1)
	go func() {
		done <- lc.NewShortLivedLock("test-key", "test-owner", 5*time.Second)
	}()
	select {
	case <-done:
		t.Fatal("ordinary lock contention must not hit the unavailability bound")
	case <-time.After(3 * lc.noLockServerRetryPeriod):
	}
}

func TestNewBlockingLongLivedLockWithinGivesUpOnContention(t *testing.T) {
	lc := newContendedLockClient(t)

	maxWait := 1500 * time.Millisecond
	start := time.Now()
	lock, err := lc.NewBlockingLongLivedLockWithin("test-key", "test-owner", 15*time.Second, maxWait)
	elapsed := time.Since(start)

	if lock != nil || err == nil {
		t.Fatalf("got lock %v err %v, want no lock and the contention error", lock, err)
	}
	if elapsed < maxWait || elapsed > maxWait+5*time.Second {
		t.Fatalf("gave up after %v, want just past %v", elapsed, maxWait)
	}
}

// A ring member that refuses connections is unavailability, not contention:
// acquisition fails on the same bound as "no lock server found".
func TestNewShortLivedLockFailsFastOnUnreachableFiler(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()
	listener.Close()

	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	lc := NewLockClient(dialOption, pb.ServerAddress(fmt.Sprintf("%s:0.%s", host, port)))
	lc.noLockServerRetryPeriod = 200 * time.Millisecond

	start := time.Now()
	lock := lc.NewShortLivedLock("test-key", "test-owner", 5*time.Second)
	elapsed := time.Since(start)

	if lock != nil {
		t.Fatal("expected nil lock when the ring member is unreachable")
	}
	if elapsed > 10*time.Second {
		t.Fatalf("lock acquisition took %v, expected fail-fast", elapsed)
	}
}

type hangingLockFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (s *hangingLockFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

type grantingLockFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (s *grantingLockFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	return &filer_pb.LockResponse{RenewToken: "tok", LockOwner: req.Owner}, nil
}

type rotatingAuthLockFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	keys           []security.SigningKey
	authorizations chan int
}

type identityLockFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	seen chan bool
}

func (s *identityLockFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get("authorization")
	valid := len(values) == 1 && values[0] == "Bearer caller-identity"
	s.seen <- valid
	if !valid {
		return nil, status.Error(codes.Unauthenticated, "missing caller identity")
	}
	return &filer_pb.LockResponse{RenewToken: "tok"}, nil
}

func (s *rotatingAuthLockFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get("authorization")
	authenticatedBy := -1
	if len(values) == 1 && strings.HasPrefix(values[0], security.BearerPrefix) {
		for i, key := range s.keys {
			if security.IsFilerAdminToken(key, security.EncodedJwt(strings.TrimPrefix(values[0], security.BearerPrefix))) {
				authenticatedBy = i
				break
			}
		}
	}

	s.authorizations <- authenticatedBy
	if authenticatedBy < 0 {
		return nil, status.Error(codes.Unauthenticated, "missing or invalid filer authorization")
	}
	return &filer_pb.LockResponse{RenewToken: "tok"}, nil
}

func lockTestSigningKey(t *testing.T) security.SigningKey {
	t.Helper()
	bytes := make([]byte, 32)
	if _, err := rand.Read(bytes); err != nil {
		t.Fatal(err)
	}
	return security.SigningKey(hex.EncodeToString(bytes))
}

func TestLockClientResolvesFilerTokenForEachAttempt(t *testing.T) {
	keys := []security.SigningKey{lockTestSigningKey(t), lockTestSigningKey(t)}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &rotatingAuthLockFiler{keys: keys, authorizations: make(chan int, 2)}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go grpcServer.Serve(listener)
	defer grpcServer.Stop()

	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	lc := NewLockClient(grpc.WithTransportCredentials(insecure.NewCredentials()), pb.ServerAddress(fmt.Sprintf("%s:0.%s", host, port)))
	var tokenNumber uint64
	lc.TokenSource = func(context.Context) (security.EncodedJwt, error) {
		n := atomic.AddUint64(&tokenNumber, 1)
		return security.GenJwtForFilerAdmin(keys[(n-1)%uint64(len(keys))], 60), nil
	}

	lock := lc.NewShortLivedLock("test-key", "test-owner", 5*time.Second)
	if lock == nil {
		t.Fatal("expected the lock to be acquired")
	}
	if err := lock.AttemptToLock(time.Second); err != nil {
		t.Fatalf("renew lock: %v", err)
	}

	first := <-filer.authorizations
	second := <-filer.authorizations
	if first < 0 || second < 0 {
		t.Fatal("expected authorization on both attempts")
	}
	if first == second {
		t.Fatal("expected a freshly resolved token on renewal")
	}
}

func TestLockClientTokenSourceErrorDoesNotDispatch(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &rotatingAuthLockFiler{authorizations: make(chan int, 1)}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go grpcServer.Serve(listener)
	defer grpcServer.Stop()

	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	lc := NewLockClient(grpc.WithTransportCredentials(insecure.NewCredentials()), pb.ServerAddress(fmt.Sprintf("%s:0.%s", host, port)))
	lc.TokenSource = func(context.Context) (security.EncodedJwt, error) {
		return "", fmt.Errorf("token source unavailable")
	}
	lock := &LiveLock{
		key:            "test-key",
		hostFiler:      lc.seedFiler,
		grpcDialOption: lc.grpcDialOption,
		lc:             lc,
	}
	if _, _, err := lock.doLock(time.Second, time.Second, 0); err == nil {
		t.Fatal("expected token-source error")
	}
	select {
	case <-filer.authorizations:
		t.Fatal("token-source error dispatched a filer RPC")
	case <-time.After(100 * time.Millisecond):
	}
}

func TestLockClientNilTokenSourcePreservesRequestContext(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &identityLockFiler{seen: make(chan bool, 1)}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go grpcServer.Serve(listener)
	defer grpcServer.Stop()

	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	lc := NewLockClient(grpc.WithTransportCredentials(insecure.NewCredentials()), pb.ServerAddress(fmt.Sprintf("%s:0.%s", host, port)))
	lc.RequestContext = func(ctx context.Context) context.Context {
		return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer caller-identity")
	}
	lock := lc.NewShortLivedLock("test-key", "test-owner", 5*time.Second)
	if lock == nil {
		t.Fatal("expected the existing caller identity to acquire the lock")
	}
	select {
	case valid := <-filer.seen:
		if !valid {
			t.Fatal("existing caller identity was not preserved")
		}
	case <-time.After(time.Second):
		t.Fatal("filer did not receive the request")
	}
}

// A ring member that accepts connections but never answers must not swallow
// the retry window: when its budget is spent the seed route still gets an
// attempt before acquisition gives up.
func TestNewShortLivedLockFallsBackToSeedOnHangingPrimary(t *testing.T) {
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())

	hangListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	hangServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(hangServer, &hangingLockFiler{})
	go hangServer.Serve(hangListener)
	defer hangServer.Stop()

	seedListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	seedServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(seedServer, &grantingLockFiler{})
	go seedServer.Serve(seedListener)
	defer seedServer.Stop()

	hangHost, hangPort, err := net.SplitHostPort(hangListener.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	seedHost, seedPort, err := net.SplitHostPort(seedListener.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	// ServerAddress.Equals compares the http port, so the two fake filers
	// need distinct ones even though only the grpc port is dialed.
	seedAddr := pb.ServerAddress(fmt.Sprintf("%s:1.%s", seedHost, seedPort))
	primaryAddr := pb.ServerAddress(fmt.Sprintf("%s:2.%s", hangHost, hangPort))

	lc := NewLockClient(dialOption, seedAddr)
	lc.lockRpcTimeout = 50 * time.Millisecond
	lc.noLockServerRetryPeriod = 200 * time.Millisecond
	lc.SetRing([]pb.ServerAddress{primaryAddr}, 1)

	start := time.Now()
	lock := lc.NewShortLivedLock("test-key", "test-owner", 5*time.Second)
	elapsed := time.Since(start)

	if lock == nil {
		t.Fatal("expected the seed fallback to acquire the lock")
	}
	if !lock.hostFiler.Equals(seedAddr) {
		t.Fatalf("expected acquisition through the seed %s, got %s", seedAddr, lock.hostFiler)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("lock acquisition took %v, expected it bounded by the per-route window", elapsed)
	}
}

// goneFilerAddress is the address of a filer whose host is gone. As far as gRPC can
// tell, a connection to it is made and never hears a word.
func goneFilerAddress(t *testing.T) pb.ServerAddress {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { listener.Close() })
	address := pb.NewServerAddressWithGrpcPort("127.0.0.1:2", listener.Addr().(*net.TCPAddr).Port)
	pb.InvalidateGrpcConnection(address.ToGrpcAddress())
	return address
}

// The masters take a filer whose host is gone out of the ring. A lock that waits for
// that filer goes on with the one that the ring names next, and its lease counts from
// there.
func TestLockLeavesGoneFilerWithTheRing(t *testing.T) {
	const lease = 2 * time.Second
	lc := newGrantingLockClient(t)
	next, gone := lc.seedFiler, goneFilerAddress(t)
	lc.seedFiler = gone
	lc.SetRing([]pb.ServerAddress{gone}, 1)
	time.AfterFunc(lease+200*time.Millisecond, func() { lc.SetRing([]pb.ServerAddress{next}, 2) })

	start := time.Now()
	lock := lc.NewShortLivedLock("test-key", "test-owner", lease)
	if lock == nil || !lock.hostFiler.Equals(next) {
		t.Fatalf("no lock from %s after %v: %+v", next, time.Since(start), lock)
	}
	if !lock.IsLocked() {
		t.Fatal("the lease ran out while the lock waited for the filer that is gone")
	}
	if elapsed := time.Since(start); elapsed > lc.lockRpcTimeout/2 {
		t.Fatalf("lock granted after %v", elapsed)
	}
}

// The same when the connection still looks fine and the request is lost.
func TestLockFollowsTheRingAfterFailedAttempt(t *testing.T) {
	lc := newGrantingLockClient(t)
	next, silent := lc.seedFiler, newLockClientOf(t, &hangingLockFiler{}).seedFiler
	silent = pb.ServerAddress(strings.Replace(string(silent), ":0.", ":2.", 1)) // Equals compares the http port
	lc.seedFiler, lc.lockRpcTimeout = silent, 500*time.Millisecond
	lc.SetRing([]pb.ServerAddress{silent}, 1)
	time.AfterFunc(200*time.Millisecond, func() { lc.SetRing([]pb.ServerAddress{next}, 2) })

	lock := lc.NewShortLivedLock("test-key", "test-owner", 5*time.Second)
	if lock == nil || !lock.hostFiler.Equals(next) {
		t.Fatalf("no lock from %s: %+v", next, lock)
	}
}

// A lock that a process keeps for as long as it runs can be on a seed filer that is gone
// and never was in the ring. It goes on with the filer that the ring names.
func TestLockLeavesGoneSeedFiler(t *testing.T) {
	attempt := func(lock *LiveLock) bool {
		_, granted, _ := lock.doLock(5*time.Second, 300*time.Millisecond, 0)
		return granted
	}
	t.Run("the ring comes after the lock was made", func(t *testing.T) {
		lc := newGrantingLockClient(t)
		next := lc.seedFiler
		lc.seedFiler = goneFilerAddress(t)
		lock := &LiveLock{key: "test-key", self: "test-owner", hostFiler: lc.hostForKey("test-key"), grpcDialOption: lc.grpcDialOption, lc: lc}
		if attempt(lock) {
			t.Fatal("a lock from a filer that is gone")
		}
		lc.SetRing([]pb.ServerAddress{next}, 1)
		for n := 0; !attempt(lock); n++ {
			if n == 5 {
				t.Fatalf("the lock still asks %s, the ring names %s", lock.hostFiler, next)
			}
		}
	})
	t.Run("the filer in the ring fails for a while", func(t *testing.T) {
		lc := newGrantingLockClient(t)
		next, away := lc.seedFiler, goneFilerAddress(t)
		away = pb.ServerAddress(strings.Replace(string(away), ":2.", ":3.", 1)) // Equals compares the http port
		lc.seedFiler = goneFilerAddress(t)
		lc.SetRing([]pb.ServerAddress{away}, 1)
		lock := &LiveLock{key: "test-key", self: "test-owner", hostFiler: lc.hostForKey("test-key"), grpcDialOption: lc.grpcDialOption, lc: lc}
		for n := 0; n < 3; n++ {
			attempt(lock)
		}
		lc.SetRing([]pb.ServerAddress{next}, 2)
		for n := 0; !attempt(lock); n++ {
			if n == 5 {
				t.Fatalf("the lock still asks %s, the ring names %s", lock.hostFiler, next)
			}
		}
	})
}

// An acquisition that was given up while it waited for the filer that is gone takes no
// lock from the next one.
func TestCancelledLockDoesNotFollowTheRing(t *testing.T) {
	filer := &countingLockFiler{}
	lc := newLockClientOf(t, filer)
	next, gone := lc.seedFiler, goneFilerAddress(t)
	lc.seedFiler = gone
	lc.SetRing([]pb.ServerAddress{gone}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, func() {
		cancel()
		lc.SetRing([]pb.ServerAddress{next}, 2)
	})

	lock, err := lc.NewBlockingLongLivedLockContext(ctx, "test-key", "test-owner", 0, 0)
	if lock != nil {
		lock.Stop()
	}
	if !errors.Is(err, context.Canceled) || filer.locks.Load() != 0 {
		t.Fatalf("lock %+v, err %v, %d requests at the next filer", lock, err, filer.locks.Load())
	}
}

// The filer that comes next on the ring has a copy of each lease: a held lock is
// renewed and released there once the filer that granted it is gone.
func TestHeldLockFollowsTheRing(t *testing.T) {
	filer := &countingLockFiler{}
	lc := newLockClientOf(t, filer)
	next, gone := lc.seedFiler, goneFilerAddress(t)
	lc.seedFiler = gone
	lc.SetRing([]pb.ServerAddress{gone}, 1)
	lock := &LiveLock{key: "test-key", self: "test-owner", hostFiler: gone, renewToken: "tok", isLocked: 1, grpcDialOption: lc.grpcDialOption, lc: lc}
	lc.SetRing([]pb.ServerAddress{next}, 2)

	start := time.Now()
	if err := lock.AttemptToLock(5 * time.Second); err != nil {
		t.Fatalf("renewal: %v", err)
	}
	lock.hostFiler = gone
	if err := lock.StopShortLivedLock(); err != nil {
		t.Fatalf("unlock: %v", err)
	}
	if locks, unlocks := filer.locks.Load(), filer.unlocks.Load(); locks != 1 || unlocks != 1 {
		t.Fatalf("%d renewals and %d unlocks at the next filer", locks, unlocks)
	}
	if elapsed := time.Since(start); elapsed > lc.lockRpcTimeout/2 {
		t.Fatalf("renewed and released after %v", elapsed)
	}
}

// laggingLockFiler is a filer that gets a ring update later than its client: until it
// has the update, it cannot pass a request on to the primary of the old ring.
type laggingLockFiler struct {
	countingLockFiler
	oldPrimary pb.ServerAddress
	behind     atomic.Int32 // requests until the update
}

func (f *laggingLockFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	if f.behind.Add(-1) >= 0 {
		return &filer_pb.LockResponse{RenewToken: req.RenewToken, Error: "connection refused", LockHostMovedTo: string(f.oldPrimary)}, nil
	}
	return f.countingLockFiler.DistributedLock(ctx, req)
}

// Such a filer sends its client back to the one that is gone. The client knows better.
func TestLockIsNotSentBackToGoneFiler(t *testing.T) {
	filer := &laggingLockFiler{oldPrimary: goneFilerAddress(t)}
	filer.behind.Store(1)
	lc := newLockClientOf(t, filer)
	lc.SetRing([]pb.ServerAddress{filer.oldPrimary}, 1)
	lc.SetRing([]pb.ServerAddress{lc.seedFiler}, 2)

	start := time.Now()
	lock := lc.NewShortLivedLock("test-key", "test-owner", 5*time.Second)
	if elapsed := time.Since(start); lock == nil || filer.locks.Load() != 1 || elapsed > lc.lockRpcTimeout/2 {
		t.Fatalf("after %v: lock %+v, %d grants", elapsed, lock, filer.locks.Load())
	}
}

type redirectingLockFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	movedTo string
}

func (s *redirectingLockFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	return &filer_pb.LockResponse{Error: "forward failed", LockHostMovedTo: s.movedTo}, nil
}

// The seed can redirect back to a dead primary via LockHostMovedTo. The seed
// fallback gets one fresh window per acquisition — letting every return to
// the seed refill it would make the primary->seed->primary cycle unbounded.
func TestNewShortLivedLockBoundsSeedRedirectCycle(t *testing.T) {
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())

	hangListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	hangServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(hangServer, &hangingLockFiler{})
	go hangServer.Serve(hangListener)
	defer hangServer.Stop()

	hangHost, hangPort, err := net.SplitHostPort(hangListener.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	primaryAddr := pb.ServerAddress(fmt.Sprintf("%s:2.%s", hangHost, hangPort))

	seedListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	seedServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(seedServer, &redirectingLockFiler{movedTo: string(primaryAddr)})
	go seedServer.Serve(seedListener)
	defer seedServer.Stop()

	seedHost, seedPort, err := net.SplitHostPort(seedListener.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	seedAddr := pb.ServerAddress(fmt.Sprintf("%s:1.%s", seedHost, seedPort))

	lc := NewLockClient(dialOption, seedAddr)
	lc.lockRpcTimeout = 50 * time.Millisecond
	lc.noLockServerRetryPeriod = 200 * time.Millisecond

	start := time.Now()
	lock := lc.NewShortLivedLock("test-key", "test-owner", 5*time.Second)
	elapsed := time.Since(start)

	if lock != nil {
		t.Fatal("expected nil lock when the seed keeps redirecting to a dead primary")
	}
	if elapsed > 5*time.Second {
		t.Fatalf("lock acquisition took %v, expected a bounded redirect cycle", elapsed)
	}
}

type cleanRedirectLockFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	movedTo string
}

func (s *cleanRedirectLockFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	return &filer_pb.LockResponse{LockHostMovedTo: s.movedTo}, nil
}

// A second hop whose ring disagrees answers with a bare LockHostMovedTo and
// no error, so the first hop relays a clean redirect. Two filers pointing at
// each other then bounce the client forever if every redirect refills the
// window — tokenless redirects must count against it like failures do.
func TestNewShortLivedLockBoundsCleanRedirectCycle(t *testing.T) {
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())

	listenerA, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	listenerB, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	hostA, portA, err := net.SplitHostPort(listenerA.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	hostB, portB, err := net.SplitHostPort(listenerB.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	addrA := pb.ServerAddress(fmt.Sprintf("%s:1.%s", hostA, portA))
	addrB := pb.ServerAddress(fmt.Sprintf("%s:2.%s", hostB, portB))

	serverA := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(serverA, &cleanRedirectLockFiler{movedTo: string(addrB)})
	go serverA.Serve(listenerA)
	defer serverA.Stop()
	serverB := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(serverB, &cleanRedirectLockFiler{movedTo: string(addrA)})
	go serverB.Serve(listenerB)
	defer serverB.Stop()

	lc := NewLockClient(dialOption, addrA)
	lc.lockRpcTimeout = 50 * time.Millisecond
	lc.noLockServerRetryPeriod = 200 * time.Millisecond

	done := make(chan *LiveLock, 1)
	go func() {
		done <- lc.NewShortLivedLock("test-key", "test-owner", 5*time.Second)
	}()
	select {
	case lock := <-done:
		if lock != nil {
			t.Fatal("expected nil lock when the ring keeps redirecting")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("clean redirect cycle was not bounded by the retry window")
	}
}

// A failed attempt keeps the token it sent: the request may have renewed the
// lease server-side before its response was lost, and a retry with the last
// token can still succeed. Only a definitive rejection may clear it.
func TestDoLockKeepsRenewTokenOnError(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()
	listener.Close()

	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	filerAddr := pb.ServerAddress(fmt.Sprintf("%s:0.%s", host, port))
	lc := NewLockClient(dialOption, filerAddr)
	lock := &LiveLock{
		key:            "test-key",
		renewToken:     "tok",
		hostFiler:      filerAddr,
		grpcDialOption: dialOption,
		lc:             lc,
	}
	if _, _, err := lock.doLock(time.Second, 50*time.Millisecond, 0); err == nil {
		t.Fatal("expected the attempt to fail against a dead member")
	}
	if lock.renewToken != "tok" {
		t.Errorf("renewToken = %q, want it kept for the next attempt", lock.renewToken)
	}
}

// A definitive rejection answers with an empty token, which clears the stale
// one — only transport failures keep it.
func TestDoLockClearsRenewTokenOnRejection(t *testing.T) {
	lc := newContendedLockClient(t)
	lock := &LiveLock{
		key:            "test-key",
		renewToken:     "tok",
		hostFiler:      lc.seedFiler,
		grpcDialOption: lc.grpcDialOption,
		lc:             lc,
	}
	errorMessage, _, err := lock.doLock(time.Second, time.Second, 0)
	if err != nil || errorMessage == "" {
		t.Fatalf("expected a contended attempt to report an error message, got errorMessage=%q err=%v", errorMessage, err)
	}
	if lock.renewToken != "" {
		t.Errorf("renewToken = %q, want it cleared by the rejection", lock.renewToken)
	}
}

// A bare LockHostMovedTo redirect is not a verdict on the token: the
// request may have committed a renewal before the ring moved, so the held
// token survives to renew against the new host.
func TestDoLockKeepsRenewTokenOnCleanRedirect(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, &cleanRedirectLockFiler{movedTo: "127.0.0.1:1.1"})
	go grpcServer.Serve(listener)
	defer grpcServer.Stop()

	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	filerAddr := pb.ServerAddress(fmt.Sprintf("%s:0.%s", host, port))
	lc := NewLockClient(dialOption, filerAddr)
	lock := &LiveLock{
		key:            "test-key",
		renewToken:     "tok",
		hostFiler:      filerAddr,
		grpcDialOption: dialOption,
		lc:             lc,
	}
	errorMessage, _, err := lock.doLock(time.Second, time.Second, 0)
	if err != nil || errorMessage != "" {
		t.Fatalf("expected a clean redirect, got errorMessage=%q err=%v", errorMessage, err)
	}
	if lock.renewToken != "tok" {
		t.Errorf("renewToken = %q, want it kept across the redirect", lock.renewToken)
	}
}

// LiveLock.generation is a fencing token written and read with 64-bit atomic
// operations. On 32-bit platforms (GOARCH=386 and GOARCH=arm) a 64-bit atomic
// op requires an 8-byte-aligned address, which Go only guarantees for the
// first field of an allocated struct. generation must therefore stay first:
// a misaligned field makes StoreInt64 panic with "unaligned 64-bit atomic
// operation" the moment this test runs on a 32-bit target.
func TestLiveLockGenerationIsAligned(t *testing.T) {
	var lock LiveLock
	atomic.StoreInt64(&lock.generation, 42)
	if got := lock.Generation(); got != 42 {
		t.Fatalf("generation = %d, want 42", got)
	}
	atomic.StoreInt64(&lock.expireAtNs, 42)
}

func newGrantingLockClient(t *testing.T) *LockClient {
	t.Helper()
	return newLockClientOf(t, &grantingLockFiler{})
}

func newLockClientOf(t *testing.T, filer filer_pb.SeaweedFilerServer) *LockClient {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go grpcServer.Serve(listener)
	t.Cleanup(grpcServer.Stop)

	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	return NewLockClient(grpc.WithTransportCredentials(insecure.NewCredentials()), pb.ServerAddress(fmt.Sprintf("%s:0.%s", host, port)))
}

type recordingLockFiler struct {
	grantingLockFiler
	mu       sync.Mutex
	requests []*filer_pb.LockRequest
}

func (s *recordingLockFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	s.mu.Lock()
	s.requests = append(s.requests, req)
	s.mu.Unlock()
	return s.grantingLockFiler.DistributedLock(ctx, req)
}

// An uncontended lock takes one request, which names its whole duration.
func TestNewShortLivedLockAsksOnceForItsDuration(t *testing.T) {
	filer := &recordingLockFiler{}
	if lock := newLockClientOf(t, filer).NewShortLivedLock("test-key", "test-owner", 15*time.Second); lock == nil || !lock.IsLocked() {
		t.Fatal("lock not granted")
	}
	filer.mu.Lock()
	defer filer.mu.Unlock()
	if len(filer.requests) != 1 || filer.requests[0].SecondsToLock != 15 {
		t.Fatalf("lock requests %v, want one for 15 seconds", filer.requests)
	}
}

// A holder whose renewal stalled past the lease is not locked anymore, even
// before a failed renewal clears it: the server may have granted the key to
// someone else by then.
func TestLiveLockIsLockedOnlyWithinLease(t *testing.T) {
	lock := newGrantingLockClient(t).NewShortLivedLock("test-key", "test-owner", 5*time.Second)
	if lock == nil {
		t.Fatal("lock not granted")
	}
	if !lock.IsLocked() {
		t.Fatal("a fresh grant must read as locked")
	}
	if left := time.Until(time.Unix(0, atomic.LoadInt64(&lock.expireAtNs))); left <= 0 || left > 5*time.Second {
		t.Fatalf("lease left after a 5s grant = %v", left)
	}

	if err := lock.AttemptToLock(15 * time.Second); err != nil {
		t.Fatalf("renew: %v", err)
	}
	if left := time.Until(time.Unix(0, atomic.LoadInt64(&lock.expireAtNs))); left <= 5*time.Second || left > 15*time.Second {
		t.Fatalf("lease left after a 15s renewal = %v", left)
	}

	atomic.StoreInt64(&lock.expireAtNs, time.Now().Add(-time.Millisecond).UnixNano())
	if lock.IsLocked() {
		t.Fatal("a lock whose lease ran out must not read as locked")
	}
}

// Other goroutines read the owner while renewals rewrite it.
func TestLiveLockOwnerReadDuringRenewal(t *testing.T) {
	lock := newGrantingLockClient(t).NewShortLivedLock("test-key", "test-owner", 5*time.Second)
	if lock == nil {
		t.Fatal("lock not granted")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 20; i++ {
			lock.AttemptToLock(5 * time.Second)
		}
	}()
	for {
		select {
		case <-done:
			if got := lock.LockOwner(); got != "test-owner" {
				t.Fatalf("owner = %q, want test-owner", got)
			}
			return
		default:
			_ = lock.LockOwner()
		}
	}
}

// A holder reads the token for its lock-checked writes while the renewal
// goroutine rotates it.
func TestLiveLockTokenReadDuringRenewal(t *testing.T) {
	lock := newGrantingLockClient(t).NewShortLivedLock("test-key", "test-owner", 5*time.Second)
	if lock == nil {
		t.Fatal("lock not granted")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 20; i++ {
			lock.AttemptToLock(5 * time.Second)
		}
	}()
	for {
		select {
		case <-done:
			if got := lock.Token(); got != "tok" {
				t.Fatalf("token = %q, want tok", got)
			}
			return
		default:
			_ = lock.Token()
		}
	}
}

type countingLockFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	locks, unlocks atomic.Int32
}

func (s *countingLockFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	s.locks.Add(1)
	return &filer_pb.LockResponse{RenewToken: fmt.Sprintf("tok-%d", s.locks.Load()), LockOwner: req.Owner, LockHostMovedTo: "127.0.0.1:1.1"}, nil
}

func (s *countingLockFiler) DistributedUnlock(ctx context.Context, req *filer_pb.UnlockRequest) (*filer_pb.UnlockResponse, error) {
	s.unlocks.Add(1)
	return &filer_pb.UnlockResponse{}, nil
}

// A lock taken through a filer client acquires, renews and releases through
// that client, even when the filer names another primary: it forwards.
func TestLockClientViaFilerClient(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := &countingLockFiler{}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, server)
	go grpcServer.Serve(listener)
	t.Cleanup(grpcServer.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	lock, err := NewLockClientVia(filer_pb.NewSeaweedFilerClient(conn)).NewBlockingLongLivedLockWithin("test-key", "test-owner", 2*time.Second, time.Second)
	if err != nil {
		t.Fatalf("lock: %v", err)
	}
	if lock.Key() != "test-key" || lock.Token() != "tok-1" {
		t.Fatalf("key %q token %q", lock.Key(), lock.Token())
	}
	time.Sleep(1500 * time.Millisecond)
	if err := lock.Stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if server.locks.Load() < 2 || server.unlocks.Load() != 1 {
		t.Fatalf("locks %d unlocks %d, want a renewal and one release", server.locks.Load(), server.unlocks.Load())
	}
}

type ownedLockFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (ownedLockFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	return &filer_pb.LockResponse{Error: "lock already owned by other"}, nil
}

// A blocking acquisition stops waiting for another owner when its context
// ends.
func TestBlockingLockStopsWithItsContext(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, ownedLockFiler{})
	go grpcServer.Serve(listener)
	t.Cleanup(grpcServer.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	started := time.Now()
	lock, err := NewLockClientVia(filer_pb.NewSeaweedFilerClient(conn)).NewBlockingLongLivedLockContext(ctx, "test-key", "test-owner", 0, 0)
	if lock != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lock %v err %v, want the context's error", lock, err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("returned %s after the context ended", elapsed)
	}
}

// The pause after another owner answers starts at ContendedPause and doubles
// to lockRetryPause, each less a random part of up to half of it.
func TestContendedBackoffSchedule(t *testing.T) {
	first := 20 * time.Millisecond
	for n := 0; n < 40; n++ {
		ceiling := lockRetryPause
		if n < 6 {
			ceiling = first << n
		}
		varied := false
		previous := time.Duration(-1)
		for i := 0; i < 50; i++ {
			d := contendedBackoff(first, n)
			if d <= ceiling/2 || d > ceiling {
				t.Fatalf("pause %d is %s, want in (%s, %s]", n, d, ceiling/2, ceiling)
			}
			varied = varied || previous >= 0 && d != previous
			previous = d
		}
		if !varied {
			t.Fatalf("pause %d is always %s, want jitter", n, previous)
		}
	}
}

// handoffLockFiler says another owner holds the lock for its first busy
// attempts, then grants it.
type handoffLockFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	busy  int32
	locks atomic.Int32
}

func (s *handoffLockFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	if s.locks.Add(1) <= s.busy {
		return &filer_pb.LockResponse{Error: "lock already owned by other"}, nil
	}
	return &filer_pb.LockResponse{RenewToken: "tok", LockOwner: req.Owner}, nil
}

func (s *handoffLockFiler) DistributedUnlock(ctx context.Context, req *filer_pb.UnlockRequest) (*filer_pb.UnlockResponse, error) {
	return &filer_pb.UnlockResponse{}, nil
}

func takeHandedOffLock(t *testing.T, busy int32, contendedPause time.Duration) time.Duration {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := &handoffLockFiler{busy: busy}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, server)
	go grpcServer.Serve(listener)
	t.Cleanup(grpcServer.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	lc := NewLockClientVia(filer_pb.NewSeaweedFilerClient(conn))
	lc.ContendedPause = contendedPause
	started := time.Now()
	lock, err := lc.NewBlockingLongLivedLockContext(context.Background(), "test-key", "test-owner", 0, 0)
	if err != nil {
		t.Fatalf("lock: %v", err)
	}
	elapsed := time.Since(started)
	lock.Stop()
	if got := server.locks.Load(); got != busy+1 {
		t.Fatalf("%d attempts, want %d", got, busy+1)
	}
	return elapsed
}

// Without ContendedPause a lock held by another owner is retried every
// second, as before.
func TestContendedLockKeepsFixedPauseByDefault(t *testing.T) {
	if elapsed := takeHandedOffLock(t, 2, 0); elapsed < 2*lockRetryPause {
		t.Fatalf("took the lock after %s, want at least %s", elapsed, 2*lockRetryPause)
	}
}

// With ContendedPause the lock is picked up soon after its owner lets go.
func TestContendedLockBacksOffFromContendedPause(t *testing.T) {
	// pauses of at most 10+20+40+80+160 ms
	if elapsed := takeHandedOffLock(t, 5, 10*time.Millisecond); elapsed > lockRetryPause {
		t.Fatalf("took the lock after %s, want under %s", elapsed, lockRetryPause)
	}
}

// dlmLockFiler serves locks from a DistributedLockManager, as a filer does.
type dlmLockFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	dlm *lock_manager.DistributedLockManager
}

func (s *dlmLockFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	resp := &filer_pb.LockResponse{}
	var err error
	resp.LockOwner, resp.RenewToken, resp.Generation, _, err = s.dlm.LockWaiting(ctx, req.Name,
		time.Duration(req.SecondsToLock)*time.Second, req.RenewToken, req.Owner, time.Duration(req.WaitMs)*time.Millisecond)
	if err != nil {
		resp.Error = err.Error()
	}
	return resp, nil
}

func (s *dlmLockFiler) DistributedUnlock(ctx context.Context, req *filer_pb.UnlockRequest) (*filer_pb.UnlockResponse, error) {
	resp := &filer_pb.UnlockResponse{}
	if _, err := s.dlm.Unlock(req.Name, req.RenewToken); err != nil {
		resp.Error = err.Error()
	}
	return resp, nil
}

// takeLockFromBusyHolder has a holder take the lock for 20ms at a time,
// asking again as soon as it lets go, and returns how long another client
// waits for it.
func takeLockFromBusyHolder(t *testing.T, releaseWait time.Duration) time.Duration {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	dlm := lock_manager.NewDistributedLockManager("filer1:8888")
	dlm.LockRing.SetSnapshot([]pb.ServerAddress{"filer1:8888"}, 0)
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, &dlmLockFiler{dlm: dlm})
	go grpcServer.Serve(listener)
	t.Cleanup(grpcServer.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	newClient := func() *LockClient {
		lc := NewLockClientVia(filer_pb.NewSeaweedFilerClient(conn))
		lc.ContendedPause = 20 * time.Millisecond
		lc.ReleaseWait = releaseWait
		return lc
	}

	ctx, stopHolder := context.WithCancel(context.Background())
	holderDone := make(chan struct{})
	holding := make(chan struct{}, 1)
	go func() {
		defer close(holderDone)
		lc := newClient()
		for ctx.Err() == nil {
			lock, err := lc.NewBlockingLongLivedLockContext(ctx, "test-key", "holder", 0, 0)
			if err != nil {
				return
			}
			select {
			case holding <- struct{}{}:
			default:
			}
			time.Sleep(20 * time.Millisecond)
			lock.Stop()
		}
	}()
	defer func() { stopHolder(); <-holderDone }()
	<-holding

	started := time.Now()
	lock, err := newClient().NewBlockingLongLivedLockContext(context.Background(), "test-key", "waiter", 0, 10*time.Second)
	waited := time.Since(started)
	if err != nil {
		return waited
	}
	lock.Stop()
	return waited
}

// A client waiting for a lock whose holder keeps coming back for it takes it
// at a release when the server holds its attempts for one, instead of only
// when a poll lands between two holds.
func TestBlockingLockTakenFromBusyHolder(t *testing.T) {
	for i := 0; i < 3; i++ {
		if waited := takeLockFromBusyHolder(t, time.Second); waited > 500*time.Millisecond {
			t.Fatalf("took the lock after %s, want at the holder's next release", waited)
		}
	}
}
