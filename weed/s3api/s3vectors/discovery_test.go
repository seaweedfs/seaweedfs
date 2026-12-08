package s3vectors

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/vector_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// A server that registers a moment after a failed lookup must surface inside
// a caller's retry budget: the no-client recheck window is much shorter than
// the live-client membership refresh.
func TestVectorDiscoveryRechecksRegistration(t *testing.T) {
	var calls int32
	d := &vectorDiscovery{
		discover: func(masters []pb.ServerAddress, opt grpc.DialOption) []string {
			atomic.AddInt32(&calls, 1)
			return nil
		},
	}

	if _, err := d.cli(t.Context()); status.Code(err) != codes.Unavailable {
		t.Fatalf("no registered server: expected Unavailable, got %v", err)
	}
	if _, err := d.cli(t.Context()); status.Code(err) != codes.Unavailable {
		t.Fatalf("no registered server: expected Unavailable, got %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("lookup inside the recheck window hit master again: %d lookups", got)
	}

	// Once the recheck interval passes the next call re-discovers.
	d.mu.Lock()
	d.nextResolve = time.Now().Add(-time.Second)
	d.mu.Unlock()
	d.discover = func(masters []pb.ServerAddress, opt grpc.DialOption) []string {
		atomic.AddInt32(&calls, 1)
		return []string{"127.0.0.1:9301"}
	}
	d.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())

	if _, err := d.cli(t.Context()); err != nil {
		t.Fatalf("server registered: expected a client, got %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("expired recheck window did not rediscover: %d lookups", got)
	}

	// A live client rides out the refresh interval without rediscovery.
	if _, err := d.cli(t.Context()); err != nil {
		t.Fatalf("cached client rejected: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("live client rediscovered inside the refresh window: %d lookups", got)
	}
}

// A lookup slower than the throttle interval (an unreachable first master
// costs the full dial timeout) must not leave the next lookup already due,
// or every request queues behind back-to-back lookups.
func TestVectorDiscoveryThrottlesFromLookupEnd(t *testing.T) {
	const lookup = 600 * time.Millisecond
	var calls int32
	d := &vectorDiscovery{
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		discover: func(masters []pb.ServerAddress, opt grpc.DialOption) []string {
			atomic.AddInt32(&calls, 1)
			time.Sleep(lookup)
			return nil
		},
	}

	if _, err := d.cli(t.Context()); status.Code(err) != codes.Unavailable {
		t.Fatalf("no registered server: expected Unavailable, got %v", err)
	}
	if _, err := d.cli(t.Context()); status.Code(err) != codes.Unavailable {
		t.Fatalf("no registered server: expected Unavailable, got %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("slow lookup was repeated right away: %d lookups", got)
	}

	d.discover = func(masters []pb.ServerAddress, opt grpc.DialOption) []string {
		time.Sleep(lookup)
		return []string{"127.0.0.1:9301"}
	}
	for i := 0; i < 2; i++ {
		d.mu.Lock()
		d.nextResolve = time.Time{}
		d.mu.Unlock()
		if _, err := d.cli(t.Context()); err != nil {
			t.Fatalf("server registered: expected a client, got %v", err)
		}
		waitResolved(d)
	}
	d.mu.Lock()
	left := time.Until(d.nextResolve)
	d.mu.Unlock()
	if left < vectorResolveInterval-lookup/2 {
		t.Fatalf("refresh of a live server is due in %v, want ~%v", left, vectorResolveInterval)
	}
}

func waitResolved(d *vectorDiscovery) {
	d.mu.Lock()
	resolving := d.resolving
	d.mu.Unlock()
	if resolving != nil {
		<-resolving
	}
}

// A lookup stuck on an unreachable master must not hold up requests that
// already have a live server, and concurrent callers start only one lookup.
func TestVectorDiscoveryLookupDoesNotBlockCachedClient(t *testing.T) {
	d := &vectorDiscovery{
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		discover: func(masters []pb.ServerAddress, opt grpc.DialOption) []string {
			return []string{"127.0.0.1:9301"}
		},
	}
	cached, err := d.cli(t.Context())
	if err != nil {
		t.Fatalf("server registered: expected a client, got %v", err)
	}

	var calls int32
	entered, release := make(chan struct{}), make(chan struct{})
	d.discover = func(masters []pb.ServerAddress, opt grpc.DialOption) []string {
		if atomic.AddInt32(&calls, 1) == 1 {
			close(entered)
		}
		<-release
		return []string{"127.0.0.1:9301"}
	}
	d.mu.Lock()
	d.nextResolve = time.Time{}
	d.mu.Unlock()

	const callers = 8
	got := make(chan error, callers+1)
	call := func() {
		c, err := d.cli(t.Context())
		if err == nil && c != cached {
			err = fmt.Errorf("got a different client")
		}
		got <- err
	}
	go call()
	<-entered
	for i := 0; i < callers; i++ {
		go call()
	}
	timeout := time.After(2 * time.Second)
	for i := 0; i <= callers; i++ {
		select {
		case err := <-got:
			if err != nil {
				close(release)
				t.Fatalf("cached client: %v", err)
			}
		case <-timeout:
			close(release)
			t.Fatalf("cached client blocked behind an in-flight lookup")
		}
	}
	close(release)
	waitResolved(d)
	if n := atomic.LoadInt32(&calls); n != 1 {
		t.Fatalf("concurrent callers ran %d lookups, want 1", n)
	}
}

// Callers with no server wait for the in-flight lookup and share its result
// rather than failing while it runs.
func TestVectorDiscoveryUncachedCallersShareLookup(t *testing.T) {
	var calls int32
	release := make(chan struct{})
	d := &vectorDiscovery{
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		discover: func(masters []pb.ServerAddress, opt grpc.DialOption) []string {
			atomic.AddInt32(&calls, 1)
			<-release
			return []string{"127.0.0.1:9301"}
		},
	}
	const callers = 8
	got := make(chan error, callers)
	for i := 0; i < callers; i++ {
		go func() {
			_, err := d.cli(t.Context())
			got <- err
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	for i := 0; i < callers; i++ {
		if err := <-got; err != nil {
			t.Fatalf("caller waiting on the lookup: %v", err)
		}
	}
	if n := atomic.LoadInt32(&calls); n != 1 {
		t.Fatalf("concurrent callers ran %d lookups, want 1", n)
	}
}

// A failed dial to a new server must leave the cached connection open.
func TestVectorDiscoveryKeepsConnOnDialError(t *testing.T) {
	d := &vectorDiscovery{
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		discover: func(masters []pb.ServerAddress, opt grpc.DialOption) []string {
			return []string{"127.0.0.1:9301"}
		},
	}
	cached, err := d.cli(t.Context())
	if err != nil {
		t.Fatalf("server registered: expected a client, got %v", err)
	}

	// Without transport credentials the dial fails synchronously.
	d.grpcDialOption = nil
	d.discover = func(masters []pb.ServerAddress, opt grpc.DialOption) []string {
		return []string{"127.0.0.1:9302"}
	}
	d.mu.Lock()
	d.nextResolve = time.Time{}
	d.mu.Unlock()
	if c, err := d.cli(t.Context()); err != nil || c != cached {
		t.Fatalf("cached client: got %v, %v", c, err)
	}
	waitResolved(d)

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.client != cached || d.conn.GetState() == connectivity.Shutdown {
		t.Fatalf("failed dial dropped the cached connection")
	}
}

func TestVectorDiscoveryDrainsRetiredConnections(t *testing.T) {
	d := &vectorDiscovery{grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()), discover: func([]pb.ServerAddress, grpc.DialOption) []string { return []string{"127.0.0.1:9301"} }}
	first, err := d.cli(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	second, err := d.cli(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	conn := d.conn
	d.reset(first)
	d.release(first)
	if conn.GetState() == connectivity.Shutdown {
		t.Fatal("active RPC lost its connection")
	}
	d.release(second)
	if conn.GetState() != connectivity.Shutdown {
		t.Fatal("retired connection was not closed after the last RPC")
	}
}

func TestVectorDiscoveryWaitingRespectsCancellation(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	d := &vectorDiscovery{discover: func([]pb.ServerAddress, grpc.DialOption) []string { close(entered); <-release; return nil }}
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() { _, err := d.cli(ctx); result <- err }()
	<-entered
	cancel()
	select {
	case err := <-result:
		if status.Code(err) != codes.Canceled {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("request remained blocked after cancellation")
	}
	close(release)
	waitResolved(d)
}

func TestVectorDiscoveryRetriesAnotherServer(t *testing.T) {
	d := &vectorDiscovery{grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()), discover: func([]pb.ServerAddress, grpc.DialOption) []string {
		return []string{"127.0.0.1:9301", "127.0.0.1:9302"}
	}}
	first, err := d.cli(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	d.reset(first)
	d.release(first)
	second, err := d.cli(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer d.release(second)
	if d.server != "127.0.0.1:9302" {
		t.Fatalf("retry selected failed server: %s", d.server)
	}
}

func TestVectorDiscoveryCloseDuringLookup(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	d := &vectorDiscovery{grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()), discover: func([]pb.ServerAddress, grpc.DialOption) []string {
		close(entered)
		<-release
		return []string{"127.0.0.1:9301"}
	}}
	done := make(chan error, 1)
	go func() { _, err := d.cli(t.Context()); done <- err }()
	<-entered
	_ = d.Close()
	close(release)
	if err := <-done; status.Code(err) != codes.Canceled {
		t.Fatal(err)
	}
	if d.conn != nil {
		t.Fatal("closed discovery opened a connection")
	}
}

func TestVectorDiscoveryRefreshesMasterSnapshot(t *testing.T) {
	masters := []pb.ServerAddress{}
	d := NewVectorDiscovery(func() []pb.ServerAddress { return masters }, grpc.WithTransportCredentials(insecure.NewCredentials()), "")
	d.discover = func(current []pb.ServerAddress, _ grpc.DialOption) []string {
		if len(current) > 0 {
			return []string{"127.0.0.1:9301"}
		}
		return nil
	}
	if _, err := d.cli(t.Context()); status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}
	masters = []pb.ServerAddress{"master:9333"}
	d.mu.Lock()
	d.nextResolve = time.Time{}
	d.mu.Unlock()
	client, err := d.cli(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	d.release(client)
	_ = d.Close()
}

// unavailableEngine answers every text-search call Unavailable and counts
// them.
type unavailableEngine struct {
	vector_pb.UnimplementedVectorServiceServer
	updates, reads atomic.Int32
}

func (e *unavailableEngine) UpdateTextSearchFields(context.Context, *vector_pb.UpdateTextSearchFieldsRequest) (*vector_pb.TextSearchFieldsResponse, error) {
	e.updates.Add(1)
	return nil, status.Error(codes.Unavailable, "down")
}

func (e *unavailableEngine) TextSearchFields(context.Context, *vector_pb.TextSearchFieldsRequest) (*vector_pb.TextSearchFieldsResponse, error) {
	e.reads.Add(1)
	return nil, status.Error(codes.Unavailable, "down")
}

func serveUnavailableEngine(t *testing.T) (string, *unavailableEngine) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	engine := &unavailableEngine{}
	server := grpc.NewServer()
	vector_pb.RegisterVectorServiceServer(server, engine)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return listener.Addr().String(), engine
}

func TestVectorDiscoverySendsATextSearchUpdateOnce(t *testing.T) {
	first, a := serveUnavailableEngine(t)
	second, b := serveUnavailableEngine(t)
	servers := func([]pb.ServerAddress, grpc.DialOption) []string { return []string{first, second} }
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	d := &vectorDiscovery{grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()), discover: servers}
	defer d.Close()
	if _, err := d.UpdateTextSearchFields(ctx, &vector_pb.UpdateTextSearchFieldsRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("update: %v", err)
	}
	if a.updates.Load()+b.updates.Load() != 1 || d.failed != first {
		t.Fatalf("the update was sent %d+%d times, last failed at %s", a.updates.Load(), b.updates.Load(), d.failed)
	}
	reads := &vectorDiscovery{grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()), discover: servers}
	defer reads.Close()
	if _, err := reads.TextSearchFields(ctx, &vector_pb.TextSearchFieldsRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("read: %v", err)
	}
	if a.reads.Load() != 1 || b.reads.Load() != 1 || reads.failed != second {
		t.Fatalf("the read was tried %d+%d times, last failed at %s", a.reads.Load(), b.reads.Load(), reads.failed)
	}
}
