package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// receivedUpdates counts the UpdateEntry requests a filer receives over gRPC,
// and how many of them another filer forwarded (is_moved). refused, if set,
// runs when the filer refuses a call as not the write owner, before the
// sender sees the refusal; renamed when a rename reaches the filer; written when
// a create or update that another filer forwarded does.
type receivedUpdates struct {
	mu                 sync.Mutex
	updates, moved     int
	pingAuthorizations [][]string
	refused, renamed   func()
	written            func()
}

func (c *receivedUpdates) intercept(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if _, ok := req.(*filer_pb.PingRequest); ok {
		md, _ := metadata.FromIncomingContext(ctx)
		c.mu.Lock()
		c.pingAuthorizations = append(c.pingAuthorizations, slices.Clone(md.Get("authorization")))
		c.mu.Unlock()
	}
	if _, ok := req.(*filer_pb.AtomicRenameEntryRequest); ok {
		c.noteRename()
	}
	if r, ok := req.(interface{ GetIsMoved() bool }); ok && r.GetIsMoved() {
		switch req.(type) {
		case *filer_pb.CreateEntryRequest, *filer_pb.UpdateEntryRequest:
			c.noteWrite()
		}
	}
	if r, ok := req.(*filer_pb.UpdateEntryRequest); ok {
		c.mu.Lock()
		c.updates++
		if r.IsMoved {
			c.moved++
		}
		c.mu.Unlock()
	}
	resp, err := handler(ctx, req)
	c.noteRefusal(err)
	return resp, err
}

func (c *receivedUpdates) interceptStream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if info.FullMethod == filer_pb.SeaweedFiler_StreamRenameEntry_FullMethodName {
		c.noteRename()
	}
	err := handler(srv, ss)
	c.noteRefusal(err)
	return err
}

func (c *receivedUpdates) onRefusal(refused func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refused = refused
}

func (c *receivedUpdates) onRename(renamed func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.renamed = renamed
}

func (c *receivedUpdates) noteRename() {
	c.mu.Lock()
	renamed := c.renamed
	c.mu.Unlock()
	if renamed != nil {
		renamed()
	}
}

func (c *receivedUpdates) onForwardedWrite(written func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.written = written
}

func (c *receivedUpdates) noteWrite() {
	c.mu.Lock()
	written := c.written
	c.mu.Unlock()
	if written != nil {
		written()
	}
}

func (c *receivedUpdates) noteRefusal(err error) {
	c.mu.Lock()
	refused := c.refused
	c.mu.Unlock()
	if refused != nil && filer_pb.IsNotWriteOwner(err) {
		refused()
	}
}

func (c *receivedUpdates) counts() (updates, moved int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.updates, c.moved
}

// twoFilers is filers A and B on one shared store, each serving gRPC with its
// own ring view, so either can forward a routed write to the other.
type twoFilers struct {
	store          *renameTestStore
	dial           grpc.DialOption
	addrA, addrB   pb.ServerAddress
	fsA, fsB       *FilerServer
	callsA, callsB *receivedUpdates
}

func newTwoFilers(t *testing.T, configure ...func(*FilerServer)) *twoFilers {
	t.Helper()
	c := &twoFilers{
		store:  newRenameTestStore(),
		dial:   grpc.WithTransportCredentials(insecure.NewCredentials()),
		callsA: &receivedUpdates{},
		callsB: &receivedUpdates{},
	}
	c.store.entries["/"] = newDirectoryEntry("/", 1)
	serve := func(calls *receivedUpdates) (*FilerServer, pb.ServerAddress) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		host := pb.NewServerAddressWithGrpcPort(lis.Addr().String(), lis.Addr().(*net.TCPAddr).Port)
		// An earlier test can have left a connection cached for this port,
		// waiting out a reconnect backoff that fails every call.
		pb.InvalidateGrpcConnection(host.ToGrpcAddress())
		t.Cleanup(security.ServePeerAddress(host.ToGrpcAddress()))
		f := newRenameTestFiler(t, c.store)
		f.Dlm = lock_manager.NewDistributedLockManager(host)
		fs := &FilerServer{
			filer:          f,
			option:         &FilerOption{Host: host},
			grpcDialOption: c.dial,
			entryLockTable: util.NewLockTable[util.FullPath](),
		}
		for _, config := range configure {
			config(fs)
		}
		options := []grpc.ServerOption{grpc.UnaryInterceptor(calls.intercept), grpc.StreamInterceptor(calls.interceptStream)}
		if fs.grpcScope != nil {
			options = append(options, fs.grpcScope.ServerOptions()...)
		}
		srv := grpc.NewServer(options...)
		filer_pb.RegisterSeaweedFilerServer(srv, fs)
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(func() {
			srv.Stop()
			pb.InvalidateGrpcConnection(host.ToGrpcAddress())
		})
		return fs, host
	}
	c.fsA, c.addrA = serve(c.callsA)
	c.fsB, c.addrB = serve(c.callsB)
	return c
}

// setRing gives fs a ring built from the given snapshots, oldest first. Inside
// the cooling-off window of the last change a moved key keeps its prior owner.
func setRing(fs *FilerServer, window time.Duration, snapshots ...[]pb.ServerAddress) {
	fs.filer.Dlm.LockRing = lock_manager.NewLockRing(window)
	for i, servers := range snapshots {
		fs.filer.Dlm.LockRing.SetSnapshot(slices.Clone(servers), int64(i+1))
	}
}

// keyOwnedBy returns a test path whose write owner is ownerInA in A's ring and
// ownerInB in B's.
func (c *twoFilers) keyOwnedBy(t *testing.T, ownerInA, ownerInB pb.ServerAddress) util.FullPath {
	t.Helper()
	for i := 0; i < 4000; i++ {
		p := util.FullPath(fmt.Sprintf("/forward-%d", i))
		key := entryRouteKey(p)
		if c.fsA.filer.Dlm.LockRing.WriteOwner(key) == ownerInA && c.fsB.filer.Dlm.LockRing.WriteOwner(key) == ownerInB {
			return p
		}
	}
	t.Fatalf("no path that A's ring gives to %s and B's ring gives to %s", ownerInA, ownerInB)
	return ""
}

// seed stores p with the extended attribute v=seed and returns it as read.
func (c *twoFilers) seed(t *testing.T, p util.FullPath) *filer_pb.Entry {
	t.Helper()
	e := newFileEntry(string(p), 7)
	e.Extended = map[string][]byte{"v": []byte("seed")}
	if err := c.store.InsertEntry(context.Background(), e); err != nil {
		t.Fatalf("seed %s: %v", p, err)
	}
	return e.ToProtoEntry()
}

// update sends addr an UpdateEntry that sets v to value only while v is still
// expected's.
func (c *twoFilers) update(addr pb.ServerAddress, p util.FullPath, expected *filer_pb.Entry, value string) error {
	dir, _ := p.DirAndName()
	next := proto.Clone(expected).(*filer_pb.Entry)
	next.Extended = map[string][]byte{"v": []byte(value)}
	return pb.WithFilerClient(false, 0, addr, c.dial, func(client filer_pb.SeaweedFilerClient) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, err := client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
			Directory:        dir,
			Entry:            next,
			ExpectedExtended: map[string][]byte{"v": expected.Extended["v"]},
		})
		return err
	})
}

func (c *twoFilers) stored(t *testing.T, p util.FullPath) string {
	t.Helper()
	e, err := c.store.FindEntry(context.Background(), p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	return string(e.Extended["v"])
}

// goneFiler is a filer that answers until its host is gone. From then on, as
// far as gRPC can tell, a connection to it is made and never hears a word: gRPC
// keeps trying for 20 seconds.
type goneFiler struct {
	net.Listener
	addr   pb.ServerAddress
	gone   atomic.Bool
	tried  chan struct{} // gets a value for each connection to the gone host
	silent []net.Conn
}

func (g *goneFiler) Accept() (net.Conn, error) {
	for {
		conn, err := g.Listener.Accept()
		if err != nil || !g.gone.Load() {
			return conn, err
		}
		g.silent = append(g.silent, conn)
		g.tried <- struct{}{}
	}
}

func newGoneFiler(t *testing.T) *goneFiler {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	g := &goneFiler{
		Listener: lis,
		addr:     pb.NewServerAddressWithGrpcPort(lis.Addr().String(), lis.Addr().(*net.TCPAddr).Port),
		tried:    make(chan struct{}, 100),
	}
	pb.InvalidateGrpcConnection(g.addr.ToGrpcAddress())
	srv := grpc.NewServer()
	go func() { _ = srv.Serve(g) }()
	t.Cleanup(func() {
		pb.InvalidateGrpcConnection(g.addr.ToGrpcAddress())
		srv.Stop()
		for _, conn := range g.silent {
			conn.Close()
		}
	})
	return g
}

// pathOfGone returns a path that A's ring gives to gone, and B's to B.
func (c *twoFilers) pathOfGone(t *testing.T, gone *goneFiler) util.FullPath {
	t.Helper()
	setRing(c.fsA, 0, []pb.ServerAddress{c.addrA, gone.addr})
	setRing(c.fsB, 0, []pb.ServerAddress{c.addrA, c.addrB})
	return c.keyOwnedBy(t, gone.addr, c.addrB)
}

// callWhileOwnerIsGone has call ask A for a write that A forwards to gone, whose
// host is gone. When the forward has tried to connect, it runs meanwhile and
// gives A's ring the members next. It returns what became of the call.
func (c *twoFilers) callWhileOwnerIsGone(t *testing.T, gone *goneFiler, next []pb.ServerAddress, meanwhile func(), call func() error) error {
	t.Helper()
	gone.gone.Store(true)
	answered := make(chan error, 1)
	go func() { answered <- call() }()
	awaitTry := func() {
		t.Helper()
		select {
		case err := <-answered:
			t.Fatalf("answered while the ring names a filer that is gone: %v", err)
		case <-gone.tried:
		case <-time.After(10 * time.Second):
			t.Fatal("the forward did not try to connect to the owner")
		}
	}
	awaitTry()
	if meanwhile != nil {
		meanwhile()
		awaitTry()
	}
	c.fsA.filer.Dlm.LockRing.SetSnapshot(next, 2)
	select {
	case err := <-answered:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the forward still waits for a filer that has left the ring")
		return nil
	}
}

// A forward that has not reached its owner goes to the filer that takes over,
// as soon as the ring names it. So does one whose connection was closed because
// another call over it failed: it was not sent.
func TestForwardFollowsTheRingWhileTheOwnerIsGone(t *testing.T) {
	for _, closed := range []bool{false, true} {
		t.Run(fmt.Sprintf("closed=%v", closed), func(t *testing.T) {
			c, gone := newTwoFilers(t), newGoneFiler(t)
			p := c.pathOfGone(t, gone)
			seeded := c.seed(t, p)
			var meanwhile func()
			if closed {
				meanwhile = func() { pb.InvalidateGrpcConnection(gone.addr.ToGrpcAddress()) }
			}
			if err := c.callWhileOwnerIsGone(t, gone, []pb.ServerAddress{c.addrA, c.addrB}, meanwhile, func() error {
				return c.update(c.addrA, p, seeded, "via-A")
			}); err != nil {
				t.Fatalf("update via A once B took over: %v", err)
			}
			if got := c.stored(t, p); got != "via-A" {
				t.Fatalf("stored %q, want via-A", got)
			}
			if ub, mb := c.callsB.counts(); ub != 1 || mb != 1 {
				t.Fatalf("B received %d updates (%d forwarded), want one forwarded", ub, mb)
			}
		})
	}
}

// The stream of a rename has a connection of its own. That one is waited for:
// the shared one may be up from before the host went away.
func TestForwardedStreamRenameFollowsTheRingWhileTheOwnerIsGone(t *testing.T) {
	c, gone := newTwoFilers(t), newGoneFiler(t)
	target := c.pathOfGone(t, gone)
	source := target + "-source"
	c.seed(t, source)
	c.noteStores(t, true)
	c.fsA.filer.MetaAggregator.NotePeerStoreForTesting(gone.addr, true, filer_pb.CapabilityRenameByTarget)
	_ = pb.WithFilerClient(false, 0, gone.addr, c.dial, func(client filer_pb.SeaweedFilerClient) error {
		if _, err := client.Ping(context.Background(), &filer_pb.PingRequest{}); status.Code(err) != codes.Unimplemented {
			t.Fatalf("no shared connection to %s: %v", gone.addr, err)
		}
		return nil
	})
	if err := c.callWhileOwnerIsGone(t, gone, []pb.ServerAddress{c.addrA, c.addrB}, nil, func() error {
		return noReplaceRenames[0].rename(c.fsA, source, target, false, true)
	}); err != nil {
		t.Fatalf("rename via A once B took over: %v", err)
	}
	if !c.exists(target) || c.exists(source) {
		t.Fatalf("%s was not moved to %s", source, target)
	}
}

// A itself taking over does not apply the update: what was checked before the
// wait is stale, as after a refusal.
func TestForwardIsRefusedOnceTheRingNamesItsSender(t *testing.T) {
	c, gone := newTwoFilers(t), newGoneFiler(t)
	p := c.pathOfGone(t, gone)
	seeded := c.seed(t, p)
	err := c.callWhileOwnerIsGone(t, gone, []pb.ServerAddress{c.addrA}, nil, func() error {
		return c.update(c.addrA, p, seeded, "via-A")
	})
	if !filer_pb.IsNotWriteOwner(err) {
		t.Fatalf("want the update refused for the client to send again, got %v", err)
	}
	if got := c.stored(t, p); got != "seed" {
		t.Fatalf("a refused update changed the entry to %q", got)
	}
}

// What the owner is known not to take is made on this filer, without trying to
// connect to the owner first.
func TestLocalWritesDoNotWaitForAnOwnerThatIsGone(t *testing.T) {
	c, gone := newTwoFilers(t), newGoneFiler(t)
	gone.gone.Store(true)
	p := c.pathOfGone(t, gone)
	dir, name := p.DirAndName()
	c.noteStores(t, true)
	c.fsA.filer.MetaAggregator.NotePeerStoreForTesting(gone.addr, true)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for what, forward := range map[string]func() (handled bool, err error){
		"append": func() (bool, error) {
			_, handled, err := c.fsA.forwardAppendToEntry(ctx, &filer_pb.AppendToEntryRequest{Directory: dir, EntryName: name}, p)
			return handled, err
		},
		"atomic rename": func() (bool, error) {
			_, handled, err := c.fsA.forwardAtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
				OldDirectory: dir, OldName: "source", NewDirectory: dir, NewName: name, FailIfTargetExists: true,
			}, p)
			return handled, err
		},
		"stream rename": func() (bool, error) {
			return c.fsA.forwardStreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
				OldDirectory: dir, OldName: "source", NewDirectory: dir, NewName: name, FailIfTargetExists: true,
			}, &renameTestStream{}, p)
		},
	} {
		if handled, err := forward(); handled || err != nil {
			t.Errorf("%s: handled=%v err=%v, want it made on this filer", what, handled, err)
		}
		select {
		case <-gone.tried:
			t.Errorf("%s: tried to connect to an owner that does not take it", what)
		default:
		}
	}
}

// A's ring names B as the write owner of the entry, while B, inside the
// cooling-off window of the change from {A} to {A, B}, names A. B must refuse
// A's forwarded conditional update rather than check it under its own lock,
// which another writer routed by B's ring would not take. A's ring has no
// window left to close, so A surfaces the refusal after its retries.
func TestForwardedConditionalUpdateRefusedByNonOwner(t *testing.T) {
	slack := notWriteOwnerRetrySlack
	notWriteOwnerRetrySlack = 200 * time.Millisecond
	t.Cleanup(func() { notWriteOwnerRetrySlack = slack })

	c := newTwoFilers(t)
	setRing(c.fsA, 0, []pb.ServerAddress{c.addrA, c.addrB})
	setRing(c.fsB, time.Minute, []pb.ServerAddress{c.addrA}, []pb.ServerAddress{c.addrA, c.addrB})
	p := c.keyOwnedBy(t, c.addrB, c.addrA)
	expected := c.seed(t, p)

	err := c.update(c.addrA, p, expected, "via-A")
	if !filer_pb.IsNotWriteOwner(err) {
		t.Fatalf("B applied or failed otherwise a forward its ring gives to A: %v", err)
	}
	if got := c.stored(t, p); got != "seed" {
		t.Fatalf("a refused forward changed the entry to %q", got)
	}
	ua, ma := c.callsA.counts()
	ub, mb := c.callsB.counts()
	if ua != 1 || ma != 0 || ub < 2 || mb != ub {
		t.Fatalf("updates received: A %d (forwarded %d), B %d (forwarded %d); want one on A, retried forwards on B", ua, ma, ub, mb)
	}
}

// The same disagreement ends when B's window closes and B's ring names B too:
// A keeps re-routing the refused forward, B applies it once, and a second
// update with the same expectation fails its condition.
func TestForwardedConditionalUpdateAppliedOnceRingsAgree(t *testing.T) {
	const window = time.Second
	c := newTwoFilers(t)
	setRing(c.fsA, window, []pb.ServerAddress{c.addrA, c.addrB})
	setRing(c.fsB, window, []pb.ServerAddress{c.addrA}, []pb.ServerAddress{c.addrA, c.addrB})
	p := c.keyOwnedBy(t, c.addrB, c.addrA)
	expected := c.seed(t, p)

	if err := c.update(c.addrA, p, expected, "via-A"); err != nil {
		t.Fatalf("update via A once the rings agree: %v", err)
	}
	if got := c.stored(t, p); got != "via-A" {
		t.Fatalf("stored %q, want via-A", got)
	}
	if ub, mb := c.callsB.counts(); ub < 2 || mb != ub {
		t.Fatalf("B received %d updates (%d forwarded), want a refused forward before the applied one", ub, mb)
	}

	err := c.update(c.addrB, p, expected, "via-B")
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("the second update with the same expectation must fail its condition, got %v", err)
	}
	if got := c.stored(t, p); got != "via-A" {
		t.Fatalf("stored %q after the losing update, want via-A", got)
	}
}

// ownerThatStarts is A and B while B starts: A's ring has B, and B's ring has
// only a third filer. B does not know A then, so a request that A passes on
// looks to B like one whose client set is_moved. learn gives B the ring of both.
func ownerThatStarts(t *testing.T) (c *twoFilers, p util.FullPath, learn func()) {
	t.Helper()
	c = newTwoFilers(t, func(fs *FilerServer) { fs.posixLocks = posixlock.NewManager() })
	setRing(c.fsA, 0, []pb.ServerAddress{c.addrB})
	both := []pb.ServerAddress{c.addrA, c.addrB}
	setRing(c.fsB, 0, both)
	p = c.keyOwnedBy(t, c.addrB, c.addrB)
	setRing(c.fsB, 0, []pb.ServerAddress{"192.0.2.1:8888"})
	return c, p, func() { c.fsB.filer.Dlm.LockRing.SetSnapshot(slices.Clone(both), 2) }
}

// An owner that does not know the filer yet that passes a write on to it refuses
// the write, as it refuses any marker that a client set. The client did not set
// it: its write is made once the owner has heard of the filer, and is refused
// as not made, not as not allowed, when that takes too long.
func TestForwardedWriteWaitsUntilTheOwnerKnowsThisFiler(t *testing.T) {
	writes := []struct {
		name string
		send func(c *twoFilers, p util.FullPath, stored *filer_pb.Entry) error
	}{
		{"exclusive create", func(c *twoFilers, p util.FullPath, _ *filer_pb.Entry) error {
			dir, name := p.DirAndName()
			return pb.WithFilerClient(false, 0, c.addrA, c.dial, func(client filer_pb.SeaweedFilerClient) error {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				resp, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
					Directory: dir, OExcl: true, SkipCheckParentDirectory: true,
					Entry: &filer_pb.Entry{
						Name: name, Attributes: &filer_pb.FuseAttributes{FileMode: 0644, Inode: 9},
						Extended: map[string][]byte{"v": []byte("via-A")},
					},
				})
				if err == nil && resp.Error != "" {
					err = errors.New(resp.Error)
				}
				return err
			})
		}},
		{"conditional update", func(c *twoFilers, p util.FullPath, stored *filer_pb.Entry) error {
			return c.update(c.addrA, p, stored, "via-A")
		}},
		{"transaction", func(c *twoFilers, p util.FullPath, _ *filer_pb.Entry) error {
			dir, name := p.DirAndName()
			return pb.WithFilerClient(false, 0, c.addrA, c.dial, func(client filer_pb.SeaweedFilerClient) error {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				resp, err := client.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{
					LockKey: string(p), RouteKey: entryRouteKey(p),
					Mutations: []*filer_pb.ObjectMutation{{
						Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: dir, Name: name,
						SetExtended: map[string][]byte{"v": []byte("via-A")},
					}},
				})
				if err == nil && resp.Error != "" {
					err = errors.New(resp.Error)
				}
				return err
			})
		}},
	}
	for _, write := range writes {
		create := write.name == "exclusive create"
		t.Run(write.name, func(t *testing.T) {
			c, p, learn := ownerThatStarts(t)
			var stored *filer_pb.Entry
			if !create {
				stored = c.seed(t, p)
			}
			timer := time.AfterFunc(200*time.Millisecond, learn)
			defer timer.Stop()
			if err := write.send(c, p, stored); err != nil {
				t.Fatalf("a write passed on before the owner knew the filer: %v", err)
			}
			if got := c.stored(t, p); got != "via-A" {
				t.Fatalf("stored %q, want via-A", got)
			}
		})
		t.Run(write.name+", owner does not hear of the filer", func(t *testing.T) {
			slack := notWriteOwnerRetrySlack
			notWriteOwnerRetrySlack = 200 * time.Millisecond
			t.Cleanup(func() { notWriteOwnerRetrySlack = slack })
			c, p, _ := ownerThatStarts(t)
			var stored *filer_pb.Entry
			if !create {
				stored = c.seed(t, p)
			}
			if err := write.send(c, p, stored); !filer_pb.IsNotWriteOwner(err) {
				t.Fatalf("a write that the owner did not take: %v, want NOT_WRITE_OWNER", err)
			}
			if create && !c.absent(t, p) {
				t.Fatal("a refused create left an entry")
			}
			if !create && c.stored(t, p) != "seed" {
				t.Fatalf("stored %q after a refused write, want seed", c.stored(t, p))
			}
		})
	}
}

// A lock is asked for again by the client, which goes by the status.
func TestForwardedLockToAnOwnerThatDoesNotKnowThisFiler(t *testing.T) {
	c, _, learn := ownerThatStarts(t)
	var key string
	for i := 0; key == "" && i < 4000; i++ {
		ring := lock_manager.NewLockRing(0)
		ring.SetSnapshot([]pb.ServerAddress{c.addrA, c.addrB}, 1)
		if k := fmt.Sprintf("s3.fuse.lock:/x%d", i); ring.GetPrimary(k) == c.addrB {
			key = k
		}
	}
	lock := func() (resp *filer_pb.PosixLockResponse, err error) {
		err = pb.WithFilerClient(false, 0, c.addrA, c.dial, func(client filer_pb.SeaweedFilerClient) error {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			resp, err = client.PosixLock(ctx, &filer_pb.PosixLockRequest{
				Key: key, Op: filer_pb.PosixLockOp_TRY_LOCK, Lock: pbLock(0, 99, posixlock.Write, 1, 1, 7, false),
			})
			return err
		})
		return resp, err
	}
	if _, err := lock(); !filer_pb.IsLockUnsettled(err) {
		t.Fatalf("lock before the owner knew the filer: %v, want lock unsettled", err)
	}
	learn()
	if resp, err := lock(); err != nil || !resp.GetGranted() {
		t.Fatalf("lock once the owner knew the filer: granted %v, error %v", resp.GetGranted(), err)
	}
}
