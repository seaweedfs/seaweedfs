package filer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// provingPeer is a filer that answers a challenge as prove does, and counts the
// calls that would take metadata from it.
type provingPeer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	signature int32
	prove     func(challenge []byte) [][]byte
	asked     atomic.Int32
	since     atomic.Int64 // where the last subscription starts
}

func (p *provingPeer) GetFilerConfiguration(_ context.Context, req *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	resp := &filer_pb.GetFilerConfigurationResponse{Signature: p.signature, Capabilities: []string{"one"}}
	if p.prove != nil {
		resp.Proofs = p.prove(req.Challenge)
	}
	return resp, nil
}

func (p *provingPeer) TraverseBfsMetadata(_ *filer_pb.TraverseBfsMetadataRequest, stream filer_pb.SeaweedFiler_TraverseBfsMetadataServer) error {
	p.asked.Add(1)
	return stream.Send(&filer_pb.TraverseBfsMetadataResponse{Directory: "/", EntryTsNs: time.Now().UnixNano(), Entry: &filer_pb.Entry{Name: "copied", Attributes: &filer_pb.FuseAttributes{}}})
}

func (p *provingPeer) SubscribeLocalMetadata(req *filer_pb.SubscribeMetadataRequest, _ filer_pb.SeaweedFiler_SubscribeLocalMetadataServer) error {
	p.since.Store(req.SinceNs)
	p.asked.Add(1)
	return nil
}

func (p *provingPeer) ListEntries(*filer_pb.ListEntriesRequest, filer_pb.SeaweedFiler_ListEntriesServer) error {
	p.asked.Add(1)
	return nil
}

func TestMetadataIsTakenOnlyFromProvenPeers(t *testing.T) {
	key := security.SigningKey("the-filer-signing-key")
	proveAs := func(address *pb.ServerAddress, key security.SigningKey) func([]byte) [][]byte {
		return func(challenge []byte) [][]byte { return security.ProvePeer(challenge, address.ToGrpcAddress(), key) }
	}
	other := pb.ServerAddress("127.0.0.1:3.4")
	for name, c := range map[string]struct {
		prove    func(self *pb.ServerAddress) func([]byte) [][]byte
		required bool
		taken    bool
	}{
		"with the key":                      {func(self *pb.ServerAddress) func([]byte) [][]byte { return proveAs(self, key) }, true, true},
		"without a proof":                   {nil, true, false},
		"with another key":                  {func(self *pb.ServerAddress) func([]byte) [][]byte { return proveAs(self, key[1:]) }, true, false},
		"with the proof of another filer":   {func(*pb.ServerAddress) func([]byte) [][]byte { return proveAs(&other, key) }, true, false},
		"without a proof where none has to": {nil, false, true},
	} {
		t.Run(name, func(t *testing.T) {
			var address pb.ServerAddress
			peer := &provingPeer{signature: 7}
			if c.prove != nil {
				peer.prove = c.prove(&address)
			}
			address = serveTestPeer(t, peer)
			f := newReplayTestFiler(newStubFilerStore())
			f.Signature = 1
			f.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
			f.PeerProofKeys = func() []security.SigningKey {
				if c.required {
					return []security.SigningKey{key}
				}
				return nil
			}
			ma := NewMetaAggregator(f, "127.0.0.1:2", f.GrpcDialOption)
			t.Cleanup(ma.Shutdown)
			f.MetaAggregator = ma
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			check := func(what string, err error) {
				t.Helper()
				asked := peer.asked.Swap(0) > 0
				if c.taken && (err != nil || !asked) || !c.taken && (!errors.Is(err, ErrPeerUnproven) || asked) {
					t.Errorf("%s: err = %v, metadata asked for: %v", what, err, asked)
				}
			}
			check("bootstrap", f.MaybeBootstrapFromOnePeer(ctx, "127.0.0.1:2", []*master_pb.ClusterNodeUpdate{{Address: string(address)}}, time.Now()))
			_, err := ma.readPeerLogDir(ctx, address, "/topics/.system/log", "", false)
			check("log files", err)
			_, err = ma.doSubscribeToOneFiler(f, "127.0.0.1:2", address, 1, make(chan struct{}))
			check("subscription", err)
			if _, err = f.Store.FindEntry(ctx, "/copied"); c.taken != (err == nil) {
				t.Errorf("the entry of the peer: %v", err)
			}
		})
	}
}

func TestBootstrapPassesOverAnUnprovenPeer(t *testing.T) {
	key := security.SigningKey("the-filer-signing-key")
	rogue, real := &provingPeer{signature: 6}, &provingPeer{signature: 7}
	var realAddress pb.ServerAddress
	real.prove = func(challenge []byte) [][]byte {
		return security.ProvePeer(challenge, realAddress.ToGrpcAddress(), key)
	}
	rogueAddress := serveTestPeer(t, rogue)
	realAddress = serveTestPeer(t, real)
	f := newReplayTestFiler(newStubFilerStore())
	f.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	f.PeerProofKeys = func() []security.SigningKey { return []security.SigningKey{key} }
	if err := f.MaybeBootstrapFromOnePeer(context.Background(), "127.0.0.1:2", []*master_pb.ClusterNodeUpdate{
		{Address: string(realAddress), CreatedAtNs: 2}, {Address: string(rogueAddress), CreatedAtNs: 1},
	}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if rogue.asked.Load() != 0 || real.asked.Load() != 1 {
		t.Fatalf("copied %d times from the unproven peer and %d times from the other", rogue.asked.Load(), real.asked.Load())
	}
}

// While filers are upgraded one by one, those of the older version are not
// followed, and nothing is to wait for their events.
func TestNothingWaitsForAnUnprovenPeer(t *testing.T) {
	for _, shared := range []bool{false, true} {
		peer := &provingPeer{signature: 7}
		address := serveTestPeer(t, peer)
		f := newReplayTestFiler(newStubFilerStore())
		f.Signature = 1
		if shared {
			f.Signature = 7
		}
		proofKeys := atomic.Pointer[[]security.SigningKey]{}
		proofKeys.Store(&[]security.SigningKey{security.SigningKey("the-filer-signing-key")})
		f.PeerProofKeys = func() []security.SigningKey { return *proofKeys.Load() }
		ma := NewMetaAggregator(f, "127.0.0.1:2", grpc.WithTransportCredentials(insecure.NewCredentials()))
		t.Cleanup(ma.Shutdown)
		stop := make(chan struct{})
		ma.peerChans[address] = stop
		ma.initPeerWatermark(address)
		peers := []pb.ServerAddress{address}
		if ma.PeersCaughtUpTo(peers, 1) {
			t.Fatal("a peer counts as caught up before it was asked")
		}
		if _, err := ma.doSubscribeToOneFiler(f, ma.self, address, 1, stop); !errors.Is(err, errPeerUnreachable) {
			t.Fatalf("the subscription: %v, want it retired like one that can not be reached", err)
		}
		if !ma.IsUnproven(address) || !ma.PeersCaughtUpTo(peers, 1) {
			t.Error("the announcement of this filer waits for a peer that is not followed")
		}
		if _, err := ma.listPeerLogDir(context.Background(), "/topics/.system/log", "", false); err != nil {
			t.Errorf("a read of the log fails for a peer that is not followed: %v", err)
		}
		if ma.SharesStore(address) != shared || !ma.PeerHasCapability(address, "one") {
			t.Errorf("shares the store = %v, want %v, or its capability is not known", ma.SharesStore(address), shared)
		}
		if peer.asked.Load() != 0 {
			t.Error("metadata was asked for")
		}

		proofKeys.Store(&[]security.SigningKey{}) // as if it can prove it now
		if _, err := ma.doSubscribeToOneFiler(f, ma.self, address, 1, stop); err != nil || ma.IsUnproven(address) || peer.asked.Load() == 0 {
			t.Errorf("not followed once it is proven: err = %v, unproven = %v", err, ma.IsUnproven(address))
		}
	}
}

// A filer that refused all peers has to copy from one on its next start, too,
// when its store is no longer new.
func TestRefusedBootstrapIsRepeatedOnTheNextStart(t *testing.T) {
	key := security.SigningKey("the-filer-signing-key")
	var address pb.ServerAddress
	peer := &provingPeer{signature: 7}
	address = serveTestPeer(t, peer)
	self := pb.ServerAddress("127.0.0.1:2")
	store := newStubFilerStore()
	start := func(nodes ...pb.ServerAddress) (isNew bool, err error) {
		f := &Filer{deletionQuit: make(chan struct{})}
		t.Cleanup(func() { close(f.deletionQuit) })
		isFresh := f.SetStore(store)
		f.EntryLockTable = util.NewLockTable[util.FullPath]()
		f.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
		f.PeerProofKeys = func() []security.SigningKey { return []security.SigningKey{key} }
		var updates []*master_pb.ClusterNodeUpdate
		for i, node := range nodes {
			updates = append(updates, &master_pb.ClusterNodeUpdate{Address: string(node), CreatedAtNs: int64(i + 1)})
		}
		return f.BootstrapNewStore(context.Background(), isFresh, self, updates, time.Now())
	}
	gone := pb.ServerAddress("127.0.0.1:1.1")
	// also where another one fails, or this filer is still listed
	for _, nodes := range [][]pb.ServerAddress{{address, gone}, {address}, {address, self}, {self, address}} {
		if isNew, err := start(nodes...); !isNew || !errors.Is(err, ErrPeerUnproven) {
			t.Fatalf("start with an older peer: new = %v, err = %v", isNew, err)
		}
	}
	// while the peer restarts for its upgrade
	for _, nodes := range [][]pb.ServerAddress{{}, {self}} {
		if isNew, err := start(nodes...); !isNew || err != nil {
			t.Fatalf("start without the peer: new = %v, err = %v", isNew, err)
		}
		if _, err := store.KvGet(context.Background(), []byte(FilerStoreCopyPending)); err != nil {
			t.Fatalf("the copy that is still to be made is forgotten: %v", err)
		}
	}
	peer.prove = func(challenge []byte) [][]byte {
		return security.ProvePeer(challenge, address.ToGrpcAddress(), key)
	}
	if isNew, err := start(address); !isNew || err != nil {
		t.Fatalf("start after the peer was upgraded: new = %v, err = %v", isNew, err)
	}
	if _, err := store.FindEntry(context.Background(), "/copied"); err != nil || peer.asked.Load() != 1 {
		t.Fatalf("copied %d times: %v", peer.asked.Load(), err)
	}
	if isNew, err := start(address); isNew || err != nil || peer.asked.Load() != 1 {
		t.Fatalf("copied again on the next start: new = %v, err = %v, %d times", isNew, err, peer.asked.Load())
	}
}

// With a reload that requires proofs, a peer stays connected that has none.
func TestLogListingLeavesOutAPeerWithoutAProof(t *testing.T) {
	refused, failing := pb.ServerAddress("127.0.0.1:3"), pb.ServerAddress("127.0.0.1:4")
	ma := NewMetaAggregator(newReplayTestFiler(newStubFilerStore()), "127.0.0.1:2", nil)
	t.Cleanup(ma.Shutdown)
	ma.peerLogDirLister = func(_ context.Context, peer pb.ServerAddress, _ util.FullPath, _ string, _ bool) ([]*Entry, error) {
		switch peer {
		case refused:
			return nil, fmt.Errorf("filer %s: %w", peer, ErrPeerUnproven)
		case failing:
			return nil, errors.New("does not answer")
		}
		return []*Entry{{FullPath: "/log/of-the-other"}}, nil
	}
	list := func() ([]*Entry, error) { return ma.listPeerLogDir(context.Background(), "/log", "", false) }
	ma.peerChans[refused], ma.peerChans["127.0.0.1:5"] = make(chan struct{}), make(chan struct{})
	if entries, err := list(); err != nil || len(entries) != 1 {
		t.Errorf("listed %d files, err = %v", len(entries), err)
	}
	ma.peerChans[failing] = make(chan struct{})
	if _, err := list(); err == nil {
		t.Error("the files of a peer that does not answer are passed over")
	}
}

// What a peer deleted while it was refused is not in the tree that it sends later.
func TestRefusedPeerIsFollowedFromWhenItWasRefused(t *testing.T) {
	peer := &provingPeer{signature: 7}
	address := serveTestPeer(t, peer)
	store := newStubFilerStore()
	var required atomic.Bool
	// each time a filer that started again, and the peer joined anew
	follow := func(signature int32, from time.Time) {
		f := newReplayTestFiler(store)
		f.Signature = 1
		peer.signature = signature
		f.PeerProofKeys = func() []security.SigningKey {
			if required.Load() {
				return []security.SigningKey{security.SigningKey("the-filer-signing-key")}
			}
			return nil
		}
		ma := NewMetaAggregator(f, "127.0.0.1:2", grpc.WithTransportCredentials(insecure.NewCredentials()))
		t.Cleanup(ma.Shutdown)
		f.MetaAggregator = ma
		if _, err := ma.doSubscribeToOneFiler(f, ma.self, address, from.UnixNano(), make(chan struct{})); errors.Is(err, ErrPeerUnproven) != required.Load() {
			t.Fatalf("the subscription: %v", err)
		}
	}
	now := time.Now()
	first := now.Add(-time.Hour)

	follow(8, now)
	if since := peer.since.Load(); since < now.Add(-2*time.Minute).UnixNano() {
		t.Errorf("a peer that never was refused is followed from %v", time.Unix(0, since))
	}
	required.Store(true)
	follow(8, now.Add(-3*time.Hour)) // has a saved offset
	follow(1, now.Add(-2*time.Hour)) // shares the store
	follow(7, first)
	follow(7, now)
	required.Store(false)
	follow(7, now)
	if since := peer.since.Load(); since != first.Add(-time.Minute).UnixNano() {
		t.Errorf("followed from %v, want a minute before %v", time.Unix(0, since), first)
	}
	if peer.asked.Load() != 4 {
		t.Errorf("asked %d times, want a traversal and a subscription for each of two peers", peer.asked.Load())
	}
}

// The events of the others do not wait for a peer that is not followed. Its own
// come once it is proven, from when it was refused on, also when it was away.
func TestUnprovenPeerHoldsNothingBack(t *testing.T) {
	now := time.Now()
	at, refusedFrom := now.Add(-10*time.Second).UnixNano(), now.Add(-time.Minute)
	self, other, refused, heard := pb.ServerAddress("self:8888"), pb.ServerAddress("other:8888"), pb.ServerAddress("refused:8888"), pb.ServerAddress("heard:8888")
	ma := NewMetaAggregator(newReplayTestFiler(newStubFilerStore()), self, nil)
	t.Cleanup(ma.Shutdown)
	starts := make(chan time.Time, 1)
	ma.peerSubscribeLoop = func(_ *Filer, _, peer pb.ServerAddress, startFrom time.Time, _ chan struct{}) {
		if peer == refused {
			starts <- startFrom
		}
	}
	join := func(isAdd bool, startFrom time.Time, peers ...pb.ServerAddress) {
		for _, peer := range peers {
			ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{NodeType: "filer", Address: string(peer), IsAdd: isAdd}, startFrom)
		}
	}
	join(true, refusedFrom, self, other, refused, heard)
	<-starts
	for _, peer := range []pb.ServerAddress{self, heard} {
		ma.advancePeerWatermark(peer, now.UnixNano())
		ma.advancePeerFlushWatermark(peer, now.UnixNano())
	}
	deliver(t, ma, other, at)
	ma.advancePeerFlushWatermark(other, at)
	expectAppended(t, ma, "before the peer was asked")
	advanced, flushed := ma.DeliveryWatermarkAdvancedChan(), ma.FlushWatermarkAdvancedChan()

	ma.notePeerUnproven(refused, make(chan struct{}), 1)
	if ma.IsUnproven(refused) || ma.PeerLowWatermarkTsNs() != 0 {
		t.Fatal("a subscription that was stopped retires the peer")
	}
	for range 2 {
		ma.notePeerUnproven(refused, ma.peerChans[refused], refusedFrom.UnixNano())
	}
	expectAppended(t, ma, "once the peer was refused", at)
	if low, flushLow := ma.PeerLowWatermarkTsNs(), ma.PeerLowFlushWatermarkTsNs(); low != at || flushLow != at {
		t.Errorf("the log is complete through %d and %d on disk, want %d", low, flushLow, at)
	}
	for _, woken := range []<-chan struct{}{advanced, flushed} {
		select {
		case <-woken:
		default:
			t.Error("a reader that waits is not woken")
		}
	}
	if through := ma.ReplayedThroughTsNs(); through != 0 {
		t.Errorf("deletes up to %d are forgotten, the peer may still bring older changes", through)
	}

	for _, peer := range []pb.ServerAddress{self, heard} { // these may have more to bring
		ma.notePeerUnproven(peer, ma.peerChans[peer], refusedFrom.UnixNano())
		if _, tracked := ma.peerWatermarkLocked(peer); !tracked {
			t.Errorf("%s is given up at once", peer)
		}
	}

	join(false, now, refused)
	join(true, now, refused)
	if start := <-starts; !start.Equal(time.Unix(0, refusedFrom.UnixNano())) {
		t.Errorf("followed from %v after it was upgraded, want %v", start, refusedFrom)
	}
	ma.notePeerProven(refused)
	ma.notePeerReachable(refused, ma.peerChans[refused])
	if ma.PeerLowWatermarkTsNs() != 0 {
		t.Error("the log counts as complete without the peer that is followed again")
	}
}

func TestRefusedSinceIsTheEarliestOfAll(t *testing.T) {
	f := newReplayTestFiler(newStubFilerStore())
	f.Signature = 1
	ma := NewMetaAggregator(f, "self:8888", nil)
	t.Cleanup(ma.Shutdown)
	first := time.Now().UnixNano()
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Go(func() {
			if err := ma.noteRefusedSince(f, "peer:8888", 7, first+int64(i)); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if since, err := readRefusedSince(f); err != nil || since != first-int64(time.Minute) {
		t.Fatalf("refused since %d, %v, want %d", since, err, first-int64(time.Minute))
	}
}
