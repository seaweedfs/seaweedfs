package filer

import (
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

func newTestAggregator() *MetaAggregator {
	ma := &MetaAggregator{
		peerChans:           make(map[pb.ServerAddress]chan struct{}),
		peerWatermarks:      make(map[pb.ServerAddress]int64),
		peerFlushWatermarks: make(map[pb.ServerAddress]int64),
		peerRemovedAtNs:     make(map[pb.ServerAddress]int64),
		peerResumeTsNs:      make(map[pb.ServerAddress]int64),
		peerReplayedTsNs:    make(map[pb.ServerAddress]int64),
		peerEnded:           make(map[pb.ServerAddress]chan struct{}),
		superseded:          make(map[pb.ServerAddress]supersededEvents),

		peerUnreachableSinceNs: make(map[pb.ServerAddress]int64),
		peerSharesStore:        make(map[pb.ServerAddress]bool),
		leftSharedStore:        make(map[pb.ServerAddress]int64),
		peerCapabilities:       make(map[pb.ServerAddress][]string),
	}
	ma.peerSubscribeLoop = ma.loopSubscribeToOneFiler
	return ma
}

// TestPeerWatermarkBookkeeping pins the per-peer delivery watermark semantics
// backing MetaAggregator.PeerLowWatermarkTsNs: the low-watermark is the minimum
// received-through timestamp across tracked peers, a peer that has not
// signalled yet holds it at zero (completeness unknown), advances are
// monotonic, and removed peers stop participating only after the grace.
func TestPeerWatermarkBookkeeping(t *testing.T) {
	ma := newTestAggregator()
	a, b := pb.ServerAddress("filer-a:8888"), pb.ServerAddress("filer-b:8888")

	if got := ma.PeerLowWatermarkTsNs(); got != 0 {
		t.Fatalf("no peers: low=%d want 0", got)
	}

	// A tracked-but-silent peer pins the low-watermark at zero.
	ma.initPeerWatermark(a)
	ma.initPeerWatermark(b)
	ma.advancePeerWatermark(a, 100)
	if got := ma.PeerLowWatermarkTsNs(); got != 0 {
		t.Fatalf("silent peer: low=%d want 0", got)
	}

	// Both signalled: low is the minimum.
	ma.advancePeerWatermark(b, 50)
	if got := ma.PeerLowWatermarkTsNs(); got != 50 {
		t.Fatalf("low=%d want 50", got)
	}

	// Advances are monotonic: a stale (lower) signal cannot regress.
	ma.advancePeerWatermark(b, 40)
	if got := ma.PeerLowWatermarkTsNs(); got != 50 {
		t.Fatalf("after stale signal: low=%d want 50", got)
	}

	// Reconnect keeps the prior value (init does not reset).
	ma.initPeerWatermark(b)
	if got := ma.PeerLowWatermarkTsNs(); got != 50 {
		t.Fatalf("after re-init: low=%d want 50", got)
	}
}

// TestPeerWatermarkRemovalGrace pins the removal semantics: a removed peer is
// usually a flap (frozen or partitioned filer), so its watermarks keep
// holding the low-watermarks for the grace period - de-accounting it at once
// would let subscribers advance past its still-unflushed events. A re-add
// within the grace continues the values; a peer gone past the grace is
// dropped, so a decommission cannot pin the low-watermark, and its straggling
// signals cannot resurrect the entry.
func TestPeerWatermarkRemovalGrace(t *testing.T) {
	ma := newTestAggregator()
	a, b := pb.ServerAddress("filer-a:8888"), pb.ServerAddress("filer-b:8888")
	ma.initPeerWatermark(a)
	ma.initPeerWatermark(b)
	ma.advancePeerWatermark(a, 100)
	ma.advancePeerWatermark(b, 50)
	ma.advancePeerFlushWatermark(a, 100)
	ma.advancePeerFlushWatermark(b, 50)

	// Freshly removed: still participates (the flap case that loses data if
	// dropped at once).
	ma.markPeerWatermarkRemoved(b)
	if got := ma.PeerLowWatermarkTsNs(); got != 50 {
		t.Fatalf("within grace: low=%d want 50", got)
	}
	if got := ma.PeerLowFlushWatermarkTsNs(); got != 50 {
		t.Fatalf("within grace: flush low=%d want 50", got)
	}
	// Its draining stream may still advance it while marked.
	ma.advancePeerWatermark(b, 60)
	if got := ma.PeerLowWatermarkTsNs(); got != 60 {
		t.Fatalf("marked peer advance: low=%d want 60", got)
	}

	// Re-add within the grace: mark cleared, values continue.
	ma.initPeerWatermark(b)
	if _, marked := ma.peerRemovedAtNs[b]; marked {
		t.Fatalf("re-added peer still marked removed")
	}
	if got := ma.PeerLowWatermarkTsNs(); got != 60 {
		t.Fatalf("after re-add: low=%d want 60", got)
	}

	// Removal past the grace: dropped from both watermark sets. A duplicate
	// removal notification must not refresh the deadline (first mark wins).
	ma.markPeerWatermarkRemoved(b)
	ma.peerWatermarksLock.Lock()
	ma.peerRemovedAtNs[b] = time.Now().UnixNano() - int64(peerWatermarkRemovalGrace) - int64(time.Second)
	ma.peerWatermarksLock.Unlock()
	ma.markPeerWatermarkRemoved(b) // duplicate removal: must not reset the clock
	if got := ma.PeerLowWatermarkTsNs(); got != 100 {
		t.Fatalf("past grace: low=%d want 100", got)
	}
	if got := ma.PeerLowFlushWatermarkTsNs(); got != 100 {
		t.Fatalf("past grace: flush low=%d want 100", got)
	}

	// A straggling signal after the drop must not resurrect the entry.
	ma.advancePeerWatermark(b, 999)
	ma.advancePeerFlushWatermark(b, 999)
	if got := ma.PeerLowWatermarkTsNs(); got != 100 {
		t.Fatalf("after straggler: low=%d want 100", got)
	}
	if got := ma.peerResumeTsNs[b]; got != 60 {
		t.Fatalf("after straggler: resume=%d want 60", got)
	}
	if _, found := ma.peerWatermarks[b]; found {
		t.Fatalf("dropped peer resurrected in delivery watermark set")
	}
	if _, found := ma.peerFlushWatermarks[b]; found {
		t.Fatalf("dropped peer resurrected in flush watermark set")
	}
}

// Filers before 4.12 register as host:port, later ones as host:port.grpcPort,
// so one that is upgraded, or rolled back, leaves and joins as two addresses.
// It is one peer: it resumes where its former subscription ended, and its former
// address does not pin the low-watermarks until the grace ends.
func TestPeerBackUnderOtherFormOfItsAddress(t *testing.T) {
	self, host := pb.ServerAddress("filer-a:8888.18888"), pb.ServerAddress("filer-b:8888")
	for name, forms := range map[string][2]pb.ServerAddress{
		"upgraded":    {host, host + ".18888"},
		"rolled back": {host + ".18888", host},
	} {
		for _, joinsFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, joins first: %v", name, joinsFirst), func(t *testing.T) {
				former, peer := forms[0], forms[1]
				ma := newTestAggregator()
				ma.self = self
				starts := make(chan int64, 3)
				ma.peerSubscribeLoop = func(_ *Filer, _, _ pb.ServerAddress, startFrom time.Time, _ chan struct{}) {
					starts <- startFrom.UnixNano()
				}
				update := func(address pb.ServerAddress, isAdd bool) {
					ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(address), IsAdd: isAdd}, time.Now())
				}
				update(self, true)
				update(former, true)
				<-starts
				<-starts
				for _, peer := range []pb.ServerAddress{self, former} {
					ma.advancePeerWatermark(peer, 50)
					ma.advancePeerFlushWatermark(peer, 50)
				}

				if joinsFirst {
					update(peer, true)
					update(former, false)
				} else {
					update(former, false)
					update(peer, true)
				}
				if got := <-starts; got != 50 {
					t.Errorf("resumes at %d, want 50 where its former subscription ended", got)
				}
				if ma.PeersCaughtUpTo([]pb.ServerAddress{former}, 100) {
					t.Error("who waits for its former address does not wait for it any more")
				}
				if low, flushLow := ma.PeerLowWatermarkTsNs(), ma.PeerLowFlushWatermarkTsNs(); low != 0 || flushLow != 0 {
					t.Errorf("low watermarks %d and %d, want 0: the new address claims what its former one delivered before its own stream does", low, flushLow)
				}
				for _, peer := range []pb.ServerAddress{self, peer} {
					ma.advancePeerWatermark(peer, 100)
					ma.advancePeerFlushWatermark(peer, 100)
				}
				if !ma.PeerDeliveredThrough(former, 100) {
					t.Error("who waits for its former address does not see what it delivered")
				}
				if low, flushLow := ma.PeerLowWatermarkTsNs(), ma.PeerLowFlushWatermarkTsNs(); low != 100 || flushLow != 100 {
					t.Errorf("low watermarks %d and %d, want 100: its former address still counts", low, flushLow)
				}
				if len(ma.peerRemovedAtNs) != 0 {
					t.Errorf("still counted as removed: %v", ma.peerRemovedAtNs)
				}
			})
		}
	}

	// a filer of its own on the same host does not take the place of one that left
	ma := newTestAggregator()
	other := host + ".28888"
	ma.initPeerWatermark(host)
	ma.advancePeerWatermark(host, 50)
	ma.markPeerWatermarkRemoved(host)
	ma.initPeerWatermark(other)
	ma.advancePeerWatermark(other, 100)
	if got := ma.PeerLowWatermarkTsNs(); got != 50 {
		t.Errorf("low watermark %d, want 50: another filer took the place of the removed one", got)
	}
}

// TestPeerFlushWatermarkBookkeeping mirrors the delivery-watermark semantics
// for the flush watermark that bounds persisted-log reads: min across peers,
// zero until every peer has reported, monotonic advances.
func TestPeerFlushWatermarkBookkeeping(t *testing.T) {
	ma := newTestAggregator()
	a, b := pb.ServerAddress("filer-a:8888"), pb.ServerAddress("filer-b:8888")

	ma.initPeerWatermark(a)
	ma.initPeerWatermark(b)
	ma.advancePeerFlushWatermark(a, 200)
	if got := ma.PeerLowFlushWatermarkTsNs(); got != 0 {
		t.Fatalf("unreported peer: low=%d want 0", got)
	}
	ma.advancePeerFlushWatermark(b, 150)
	if got := ma.PeerLowFlushWatermarkTsNs(); got != 150 {
		t.Fatalf("low=%d want 150", got)
	}
	ma.advancePeerFlushWatermark(b, 120) // stale report cannot regress
	if got := ma.PeerLowFlushWatermarkTsNs(); got != 150 {
		t.Fatalf("after stale: low=%d want 150", got)
	}
	_ = a
}

// closed reports whether ch has been signalled, without blocking.
func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// TestWatermarkAdvancedChansAreScoped pins what each wake channel promises. A
// held read re-runs a whole pass - a persisted-log listing in it - so waking
// one whose bound did not move is pure waste, and peers advance their delivery
// watermark on every event they stream.
func TestWatermarkAdvancedChansAreScoped(t *testing.T) {
	ma := newTestAggregator()
	a, b := pb.ServerAddress("filer-a:8888"), pb.ServerAddress("filer-b:8888")
	ma.initPeerWatermark(a)
	ma.initPeerWatermark(b)

	delivery, flush := ma.DeliveryWatermarkAdvancedChan(), ma.FlushWatermarkAdvancedChan()

	// One peer alone does not move either minimum: the other still pins both.
	ma.advancePeerWatermark(a, 100)
	ma.advancePeerFlushWatermark(a, 100)
	if closed(delivery) || closed(flush) {
		t.Fatalf("a single peer moved a minimum: delivery=%v flush=%v", closed(delivery), closed(flush))
	}

	// Delivery progress on every peer wakes the in-memory holds only.
	ma.advancePeerWatermark(b, 50)
	if !closed(delivery) {
		t.Fatal("delivery low-watermark rose without waking the in-memory holds")
	}
	if closed(flush) {
		t.Fatal("delivery progress woke the persisted-log holds, which it cannot release")
	}

	// And flush progress the persisted-log holds only.
	delivery = ma.DeliveryWatermarkAdvancedChan()
	ma.advancePeerFlushWatermark(b, 50)
	if !closed(flush) {
		t.Fatal("flush low-watermark rose without waking the persisted-log holds")
	}
	if closed(delivery) {
		t.Fatal("flush progress woke the in-memory holds, which it cannot release")
	}

	// A fresh channel is handed out after each signal, so the next park is on
	// the next rise rather than on one already consumed.
	flush = ma.FlushWatermarkAdvancedChan()
	if closed(flush) {
		t.Fatal("re-handed a signalled channel")
	}
	ma.advancePeerFlushWatermark(a, 200)
	if closed(flush) {
		t.Fatal("one peer above the minimum signalled a rise")
	}
	ma.advancePeerFlushWatermark(b, 200)
	if !closed(flush) {
		t.Fatal("the trailing peer catching up did not signal a rise")
	}
}

// TestUnreachablePeerStopsPinningAfterTheGrace pins the rule for a peer whose
// removal never reached this filer (it died across a master leader change):
// its zero watermark holds the low-watermark only until the connection
// failures have lasted peerUnreachableRemovalAfter; it is then marked removed,
// drops after the usual grace, and is tracked again the moment it answers.
func TestUnreachablePeerStopsPinningAfterTheGrace(t *testing.T) {
	ma := newTestAggregator()
	a, b := pb.ServerAddress("filer-a:8888"), pb.ServerAddress("filer-b:8888")
	ma.initPeerWatermark(a)
	ma.initPeerWatermark(b)
	ma.advancePeerWatermark(a, 100)
	stopB := make(chan struct{})
	ma.peerChans[b] = stopB

	t0 := time.Now().UnixNano()
	if ma.notePeerUnreachable(b, stopB, t0) || ma.notePeerUnreachable(b, stopB, t0+int64(peerUnreachableRemovalAfter)-1) {
		t.Fatal("a peer unreachable for less than the bound must not be marked")
	}
	if !ma.notePeerUnreachable(b, stopB, t0+int64(peerUnreachableRemovalAfter)) {
		t.Fatal("a peer unreachable for the bound must be marked removed")
	}
	if ma.notePeerUnreachable(b, stopB, t0+int64(peerUnreachableRemovalAfter)+1) {
		t.Fatal("the mark must be reported once")
	}
	if got := ma.PeerLowWatermarkTsNs(); got != 0 {
		t.Fatalf("within the removal grace: low=%d want 0", got)
	}
	ma.peerWatermarksLock.Lock()
	ma.peerRemovedAtNs[b] = time.Now().UnixNano() - int64(peerWatermarkRemovalGrace) - 1
	ma.peerWatermarksLock.Unlock()
	if got := ma.PeerLowWatermarkTsNs(); got != 100 {
		t.Fatalf("past the grace the unreachable peer must not pin: low=%d want 100", got)
	}

	// It answers again: tracked from zero until it signals.
	ma.notePeerReachable(b, stopB)
	if got := ma.PeerLowWatermarkTsNs(); got != 0 {
		t.Fatalf("re-tracked peer before its first claim: low=%d want 0", got)
	}
	ma.advancePeerWatermark(b, 70)
	if got := ma.PeerLowWatermarkTsNs(); got != 70 {
		t.Fatalf("after its claim: low=%d want 70", got)
	}
	if ma.notePeerUnreachable(b, stopB, t0+10*int64(peerUnreachableRemovalAfter)) {
		t.Fatal("a fresh outage must start a fresh clock")
	}
}

// A peer that can not be reached may still change files, so the log is not known to be
// complete until it is back or is no filer any more.
func TestUnreachablePeerKeepsTheLogIncomplete(t *testing.T) {
	self, peer := pb.ServerAddress("filer-a:8888"), pb.ServerAddress("filer-b:8888")
	lose := func() *MetaAggregator {
		ma := newTestAggregator()
		ma.self = self
		for address, tsNs := range map[pb.ServerAddress]int64{self: 100, peer: 70} {
			ma.TrackPeerForTesting(address)
			ma.advancePeerWatermark(address, tsNs)
		}
		if got := ma.CompleteThroughTsNs(); got != 70 {
			t.Fatalf("complete through %d with every peer heard, want 70", got)
		}
		ma.LosePeerForTesting(peer)
		if low, got := ma.PeerLowWatermarkTsNs(), ma.CompleteThroughTsNs(); low != 100 || got != 0 {
			t.Fatalf("with a lost peer: low=%d want 100, complete through %d want 0", low, got)
		}
		return ma
	}
	for name, tc := range map[string]struct {
		then func(ma *MetaAggregator)
		want int64
	}{
		"it is back": {func(ma *MetaAggregator) {
			ma.notePeerReachable(peer, ma.peerChans[peer])
			ma.advancePeerWatermark(peer, 80)
		}, 80},
		"the master lists it no more": {func(ma *MetaAggregator) { ma.removePeerLocked(peer) }, 100},
		"it runs on another store":    {func(ma *MetaAggregator) { ma.NotePeerStoreForTesting(peer, false) }, 100},
		"it runs on this store":       {func(ma *MetaAggregator) { ma.NotePeerStoreForTesting(peer, true) }, 0},
		"it is followed by its other address": {func(ma *MetaAggregator) {
			ma.TrackPeerForTesting("filer-b:8888.18888")
			ma.advancePeerWatermark("filer-b:8888.18888", 90)
		}, 90},
	} {
		t.Run(name, func(t *testing.T) {
			ma := lose()
			tc.then(ma)
			if got := ma.CompleteThroughTsNs(); got != tc.want {
				t.Errorf("complete through %d, want %d", got, tc.want)
			}
		})
	}
}

// A subscription whose signature read succeeded just before the master
// removed the peer must not clear the removal: its loop is about to exit, so
// nothing would advance or drop the watermark it re-tracked.
func TestStaleSubscriptionDoesNotUndoMasterRemoval(t *testing.T) {
	ma := newTestAggregator()
	ma.peerSubscribeLoop = func(_ *Filer, _, _ pb.ServerAddress, _ time.Time, _ chan struct{}) {}
	a, b := pb.ServerAddress("filer-a:8888"), pb.ServerAddress("filer-b:8888")
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(a), IsAdd: true}, time.Now())
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(b), IsAdd: true}, time.Now())
	ma.advancePeerWatermark(a, 100)
	ma.advancePeerWatermark(b, 50)
	stopB := ma.peerChans[b]

	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(b), IsAdd: false}, time.Now())
	ma.notePeerReachable(b, stopB)

	ma.peerWatermarksLock.Lock()
	_, marked := ma.peerRemovedAtNs[b]
	ma.peerRemovedAtNs[b] = time.Now().UnixNano() - int64(peerWatermarkRemovalGrace) - 1
	ma.peerWatermarksLock.Unlock()
	if !marked {
		t.Fatal("a stale subscription cleared the master's removal mark")
	}
	if got := ma.PeerLowWatermarkTsNs(); got != 100 {
		t.Fatalf("the removed peer still pins past the grace: low=%d want 100", got)
	}
}

// A master removal forgets the peer's unreachable clock, and the removed
// peer's exiting loop cannot start a new one: departed addresses do not
// accumulate, and a re-added peer starts a fresh outage clock.
func TestMasterRemovalForgetsUnreachableClock(t *testing.T) {
	ma := newTestAggregator()
	ma.peerSubscribeLoop = func(_ *Filer, _, _ pb.ServerAddress, _ time.Time, _ chan struct{}) {}
	b := pb.ServerAddress("filer-b:8888")
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(b), IsAdd: true}, time.Now())
	stopB := ma.peerChans[b]
	t0 := time.Now().UnixNano()
	ma.notePeerUnreachable(b, stopB, t0)

	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(b), IsAdd: false}, time.Now())
	ma.notePeerUnreachable(b, stopB, t0+1)
	if n := len(ma.peerUnreachableSinceNs); n != 0 {
		t.Fatalf("removed peer still has an unreachable clock: %d entries", n)
	}

	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(b), IsAdd: true}, time.Now())
	if ma.notePeerUnreachable(b, ma.peerChans[b], t0+int64(peerUnreachableRemovalAfter)) {
		t.Fatal("a re-added peer inherited the previous outage clock")
	}
}

// A peer still unreachable once its removal mark has been forgotten is no
// longer tracked, so it is not reported as newly marked on every retry.
func TestLongUnreachablePeerIsReportedOnce(t *testing.T) {
	ma := newTestAggregator()
	b := pb.ServerAddress("filer-b:8888")
	ma.initPeerWatermark(b)
	stopB := make(chan struct{})
	ma.peerChans[b] = stopB
	t0 := time.Now().UnixNano()
	ma.notePeerUnreachable(b, stopB, t0)
	if !ma.notePeerUnreachable(b, stopB, t0+int64(peerUnreachableRemovalAfter)) {
		t.Fatal("a peer unreachable for the bound must be marked removed")
	}
	ma.peerWatermarksLock.Lock()
	ma.peerRemovedAtNs[b] = time.Now().UnixNano() - int64(peerResumeRetention) - 1
	ma.dropExpiredRemovedPeersLocked()
	ma.peerWatermarksLock.Unlock()
	if ma.notePeerUnreachable(b, stopB, t0+2*int64(peerUnreachableRemovalAfter)) {
		t.Fatal("an untracked peer was reported as newly marked")
	}
}

// A peer that does not answer may be an older version once it does.
func TestUnreachablePeerKeepsNoCapabilities(t *testing.T) {
	ma := newTestAggregator()
	ma.filer = newReplayTestFiler(newStubFilerStore())
	ma.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	peer := pb.NewServerAddressWithGrpcPort("127.0.0.1:1", 1)
	ma.TrackPeerForTesting(peer)
	ma.NotePeerStoreForTesting(peer, true, "one")
	if _, err := ma.doSubscribeToOneFiler(ma.filer, "self:8888", peer, 0, ma.peerChans[peer]); !errors.Is(err, errPeerUnreachable) {
		t.Fatalf("subscribed to a peer that does not listen: %v", err)
	}
	if ma.PeerHasCapability(peer, "one") || !ma.SharesStore(peer) {
		t.Fatal("a peer that does not answer must lose its capabilities, and nothing else")
	}
}

// A peer that has never answered is not known to run on another store, so the log is not
// known to be complete without it.
func TestUnreachablePeerMayBeOnThisStore(t *testing.T) {
	ma := newTestAggregator()
	ma.self = "self:8888"
	ma.filer = newReplayTestFiler(newStubFilerStore())
	ma.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	peer := pb.NewServerAddressWithGrpcPort("127.0.0.1:1", 1)
	ma.TrackPeerForTesting(ma.self)
	ma.advancePeerWatermark(ma.self, 100)
	ma.TrackPeerForTesting(peer)
	if _, err := ma.doSubscribeToOneFiler(ma.filer, ma.self, peer, 0, ma.peerChans[peer]); !errors.Is(err, errPeerUnreachable) {
		t.Fatalf("subscribed to a peer that does not listen: %v", err)
	}
	ma.LosePeerForTesting(peer)
	if got := ma.CompleteThroughTsNs(); got != 0 {
		t.Fatalf("complete through %d without a peer that has never answered, want 0", got)
	}
}

// A peer that shared this filer's store can come back on another one. Until it
// has answered, it may bring changes of any age.
func TestUnreachablePeerClaimsNothing(t *testing.T) {
	ma := newTestAggregator()
	ma.filer = newReplayTestFiler(newStubFilerStore())
	ma.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	peer := pb.NewServerAddressWithGrpcPort("127.0.0.1:1", 1)
	ma.TrackPeerForTesting(peer)
	ma.notePeerReplayed(peer, ma.peerChans[peer], math.MaxInt64)
	if _, err := ma.doSubscribeToOneFiler(ma.filer, "self:8888", peer, 0, ma.peerChans[peer]); !errors.Is(err, errPeerUnreachable) {
		t.Fatalf("subscribed to a peer that does not listen: %v", err)
	}
	if got := ma.ReplayedThroughTsNs(); got != 0 {
		t.Fatalf("replayed through %d before the peer has answered, want 0", got)
	}
}

func TestSharesStoreFollowsTheConnectedSubscription(t *testing.T) {
	ma := newTestAggregator()
	ma.peerSubscribeLoop = func(_ *Filer, _, _ pb.ServerAddress, _ time.Time, _ chan struct{}) {}
	shared, separate := pb.ServerAddress("filer-a:8888"), pb.ServerAddress("filer-b:8888")
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(shared), IsAdd: true}, time.Now())
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(separate), IsAdd: true}, time.Now())
	if ma.SharesStore(shared) {
		t.Fatal("a peer that has not connected yet must not count as sharing the store")
	}
	stopShared := ma.peerChans[shared]
	ma.notePeerStore(shared, stopShared, true, []string{"one", "two"})
	ma.notePeerStore(separate, ma.peerChans[separate], false, nil)
	if !ma.SharesStore(shared) || ma.SharesStore(separate) {
		t.Fatalf("shared=%v separate=%v, want true false", ma.SharesStore(shared), ma.SharesStore(separate))
	}
	if !ma.PeerHasCapability(shared, "two") || ma.PeerHasCapability(shared, "three") || ma.PeerHasCapability(separate, "two") {
		t.Fatal("a followed peer must have the capabilities it reported, and no other")
	}
	if !ma.RanOnThisStore(shared) || ma.RanOnThisStore(separate) {
		t.Fatal("a followed peer must answer as SharesStore does")
	}

	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(shared), IsAdd: false}, time.Now())
	ma.notePeerStore(shared, stopShared, true, []string{"one", "two"})
	if ma.SharesStore(shared) || ma.PeerHasCapability(shared, "two") {
		t.Fatal("a removed peer, or its exiting subscription, must not keep the shared mark or the capabilities")
	}
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(separate), IsAdd: false}, time.Now())
	if !ma.RanOnThisStore(shared) || ma.RanOnThisStore(separate) {
		t.Fatal("what was known of a removed peer's store must stay known")
	}

	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(shared), IsAdd: true}, time.Now())
	if ma.SharesStore(shared) || ma.RanOnThisStore(shared) {
		t.Fatal("a peer that came back must not count as sharing the store before it has connected")
	}
}

func TestRanOnThisStoreForgetsPeersRemovedLongAgo(t *testing.T) {
	ma := newTestAggregator()
	ma.peerSubscribeLoop = func(_ *Filer, _, _ pb.ServerAddress, _ time.Time, _ chan struct{}) {}
	old, recent := pb.ServerAddress("10.0.0.1:8888"), pb.ServerAddress("10.0.0.2:8888")
	for _, peer := range []pb.ServerAddress{old, recent} {
		ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(peer), IsAdd: true}, time.Now())
		ma.notePeerStore(peer, ma.peerChans[peer], true, nil)
	}
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(old)}, time.Now())
	ma.leftSharedStore[old] = time.Now().Add(-2 * peerResumeRetention).UnixNano()

	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(recent)}, time.Now())
	if ma.RanOnThisStore(old) || !ma.RanOnThisStore(recent) {
		t.Fatalf("old=%v recent=%v, want false true", ma.RanOnThisStore(old), ma.RanOnThisStore(recent))
	}
	if len(ma.leftSharedStore) != 1 {
		t.Fatalf("leftSharedStore has %d peers, want 1", len(ma.leftSharedStore))
	}
}
