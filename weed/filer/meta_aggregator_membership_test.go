package filer

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

func listedFilers(addresses ...pb.ServerAddress) func(context.Context) ([]*master_pb.ClusterNodeUpdate, error) {
	return func(context.Context) ([]*master_pb.ClusterNodeUpdate, error) {
		var nodes []*master_pb.ClusterNodeUpdate
		for _, address := range addresses {
			nodes = append(nodes, &master_pb.ClusterNodeUpdate{Address: string(address), IsAdd: true})
		}
		return nodes, nil
	}
}

func newMembershipTestAggregator(t *testing.T) (ma *MetaAggregator, self, peer pb.ServerAddress, stopPeer chan struct{}) {
	t.Helper()
	ma = newTestAggregator()
	ma.peerSubscribeLoop = func(_ *Filer, _, _ pb.ServerAddress, _ time.Time, _ chan struct{}) {}
	self, peer = pb.ServerAddress("filer-a:8888.18888"), pb.ServerAddress("filer-b:8888.18888")
	ma.self = self
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(self), IsAdd: true}, time.Now())
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(peer), IsAdd: true}, time.Now())
	return ma, self, peer, ma.peerChans[peer]
}

func isClosed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestHasPeerComparesGrpcPort(t *testing.T) {
	ma, self, peer, _ := newMembershipTestAggregator(t)
	for address, want := range map[pb.ServerAddress]bool{
		self:              true,
		"filer-a:8888":    true,
		"filer-a:8888.22": false,
		peer:              true,
		"filer-b:8888":    true,
		"filer-b:8888.22": false,
		"filer-c:8888":    false,
	} {
		if got := ma.HasPeer(address); got != want {
			t.Errorf("HasPeer(%q) = %v, want %v", string(address), got, want)
		}
	}
}

// A peer whose removal was lost (it died with the master leader) and that the
// current leader no longer lists is dropped once it has been unreachable for
// the bound, just as a removal from the master would drop it.
func TestUnreachablePeerUnlistedByMasterIsDropped(t *testing.T) {
	ma, self, peer, stopPeer := newMembershipTestAggregator(t)
	asked := 0
	list := listedFilers(self, "filer-c:8888.18888")
	ma.peerMembershipLister = func(ctx context.Context) ([]*master_pb.ClusterNodeUpdate, error) {
		asked++
		return list(ctx)
	}

	t0 := time.Now().UnixNano()
	ma.notePeerUnreachable(peer, stopPeer, t0)
	if ma.dropPeerIfUnlisted(peer, stopPeer, t0+int64(peerUnreachableRemovalAfter)-1) || asked != 0 {
		t.Fatal("the master must not be asked before the peer has been unreachable for the bound")
	}

	if !ma.dropPeerIfUnlisted(peer, stopPeer, t0+int64(peerUnreachableRemovalAfter)) || asked != 1 {
		t.Fatal("the master must be asked once the peer has been unreachable for the bound")
	}
	if !isClosed(stopPeer) || ma.HasPeer(peer) {
		t.Fatal("a peer the master no longer lists must stop being followed")
	}
	if _, found := ma.peerUnreachableSinceNs[peer]; found {
		t.Fatal("a dropped peer must not keep its outage clock")
	}
	ma.peerWatermarksLock.Lock()
	_, marked := ma.peerRemovedAtNs[peer]
	ma.peerWatermarksLock.Unlock()
	if !marked {
		t.Fatal("a dropped peer must be marked removed like a master removal")
	}

	// the master adds it again: followed again
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(peer), IsAdd: true}, time.Now())
	if !ma.HasPeer(peer) {
		t.Fatal("a dropped peer the master adds again must be followed again")
	}
}

// Every answer that does not prove the peer gone keeps it followed.
func TestUnreachablePeerKeptUnlessMasterProvesItGone(t *testing.T) {
	cases := []struct {
		name string
		list func(self, peer pb.ServerAddress) func(context.Context) ([]*master_pb.ClusterNodeUpdate, error)
	}{
		{"master still lists the peer", func(self, peer pb.ServerAddress) func(context.Context) ([]*master_pb.ClusterNodeUpdate, error) {
			return listedFilers(self, peer)
		}},
		{"master lists the peer by its http address only", func(self, _ pb.ServerAddress) func(context.Context) ([]*master_pb.ClusterNodeUpdate, error) {
			return listedFilers(self, "filer-b:8888")
		}},
		{"master unreachable", func(_, _ pb.ServerAddress) func(context.Context) ([]*master_pb.ClusterNodeUpdate, error) {
			return func(context.Context) ([]*master_pb.ClusterNodeUpdate, error) { return nil, errors.New("no leader") }
		}},
		{"new leader lists nobody yet", func(_, _ pb.ServerAddress) func(context.Context) ([]*master_pb.ClusterNodeUpdate, error) {
			return listedFilers()
		}},
		{"new leader does not list this filer yet", func(_, _ pb.ServerAddress) func(context.Context) ([]*master_pb.ClusterNodeUpdate, error) {
			return listedFilers("filer-c:8888.18888")
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ma, self, peer, stopPeer := newMembershipTestAggregator(t)
			ma.peerMembershipLister = tc.list(self, peer)
			t0 := time.Now().UnixNano()
			ma.notePeerUnreachable(peer, stopPeer, t0)
			if !ma.dropPeerIfUnlisted(peer, stopPeer, t0+int64(peerUnreachableRemovalAfter)) {
				t.Fatal("the master must be asked")
			}
			if isClosed(stopPeer) || !ma.HasPeer(peer) {
				t.Fatal("the peer must still be followed")
			}
		})
	}
}

// An add from the master, or a successful connection, while the master is
// being asked keeps the peer: the answer is already stale.
func TestUnreachablePeerKeptWhenItReturnsDuringTheCheck(t *testing.T) {
	for _, tc := range []struct {
		name    string
		returns func(ma *MetaAggregator, peer pb.ServerAddress, stopPeer chan struct{})
	}{
		{"master adds it", func(ma *MetaAggregator, peer pb.ServerAddress, _ chan struct{}) {
			ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(peer), IsAdd: true}, time.Now())
		}},
		{"it answers", func(ma *MetaAggregator, peer pb.ServerAddress, stopPeer chan struct{}) {
			ma.notePeerReachable(peer, stopPeer)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ma, self, peer, stopPeer := newMembershipTestAggregator(t)
			list := listedFilers(self)
			ma.peerMembershipLister = func(ctx context.Context) ([]*master_pb.ClusterNodeUpdate, error) {
				tc.returns(ma, peer, stopPeer)
				return list(ctx)
			}
			t0 := time.Now().UnixNano()
			ma.notePeerUnreachable(peer, stopPeer, t0)
			ma.dropPeerIfUnlisted(peer, stopPeer, t0+int64(peerUnreachableRemovalAfter))
			if isClosed(stopPeer) || !ma.HasPeer(peer) {
				t.Fatal("a peer that came back during the check must still be followed")
			}
		})
	}
}

// A subscription the master already removed, or a peer that is reachable,
// never makes this filer ask the master.
func TestMembershipCheckOnlyForTheFollowedUnreachablePeer(t *testing.T) {
	ma, _, peer, stopPeer := newMembershipTestAggregator(t)
	ma.peerMembershipLister = func(context.Context) ([]*master_pb.ClusterNodeUpdate, error) {
		t.Fatal("the master must not be asked")
		return nil, nil
	}
	now := time.Now().UnixNano()
	if ma.dropPeerIfUnlisted(peer, stopPeer, now+int64(peerUnreachableRemovalAfter)) {
		t.Fatal("a reachable peer must not be checked")
	}
	ma.notePeerUnreachable(peer, stopPeer, now)
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(peer), IsAdd: false}, time.Now())
	if ma.dropPeerIfUnlisted(peer, stopPeer, now+int64(peerUnreachableRemovalAfter)) {
		t.Fatal("a removed subscription must not be checked")
	}
}

// A master add for a followed peer invalidates a lookup but keeps the peer's
// outage clock: listPeerLogDir still leaves out a peer unreachable past the
// bound once its removal mark has expired.
func TestRelistedPeerKeepsItsOutageClock(t *testing.T) {
	ma, _, peer, stopPeer := newMembershipTestAggregator(t)
	t0 := time.Now().UnixNano()
	ma.notePeerUnreachable(peer, stopPeer, t0)
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(peer), IsAdd: true}, time.Now())
	if since, found := ma.peerUnreachableSinceNs[peer]; !found || since != t0 {
		t.Fatalf("a master add reset the outage clock: since=%d found=%v want %d", since, found, t0)
	}
}

// Removing the peer, or shutting down, ends a lookup still waiting for a
// master instead of waiting out peerLookupTimeout.
func TestMembershipLookupEndsWhenThePeerStops(t *testing.T) {
	ma, _, peer, stopPeer := newMembershipTestAggregator(t)
	started := make(chan struct{})
	ma.peerMembershipLister = func(ctx context.Context) ([]*master_pb.ClusterNodeUpdate, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	t0 := time.Now().UnixNano()
	ma.notePeerUnreachable(peer, stopPeer, t0)
	done := make(chan struct{})
	go func() {
		ma.dropPeerIfUnlisted(peer, stopPeer, t0+int64(peerUnreachableRemovalAfter))
		close(done)
	}()
	<-started
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(peer), IsAdd: false}, time.Now())
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the lookup kept waiting after the peer was removed")
	}
}
