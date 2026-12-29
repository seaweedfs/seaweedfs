package weed_server

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// silentStore does not answer a read while it is silent.
type silentStore struct {
	*renameTestStore
	silent   atomic.Bool
	stuck    chan struct{} // if set, a read it does not answer stays until that is closed
	lastWins bool          // whatever else was written since the writer looked
}

func (s *silentStore) RefusesConflictingCommits() bool { return !s.lastWins }

func (s *silentStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	for s.silent.Load() {
		if s.stuck != nil {
			<-s.stuck
			return nil, context.Canceled
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	return s.renameTestStore.FindEntry(ctx, p)
}

type raftServerLeadingAt struct {
	leaderRaftServer
	address pb.ServerAddress
}

func (s *raftServerLeadingAt) Leader() string { return string(s.address) }

// watchedFilers is two filers that watch their stores, a store for each, and the
// master that keeps their lock ring.
type watchedFilers struct {
	*twoFilers
	storeA, storeB *silentStore
	master         *MasterServer
}

// newWatchedFilers returns once both are in the ring. If other is set, /other has a
// store of its own. If ownStores is, each filer knows the other to have one.
func newWatchedFilers(t *testing.T, lastWins bool, other filer.FilerStore, ownStores bool) *watchedFilers {
	t.Helper()
	interval, limit := storeCheckInterval, storeSilenceLimit
	storeCheckInterval, storeSilenceLimit = 100*time.Millisecond, 500*time.Millisecond
	t.Cleanup(func() { storeCheckInterval, storeSilenceLimit = interval, limit })

	raftServer := &raftServerLeadingAt{}
	ms := newLeaderMaster()
	ms.Topo.RaftServer = raftServer
	ms.Cluster = cluster.NewCluster()
	ms.LockRingManager = cluster.NewLockRingManager(ms.broadcastToClients)
	ms.clientChans = make(map[string]chan *master_pb.KeepConnectedResponse)
	raftServer.address = startFakeMasterServerForLeaderLookup(t, ms)

	stores := []*silentStore{{renameTestStore: newRenameTestStore(), lastWins: lastWins}, {renameTestStore: newRenameTestStore(), lastWins: lastWins}}
	made := 0
	c := &watchedFilers{storeA: stores[0], storeB: stores[1], master: ms}
	c.twoFilers = newTwoFilers(t, func(fs *FilerServer) {
		store := filer.NewFilerStoreWrapper(stores[made])
		if other != nil {
			store.AddPathSpecificStore("/other", "other", other)
		}
		fs.filer.Store = store
		fs.filer.DirBucketsPath = "/" // a filer answers a lookup of it without its store
		made++
	})
	for _, fs := range []*FilerServer{c.fsA, c.fsB} {
		fs.filer.MetaAggregator = filer.NewMetaAggregator(fs.filer, fs.option.Host, c.dial)
		for _, peer := range []pb.ServerAddress{c.addrA, c.addrB} {
			fs.filer.MetaAggregator.NotePeerStoreForTesting(peer, !ownStores)
		}
		fs.filer.MasterClient = wdclient.NewMasterClient(c.dial, "", cluster.FilerType, fs.option.Host, "", "",
			*pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"m": raftServer.address}))
		fs.filer.MasterClient.SetOnLockRingUpdateFn(func(update *master_pb.LockRingUpdate) {
			var servers []pb.ServerAddress
			for _, server := range update.Servers {
				servers = append(servers, pb.ServerAddress(server))
			}
			fs.filer.Dlm.LockRing.SetSnapshot(servers, update.Version)
		})
		ctx, cancel := context.WithCancel(context.Background())
		var running atomic.Int32
		for _, run := range []func(context.Context){fs.filer.MasterClient.KeepConnectedToMaster, fs.watchStore} {
			running.Add(1)
			go func() {
				defer running.Add(-1)
				run(ctx)
			}()
		}
		t.Cleanup(func() {
			cancel()
			require.Eventually(t, func() bool { return running.Load() == 0 }, 10*time.Second, time.Millisecond, "the filer goes on")
		})
	}
	c.requireRing(t, c.addrA, c.addrB)
	return c
}

// requireRing waits until both filers know that these are the ring.
func (c *twoFilers) requireRing(t *testing.T, want ...pb.ServerAddress) {
	t.Helper()
	slices.Sort(want)
	for _, fs := range []*FilerServer{c.fsA, c.fsB} {
		require.Eventually(t, func() bool { return slices.Equal(fs.filer.Dlm.LockRing.GetSnapshot(), want) }, 20*time.Second, 10*time.Millisecond,
			"the ring is not %v", want)
	}
}

// A filer whose store does not answer fails the writes the ring sends it, while
// the others could make them.
func TestAFilerIsOutOfTheRingWhileItsStoreDoesNotAnswer(t *testing.T) {
	c := newWatchedFilers(t, false, nil, false)
	c.storeA.silent.Store(true)
	c.requireRing(t, c.addrB)
	c.storeA.silent.Store(false)
	c.requireRing(t, c.addrA, c.addrB)
}

// A store may never return from a read it does not answer. Later ones tell that
// it is back.
func TestAFilerIsBackInTheRingWithReadsStuckInItsStore(t *testing.T) {
	c := newWatchedFilers(t, false, nil, false)
	c.storeA.stuck = make(chan struct{})
	defer close(c.storeA.stuck)
	c.storeA.silent.Store(true)
	c.requireRing(t, c.addrB)
	c.storeA.silent.Store(false)
	c.requireRing(t, c.addrA, c.addrB)
}

// What the filer has under way may reach such a store after a write of the next
// owner, and undo it. That goes for a store of a single directory as well, and
// for one that the next owner does not write to.
func TestAFilerStaysInTheRingOfAStoreThatTakesTheLastWrite(t *testing.T) {
	for _, tc := range []struct {
		name     string
		lastWins bool
		other    filer.FilerStore
		own      bool
	}{
		{name: "of every path", lastWins: true},
		{name: "of a directory", other: &silentStore{renameTestStore: newRenameTestStore(), lastWins: true}},
		{name: "of its own", own: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newWatchedFilers(t, tc.lastWins, tc.other, tc.own)
			c.storeA.silent.Store(true)
			require.Never(t, func() bool { return len(c.master.LockRingManager.GetServers("")) < 2 }, storeSilenceLimit+5*storeCheckInterval, time.Millisecond, "a filer left the ring")
		})
	}
}

// A peer that the master has removed is still in the ring for a moment. It may be
// back by then, on another store.
func TestAFilerDoesNotLeaveTheRingToARemovedPeer(t *testing.T) {
	c := newWatchedFilers(t, false, nil, false)
	c.fsA.filer.MetaAggregator.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(c.addrB)}, time.Now())
	c.storeA.silent.Store(true)
	require.Never(t, func() bool { return len(c.master.LockRingManager.GetServers("")) < 2 }, storeSilenceLimit+5*storeCheckInterval, time.Millisecond, "a filer left the ring")
}

// The leave of a filer can reach the master after its next registration, which
// is on another stream.
func TestALateLeaveKeepsTheFilerInTheRing(t *testing.T) {
	c := newWatchedFilers(t, false, nil, false)
	filerC := &master_pb.KeepConnectedRequest{ClientType: cluster.FilerType, ClientAddress: "127.0.0.1:1.1"}
	register := func() master_pb.Seaweed_KeepConnectedClient {
		t.Helper()
		conn, err := grpc.NewClient(pb.ServerAddress(c.master.Topo.RaftServer.Leader()).ToGrpcAddress(), c.dial)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		stream, err := master_pb.NewSeaweedClient(conn).KeepConnected(t.Context())
		require.NoError(t, err)
		require.NoError(t, stream.Send(filerC))
		_, err = stream.Recv() // the master answers once it has registered it
		require.NoError(t, err)
		return stream
	}
	old, now := register(), register()
	leave := &master_pb.KeepConnectedRequest{LeaveLockRing: true}
	require.NoError(t, old.Send(leave))
	require.Never(t, func() bool { return len(c.master.LockRingManager.GetServers("")) < 3 }, 500*time.Millisecond, time.Millisecond, "the filer left the ring")
	require.NoError(t, now.Send(leave))
	c.requireRing(t, c.addrA, c.addrB)
}

// When no store answers, no other filer could do better, and the ring stays. It
// also does when they are back: the first answer another filer gets is no reason
// to leave.
func TestNoFilerLeavesTheRingWhenNoStoreAnswers(t *testing.T) {
	c := newWatchedFilers(t, false, nil, false)
	stays := func(when string, wait time.Duration) {
		t.Helper()
		require.Never(t, func() bool { return len(c.master.LockRingManager.GetServers("")) < 2 }, wait, time.Millisecond, "a filer left the ring %s", when)
	}
	for range 5 {
		c.storeA.silent.Store(true)
		c.storeB.silent.Store(true)
		stays("while no store answers", storeSilenceLimit+5*storeCheckInterval/2)
		c.storeA.silent.Store(false)
		c.storeB.silent.Store(false)
		stays("once they answer", 3*storeCheckInterval)
	}
}
