package replication

import (
	"bytes"
	"context"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

const healBlockSize = 4096

// healRig is a primary volume with one replica over real stores, both holding
// lsns 1..3 of epoch 1.
type healRig struct {
	t        *testing.T
	addr     string
	v        *ReplicationVolume
	peer     *ReplicaPeer
	primary  *logStore
	replica  *storage.WALStore
	asked    *atomic.Pointer[func()] // see askedStore
	theirs   *transport.EpochTable
	ours     *transport.EpochTable
	sessions uint64
}

// logStore is a store whose log has let go of every entry through recycled.
type logStore struct {
	*storage.WALStore
	recycled atomic.Uint64
	// afterEnd, if set, runs once, after a reconcile has read where the store ends.
	afterEnd atomic.Pointer[func()]
}

func (s *logStore) Boundaries() (r, tail, head uint64) {
	r, tail, head = s.WALStore.Boundaries()
	if s.afterEnd.Load() != nil {
		var pcs [16]uintptr
		frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs[:])])
		for frame, more := frames.Next(); more; frame, more = frames.Next() {
			if strings.Contains(frame.Function, "reconcilePeer") { // not the shipper's timer
				if fn := s.afterEnd.Swap(nil); fn != nil {
					(*fn)()
				}
				break
			}
		}
	}
	return r, tail, head
}

func (s *logStore) ScanLBAs(from uint64, fn func(storage.RecoveryEntry) error) error {
	if from <= s.recycled.Load() {
		return storage.ErrWALRecycled
	}
	return s.WALStore.ScanLBAs(from, fn)
}

// askedStore is a replica's store. asked, if set, runs once, while the replica
// answers a barrier.
type askedStore struct {
	*storage.WALStore
	asked atomic.Pointer[func()]
}

func (s *askedStore) Sync() (uint64, error) {
	if fn := s.asked.Swap(nil); fn != nil {
		(*fn)()
	}
	return s.WALStore.Sync()
}

func newHealRig(t *testing.T) *healRig {
	t.Helper()
	dir := t.TempDir()
	primary, err := storage.CreateWALStore(filepath.Join(dir, "p.wal"), 64, healBlockSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = primary.Close() })
	asked := &askedStore{}
	replica := newReplica(t, dir, "r2", func(t *testing.T, dir, label string, blocks uint32, blockSize int) (storage.LogicalStorage, func()) {
		store, cleanup := walstoreFactory(t, dir, label, blocks, blockSize)
		asked.WALStore = store.(*storage.WALStore)
		return asked, cleanup
	}, 64, healBlockSize)
	t.Cleanup(replica.cleanup)
	r := &healRig{t: t, sessions: 100, primary: &logStore{WALStore: primary},
		replica: asked.WALStore, asked: &asked.asked, addr: replica.addr}
	for lba := uint32(1); lba <= 3; lba++ {
		lsn := r.store(lba)
		if err := r.replica.ApplyEntry(lba, healBlock(lsn), lsn); err != nil {
			t.Fatal(err)
		}
	}
	r.ours, _ = transport.LoadEpochTable("", "vol-heal")
	r.theirs, _ = transport.LoadEpochTable("", "vol-heal")
	for _, table := range []*transport.EpochTable{r.ours, r.theirs} {
		if err := table.Replace([]transport.EpochRow{{Epoch: 1, FirstLSN: 1}}); err != nil {
			t.Fatal(err)
		}
	}
	replica.listener.SetEpochTable(r.theirs)

	r.v = NewReplicationVolume("vol-heal", r.primary)
	r.v.SetDurabilityMode(DurabilitySyncAll)
	r.v.SetEpochTable(r.ours)
	t.Cleanup(func() { _ = r.v.Close() })
	if err := r.v.RebaseShipToStore(); err != nil {
		t.Fatal(err)
	}
	r.attach(1)
	if s := r.peer.State(); s != ReplicaHealthy {
		t.Fatalf("peer %s after the attach; want healthy", s)
	}
	return r
}

func (r *healRig) attach(epoch uint64) {
	r.t.Helper()
	if err := r.v.UpdateReplicaSet(epoch, []ReplicaTarget{targetFor("r2", r.addr, epoch, epoch)}); err != nil {
		r.t.Fatal(err)
	}
	r.v.mu.Lock()
	r.peer = r.v.peers["r2"]
	r.v.mu.Unlock()
}

func healBlock(lsn uint64) []byte { return bytes.Repeat([]byte{byte(lsn)}, healBlockSize) }

// store writes the next entry to the primary's store only.
func (r *healRig) store(lba uint32) uint64 {
	r.t.Helper()
	_, _, head := r.primary.Boundaries()
	lsn, err := r.primary.Write(lba, healBlock(head+1))
	if err != nil {
		r.t.Fatal(err)
	}
	return lsn
}

// write is a guest's write: stored, then handed to the volume.
func (r *healRig) write(lba uint32) uint64 {
	r.t.Helper()
	lsn := r.store(lba)
	r.dispatch(lba, lsn)
	return lsn
}

func (r *healRig) dispatch(lba uint32, lsn uint64) {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Its error is the peer not counting yet (sync_all); the guest's
	// durability is Sync's.
	_ = r.v.OnLocalWrite(ctx, LocalWrite{LBA: lba, LSN: lsn, Data: healBlock(lsn)})
}

// logFloor holds the log above it, as a recovery session does until its close
// is handled.
type logFloor uint64

func (f logFloor) MinPinAcrossActiveSessions() (uint64, bool) { return uint64(f), true }

// recovering puts the peer in the state a running recovery session leaves it.
func (r *healRig) recovering() {
	r.primary.SetRecycleFloorSource(logFloor(3))
	r.peer.Invalidate("test: a recovery is due")
	r.peer.SetState(ReplicaCatchingUp)
}

// recovered ends a recovery session that carried the replica through lsn, as
// the host ends one.
func (r *healRig) recovered(lsn uint64) bool {
	r.t.Helper()
	r.sessions++
	if err := r.peer.RefreshLiveShipSessionAfter(r.sessions, lsn, "recovery session completed"); err != nil {
		r.t.Fatal(err)
	}
	return r.heal()
}

func (r *healRig) heal() bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return r.peer.HealIfInSync(ctx, "test")
}

func (r *healRig) mustHoldAndAck(head uint64) {
	r.t.Helper()
	if s := r.peer.State(); s != ReplicaHealthy {
		r.t.Fatalf("peer %s; want healthy", s)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := r.v.Sync(ctx, 0); err != nil {
		r.t.Fatalf("Sync: %v", err)
	}
	if s := r.peer.State(); s != ReplicaHealthy {
		r.t.Fatalf("peer %s after the Sync; want healthy", s)
	}
	if _, _, end := r.replica.Boundaries(); end != head {
		r.t.Fatalf("the replica ends at %d; want %d", end, head)
	}
	for lba := uint32(1); lba < 16; lba++ {
		want, err := r.primary.Read(lba)
		if err != nil {
			r.t.Fatal(err)
		}
		got, err := r.replica.Read(lba)
		if err != nil {
			r.t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			r.t.Fatalf("lba %d: the replica holds %d, the primary %d", lba, got[0], want[0])
		}
	}
}

// A recovery session ends at the cut its barrier proved. The writes the guest
// made after the cut were for no lane: the session was sealed and the peer not
// yet healthy. The heal must send them; a replica a few entries behind a guest
// that keeps writing would otherwise be degraded at the end of every rebuild.
func TestAHealSendsWhatTheGuestWroteAfterTheRecoverysCut(t *testing.T) {
	r := newHealRig(t)
	r.recovering()
	for lba := uint32(4); lba <= 6; lba++ {
		r.write(lba)
	}
	if !r.recovered(3) {
		t.Fatalf("the heal left the peer %s; want healthy", r.peer.State())
	}
	r.mustHoldAndAck(6)
	r.write(7)
	r.mustHoldAndAck(7)
}

// A write between the heal's reconciliation and its commit finds the peer not
// yet healthy. It must reach the replica all the same: the first Sync after
// the heal asks for it. So it is when the replica lacked nothing before, and
// when the write is the first one of the epoch that the peer is attached at.
func TestAWriteWhileAHealCommitsReachesThePeer(t *testing.T) {
	for name, tc := range map[string]struct {
		epoch  uint64
		before bool // a write after the recovery's cut
	}{
		"the replica lacked an entry":    {1, true},
		"the replica lacked nothing":     {1, false},
		"the first write of a new epoch": {2, false},
	} {
		t.Run(name, func(t *testing.T) {
			r := newHealRig(t)
			if tc.epoch != 1 {
				r.attach(tc.epoch)
			}
			r.recovering()
			lba := uint32(4)
			if tc.before {
				r.write(lba)
				lba++
			}
			r.peer.setBeforeHealCommit(func() {
				if err := r.ours.Note(tc.epoch, uint64(lba)); err != nil {
					t.Error(err)
				}
				r.write(lba)
			})
			if !r.recovered(3) {
				t.Fatalf("the heal left the peer %s; want healthy", r.peer.State())
			}
			r.peer.setBeforeHealCommit(nil)
			r.mustHoldAndAck(uint64(lba))
		})
	}
}

// Two heals of a peer can overlap. When the older one gets its turn only after a
// degrade and the newer one's turn, the lane that the newer one opened stays
// open: the write before its commit would be missing from a healthy peer.
func TestAnOlderHealDoesNotEndTheLaneOfANewerOne(t *testing.T) {
	r := newHealRig(t)
	r.recovering()
	r.write(4)
	r.peer.setBeforeHealCommit(func() {
		r.peer.mu.Lock()
		older := r.peer.degrades - 1
		r.peer.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if inSync, _, reason := r.v.reconcilePeer(ctx, r.peer, older); !inSync {
			t.Errorf("the older heal: %s", reason)
		}
		r.peer.mu.Lock()
		open := r.peer.live && r.peer.liveAt == r.peer.degrades
		r.peer.mu.Unlock()
		if !open { // the shipper's timer may send the write below all the same
			t.Error("the older heal ended the lane of the newer one")
		}
		r.write(5)
	})
	if !r.recovered(3) {
		t.Fatalf("the heal left the peer %s; want healthy", r.peer.State())
	}
	r.peer.setBeforeHealCommit(nil)
	r.mustHoldAndAck(5)
}

// A healthy peer is reconciled again when the engine publishes it healthy. A
// write the store holds and the volume has not handed to the peer yet is no
// reason to degrade it, not even when the log has let go of it: nothing holds
// the log for a healthy peer.
func TestAWriteOnItsWayDoesNotDegradeAHealthyPeer(t *testing.T) {
	r := newHealRig(t)
	r.write(4)
	r.primary.recycled.Store(5) // before the write: the shipper's timer would send it
	lsn := r.store(5)
	if !r.heal() {
		t.Fatalf("the heal left the peer %s; want healthy", r.peer.State())
	}
	r.dispatch(5, lsn)
	r.write(6)
	r.mustHoldAndAck(6)
}

// What the lane has sent is not on its way: a healthy peer that lacks it is
// degraded.
func TestAHealthyPeerThatLacksWhatItWasSentIsDegraded(t *testing.T) {
	r := newHealRig(t)
	r.write(4)
	r.peer.executor.AdvanceLiveShipCursor("r2", 5)
	r.store(5)
	if r.heal() || r.peer.State() != ReplicaDegraded {
		t.Fatalf("the heal left the peer %s; want degraded", r.peer.State())
	}
}

// A degrade ends the lane that a heal resumed: a write is kept for the next
// recovery. Tried on the old session, each one would cost the peer's worker a
// dial, or a write that runs into its deadline. A degrade between the start of
// the heal and its reconcile drops the heal, and its lane with it.
func TestADegradeEndsTheResumedLane(t *testing.T) {
	t.Run("after the heal", func(t *testing.T) { testADegradeEndsTheResumedLane(t, false) })
	t.Run("during the heal", func(t *testing.T) { testADegradeEndsTheResumedLane(t, true) })
}

func testADegradeEndsTheResumedLane(t *testing.T, during bool) {
	r := newHealRig(t)
	r.recovering()
	r.write(4)
	if during {
		r.peer.setReconcile(func(ctx context.Context, seen uint64) (bool, bool, string) {
			r.peer.Invalidate("test: a barrier of the volume failed")
			return r.v.reconcilePeer(ctx, r.peer, seen)
		})
	}
	if healed := r.recovered(3); healed == during {
		t.Fatalf("healed %v; the peer is %s", healed, r.peer.State())
	}
	if !during {
		r.mustHoldAndAck(4)
		r.peer.Invalidate("test: the replica is gone")
	}
	r.peer.mu.Lock()
	degrades, session := r.peer.degrades, r.peer.sessionID
	r.peer.mu.Unlock()
	r.peer.executor.InvalidateSession("r2", session, "test: the replica is gone")
	r.write(5)
	// Behind the write in the peer's queue.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := r.peer.exchange(ctx, func(context.Context) (transport.BarrierAck, error) { return transport.BarrierAck{}, nil }); err != nil {
		t.Fatal(err)
	}
	r.peer.mu.Lock()
	defer r.peer.mu.Unlock()
	if r.peer.degrades != degrades {
		t.Fatal("the write was tried on the session of a degraded peer")
	}
}

// A live entry is stamped with the epoch the peer is attached at. A replica
// that ends in an older epoch lacks entries of that one, so the heal must not
// send them as this one's: it is behind, and a recovery session carries it. Nor
// may a peer still attached at the older epoch get the newer one's entries.
func TestAHealSendsNothingOfAnotherEpoch(t *testing.T) {
	for _, attached := range []uint64{1, 2} {
		r := newHealRig(t)
		r.recovering()
		r.write(4) // epoch 1
		r.write(5) // epoch 2 begins
		if err := r.ours.Replace([]transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 5}}); err != nil {
			t.Fatal(err)
		}
		if attached != 1 {
			r.attach(attached)
		}
		if r.recovered(3) || r.peer.State() != ReplicaDegraded {
			t.Fatalf("attached at %d: the heal left the peer %s; want degraded", attached, r.peer.State())
		}
		if _, _, end := r.replica.Boundaries(); end != 3 {
			t.Fatalf("attached at %d: the replica ends at %d; want 3 (nothing sent)", attached, end)
		}
	}
}

// A replica can end above the primary in the primary's own epoch: a primary that
// crashed lost entries it had shipped and not synced. The next writes take those
// LSNs. A lane that went on from the replica's end would skip them, and the
// replica would acknowledge blocks that it does not hold.
func TestAHealRebuildsAReplicaThatEndsAboveThePrimary(t *testing.T) {
	r := newHealRig(t)
	r.recovering()
	for lsn := uint64(4); lsn <= 5; lsn++ {
		if err := r.replica.ApplyEntry(uint32(lsn), healBlock(lsn+100), lsn); err != nil {
			t.Fatal(err)
		}
	}
	if r.recovered(3) || r.peer.State() != ReplicaNeedsRebuild {
		t.Fatalf("the heal left the peer %s; want needs_rebuild", r.peer.State())
	}
}

// The guest writes on while the heal asks: its writes take the LSNs of the tail
// that the primary never had, and are no reason to take that for its own.
func TestAHealRebuildsAReplicaThatEndedAboveThePrimaryWhenItWasAsked(t *testing.T) {
	for name, when := range map[string]func(r *healRig) *atomic.Pointer[func()]{
		"before the barrier is sent":   func(r *healRig) *atomic.Pointer[func()] { return &r.primary.afterEnd },
		"while the replica answers it": func(r *healRig) *atomic.Pointer[func()] { return r.asked },
	} {
		t.Run(name, func(t *testing.T) {
			r := newHealRig(t)
			r.recovering()
			for lsn := uint64(4); lsn <= 5; lsn++ {
				if err := r.replica.ApplyEntry(uint32(lsn), healBlock(lsn+100), lsn); err != nil {
					t.Fatal(err)
				}
			}
			write := func() { r.store(4); r.store(5) }
			when(r).Store(&write)
			if r.recovered(3) || r.peer.State() != ReplicaNeedsRebuild {
				t.Fatalf("the heal left the peer %s; want needs_rebuild", r.peer.State())
			}
			if when(r).Load() != nil {
				t.Fatal("the guest wrote nothing during the heal")
			}
		})
	}
}

// What the shipper's timer sends a peer while a heal asks it is this primary's: the
// peer ends above where the store ended when the heal began, and stays healthy.
func TestAHealTakesWhatTheLaneSentMeanwhileForThePrimarys(t *testing.T) {
	r := newHealRig(t)
	r.write(4)
	lane := r.peer.executor.WalShipperFor("r2")
	write := func() {
		lsn := r.store(5)
		ctx, cancel := waits.Deadline(t, context.Background(), 5*time.Second)
		defer cancel()
		if err := waits.Poll(ctx, "the timer to send the write", time.Millisecond, func(context.Context) (bool, error) {
			return lane.Cursor() >= lsn, nil
		}); err != nil {
			t.Error(err)
		}
	}
	r.primary.afterEnd.Store(&write)
	if !r.heal() {
		t.Fatalf("the heal left the peer %s; want healthy", r.peer.State())
	}
	if r.primary.afterEnd.Load() != nil {
		t.Fatal("the guest wrote nothing during the heal")
	}
	r.mustHoldAndAck(5)
}
