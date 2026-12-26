package topology

import (
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	hashicorpRaft "github.com/hashicorp/raft"
)

type pendingRaftFuture struct {
	ch chan error
}

func (f pendingRaftFuture) Error() error { return <-f.ch }

func TestWaitRaftFutureTimesOutOnPendingFuture(t *testing.T) {
	future := pendingRaftFuture{ch: make(chan error)}
	defer close(future.ch)

	start := time.Now()
	if err := waitRaftFuture(future, 50*time.Millisecond); err == nil {
		t.Fatal("expected a timeout for a future that never completes")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("wait took %v", elapsed)
	}
}

func TestWaitRaftFutureReturnsFutureResult(t *testing.T) {
	future := pendingRaftFuture{ch: make(chan error, 1)}
	future.ch <- nil
	if err := waitRaftFuture(future, time.Minute); err != nil {
		t.Fatalf("completed future: %v", err)
	}

	failed := pendingRaftFuture{ch: make(chan error, 1)}
	errLost := errors.New("leadership lost")
	failed.ch <- errLost
	if err := waitRaftFuture(failed, time.Minute); !errors.Is(err, errLost) {
		t.Fatalf("got %v, want %v", err, errLost)
	}
}

type blockingFSM struct {
	release     chan struct{}
	releaseOnce sync.Once
	applying    chan struct{}
}

func (f *blockingFSM) Apply(*hashicorpRaft.Log) interface{} {
	select {
	case f.applying <- struct{}{}:
	default:
	}
	<-f.release
	return nil
}

func (f *blockingFSM) Snapshot() (hashicorpRaft.FSMSnapshot, error) {
	return nil, errors.New("not supported")
}

func (f *blockingFSM) Restore(io.ReadCloser) error { return nil }

func (f *blockingFSM) unblock() { f.releaseOnce.Do(func() { close(f.release) }) }

// newStuckFSMRaft starts a single-node leader whose FSM holds every log
// entry until unblock, so barriers and applies stay pending.
func newStuckFSMRaft(t *testing.T) (*hashicorpRaft.Raft, *blockingFSM) {
	t.Helper()
	fsm := &blockingFSM{release: make(chan struct{})}
	r, addr, _ := newRaftNode(t, "m1", fsm)
	t.Cleanup(fsm.unblock)
	if err := r.BootstrapCluster(hashicorpRaft.Configuration{Servers: []hashicorpRaft.Server{{ID: "m1", Address: addr}}}).Error(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-r.LeaderCh():
	case <-time.After(5 * time.Second):
		t.Fatal("no leader")
	}
	return r, fsm
}

func TestDoBarrierGivesUpWhileFSMIsStuck(t *testing.T) {
	defer func(old time.Duration) { raftWaitTimeout = old }(raftWaitTimeout)
	raftWaitTimeout = 200 * time.Millisecond

	r, fsm := newStuckFSMRaft(t)
	r.Apply([]byte("stuck"), time.Second)

	topo := &Topology{HashicorpRaft: r}
	start := time.Now()
	if topo.DoBarrier() {
		t.Fatal("barrier reported done while the FSM had not applied the log")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("DoBarrier took %v", elapsed)
	}

	fsm.unblock()
	if !topo.DoBarrier() {
		t.Fatal("barrier failed after the FSM caught up")
	}
}

func TestNextVolumeIdGivesUpWhileFSMIsStuck(t *testing.T) {
	defer func(old time.Duration) { raftWaitTimeout = old }(raftWaitTimeout)
	raftWaitTimeout = 200 * time.Millisecond

	r, _ := newStuckFSMRaft(t)
	topo := &Topology{HashicorpRaft: r}
	start := time.Now()
	if vid, err := topo.NextVolumeId(); err == nil {
		t.Fatalf("volume id %d handed out before raft applied it", vid)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("NextVolumeId took %v", elapsed)
	}
}

func TestDoBarrierReusesOnlySameTermBarrier(t *testing.T) {
	defer func(old time.Duration) { raftWaitTimeout = old }(raftWaitTimeout)
	raftWaitTimeout = 200 * time.Millisecond

	r, _ := newStuckFSMRaft(t)
	r.Apply([]byte("stuck"), time.Second)
	term := r.CurrentTerm()

	current := &Topology{HashicorpRaft: r, barrierDone: true, barrierTerm: term}
	if !current.DoBarrier() {
		t.Fatal("barrier completed in the current term was not reused")
	}

	earlier := &Topology{HashicorpRaft: r, barrierDone: true, barrierTerm: term - 1}
	if earlier.DoBarrier() {
		t.Fatal("barrier from an earlier term was reused without a new barrier")
	}
}

func newRaftNode(t *testing.T, id string, fsm hashicorpRaft.FSM, timeouts ...time.Duration) (*hashicorpRaft.Raft, hashicorpRaft.ServerAddress, *hashicorpRaft.InmemTransport) {
	t.Helper()
	conf := hashicorpRaft.DefaultConfig()
	conf.LocalID = hashicorpRaft.ServerID(id)
	conf.HeartbeatTimeout = 50 * time.Millisecond
	conf.ElectionTimeout = 50 * time.Millisecond
	conf.LeaderLeaseTimeout = 50 * time.Millisecond
	conf.CommitTimeout = 5 * time.Millisecond
	for _, timeout := range timeouts {
		conf.HeartbeatTimeout, conf.ElectionTimeout, conf.LeaderLeaseTimeout = timeout, timeout, timeout
	}
	conf.LogOutput = io.Discard
	store := hashicorpRaft.NewInmemStore()
	addr, transport := hashicorpRaft.NewInmemTransport("")
	r, err := hashicorpRaft.NewRaft(conf, fsm, store, store, hashicorpRaft.NewInmemSnapshotStore(), transport)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Shutdown().Error() })
	return r, addr, transport
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestDoBarrierFailsWhenTheTermMovesDuringTheWait(t *testing.T) {
	defer func(old time.Duration) { raftWaitTimeout = old }(raftWaitTimeout)
	raftWaitTimeout = 10 * time.Second

	stuck := &blockingFSM{release: make(chan struct{}), applying: make(chan struct{}, 1)}
	free := &blockingFSM{release: make(chan struct{})}
	free.unblock()
	r1, addr1, trans1 := newRaftNode(t, "m1", stuck)
	_, addr2, trans2 := newRaftNode(t, "m2", free)
	t.Cleanup(stuck.unblock)
	trans1.Connect(addr2, trans2)
	trans2.Connect(addr1, trans1)
	if err := r1.BootstrapCluster(hashicorpRaft.Configuration{Servers: []hashicorpRaft.Server{
		{ID: "m1", Address: addr1},
		{ID: "m2", Address: addr2},
	}}).Error(); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "m1 to lead", func() bool { return r1.State() == hashicorpRaft.Leader })

	r1.Apply([]byte("stuck"), time.Second)
	select {
	case <-stuck.applying:
	case <-time.After(5 * time.Second):
		t.Fatal("the stuck entry never reached the FSM")
	}
	committed := r1.CommitIndex()
	term := r1.CurrentTerm()

	topo := &Topology{HashicorpRaft: r1}
	result := make(chan bool, 1)
	go func() { result <- topo.DoBarrier() }()
	waitUntil(t, "the barrier to commit", func() bool { return r1.CommitIndex() > committed })

	if err := r1.LeadershipTransfer().Error(); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "a new term", func() bool { return r1.CurrentTerm() > term })
	stuck.unblock()

	select {
	case done := <-result:
		if done {
			t.Fatal("a barrier queued in an earlier term was reported done")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("DoBarrier did not return")
	}
}

func TestLeaderConfirmedByVotersOnly(t *testing.T) {
	fsm := func() *blockingFSM { f := &blockingFSM{release: make(chan struct{})}; f.unblock(); return f }
	r1, addr1, trans1 := newRaftNode(t, "m1", fsm(), time.Second)
	_, addr2, trans2 := newRaftNode(t, "m2", fsm(), time.Second)
	_, addr3, trans3 := newRaftNode(t, "m3", fsm(), time.Second)
	trans1.Connect(addr2, trans2)
	trans1.Connect(addr3, trans3)
	trans2.Connect(addr1, trans1)
	trans3.Connect(addr1, trans1)
	if err := r1.BootstrapCluster(hashicorpRaft.Configuration{Servers: []hashicorpRaft.Server{
		{ID: "m1", Address: addr1},
		{ID: "m2", Address: addr2},
		{ID: "m3", Address: addr3, Suffrage: hashicorpRaft.Nonvoter},
	}}).Error(); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "m1 to lead", func() bool { return r1.State() == hashicorpRaft.Leader })
	topo := &Topology{HashicorpRaft: r1}
	if _, err := topo.LeaderConfirmedAt(); err != nil {
		t.Fatal(err)
	}
	trans1.Disconnect(addr2)
	if _, err := topo.LeaderConfirmedAt(); err == nil {
		t.Fatal("confirmed without the other voter")
	}
}
