package topology

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// replicaQueueTest is a primary volume (replication 001) whose replica is an
// HTTP server answering every forward 201, after delay, with the excess
// header set to excess when it is not empty. answered is when it last
// answered.
type replicaQueueTest struct {
	replicaUrl string
	writes     atomic.Int32
	excess     atomic.Value // string
	delay      atomic.Int64 // time.Duration
	answered   atomic.Value // time.Time
	write      func(t *testing.T, id uint64) error
	store      *storage.Store
	vid        needle.VolumeId
}

func newReplicaQueueTest(t *testing.T, vid needle.VolumeId) *replicaQueueTest {
	tc := &replicaQueueTest{vid: vid}
	tc.excess.Store("")
	replica := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tc.writes.Add(1)
		time.Sleep(time.Duration(tc.delay.Load()))
		if v := tc.excess.Load().(string); v != "" {
			w.Header().Set(util_http.ReplicaStateHeader, v)
		}
		tc.answered.Store(time.Now())
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"size":1}`))
	}))
	t.Cleanup(replica.Close)
	tc.replicaUrl = strings.TrimPrefix(replica.URL, "http://")
	t.Cleanup(func() { replicaQueues.Delete(tc.replicaUrl) })

	masterFn, dialOption := startMockMasterServer(t, &mockMasterServer{
		locations: []*master_pb.Location{{Url: "127.0.0.1:8080"}, {Url: tc.replicaUrl}},
	})
	tc.store = newReplicateTestStore(t, t.TempDir())
	operation.InvalidateVolumeIdLocationCache(vid.String())
	if err := tc.store.AddVolume(vid, "", storage.NeedleMapInMemory, "001", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatal(err)
	}
	tc.write = func(t *testing.T, id uint64) error {
		data := []byte("write data")
		n := &needle.Needle{Id: types.NeedleId(id), Data: data, Checksum: needle.NewCRC(data), Ttl: needle.EMPTY_TTL}
		r := httptest.NewRequest(http.MethodPost, fmt.Sprintf("http://127.0.0.1:8080/%d,%x637037d6", vid, id), nil)
		if err := r.ParseForm(); err != nil {
			t.Fatal(err)
		}
		_, err := ReplicatedWrite(context.Background(), masterFn, dialOption, tc.store, vid, n, r, nil, "", "")
		return err
	}
	return tc
}

func (tc *replicaQueueTest) fileCount(t *testing.T) uint64 {
	t.Helper()
	v := tc.store.GetVolume(tc.vid)
	if v == nil {
		t.Fatalf("volume %d missing", tc.vid)
	}
	return v.FileCount()
}

// A replica that answers a forward with an excess makes the primary refuse
// the next client writes, before appending anything locally or forwarding,
// until the excess has passed since the answer came.
func TestReplicatedWriteRefusesWritesWhileTheReplicaIsBehind(t *testing.T) {
	tc := newReplicaQueueTest(t, 31)
	tc.excess.Store("behind;wait=60.000")
	tc.delay.Store(int64(50 * time.Millisecond))

	if err := tc.write(t, 1); err != nil {
		t.Fatalf("first write: %v", err)
	}
	if got := tc.writes.Load(); got != 1 {
		t.Fatalf("replica received %d writes, want 1", got)
	}
	// The replica measured as it answered: the time the forward took to be
	// answered is not taken off the report.
	v, ok := replicaQueues.Load(tc.replicaUrl)
	if !ok {
		t.Fatal("the replica's report was not recorded")
	}
	if until, answered := v.(replicaMark).until, tc.answered.Load().(time.Time); until.Before(answered.Add(time.Minute)) {
		t.Errorf("behind until %v after the answer, want at least the reported 1m", until.Sub(answered))
	}

	err := tc.write(t, 2)
	var behind *ReplicaQueueError
	if !errors.As(err, &behind) {
		t.Fatalf("second write = %v, want a ReplicaQueueError", err)
	}
	if behind.Replica != tc.replicaUrl || behind.Wait <= 0 || behind.Wait > time.Minute {
		t.Errorf("refusal = %+v, want replica %s and a wait of at most 1m", behind, tc.replicaUrl)
	}
	if !errors.Is(err, ErrorWriteRefused) {
		t.Errorf("refusal %v must say nothing was appended", err)
	}
	if got := tc.writes.Load(); got != 1 {
		t.Errorf("replica received %d writes, want no forward for the refused write", got)
	}
	if got := tc.fileCount(t); got != 1 {
		t.Errorf("local volume holds %d needles, want only the first", got)
	}

	// Once the report has ended, writes go through and it is forgotten.
	tc.excess.Store("")
	tc.delay.Store(0)
	replicaQueues.Store(tc.replicaUrl, replicaMark{until: time.Now().Add(-time.Millisecond)})
	if err := tc.write(t, 3); err != nil {
		t.Fatalf("write after the excess passed: %v", err)
	}
	if got := tc.writes.Load(); got != 2 {
		t.Errorf("replica received %d writes, want 2", got)
	}
	if _, ok := replicaQueues.Load(tc.replicaUrl); ok {
		t.Error("an ended report must be forgotten")
	}
}

// Without an excess in the replica's answers nothing is ever refused.
func TestReplicatedWriteIgnoresAReplicaWithinItsTarget(t *testing.T) {
	tc := newReplicaQueueTest(t, 32)
	for id := uint64(1); id <= 3; id++ {
		if err := tc.write(t, id); err != nil {
			t.Fatalf("write %d: %v", id, err)
		}
	}
	if got := tc.writes.Load(); got != 3 {
		t.Errorf("replica received %d writes, want 3", got)
	}
}

// A primary's forward to this server (type=replicate) has no remote
// locations and is never refused for another server's queue.
func TestReplicaForwardIsNotRefusedForAQueue(t *testing.T) {
	store := newReplicateTestStore(t, t.TempDir())
	vid := needle.VolumeId(33)
	if err := store.AddVolume(vid, "", storage.NeedleMapInMemory, "001", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatal(err)
	}
	noteReplicaQueue("127.0.0.1:8080", time.Now(), time.Minute)
	t.Cleanup(func() { replicaQueues.Delete("127.0.0.1:8080") })
	data := []byte("write data")
	n := &needle.Needle{Id: 1, Data: data, Checksum: needle.NewCRC(data), Ttl: needle.EMPTY_TTL}
	r := httptest.NewRequest(http.MethodPost, fmt.Sprintf("http://127.0.0.1:8081/%d,01637037d6?type=replicate", vid), nil)
	if err := r.ParseForm(); err != nil {
		t.Fatal(err)
	}
	if _, err := ReplicatedWrite(context.Background(), nil, nil, store, vid, n, r, nil, "", ""); err != nil {
		t.Fatalf("forward: %v", err)
	}
}

func TestNoteReplicaQueueKeepsTheLaterReport(t *testing.T) {
	const url = "replica-queue-test:8080"
	t.Cleanup(func() { replicaQueues.Delete(url) })
	now := time.Now()

	noteReplicaQueue(url, now, 10*time.Second)
	noteReplicaQueue(url, now, time.Second)
	if got := replicaQueueWait(url, now); got != 10*time.Second {
		t.Errorf("wait = %v, want the longer report kept", got)
	}
	noteReplicaQueue(url, now, 20*time.Second)
	if got := replicaQueueWait(url, now); got != 20*time.Second {
		t.Errorf("wait = %v, want the later end", got)
	}
	noteReplicaQueue("other:8080", now, 0)
	if _, ok := replicaQueues.Load("other:8080"); ok {
		t.Error("a report within the target must not be recorded")
	}
	if got := replicaQueueWait(url, now.Add(21*time.Second)); got != 0 {
		t.Errorf("wait after the end = %v, want 0", got)
	}
	if _, ok := replicaQueues.Load(url); ok {
		t.Error("an ended report must be forgotten")
	}
}

// A replica that lets a forward time out counts as behind: client writes are
// refused before anything is appended. After replicaProbeInterval one write is
// let through as a probe, and any answer ends it.
func TestReplicatedWriteProbesAReplicaThatTimedOut(t *testing.T) {
	defer func(d time.Duration) { replicaRequestTimeout = d }(replicaRequestTimeout)
	replicaRequestTimeout = 100 * time.Millisecond
	MarkSilentReplicas(true)
	t.Cleanup(func() { MarkSilentReplicas(false) })
	tc := newReplicaQueueTest(t, 34)
	due := func() {
		replicaQueues.Store(tc.replicaUrl, replicaMark{until: time.Now().Add(-time.Millisecond), silent: true})
	}

	tc.delay.Store(int64(300 * time.Millisecond))
	if err := tc.write(t, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("write to a silent replica = %v, want a deadline", err)
	}
	sent, stored := tc.writes.Load(), tc.fileCount(t)
	var behind *ReplicaQueueError
	if err := tc.write(t, 2); !errors.As(err, &behind) || behind.Wait <= 0 || behind.Wait > replicaProbeInterval {
		t.Fatalf("next write = %v, want it refused for at most %v", err, replicaProbeInterval)
	}
	if tc.writes.Load() != sent || tc.fileCount(t) != stored {
		t.Error("a refused write must not be forwarded or stored")
	}

	// A probe that times out leaves the replica marked for the next interval.
	due()
	if err := tc.write(t, 3); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("probe = %v, want a deadline", err)
	}
	if err := tc.write(t, 4); !errors.As(err, &behind) {
		t.Fatalf("write after a failed probe = %v, want it refused", err)
	}

	// A probe that is answered ends it.
	tc.delay.Store(0)
	due()
	for id := uint64(5); id <= 6; id++ {
		if err := tc.write(t, id); err != nil {
			t.Fatalf("write %d after the replica answered: %v", id, err)
		}
	}
	if _, ok := replicaQueues.Load(tc.replicaUrl); ok {
		t.Error("an answer must clear the mark")
	}
}

// Without -uploadQueueTime a timed-out forward changes nothing for the next
// write.
func TestReplicatedWriteDoesNotMarkSilentReplicasByDefault(t *testing.T) {
	defer func(d time.Duration) { replicaRequestTimeout = d }(replicaRequestTimeout)
	replicaRequestTimeout = 100 * time.Millisecond
	tc := newReplicaQueueTest(t, 35)
	tc.delay.Store(int64(300 * time.Millisecond))
	if err := tc.write(t, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("write = %v, want a deadline", err)
	}
	tc.delay.Store(0)
	if err := tc.write(t, 2); err != nil {
		t.Fatalf("next write: %v", err)
	}
}

func TestClaimReplicaProbeLetsOneWriteThrough(t *testing.T) {
	const url = "replica-probe-test:8080"
	t.Cleanup(func() { replicaQueues.Delete(url) })
	now := time.Now()
	if got := claimReplicaProbe(url, now); got != 0 {
		t.Errorf("unmarked replica: wait %v, want 0", got)
	}
	replicaQueues.Store(url, replicaMark{until: now, silent: true})
	if got := claimReplicaProbe(url, now); got != 0 {
		t.Errorf("first write: wait %v, want it to be the probe", got)
	}
	if got := claimReplicaProbe(url, now); got != replicaProbeInterval {
		t.Errorf("second write: wait %v, want %v", got, replicaProbeInterval)
	}
	noteReplicaAnswer(url)
	if got := replicaQueueWait(url, now); got != 0 {
		t.Errorf("after an answer: wait %v, want 0", got)
	}
}
