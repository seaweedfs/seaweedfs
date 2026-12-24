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
// HTTP server answering every forward 201, or 503 while busy is set, after
// delay, with the state header set to state when it is not empty. answered is
// when it last answered.
type replicaQueueTest struct {
	replicaUrl string
	writes     atomic.Int32
	state      atomic.Value // string
	busy       atomic.Bool
	delay      atomic.Int64 // time.Duration
	answered   atomic.Value // time.Time
	write      func(t *testing.T, id uint64) error
	store      *storage.Store
	// closeReplica makes the replica refuse connections.
	closeReplica func()
	vid          needle.VolumeId
}

func replicaMarkOf(url string) (replicaMark, bool) {
	replicaQueues.Lock()
	defer replicaQueues.Unlock()
	mark, ok := replicaQueues.marks[url]
	return mark, ok
}

func setReplicaMark(url string, mark replicaMark) {
	replicaQueues.Lock()
	defer replicaQueues.Unlock()
	replicaQueues.marks[url] = mark
}

func cleanReplicaMark(t *testing.T, url string) {
	t.Cleanup(func() {
		replicaQueues.Lock()
		defer replicaQueues.Unlock()
		delete(replicaQueues.marks, url)
	})
}

func newReplicaQueueTest(t *testing.T, vid needle.VolumeId) *replicaQueueTest {
	tc := &replicaQueueTest{vid: vid}
	tc.state.Store("")
	replica := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tc.writes.Add(1)
		time.Sleep(time.Duration(tc.delay.Load()))
		if v := tc.state.Load().(string); v != "" {
			w.Header().Set(util_http.ReplicaStateHeader, v)
		}
		tc.answered.Store(time.Now())
		if tc.busy.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"upload limit"}`))
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"size":1}`))
	}))
	t.Cleanup(replica.Close)
	tc.closeReplica = replica.Close
	tc.replicaUrl = strings.TrimPrefix(replica.URL, "http://")
	cleanReplicaMark(t, tc.replicaUrl)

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
	tc.state.Store("behind;wait=60.000")
	tc.delay.Store(int64(50 * time.Millisecond))

	if err := tc.write(t, 1); err != nil {
		t.Fatalf("first write: %v", err)
	}
	if got := tc.writes.Load(); got != 1 {
		t.Fatalf("replica received %d writes, want 1", got)
	}
	// The replica measured as it answered: the time the forward took to be
	// answered is not taken off the report.
	mark, ok := replicaMarkOf(tc.replicaUrl)
	if !ok {
		t.Fatal("the replica's report was not recorded")
	}
	if until, answered := mark.until, tc.answered.Load().(time.Time); until.Before(answered.Add(time.Minute)) {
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
	tc.state.Store("")
	tc.delay.Store(0)
	setReplicaMark(tc.replicaUrl, replicaMark{until: time.Now().Add(-time.Millisecond)})
	if err := tc.write(t, 3); err != nil {
		t.Fatalf("write after the excess passed: %v", err)
	}
	if got := tc.writes.Load(); got != 2 {
		t.Errorf("replica received %d writes, want 2", got)
	}
	if _, ok := replicaMarkOf(tc.replicaUrl); ok {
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
	noteReplicaAnswer("127.0.0.1:8080", time.Now(), time.Minute)
	cleanReplicaMark(t, "127.0.0.1:8080")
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

// replicaWait is how long a write to a volume replicated to url is refused, 0
// when it is admitted. It gives back the probe it was.
func replicaWait(t *testing.T, url string, now time.Time) time.Duration {
	t.Helper()
	probes, err := admitToReplicas([]operation.Location{{Url: url}}, now)
	for _, probe := range probes {
		probe.end(now)
	}
	var behind *ReplicaQueueError
	if err != nil && (!errors.As(err, &behind) || behind.Replica != url) {
		t.Fatalf("admitToReplicas = %v, want a refusal for %s", err, url)
	}
	if err == nil {
		return 0
	}
	return behind.Wait
}

func TestNoteReplicaAnswerKeepsTheLaterReport(t *testing.T) {
	const url = "replica-queue-test:8080"
	cleanReplicaMark(t, url)
	now := time.Now()

	noteReplicaAnswer(url, now, 10*time.Second)
	noteReplicaAnswer(url, now, time.Second)
	noteReplicaAnswer(url, now, 0)
	if got := replicaWait(t, url, now); got != 10*time.Second {
		t.Errorf("wait = %v, want the longer report kept", got)
	}
	noteReplicaAnswer(url, now, 20*time.Second)
	if got := replicaWait(t, url, now); got != 20*time.Second {
		t.Errorf("wait = %v, want the later end", got)
	}
	if got := replicaWait(t, url, now.Add(21*time.Second)); got != 0 {
		t.Errorf("wait after the end = %v, want 0", got)
	}
	if _, ok := replicaMarkOf(url); ok {
		t.Error("an ended report must be forgotten")
	}
	noteReplicaAnswer(url, now, 0)
	if _, ok := replicaMarkOf(url); ok {
		t.Error("an answer that does not say behind must not be recorded")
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
		setReplicaMark(tc.replicaUrl, replicaMark{probeAt: time.Now().Add(-time.Millisecond), silent: true})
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
	if _, ok := replicaMarkOf(tc.replicaUrl); ok {
		t.Error("an answer must clear the mark")
	}
}

// Without a -concurrentUploadLimitMB a timed-out forward changes nothing for
// the next write.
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

// A connection the replica refuses says nothing about its speed: only a
// forward that ran into its bound marks a replica.
func TestReplicatedWriteDoesNotMarkARefusedConnection(t *testing.T) {
	MarkSilentReplicas(true)
	t.Cleanup(func() { MarkSilentReplicas(false) })
	tc := newReplicaQueueTest(t, 36)
	tc.closeReplica()
	if err := tc.write(t, 1); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("write = %v, want a connection failure", err)
	}
	if mark, ok := replicaMarkOf(tc.replicaUrl); ok {
		t.Errorf("mark = %+v, want none", mark)
	}

	// Neither does it end a silence: the next write is a probe again.
	setReplicaMark(tc.replicaUrl, replicaMark{probeAt: time.Now().Add(-time.Millisecond), silent: true})
	if err := tc.write(t, 2); err == nil || errors.Is(err, ErrorWriteRefused) {
		t.Fatalf("probe = %v, want a connection failure", err)
	}
	if mark, _ := replicaMarkOf(tc.replicaUrl); !mark.silent || mark.probe != nil || mark.probeAt.After(time.Now()) {
		t.Errorf("mark after the failed probe = %+v, want it silent and due a probe", mark)
	}
}

// A replica that refuses a forward with 503 and says it is behind makes the
// primary refuse the next writes before it appends them, whatever the
// primary's own flags. A 503 that does not say so changes nothing.
func TestReplicatedWriteHonoursBehindOnARefusedForward(t *testing.T) {
	tc := newReplicaQueueTest(t, 37)
	tc.busy.Store(true)
	for id := uint64(1); id <= 2; id++ {
		if err := tc.write(t, id); !operation.IsUploadOverloaded(err) || errors.Is(err, ErrorWriteRefused) {
			t.Fatalf("write %d = %v, want the replica's 503", id, err)
		}
	}

	tc.state.Store("behind;wait=60.000")
	if err := tc.write(t, 3); !operation.IsUploadOverloaded(err) {
		t.Fatalf("write 3 = %v, want the replica's 503", err)
	}
	sent, stored := tc.writes.Load(), tc.fileCount(t)
	var behind *ReplicaQueueError
	if err := tc.write(t, 4); !errors.As(err, &behind) || behind.Wait > time.Minute {
		t.Fatalf("write 4 = %v, want it refused for at most 1m", err)
	}
	if tc.writes.Load() != sent || tc.fileCount(t) != stored {
		t.Error("a refused write must not be forwarded or stored")
	}
}

// Any answer ends a silence, a refusal too, unless it says the replica is
// behind: then it is behind for as long as it said.
func TestNoteReplicaAnswerEndsASilence(t *testing.T) {
	const url = "replica-answer-test:8080"
	cleanReplicaMark(t, url)
	now := time.Now()
	setReplicaMark(url, replicaMark{probeAt: now.Add(replicaProbeInterval), silent: true})
	noteReplicaAnswer(url, now, time.Second)
	if mark, _ := replicaMarkOf(url); mark != (replicaMark{until: now.Add(time.Second)}) {
		t.Errorf("mark after an answer that says behind = %+v, want behind for 1s", mark)
	}
	setReplicaMark(url, replicaMark{probeAt: now.Add(replicaProbeInterval), silent: true})
	noteReplicaAnswer(url, now, 0)
	if mark, ok := replicaMarkOf(url); ok {
		t.Errorf("mark after an answer = %+v, want none", mark)
	}
}

// A forward that times out does not shorten what the replica reported, nor
// does the answer that ends the silence.
func TestNoteReplicaSilentKeepsTheReport(t *testing.T) {
	const url = "replica-silent-report-test:8080"
	cleanReplicaMark(t, url)
	MarkSilentReplicas(true)
	t.Cleanup(func() { MarkSilentReplicas(false) })
	now := time.Now()
	noteReplicaAnswer(url, now, time.Minute)
	noteReplicaSilent(url, now.Add(10*time.Second), nil)
	if got := replicaWait(t, url, now.Add(45*time.Second)); got != 15*time.Second {
		t.Errorf("wait once the silence is due a probe = %v, want the 15s left of the report", got)
	}
	noteReplicaAnswer(url, now.Add(45*time.Second), time.Second)
	if got := replicaWait(t, url, now.Add(50*time.Second)); got != 10*time.Second {
		t.Errorf("wait after an answer = %v, want the 10s left of the report", got)
	}
	if got := replicaWait(t, url, now.Add(time.Minute)); got != 0 {
		t.Errorf("wait after the report = %v, want 0", got)
	}
}

func TestAdmitToReplicasLetsOneProbeThrough(t *testing.T) {
	const url = "replica-probe-test:8080"
	cleanReplicaMark(t, url)
	MarkSilentReplicas(true)
	t.Cleanup(func() { MarkSilentReplicas(false) })
	now := time.Now()
	locations := []operation.Location{{Url: url}}
	if probes, err := admitToReplicas(locations, now); probes != nil || err != nil {
		t.Errorf("unmarked replica: %v, %v, want admitted without a probe", probes, err)
	}
	noteReplicaSilent(url, now, nil)
	if got := replicaWait(t, url, now); got != replicaProbeInterval {
		t.Errorf("wait after a timeout = %v, want %v", got, replicaProbeInterval)
	}
	due := now.Add(replicaProbeInterval)
	probes, err := admitToReplicas(locations, due)
	if err != nil || probes[url] == nil {
		t.Fatalf("first write when due: %v, %v, want it to be the probe", probes, err)
	}
	if got := replicaWait(t, url, due); got != replicaProbeInterval {
		t.Errorf("second write: wait %v, want %v", got, replicaProbeInterval)
	}

	// A large write can be out for longer than the interval: still no other.
	late := due.Add(2 * replicaProbeInterval)
	if got := replicaWait(t, url, late); got != time.Second {
		t.Errorf("wait while the probe is out = %v, want 1s", got)
	}
	// Nor when a forward sent before the replica was marked times out.
	noteReplicaSilent(url, late, nil)
	if mark, _ := replicaMarkOf(url); mark.probe != probes[url] {
		t.Errorf("mark = %+v, want the probe still out", mark)
	}

	// The probe's own timeout starts the interval again.
	noteReplicaSilent(url, late, probes[url])
	endProbes(probes)
	if got := replicaWait(t, url, late); got != replicaProbeInterval {
		t.Errorf("wait after the probe timed out = %v, want %v", got, replicaProbeInterval)
	}
	noteReplicaAnswer(url, late, 0)
	if got := replicaWait(t, url, late); got != 0 {
		t.Errorf("wait after an answer = %v, want 0", got)
	}
}

// A write refused for one replica does not use up another's probe.
func TestAdmitToReplicasClaimsNoProbeForARefusedWrite(t *testing.T) {
	const silent, behind = "replica-silent-test:8080", "replica-behind-test:8080"
	cleanReplicaMark(t, silent)
	cleanReplicaMark(t, behind)
	now := time.Now()
	setReplicaMark(silent, replicaMark{probeAt: now, silent: true})
	noteReplicaAnswer(behind, now, time.Second)
	locations := []operation.Location{{Url: silent}, {Url: behind}}

	var refusal *ReplicaQueueError
	if _, err := admitToReplicas(locations, now); !errors.As(err, &refusal) || refusal.Replica != behind {
		t.Fatalf("refusal = %v, want it for %s", err, behind)
	}
	if mark, _ := replicaMarkOf(silent); mark.probe != nil {
		t.Errorf("mark = %+v, want its probe free", mark)
	}
	probes, err := admitToReplicas(locations, now.Add(time.Second))
	if err != nil || len(probes) != 1 || probes[silent] == nil {
		t.Errorf("probes = %v, %v, want the silent replica's", probes, err)
	}
}
