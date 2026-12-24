package topology

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
)

// replicaQueues remembers, per replica server (its location URL), until when
// that server is behind on writes: it reported that it is
// (util_http.ReplicaStateHeader), or it let a forward time out. A
// primary forwards every write it accepted, and a replica refuses a forward
// only once it is over its byte limit, so without this a replica on a slower
// disk than its primaries is sent more than it can write and every write
// through it ends at the forward's deadline. With it, the primary refuses new
// client writes for that replica's volumes, before appending anything, until
// the replica has caught up; the client retries, and its next assignment can
// land on a volume that is not behind.
var replicaQueues = struct {
	sync.Mutex
	marks map[string]replicaMark
}{marks: make(map[string]replicaMark)}

type replicaMark struct {
	// until is when the time the replica reported ends, zero without a report.
	until time.Time
	// silent marks a replica whose forward timed out. It counts as fully
	// behind until it answers one. As nothing would be sent to it while its
	// writes are refused, one write goes through as a probe at probeAt, once
	// its report has ended as well.
	silent  bool
	probeAt time.Time
	// probe is the write out to a silent replica, nil when there is none.
	// The others are refused until it ends, however long that takes.
	probe *replicaProbe
}

// replicaProbe is the one write let through to a silent replica.
type replicaProbe struct{ url string }

// replicaProbeInterval is how long writes to a silent replica are refused
// before one goes through as a probe.
const replicaProbeInterval = 30 * time.Second

// markSilentReplicas says whether a forward that times out marks its replica.
var markSilentReplicas atomic.Bool

// MarkSilentReplicas sets whether this process, as a primary, counts a
// replica whose forward timed out as behind on writes until it answers again.
func MarkSilentReplicas(on bool) { markSilentReplicas.Store(on) }

// noteReplicaAnswer records that the replica at url answered a forward at
// received, with success or not, and reported being behind by wait, 0 when it
// did not. Any answer ends a silence. The replica measures when it answers, so
// the time the forward spent on the way and in the replica's queue does not
// count against the report. An earlier report that reaches further stays.
func noteReplicaAnswer(url string, received time.Time, wait time.Duration) {
	replicaQueues.Lock()
	defer replicaQueues.Unlock()
	mark := replicaMark{until: replicaQueues.marks[url].until}
	if until := received.Add(wait); until.After(mark.until) {
		mark.until = until
	}
	if mark.until.After(received) {
		replicaQueues.marks[url] = mark
	} else {
		delete(replicaQueues.marks, url)
	}
}

// noteReplicaSilent records that a forward to the replica at url timed out. The
// time the replica reported before still counts.
// probe is set when that forward was the probe; another one, sent before the
// replica was marked, does not end a probe that is still out.
func noteReplicaSilent(url string, now time.Time, probe *replicaProbe) {
	if !markSilentReplicas.Load() {
		return
	}
	replicaQueues.Lock()
	defer replicaQueues.Unlock()
	mark := replicaQueues.marks[url]
	if mark.probe != nil && mark.probe != probe {
		return
	}
	replicaQueues.marks[url] = replicaMark{until: mark.until, silent: true, probeAt: now.Add(replicaProbeInterval)}
}

// wait is how much longer writes are refused. A probe can be out for longer
// than replicaProbeInterval, as a large write gets a longer bound.
func (m replicaMark) wait(now time.Time) time.Duration {
	wait := max(m.until.Sub(now), 0)
	if m.silent {
		wait = max(wait, m.probeAt.Sub(now))
	}
	if m.probe != nil {
		wait = max(wait, time.Second)
	}
	return wait
}

// admitToReplicas refuses a client write whose volume has a replica that is
// behind. A write it admits is the probe of each of those replicas that is
// silent and due one; the caller ends the probes when the write is over.
func admitToReplicas(locations []operation.Location, now time.Time) (probes map[string]*replicaProbe, err error) {
	replicaQueues.Lock()
	defer replicaQueues.Unlock()
	// All are checked before any probe is claimed, so that a write refused for
	// one replica does not use up another's.
	for _, location := range locations {
		mark, marked := replicaQueues.marks[location.Url]
		if !marked {
			continue
		}
		if wait := mark.wait(now); wait > 0 {
			return nil, &ReplicaQueueError{Replica: location.Url, Wait: wait}
		}
		if !mark.silent {
			delete(replicaQueues.marks, location.Url)
		}
	}
	for _, location := range locations {
		if !replicaQueues.marks[location.Url].silent {
			continue
		}
		if probes == nil {
			probes = make(map[string]*replicaProbe)
		}
		probe := &replicaProbe{url: location.Url}
		probes[location.Url] = probe
		replicaQueues.marks[location.Url] = replicaMark{silent: true, probeAt: now.Add(replicaProbeInterval), probe: probe}
	}
	return probes, nil
}

// end makes the replica due another probe when this one ended without an
// answer or a timeout: its connection failed, or the write did.
func (p *replicaProbe) end(now time.Time) {
	replicaQueues.Lock()
	defer replicaQueues.Unlock()
	if mark := replicaQueues.marks[p.url]; mark.probe == p {
		replicaQueues.marks[p.url] = replicaMark{silent: true, probeAt: now}
	}
}

func endProbes(probes map[string]*replicaProbe) {
	for _, probe := range probes {
		probe.end(time.Now())
	}
}

// ReplicaQueueError refuses a client write, before anything is appended,
// because a replica of its volume is behind (replicaQueues). It wraps
// ErrorWriteRefused; the volume server answers it 503 with Retry-After Wait.
type ReplicaQueueError struct {
	Replica string
	Wait    time.Duration
}

func (e *ReplicaQueueError) Error() string {
	return fmt.Sprintf("replica %s is behind on writes for %v more", e.Replica, e.Wait.Round(time.Millisecond))
}

func (e *ReplicaQueueError) Unwrap() error { return ErrorWriteRefused }
