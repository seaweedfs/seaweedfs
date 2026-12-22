package topology

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// replicaQueues remembers, per replica server (its location URL), until when
// that server is behind on writes: it reported holding more uploads than it
// finishes within its -uploadQueueTime, or it let a forward time out. A
// primary forwards every write it accepted, and a replica refuses a forward
// only once it is over its byte limit, so without this a replica on a slower
// disk than its primaries is sent more than it can write and every write
// through it ends at the forward's deadline. With it, the primary refuses new
// client writes for that replica's volumes, before appending anything, until
// the replica has caught up; the client retries, and its next assignment can
// land on a volume that is not behind.
var replicaQueues sync.Map // string -> replicaMark

type replicaMark struct {
	until time.Time
	// silent marks a replica whose forward timed out. It counts as fully
	// behind until it answers one. As nothing would be sent to it while its
	// writes are refused, one write goes through as a probe at until.
	silent bool
}

// replicaProbeInterval is how long writes to a silent replica are refused
// before one goes through as a probe.
const replicaProbeInterval = 30 * time.Second

// markSilentReplicas says whether a forward that times out marks its replica.
var markSilentReplicas atomic.Bool

// MarkSilentReplicas sets whether this process, as a primary, counts a
// replica whose forward timed out as behind on writes until it answers again.
func MarkSilentReplicas(on bool) { markSilentReplicas.Store(on) }

// noteReplicaQueue records that the replica at url, in an answer received
// at received, reported being excess beyond its target: it is behind until
// received+excess. The replica measures when it answers, so the time the
// forward spent on the way and in the replica's queue does not count against
// the report. An earlier, later-reaching report does not shorten a later one.
func noteReplicaQueue(url string, received time.Time, excess time.Duration) {
	if excess <= 0 {
		return
	}
	mark := replicaMark{until: received.Add(excess)}
	for {
		prev, loaded := replicaQueues.LoadOrStore(url, mark)
		if !loaded {
			return
		}
		if !mark.until.After(prev.(replicaMark).until) || replicaQueues.CompareAndSwap(url, prev, mark) {
			return
		}
	}
}

// noteReplicaSilent records that a forward to the replica at url timed out.
func noteReplicaSilent(url string, now time.Time) {
	if markSilentReplicas.Load() {
		replicaQueues.Store(url, replicaMark{until: now.Add(replicaProbeInterval), silent: true})
	}
}

// noteReplicaAnswer records that the replica at url answered a forward, with
// success or not: it is no longer silent.
func noteReplicaAnswer(url string) {
	if v, ok := replicaQueues.Load(url); ok && v.(replicaMark).silent {
		replicaQueues.CompareAndDelete(url, v)
	}
}

// replicaQueueWait is how much longer the replica at url is behind, 0 when it
// is not, or when a silent one is due a probe.
func replicaQueueWait(url string, now time.Time) time.Duration {
	v, ok := replicaQueues.Load(url)
	if !ok {
		return 0
	}
	mark := v.(replicaMark)
	wait := mark.until.Sub(now)
	if wait <= 0 {
		if !mark.silent {
			replicaQueues.CompareAndDelete(url, v)
		}
		return 0
	}
	return wait
}

// claimReplicaProbe is called for a write about to be forwarded to the replica
// at url. When that replica is silent and due a probe, the first caller gets 0
// and is the probe, and the others get the wait until the next one.
func claimReplicaProbe(url string, now time.Time) time.Duration {
	v, ok := replicaQueues.Load(url)
	if !ok || !v.(replicaMark).silent {
		return 0
	}
	if v.(replicaMark).until.After(now) || !replicaQueues.CompareAndSwap(url, v, replicaMark{until: now.Add(replicaProbeInterval), silent: true}) {
		return replicaQueueWait(url, now)
	}
	return 0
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
