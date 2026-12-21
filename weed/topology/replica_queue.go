package topology

import (
	"fmt"
	"sync"
	"time"
)

// replicaQueues remembers, per replica server (its location URL), until when
// that server reported holding more uploads than it finishes within its
// -uploadQueueTime. A primary forwards every write it accepted, and a replica
// never refuses a forward, so without this a replica on a slower disk than its
// primaries is sent more than it can write and every write through it ends at
// the forward's deadline. With it, the primary refuses new client writes for
// that replica's volumes, before appending anything, until the replica has
// worked off what it reported; the client retries, and its next assignment can
// land on a volume that is not behind.
var replicaQueues sync.Map // string -> time.Time

// noteReplicaQueue records that the replica at url, in an answer received
// at received, reported being excess beyond its target: it is behind until
// received+excess. The replica measures when it answers, so the time the
// forward spent on the way and in the replica's queue does not count against
// the report. An earlier, later-reaching report does not shorten a later one.
func noteReplicaQueue(url string, received time.Time, excess time.Duration) {
	if excess <= 0 {
		return
	}
	until := received.Add(excess)
	for {
		prev, loaded := replicaQueues.LoadOrStore(url, until)
		if !loaded {
			return
		}
		if !until.After(prev.(time.Time)) || replicaQueues.CompareAndSwap(url, prev, until) {
			return
		}
	}
}

// replicaQueueWait is how much longer the replica at url is behind, 0 when it
// is not.
func replicaQueueWait(url string, now time.Time) time.Duration {
	v, ok := replicaQueues.Load(url)
	if !ok {
		return 0
	}
	wait := v.(time.Time).Sub(now)
	if wait <= 0 {
		replicaQueues.CompareAndDelete(url, v)
		return 0
	}
	return wait
}

// ReplicaQueueError refuses a client write, before anything is appended,
// because a replica of its volume reported being behind. It wraps
// ErrorWriteRefused; the volume server answers it 503 with Retry-After Wait.
type ReplicaQueueError struct {
	Replica string
	Wait    time.Duration
}

func (e *ReplicaQueueError) Error() string {
	return fmt.Sprintf("replica %s is behind on writes for %v more", e.Replica, e.Wait.Round(time.Millisecond))
}

func (e *ReplicaQueueError) Unwrap() error { return ErrorWriteRefused }
