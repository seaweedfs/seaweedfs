package page_writer

import (
	"sync"
	"sync/atomic"
	"time"
)

const (
	// softThresholdRatio is the fraction of cap at which soft throttling begins.
	// At this level, writes sleep briefly to let uploaders drain.
	softThresholdRatio = 0.8
	// hardThresholdRatio is the fraction of cap at which hard throttling kicks in.
	// Writes sleep longer to aggressively slow intake.
	hardThresholdRatio = 0.95
	// softThrottleDelay is the sleep duration when usage exceeds the soft threshold.
	softThrottleDelay = 10 * time.Millisecond
	// hardThrottleDelay is the sleep duration when usage exceeds the hard threshold.
	hardThrottleDelay = 50 * time.Millisecond
)

var (
	// evictIdle is how long nobody has used a chunk that counts as idle.
	evictIdle = 5 * time.Millisecond
	// evictStall is how long no upload has given its bytes back before Reserve stops
	// counting on those under way: they may hang on a server that does not answer.
	evictStall = 5 * time.Second
)

// WriteBufferAccountant enforces a global byte budget across all
// UploadPipeline instances. Callers Reserve chunk-sized slots before
// allocating a page chunk (in memory or on swap) and Release them when
// the chunk is freed. Reserve blocks when the cap would be exceeded,
// providing natural backpressure to the FUSE write path when volume
// uploads stall (e.g. all assigned volumes are full) instead of letting
// the swap file grow without bound.
//
// A nil receiver is treated as "unlimited" for backward compatibility.
type WriteBufferAccountant struct {
	mu            sync.Mutex
	cond          *sync.Cond
	cap           int64 // 0 means unlimited
	used          int64
	softThreshold int64 // pre-computed: cap * softThresholdRatio
	hardThreshold int64 // pre-computed: cap * hardThresholdRatio
	evictor       func(inUse bool) bool
	evicting      bool
	// waiting is what the blocked calls of Reserve ask for, and sealed the part
	// of used that sealed chunks hold, which their uploads give back. due is how
	// much of it to count on: what was sealed in this round. A new round begins
	// when none has come back for evictStall.
	waiting, sealed, due int64
	round                int
	// lastBack is when an upload last gave its bytes back, or, when none was
	// under way, when the next chunk was sealed.
	lastBack time.Time
	// moreIdle is set when the evictor has just sealed an idle chunk, and
	// notIdleAt is when it last found none.
	moreIdle  bool
	notIdleAt time.Time
	// wake is due at wakeAt and lets all blocked calls of Reserve look again.
	wake   *time.Timer
	wakeAt time.Time

	softThrottleCount atomic.Int64
	hardThrottleCount atomic.Int64
}

func NewWriteBufferAccountant(capBytes int64) *WriteBufferAccountant {
	a := &WriteBufferAccountant{
		cap:           capBytes,
		softThreshold: int64(float64(capBytes) * softThresholdRatio),
		hardThreshold: int64(float64(capBytes) * hardThresholdRatio),
	}
	a.cond = sync.NewCond(&a.mu)
	return a
}

// SetEvictor registers a callback that Reserve invokes when the cap would
// otherwise block. The evictor is expected to force-seal at least one
// writable chunk in some UploadPipeline, which turns a pinned-forever
// writable chunk into a sealed chunk that the async uploader drains and
// Releases. Without this hook, workloads that hold many files open for
// write with less-than-chunkSize data in each (e.g. fio 4k randwrite with
// nrfiles * chunkSize > cap) deadlock permanently, because writable chunks
// only seal on close or when they fill.
//
// The evictor returns whether it sealed a chunk. Without inUse it takes none that
// was used within evictIdle: a file being written from start to end has such a
// chunk, and sealed early it is stored in parts.
//
// The evictor must not call Reserve on the same accountant or re-enter
// Reserve transitively — it would deadlock on accountant.mu.
func (a *WriteBufferAccountant) SetEvictor(fn func(inUse bool) bool) {
	if a == nil {
		return
	}
	a.mu.Lock()
	a.evictor = fn
	a.mu.Unlock()
}

// Reserve blocks until n bytes can be accounted for under the cap.
// It must not be called while holding any UploadPipeline lock, or the
// uploader goroutines that eventually call Release will deadlock.
func (a *WriteBufferAccountant) Reserve(n int64) {
	if a == nil || a.cap <= 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	// Graduated backpressure: slow writers before hitting the hard cap.
	// Use projected usage (used + n) so that a single reservation crossing
	// a threshold is throttled immediately rather than on the next call.
	//
	// This runs once per Reserve, not inside the blocking loop below.
	// Once usage reaches the cap, the evictor + cond.Wait is the correct
	// mechanism: it blocks until a sealed chunk upload frees space, which
	// is strictly more efficient than repeated time-based sleeps that
	// cannot free capacity on their own.
	projected := a.used + n
	if projected >= a.hardThreshold && a.used > 0 {
		a.hardThrottleCount.Add(1)
		a.mu.Unlock()
		time.Sleep(hardThrottleDelay)
		a.mu.Lock()
	} else if projected >= a.softThreshold && a.used > 0 {
		a.softThrottleCount.Add(1)
		a.mu.Unlock()
		time.Sleep(softThrottleDelay)
		a.mu.Lock()
	}

	a.waiting += n
	defer func() {
		if a.waiting -= n; a.waiting == 0 {
			a.moreIdle = false
			a.stopWakeLocked()
		}
	}()
	for a.used+n > a.cap && a.used > 0 {
		if a.due > 0 && time.Since(a.lastBack) >= evictStall {
			a.round++
			a.due = 0
		}
		// Before blocking, try to force-seal a writable chunk somewhere so
		// its async upload path will eventually Release a slot. That is not
		// needed while the chunks that upload hold enough for everybody who
		// waits. When they do not, whatever is idle goes, and a chunk in use
		// only if nothing uploads. Single-flight on `evicting` so a stampede
		// of blocked reservers doesn't iterate the fhMap concurrently.
		inUse := a.due == 0
		seal := a.evictor != nil && a.sealed < a.used && (a.due < a.waiting || a.moreIdle)
		if seal && !a.evicting && (inUse || time.Since(a.notIdleAt) >= evictIdle/2) {
			a.runEvictorLocked(inUse)
			// A concurrent Release may have brought used back under the
			// cap during the evict window — re-check before waiting so we
			// do not block on a broadcast that has already fired.
			if a.used+n <= a.cap || a.used == 0 {
				break
			}
			if a.moreIdle {
				continue // with the next one
			}
		}
		wait := evictStall
		if seal {
			wait = evictIdle / 2 // more may be idle by then
		} else if a.due > 0 {
			wait -= time.Since(a.lastBack)
		}
		a.awaitChangeLocked(wait)
	}
	a.used += n
}

// awaitChangeLocked waits for a change to the budget, but no longer than d. All who
// wait share one timer: it wakes every one of them.
func (a *WriteBufferAccountant) awaitChangeLocked(d time.Duration) {
	if at := time.Now().Add(d); a.wake == nil || at.Before(a.wakeAt) {
		a.stopWakeLocked()
		var wake *time.Timer
		wake = time.AfterFunc(d, func() {
			a.mu.Lock()
			defer a.mu.Unlock()
			if a.wake == wake {
				a.wake = nil
			}
			a.cond.Broadcast()
		})
		a.wake, a.wakeAt = wake, at
	}
	a.cond.Wait()
}

func (a *WriteBufferAccountant) stopWakeLocked() {
	if a.wake != nil {
		a.wake.Stop()
		a.wake = nil
	}
}

// runEvictorLocked is called with a.mu held and !a.evicting. It drops the
// lock around the evictor invocation so uploader goroutines (which call
// Release under the same lock) can make progress, and uses defer to
// guarantee the `evicting` flag and the lock are restored even if the
// evictor panics. With inUse, a chunk in use is sealed when none is idle.
func (a *WriteBufferAccountant) runEvictorLocked(inUse bool) {
	evictor := a.evictor
	a.evicting = true
	a.mu.Unlock()
	idle, sealed := false, false
	defer func() {
		a.mu.Lock()
		a.evicting = false
		if a.moreIdle = idle; !idle {
			a.notIdleAt = time.Now()
		}
		if sealed {
			a.cond.Broadcast()
		}
	}()
	idle = evictor(false)
	// Others may have sealed enough while it looked.
	sealed = idle || inUse && !a.uploading() && evictor(true)
}

func (a *WriteBufferAccountant) uploading() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.due > 0
}

func (a *WriteBufferAccountant) Release(n int64) {
	if a == nil || a.cap <= 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.releaseLocked(n)
}

func (a *WriteBufferAccountant) releaseLocked(n int64) {
	a.used = max(a.used-n, 0)
	a.cond.Broadcast()
}

// Sealed records that a sealed chunk holds n of the reserved bytes. Its upload
// gives them back with ReleaseSealed, to which the round returned here goes.
func (a *WriteBufferAccountant) Sealed(n int64) (round int) {
	if a == nil || a.cap <= 0 {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.due == 0 {
		a.lastBack = time.Now()
	}
	a.sealed += n
	a.due += n
	return a.round
}

// ReleaseSealed is Release for bytes recorded with Sealed.
func (a *WriteBufferAccountant) ReleaseSealed(n int64, round int) {
	if a == nil || a.cap <= 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.sealed -= n
	if round == a.round {
		a.due -= n
	}
	a.lastBack = time.Now()
	a.releaseLocked(n)
}

// Used returns the currently reserved byte count (for tests/metrics).
func (a *WriteBufferAccountant) Used() int64 {
	if a == nil || a.cap <= 0 {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.used
}

// SoftThrottleCount returns the number of times soft throttling was triggered.
func (a *WriteBufferAccountant) SoftThrottleCount() int64 {
	if a == nil {
		return 0
	}
	return a.softThrottleCount.Load()
}

// HardThrottleCount returns the number of times hard throttling was triggered.
func (a *WriteBufferAccountant) HardThrottleCount() int64 {
	if a == nil {
		return 0
	}
	return a.hardThrottleCount.Load()
}
