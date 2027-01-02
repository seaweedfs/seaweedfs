package cluster

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"google.golang.org/grpc"
)

type LockClient struct {
	grpcDialOption grpc.DialOption
	// RequestContext, when set before using the client, supplies per-attempt
	// metadata for lock, renewal and unlock RPCs. Generic clients retain their
	// existing authority when it is nil.
	RequestContext func(context.Context) context.Context
	// TokenSource supplies per-call filer authorization. A nil source preserves
	// the existing anonymous behavior.
	TokenSource security.FilerTokenSource
	// ContendedPause, when set before using the client, is the first pause
	// of a blocking acquisition after another owner answers for the lock;
	// each further such answer doubles it up to lockRetryPause, with jitter.
	// Zero keeps the fixed lockRetryPause.
	ContendedPause time.Duration
	// ReleaseWait, when set before using the client, has a blocking
	// acquisition ask the lock server to hold each attempt that finds the
	// lock owned up to this long and grant it at its release. A waiter
	// then takes a lock its holder keeps coming back for at its next
	// release instead of only when a poll lands between two holds. A server
	// that answers at once is polled as without it.
	ReleaseWait time.Duration
	// NoServerWait, when set before using the client, is how long a blocking
	// acquisition goes on while no filer gives or refuses the lock, for a
	// caller that can do without. Zero keeps noLockServerRetryPeriod.
	NoServerWait    time.Duration
	maxLockDuration time.Duration
	sleepDuration   time.Duration
	seedFiler       pb.ServerAddress

	// ring is an optional client-side view of the filer lock hash ring. When
	// populated, a new lock starts at the key's primary filer instead of the
	// seed filer, avoiding the seed->primary forward hop. A stale view stays
	// correct: the filer forwards to the real primary as a fallback.
	ringMu      sync.RWMutex
	ring        *lock_manager.HashRing
	ringServers []pb.ServerAddress
	ringVersion int64
	dropped     map[string]bool // http addresses of filers that an earlier ring had and this one has not

	// priorRing is the ring before the most recent change, kept for priorWindow so a
	// route-by-key caller can consult a just-moved key's previous owner during a
	// rebalance. Mirrors the master's lock_manager.LockRing.PriorOwner cooling-off.
	priorRing     *lock_manager.HashRing
	ringChangedAt time.Time
	priorWindow   time.Duration

	// noLockServerRetryPeriod bounds retries when every filer reports "no
	// lock server found": an empty lock ring is a systemic fault that waiting
	// on a lock holder cannot resolve, unlike ordinary contention. The bound
	// is long enough to ride out a master leader change (ring reset + fresh
	// snapshot) but short enough that a write fails instead of hanging
	// forever.
	noLockServerRetryPeriod time.Duration

	// lockRpcTimeout bounds a single DistributedLock attempt: a ring member
	// reachable from the masters but not from this filer would otherwise
	// block an attempt on the TCP connect timeout, far past
	// noLockServerRetryPeriod.
	lockRpcTimeout time.Duration

	// via, when set, carries every lock RPC instead of a dial to the lock's
	// host; its filer forwards each one to the lock's primary.
	via filer_pb.SeaweedFilerClient
}

func NewLockClient(grpcDialOption grpc.DialOption, seedFiler pb.ServerAddress) *LockClient {
	return &LockClient{
		grpcDialOption:          grpcDialOption,
		maxLockDuration:         5 * time.Second,
		sleepDuration:           2473 * time.Millisecond,
		seedFiler:               seedFiler,
		priorWindow:             5 * time.Second,
		noLockServerRetryPeriod: 15 * time.Second,
		lockRpcTimeout:          10 * time.Second,
	}
}

// NewLockClientVia is a LockClient whose locks are taken, renewed and released
// through client, for a caller that holds a filer client but no address.
func NewLockClientVia(client filer_pb.SeaweedFilerClient) *LockClient {
	lc := NewLockClient(nil, "")
	lc.via = client
	return lc
}

var errLockHostNotReached = errors.New("the masters dropped the filer before it was reached")

// withFiler makes a request to host. When the host is gone, gRPC tries for 20 seconds
// to connect to it: this stops with errLockHostNotReached once the masters have dropped
// the filer from the ring.
func (lc *LockClient) withFiler(host pb.ServerAddress, grpcDialOption grpc.DialOption, timeout time.Duration, fn func(context.Context, filer_pb.SeaweedFilerClient) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if lc.RequestContext != nil {
		ctx = lc.RequestContext(ctx)
	}
	if lc.via != nil {
		return fn(ctx, lc.via)
	}
	return pb.WithGrpcClient(context.Background(), false, 0, func(conn *grpc.ClientConn) error {
		if !pb.AwaitGrpcConnection(ctx, conn, func() bool { return !lc.ringDropped(host) }) {
			return errLockHostNotReached
		}
		return fn(ctx, filer_pb.NewSeaweedFilerClient(security.WithFilerClientAuth(conn, lc.TokenSource)))
	}, host.ToGrpcAddress(), false, grpcDialOption)
}

// SetRing mirrors the master's LockRingUpdate so the client computes the same
// primary the filers do. A non-zero version at or below the current one is
// ignored once a ring exists, dropping reordered and redundant broadcasts;
// version 0 always applies (bootstrap).
func (lc *LockClient) SetRing(servers []pb.ServerAddress, version int64) {
	lc.ringMu.Lock()
	defer lc.ringMu.Unlock()
	if version != 0 && version <= lc.ringVersion && lc.ring != nil {
		return
	}
	lc.ringVersion = version
	sorted := slices.Clone(servers)
	slices.Sort(sorted)
	if slices.Equal(sorted, lc.ringServers) {
		return
	}
	if lc.dropped == nil {
		lc.dropped = make(map[string]bool)
	}
	for _, server := range lc.ringServers {
		lc.dropped[server.ToHttpAddress()] = true
	}
	for _, server := range sorted {
		delete(lc.dropped, server.ToHttpAddress())
	}
	lc.ringServers = sorted
	// Build a fresh ring (not an in-place mutation) so the outgoing ring survives as
	// priorRing with its own servers for the cooling-off window.
	newRing := lock_manager.NewHashRing(lock_manager.DefaultVnodeCount)
	newRing.SetServers(sorted)
	if lc.ring != nil {
		lc.priorRing = lc.ring
		lc.ringChangedAt = time.Now()
	}
	lc.ring = newRing
}

// ResetRing clears only the version gate so the first update from a
// different master applies unconditionally: ring versions are per-master
// monotonic and a high version accepted from a former leader must not
// reject the new leader's snapshot. The last ring keeps routing during the
// gap rather than falling back to the seed filer, and the arriving ring
// becomes the prior ring for the cooling-off window.
func (lc *LockClient) ResetRing() {
	lc.ringMu.Lock()
	defer lc.ringMu.Unlock()
	lc.ringVersion = 0
}

// hostForKey returns the filer that should own key per the current ring view,
// falling back to the seed filer when no view has been received yet.
func (lc *LockClient) hostForKey(key string) pb.ServerAddress {
	lc.ringMu.RLock()
	defer lc.ringMu.RUnlock()
	if lc.ring == nil {
		return lc.seedFiler
	}
	if primary := lc.ring.GetPrimary(key); primary != "" {
		return primary
	}
	return lc.seedFiler
}

// ringDropped tells whether the masters took filer out of the ring. A filer that never
// was in it, such as a seed filer given by another name, was not.
func (lc *LockClient) ringDropped(filer pb.ServerAddress) bool {
	lc.ringMu.RLock()
	defer lc.ringMu.RUnlock()
	return lc.dropped[filer.ToHttpAddress()]
}

// PrimaryForKey returns the ring owner for key, or "" before any ring arrives.
// Unlike hostForKey it does not fall back to the seed, so a route-by-key caller
// stays on the distributed lock until the ring is known.
func (lc *LockClient) PrimaryForKey(key string) pb.ServerAddress {
	lc.ringMu.RLock()
	defer lc.ringMu.RUnlock()
	if lc.ring == nil {
		return ""
	}
	return lc.ring.GetPrimary(key)
}

// PriorOwnerForKey returns key's owner from the prior ring while a rebalance is
// within the cooling-off window and ownership actually moved, else "". Lets a
// route-by-key reader consult a just-moved key's previous owner before the new
// owner's NotFound is final (the new owner may not have replicated the key yet).
func (lc *LockClient) PriorOwnerForKey(key string) pb.ServerAddress {
	lc.ringMu.RLock()
	defer lc.ringMu.RUnlock()
	if lc.ring == nil || lc.priorRing == nil {
		return ""
	}
	if time.Since(lc.ringChangedAt) > lc.priorWindow {
		return ""
	}
	current := lc.ring.GetPrimary(key)
	prior := lc.priorRing.GetPrimary(key)
	if prior != "" && prior != current {
		return prior
	}
	return ""
}

type LiveLock struct {
	generation          int64 // fencing token from the lock server; MUST stay first so the 64-bit atomic ops stay 8-byte aligned on 32-bit ARM
	key                 string
	tokenMu             sync.Mutex // guards renewToken, which the renewal goroutine rotates
	renewToken          string
	expireAtNs          int64
	hostFiler           pb.ServerAddress
	sentAt              time.Time // when the last lock request was sent
	cancelCh            chan struct{}
	renewalDone         chan struct{} // closed when the renewal goroutine exits; nil if there is none
	grpcDialOption      grpc.DialOption
	isLocked            int32 // 0 = unlocked, 1 = locked; use atomic operations
	self                string
	lc                  *LockClient
	owner               atomic.Pointer[string] // read by other goroutines through LockOwner
	lockTTL             time.Duration
	consecutiveFailures int             // Track connection failures to trigger fallback
	acquireDone         <-chan struct{} // ends the waits of a blocking acquisition; nil after it
	acquiring           bool            // set during a blocking acquisition
	contended           int             // "already owned" answers during this acquisition
}

// NewShortLivedLock creates a lock that lasts for lockTTL unless it is
// released before; it is not renewed.
// It returns nil when the lock cannot be acquired because no lock server
// exists; ordinary contention is still waited out.
func (lc *LockClient) NewShortLivedLock(key string, owner string, lockTTL time.Duration) (lock *LiveLock) {
	lock = &LiveLock{
		key:            key,
		hostFiler:      lc.hostForKey(key),
		cancelCh:       make(chan struct{}),
		expireAtNs:     time.Now().Add(lockTTL).UnixNano(),
		grpcDialOption: lc.grpcDialOption,
		self:           owner,
		lc:             lc,
	}
	if err := lock.retryUntilLocked(context.Background(), lockTTL, 0); err != nil {
		glog.Warningf("create lock %s: %v", key, err)
		return nil
	}
	return
}

// NewBlockingLongLivedLock blocks until the lock is acquired, then starts a
// background renewal goroutine that keeps the lock alive. This combines the
// synchronous acquisition of NewShortLivedLock with the auto-renewal of
// StartLongLivedLock. Release with Stop().
func (lc *LockClient) NewBlockingLongLivedLock(key, owner string, lockTTL time.Duration) *LiveLock {
	lock, err := lc.NewBlockingLongLivedLockWithin(key, owner, lockTTL, 0)
	if err != nil {
		glog.Warningf("create lock %s: %v", key, err)
		return nil
	}
	return lock
}

// NewBlockingLongLivedLockWithin is NewBlockingLongLivedLock that gives up once
// another owner has held the lock for maxWait. Zero waits without bound.
func (lc *LockClient) NewBlockingLongLivedLockWithin(key, owner string, lockTTL, maxWait time.Duration) (*LiveLock, error) {
	return lc.NewBlockingLongLivedLockContext(context.Background(), key, owner, lockTTL, maxWait)
}

// NewBlockingLongLivedLockContext is NewBlockingLongLivedLockWithin that also
// stops waiting when ctx ends. Renewal and Stop do not use ctx.
func (lc *LockClient) NewBlockingLongLivedLockContext(ctx context.Context, key, owner string, lockTTL, maxWait time.Duration) (*LiveLock, error) {
	if lockTTL == 0 {
		lockTTL = lock_manager.LiveLockTTL
	}
	lock := &LiveLock{
		key:            key,
		hostFiler:      lc.hostForKey(key),
		cancelCh:       make(chan struct{}),
		expireAtNs:     time.Now().Add(lockTTL).UnixNano(),
		grpcDialOption: lc.grpcDialOption,
		self:           owner,
		lc:             lc,
		lockTTL:        lockTTL,
	}
	if err := lock.retryUntilLocked(ctx, lockTTL, maxWait); err != nil {
		return nil, err
	}
	// Start renewal goroutine using a ticker for interruptible sleep
	lock.renewalDone = make(chan struct{})
	go func() {
		defer close(lock.renewalDone)
		renewInterval := lockTTL / 2
		ticker := time.NewTicker(renewInterval)
		defer ticker.Stop()
		for {
			select {
			case <-lock.cancelCh:
				return
			case <-ticker.C:
				if err := lock.AttemptToLock(lockTTL); err != nil {
					glog.V(0).Infof("lock renewal failed for %s: %v", key, err)
					atomic.StoreInt32(&lock.isLocked, 0)
				}
			}
		}
	}()
	return lock, nil
}

// StartLongLivedLock starts a goroutine to lock the key and returns immediately.
// lockTTL specifies how long the lock should be held. The renewal interval is
// automatically derived as lockTTL / 2 to ensure timely renewals.
func (lc *LockClient) StartLongLivedLock(key string, owner string, onLockOwnerChange func(newLockOwner string), lockTTL time.Duration) (lock *LiveLock) {
	lock = &LiveLock{
		key:            key,
		hostFiler:      lc.hostForKey(key),
		cancelCh:       make(chan struct{}),
		expireAtNs:     time.Now().Add(lockTTL).UnixNano(),
		grpcDialOption: lc.grpcDialOption,
		self:           owner,
		lc:             lc,
		lockTTL:        lockTTL,
	}
	if lock.lockTTL == 0 {
		lock.lockTTL = lock_manager.LiveLockTTL
	}
	lock.renewalDone = make(chan struct{})
	go func() {
		defer close(lock.renewalDone)
		renewInterval := lock.lockTTL / 2
		isLocked := false
		lockOwner := ""
		for {
			// Check for cancellation BEFORE attempting to lock to avoid race condition
			// where Stop() is called after sleep but before lock attempt
			select {
			case <-lock.cancelCh:
				return
			default:
			}

			if isLocked {
				if err := lock.AttemptToLock(lock.lockTTL); err != nil {
					glog.V(0).Infof("Lost lock %s: %v", key, err)
					isLocked = false
					atomic.StoreInt32(&lock.isLocked, 0)
				}
			} else {
				if err := lock.AttemptToLock(lock.lockTTL); err == nil {
					isLocked = true
					// Note: AttemptToLock already sets lock.isLocked atomically on success
				}
			}
			if lockOwner != lock.LockOwner() && lock.LockOwner() != "" {
				glog.V(0).Infof("Lock owner changed from %s to %s", lockOwner, lock.LockOwner())
				onLockOwnerChange(lock.LockOwner())
				lockOwner = lock.LockOwner()
			}
			// Sleep until the next attempt, but wake immediately on Stop() so
			// the goroutine exits and closes renewalDone before Stop()'s bounded
			// wait elapses. An uninterruptible sleep here (up to 5*renewInterval
			// when unlocked) can outlast that wait and break the shutdown
			// synchronization.
			sleepFor := renewInterval
			if !isLocked {
				sleepFor = 5 * renewInterval
			}
			timer := time.NewTimer(sleepFor)
			select {
			case <-lock.cancelCh:
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()
	return
}

// retryUntilLocked blocks until the lock is acquired, polling at the steady
// short cadence that AttemptToLock already enforces on contention (~1s). It
// deliberately avoids util.RetryUntil's exponential backoff (which grows to
// several seconds): when a holder on another mount releases the lock, the
// waiter must pick it up promptly, otherwise cross-mount write handoff stalls
// long enough to time out clients.
func (lock *LiveLock) retryUntilLocked(ctx context.Context, lockDuration, maxWait time.Duration) error {
	lock.acquireDone, lock.acquiring, lock.contended = ctx.Done(), true, 0
	defer func() { lock.acquireDone, lock.acquiring = nil, false }()
	started := time.Now()
	window := lock.lc.noLockServerRetryPeriod
	if lock.lc.NoServerWait > 0 {
		window = lock.lc.NoServerWait
	}
	// The retry window bounds the attempts against one route: the clock
	// starts before the first attempt and each attempt gets what is left
	// of it. A spent window on a non-seed target falls back to the seed
	// filer — which can forward to the real owner — and that route gets
	// its own window, so a reachable fallback is always tried.
	unavailableSince := time.Now()
	// The seed route gets one fresh window per acquisition: the seed can
	// redirect back to a dead primary via LockHostMovedTo, and refilling the
	// window on every return to the seed would make that cycle unbounded.
	seedRetried := false
	var err error
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fmt.Errorf("lock %s: %w", lock.key, ctxErr)
		}
		attemptTimeout := lock.lc.lockRpcTimeout
		if remaining := window - time.Since(unavailableSince); remaining < attemptTimeout {
			if remaining <= 0 {
				if lock.hostFiler.Equals(lock.lc.seedFiler) || seedRetried {
					if err == nil {
						err = fmt.Errorf("lock %s: no lock server granted within %s", lock.key, window)
					}
					return err
				}
				glog.V(0).Infof("LOCK: no response within %s for key=%s filer=%s, falling back to seed filer=%s",
					window, lock.key, lock.hostFiler, lock.lc.seedFiler)
				lock.hostFiler = lock.lc.seedFiler
				seedRetried = true
				unavailableSince = time.Now()
				continue
			}
			attemptTimeout = remaining
		}
		hostBefore := lock.hostFiler
		var granted bool
		granted, err = lock.attemptToLockWithin(lockDuration, attemptTimeout)
		if err == nil {
			if granted {
				return nil
			}
			// A clean LockHostMovedTo redirect returns no error and no
			// verdict; it must still count against the window, or a redirect
			// cycle between ring-disagreeing filers retries forever.
			continue
		}
		glog.V(1).Infof("create lock %s: %v", lock.key, err)
		if strings.Contains(err.Error(), "lock already owned") {
			// Ordinary contention: a reachable server holds the lock, so
			// waiting is the point and is bounded only by maxWait.
			if maxWait > 0 && time.Since(started) >= maxWait {
				return err
			}
			unavailableSince = time.Now()
			continue
		}
		// Anything else — "no lock server found", a dead ring member refusing
		// connections — is a systemic fault waiting cannot fix. A failed
		// attempt that fell back to the seed route gets a fresh window for
		// it; a server redirect stays inside the current one.
		if !seedRetried && lock.hostFiler.Equals(lock.lc.seedFiler) && !hostBefore.Equals(lock.lc.seedFiler) {
			seedRetried = true
			unavailableSince = time.Now()
		}
	}
}

func (lock *LiveLock) AttemptToLock(lockDuration time.Duration) error {
	_, err := lock.attemptToLockWithin(lockDuration, lock.lc.lockRpcTimeout)
	return err
}

const lockRetryPause = time.Second

// pause is lockRetryPause, less where the attempt's time ends before.
func (lock *LiveLock) pause(attemptEnd time.Time) {
	lock.pauseFor(min(lockRetryPause, time.Until(attemptEnd)))
}

// pauseFor spaces lock attempts, ending early when a blocking acquisition's
// context does.
func (lock *LiveLock) pauseFor(d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-lock.acquireDone:
	}
}

// contendedPause is the pause after another owner answered for the lock.
func (lock *LiveLock) contendedPause() time.Duration {
	if lock.lc.ContendedPause <= 0 || !lock.acquiring {
		return lockRetryPause
	}
	d := contendedBackoff(lock.lc.ContendedPause, lock.contended)
	lock.contended++
	return d
}

// contendedBackoff is first doubled n times, capped at lockRetryPause, less
// a random part of up to half of it.
func contendedBackoff(first time.Duration, n int) time.Duration {
	d := lockRetryPause
	if n < 32 && first < lockRetryPause>>n {
		d = first << n
	}
	if half := d / 2; half > 0 {
		d -= rand.N(half)
	}
	return d
}

// releaseWait is how long the server may hold this attempt for the lock's
// release: only for a new acquisition in a blocking one, and well inside
// the attempt's timeout.
func (lock *LiveLock) releaseWait(attemptTimeout time.Duration) time.Duration {
	if lock.lc.ReleaseWait <= 0 || !lock.acquiring || lock.Token() != "" {
		return 0
	}
	return min(lock.lc.ReleaseWait, attemptTimeout/2).Truncate(time.Millisecond)
}

func (lock *LiveLock) attemptToLockWithin(lockDuration, attemptTimeout time.Duration) (granted bool, err error) {
	glog.V(4).Infof("LOCK: AttemptToLock key=%s owner=%s", lock.key, lock.self)
	attemptEnd := time.Now().Add(attemptTimeout)
	wait := lock.releaseWait(attemptTimeout)
	errorMessage, granted, err := lock.doLock(lockDuration, attemptTimeout, wait)
	if err != nil {
		glog.V(1).Infof("LOCK: doLock failed for key=%s: %v", lock.key, err)
		lock.pause(attemptEnd)
		return false, err
	}
	if errorMessage != "" {
		if strings.Contains(errorMessage, "lock already owned") {
			glog.V(3).Infof("LOCK: doLock returned error message for key=%s: %s", lock.key, errorMessage)
			if wait == 0 || time.Since(lock.sentAt) < wait {
				// the server did not wait for the release: space the polls
				lock.pauseFor(lock.contendedPause())
			}
		} else {
			glog.V(2).Infof("LOCK: doLock returned error message for key=%s: %s", lock.key, errorMessage)
			lock.pause(attemptEnd)
		}
		return false, fmt.Errorf("%v", errorMessage)
	}
	if !granted {
		// A bare LockHostMovedTo redirect carries no verdict: nothing was
		// acquired, so leave isLocked as it is and keep the same ~1s cadence
		// as other retries.
		lock.pause(attemptEnd)
		return false, nil
	}
	if atomic.LoadInt32(&lock.isLocked) == 0 {
		// Only log when transitioning from unlocked to locked
		glog.V(1).Infof("LOCK: Successfully acquired key=%s owner=%s", lock.key, lock.self)
	}
	// The server counts the lease from when it got the request, so a lease
	// counted from the send never outlives the one the server holds.
	atomic.StoreInt64(&lock.expireAtNs, lock.sentAt.Add(lockDuration.Truncate(time.Second)).UnixNano())
	atomic.StoreInt32(&lock.isLocked, 1)
	return true, nil
}

func (lock *LiveLock) StopShortLivedLock() error {
	if atomic.LoadInt32(&lock.isLocked) == 0 {
		return nil
	}
	defer func() {
		atomic.StoreInt32(&lock.isLocked, 0)
	}()
	return lock.callHost(lock.lc.lockRpcTimeout, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.DistributedUnlock(ctx, &filer_pb.UnlockRequest{
			Name:       lock.key,
			RenewToken: lock.Token(),
		})
		return err
	})
}

// Stop stops a long-lived lock by closing the cancel channel and releasing the lock
func (lock *LiveLock) Stop() error {
	// Close the cancel channel to stop the long-lived lock goroutine
	select {
	case <-lock.cancelCh:
		// Already closed
	default:
		close(lock.cancelCh)
	}

	// Wait for the renewal goroutine to fully exit before unlocking. A renewal
	// in flight when we close cancelCh rotates renewToken on the server; if we
	// then unlock with the token we read here, the unlock fails with a token
	// mismatch and the lock lingers until its TTL expires — blocking other
	// mounts waiting on the same file. Waiting for the goroutine to return also
	// makes the renewToken read below race-free (channel close = happens-before).
	if lock.renewalDone != nil {
		select {
		case <-lock.renewalDone:
		case <-time.After(lock.lockTTL + 2*time.Second):
			// The renewal goroutine is wedged, almost certainly in a stuck
			// renewal RPC. Do not unlock here: the renewToken may be rotated
			// when that RPC finally returns, so an unlock sent now could race
			// it, be rejected on a stale token, and leave the lock lingering
			// anyway. cancelCh is closed, so the goroutine stops renewing once
			// its in-flight call returns and the lock then expires within its
			// TTL on its own.
			glog.Warningf("lock %s: renewal goroutine still running at shutdown; letting lock expire via TTL", lock.key)
			return nil
		}
	}

	// Also release the lock if held
	// Note: We intentionally don't clear renewToken here because
	// StopShortLivedLock needs it to properly unlock
	return lock.StopShortLivedLock()
}

// callHost makes a request to the filer of the lock. One that is not answered goes to the
// filer that the ring names for the lock now, with a timeout of its own, if the masters
// have dropped the filer of the lock.
func (lock *LiveLock) callHost(timeout time.Duration, fn func(context.Context, filer_pb.SeaweedFilerClient) error) error {
	for {
		err := lock.lc.withFiler(lock.hostFiler, lock.grpcDialOption, timeout, fn)
		if err == nil || !lock.lc.ringDropped(lock.hostFiler) {
			return err
		}
		select {
		case <-lock.acquireDone:
			return err // nobody waits for this acquisition any more
		default:
		}
		host := lock.lc.hostForKey(lock.key)
		if host.Equals(lock.hostFiler) {
			return err
		}
		lock.hostFiler, lock.consecutiveFailures = host, 0
	}
}

func (lock *LiveLock) doLock(lockDuration, attemptTimeout, wait time.Duration) (errorMessage string, granted bool, err error) {
	glog.V(4).Infof("LOCK: doLock calling DistributedLock - key=%s filer=%s owner=%s",
		lock.key, lock.hostFiler, lock.self)

	previousHostFiler := lock.hostFiler
	previousOwner := lock.LockOwner()

	// Bound each attempt: a ring member that is reachable from the masters
	// but not from this filer would otherwise block on the connect timeout.
	err = lock.callHost(attemptTimeout, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		lock.sentAt = time.Now()
		resp, err := client.DistributedLock(ctx, &filer_pb.LockRequest{
			Name:          lock.key,
			SecondsToLock: int64(lockDuration.Seconds()),
			RenewToken:    lock.Token(),
			IsMoved:       false,
			Owner:         lock.self,
			WaitMs:        wait.Milliseconds(),
		})
		glog.V(4).Infof("LOCK: DistributedLock response - key=%s err=%v", lock.key, err)
		if err == nil && resp != nil {
			// Only a verdict replaces the token: a grant carries the new
			// token, a rejection carries an error. A bare LockHostMovedTo
			// redirect answers neither and must not drop a held token —
			// the next attempt can still renew with it on the new host.
			granted = resp.Error == "" && resp.RenewToken != ""
			if resp.RenewToken != "" || resp.Error != "" {
				lock.tokenMu.Lock()
				lock.renewToken = resp.RenewToken
				lock.tokenMu.Unlock()
			}
			if resp.Generation > 0 {
				atomic.StoreInt64(&lock.generation, resp.Generation)
			}
			lock.consecutiveFailures = 0 // Reset failure counter on success
			glog.V(4).Infof("LOCK: Got renewToken for key=%s", lock.key)
		} else {
			// The request may have renewed the lease server-side before its
			// response was lost: the last token can still be valid, so the
			// next attempt retries with it. A definitive rejection clears it
			// through the response's empty RenewToken.
			glog.V(1).Infof("LOCK: no response for key=%s (err=%v)", lock.key, err)
		}
		if resp != nil {
			errorMessage = resp.Error
			pb.NoteListedFiler(pb.ServerAddress(resp.LockHostMovedTo))
			if resp.LockHostMovedTo != "" && !pb.ServerAddress(resp.LockHostMovedTo).Equals(previousHostFiler) {
				// Only log if the host actually changed
				glog.V(2).Infof("LOCK: Host changed from %s to %s for key=%s", previousHostFiler, resp.LockHostMovedTo, lock.key)
				lock.hostFiler = pb.ServerAddress(resp.LockHostMovedTo)
				// Don't update seedFiler - keep original for fallback
			} else if resp.LockHostMovedTo != "" {
				lock.hostFiler = pb.ServerAddress(resp.LockHostMovedTo)
			}
			if resp.LockOwner != "" && resp.LockOwner != previousOwner {
				// Only log if the owner actually changed
				glog.V(2).Infof("LOCK: Owner changed from %s to %s for key=%s", previousOwner, resp.LockOwner, lock.key)
				lock.owner.Store(&resp.LockOwner)
			} else if resp.LockOwner != "" {
				lock.owner.Store(&resp.LockOwner)
			} else if previousOwner != "" {
				glog.V(2).Infof("LOCK: Owner cleared for key=%s", lock.key)
				lock.owner.Store(nil)
			}
		}
		return err
	})

	if err != nil {
		lock.consecutiveFailures++
		// Go to the filer that the ring names now, or from that one to the seed filer.
		next := lock.lc.hostForKey(lock.key)
		if next.Equals(lock.hostFiler) {
			next = lock.lc.seedFiler
		}
		// The seed filer only stands in for the ring, and may be gone for good.
		onSeed := lock.hostFiler.Equals(lock.lc.seedFiler)
		if !next.Equals(lock.hostFiler) && (onSeed || lock.consecutiveFailures >= 3) {
			glog.V(0).Infof("LOCK: Connection failed %d times for key=%s filer=%s, going on with filer=%s",
				lock.consecutiveFailures, lock.key, lock.hostFiler, next)
			lock.hostFiler = next
			lock.consecutiveFailures = 0
		}
	}

	return
}

// Token returns the lock's current renewal token, which a lock-checked write
// names as its lock_token. Renewals rotate it but keep its acquisition.
func (lock *LiveLock) Token() string {
	lock.tokenMu.Lock()
	defer lock.tokenMu.Unlock()
	return lock.renewToken
}

// Key returns the name the lock was taken under.
func (lock *LiveLock) Key() string {
	return lock.key
}

func (lock *LiveLock) LockOwner() string {
	if owner := lock.owner.Load(); owner != nil {
		return *owner
	}
	return ""
}

// Generation returns the fencing token for this lock.
// It increments on each fresh acquisition and stays the same on renewal.
func (lock *LiveLock) Generation() int64 {
	return atomic.LoadInt64(&lock.generation)
}

// IsLocked returns true if this instance currently holds the lock and the
// lease of its last grant or renewal has not run out, so a renewal that
// stalled past the lease does not read as still holding it.
func (lock *LiveLock) IsLocked() bool {
	return atomic.LoadInt32(&lock.isLocked) == 1 && time.Now().UnixNano() < atomic.LoadInt64(&lock.expireAtNs)
}
