package lock_manager

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const RenewInterval = time.Second * 3
const LiveLockTTL = time.Second * 7

var NoLockServerError = fmt.Errorf("no lock server found")

// ReplicateFunc is called to replicate a lock operation to a backup server.
// The caller (filer server) provides this to avoid a circular dependency.
// seq is a per-lock monotonic sequence number for causal ordering — the backup
// rejects mutations with seq <= its current seq for that key.
type ReplicateFunc func(server pb.ServerAddress, key string, expiredAtNs int64, token string, prevToken string, owner string, generation int64, seq int64, isUnlock bool)

type DistributedLockManager struct {
	lockManager *LockManager
	mutations   *util.LockTable[string]
	LockRing    *LockRing
	Host        pb.ServerAddress
	ReplicateFn ReplicateFunc // set by filer server after creation
	// TransferFn waits for the receiver; an error may still mean it committed.
	TransferFn func(pb.ServerAddress, *Lock) error
	// RetryTransferFn enqueues work without waiting for this key gate.
	RetryTransferFn func(string)
	// Tests set this before concurrent use, to observe admission contention.
	onMutationWait func(string)

	// releases wakes the acquisitions LockWaiting holds for a key at its
	// release on this node.
	releasesMu sync.Mutex
	releases   map[string]*releaseWatch
}

type releaseWatch struct {
	released chan struct{}
	watchers int
}

// watchRelease returns a channel closed at key's next release here, and the
// function that stops watching.
func (dlm *DistributedLockManager) watchRelease(key string) (<-chan struct{}, func()) {
	dlm.releasesMu.Lock()
	defer dlm.releasesMu.Unlock()
	if dlm.releases == nil {
		dlm.releases = make(map[string]*releaseWatch)
	}
	w := dlm.releases[key]
	if w == nil {
		w = &releaseWatch{released: make(chan struct{})}
		dlm.releases[key] = w
	}
	w.watchers++
	return w.released, func() {
		dlm.releasesMu.Lock()
		defer dlm.releasesMu.Unlock()
		if w.watchers--; w.watchers == 0 && dlm.releases[key] == w {
			delete(dlm.releases, key)
		}
	}
}

// signalRelease wakes the acquisitions waiting for key.
func (dlm *DistributedLockManager) signalRelease(key string) {
	dlm.releasesMu.Lock()
	defer dlm.releasesMu.Unlock()
	if w := dlm.releases[key]; w != nil {
		close(w.released)
		delete(dlm.releases, key)
	}
}

func NewDistributedLockManager(host pb.ServerAddress) *DistributedLockManager {
	return &DistributedLockManager{
		lockManager: NewLockManager(),
		mutations:   util.NewLockTable[string](),
		LockRing:    NewLockRing(time.Second * 5),
		Host:        host,
	}
}

func (dlm *DistributedLockManager) acquireMutation(key string) *util.ActiveLock {
	if mutation, ok := dlm.mutations.TryAcquireLock("lock mutation", key, util.ExclusiveLock); ok {
		return mutation
	}
	if dlm.onMutationWait != nil {
		dlm.onMutationWait(key)
	}
	return dlm.mutations.AcquireLock("lock mutation", key, util.ExclusiveLock)
}

func (dlm *DistributedLockManager) LockWithTimeout(key string, expiredAtNs int64, token string, owner string) (lockOwner string, renewToken string, generation int64, movedTo pb.ServerAddress, err error) {
	mutation := dlm.acquireMutation(key)
	defer dlm.mutations.ReleaseLock(key, mutation)
	if movedTo, err = dlm.serverLocked(key); err != nil || movedTo != "" {
		return
	}
	var seq, leaseExpires int64
	lockOwner, renewToken, generation, seq, leaseExpires, err = dlm.lockManager.Lock(key, expiredAtNs, token, owner)
	if err == nil && renewToken != "" {
		dlm.replicateToBackup(key, leaseExpires, renewToken, token, owner, generation, seq, false)
	}
	return
}

// MaxLockWait bounds the wait LockWaiting grants one request.
const MaxLockWait = 5 * time.Second

// LockWaiting is LockWithTimeout counting the lease from the attempt that
// answers. A new acquisition that finds key owned by another tries again
// each time the holder releases key here or its lease runs out, until wait,
// at most MaxLockWait, has passed or ctx ends. A waiter woken here takes the
// lock before its releasing holder can ask again, so a holder that keeps
// coming back cannot starve the clients polling for it.
func (dlm *DistributedLockManager) LockWaiting(ctx context.Context, key string, lease time.Duration, token string, owner string, wait time.Duration) (lockOwner string, renewToken string, generation int64, movedTo pb.ServerAddress, err error) {
	deadline := time.Now().Add(min(wait, MaxLockWait))
	for {
		released, unwatch := dlm.watchRelease(key)
		lockOwner, renewToken, generation, movedTo, err = dlm.LockWithTimeout(key, time.Now().Add(lease).UnixNano(), token, owner)
		next := time.Until(deadline)
		if token != "" || !errors.Is(err, LockAlreadyOwned) || next <= 0 {
			unwatch()
			return
		}
		if held, found := dlm.lockManager.GetLock(key); found {
			next = min(next, time.Until(time.Unix(0, held.ExpiredAtNs))+time.Millisecond)
		}
		timer := time.NewTimer(max(next, time.Millisecond))
		select {
		case <-released:
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
		unwatch()
		if ctx.Err() != nil {
			return
		}
	}
}

// WithLock runs fn while token's acquisition holds key on this primary. fn runs
// under key's mutation gate, so the lease cannot be renewed, released, granted
// anew or handed off until it returns. When another filer is the primary,
// movedTo names it and fn does not run.
func (dlm *DistributedLockManager) WithLock(key, token string, fn func()) (movedTo pb.ServerAddress, err error) {
	mutation := dlm.acquireMutation(key)
	defer dlm.mutations.ReleaseLock(key, mutation)
	if movedTo, err = dlm.serverLocked(key); err != nil || movedTo != "" {
		return
	}
	if err = dlm.lockManager.checkHeld(key, token); err != nil {
		return
	}
	fn()
	return
}

// serverLocked runs under key's mutation gate. It returns the primary to
// forward to, or "" when this node serves key. The new owner must receive any
// local lease first, since only it can rotate the renewal token; this holds
// even when a request wins admission before the topology callback.
func (dlm *DistributedLockManager) serverLocked(key string) (movedTo pb.ServerAddress, err error) {
	primary, _ := dlm.LockRing.GetPrimaryAndBackup(key)
	if primary != "" && primary != dlm.Host {
		if primary, err = dlm.transferToOwnerLocked(key); err != nil {
			return "", err
		}
	}
	if primary == "" {
		return "", NoLockServerError
	}
	if primary == dlm.Host {
		return "", nil
	}
	return primary, nil
}

func (dlm *DistributedLockManager) FindLockOwner(key string) (owner string, movedTo pb.ServerAddress, err error) {
	primary, _ := dlm.LockRing.GetPrimaryAndBackup(key)
	if primary == "" {
		err = NoLockServerError
		return
	}
	if primary != dlm.Host {
		// If we still hold this lock locally, serve it here
		if lock, found := dlm.lockManager.GetLock(key); found && !lock.IsBackup {
			owner = lock.Owner
			return
		}
		movedTo = primary
		servers := dlm.LockRing.GetSnapshot()
		glog.V(0).Infof("lock %s not on current %s but on %s from %v", key, dlm.Host, movedTo, servers)
		return
	}
	owner, err = dlm.lockManager.GetLockOwner(key)
	return
}

func (dlm *DistributedLockManager) Unlock(key string, token string) (movedTo pb.ServerAddress, err error) {
	mutation := dlm.acquireMutation(key)
	defer dlm.mutations.ReleaseLock(key, mutation)
	if movedTo, err = dlm.serverLocked(key); err != nil || movedTo != "" {
		return
	}
	released, err := dlm.lockManager.Unlock(key, token)
	if released != nil {
		dlm.replicateToBackup(key, released.ExpiredAtNs, released.Token, "", released.Owner, released.Generation, released.Seq, true)
		dlm.signalRelease(key)
	}
	return
}

// InsertLock is used to insert a lock to a server unconditionally.
// It is used when a server is down and the lock is moved to another server.
// After inserting, it replicates to the backup for this key.
func (dlm *DistributedLockManager) InsertLock(key string, expiredAtNs int64, token string, prevToken string, owner string, generation int64, seq int64) {
	if effectiveExpiry, accepted := dlm.lockManager.InsertLock(key, expiredAtNs, token, prevToken, owner, generation, seq); accepted {
		dlm.replicateToBackup(key, effectiveExpiry, token, prevToken, owner, generation, seq, false)
	}
}

// InsertBackupLock inserts a lock as a backup copy, rejecting stale seq
func (dlm *DistributedLockManager) InsertBackupLock(key string, expiredAtNs int64, token string, prevToken string, owner string, generation int64, seq int64) {
	dlm.lockManager.InsertBackupLock(key, expiredAtNs, token, prevToken, owner, generation, seq)
}

// RemoveBackupLock removes a backup lock unconditionally
func (dlm *DistributedLockManager) RemoveBackupLock(key string) {
	dlm.lockManager.RemoveLock(key)
}

// RemoveBackupLockIfSeq records a release and removes only the matching lease.
func (dlm *DistributedLockManager) RemoveBackupLockIfSeq(key string, generation int64, seq int64, token string, expiredAtNs int64) {
	dlm.lockManager.RemoveBackupLockIfSeq(key, generation, seq, token, expiredAtNs)
}

func (dlm *DistributedLockManager) SelectNotOwnedLocks(servers []pb.ServerAddress) (locks []*Lock) {
	return dlm.lockManager.SelectLocks(func(key string) bool {
		server := hashKeyToServer(key, servers)
		return server != dlm.Host
	})
}
func (dlm *DistributedLockManager) CalculateTargetServer(key string, servers []pb.ServerAddress) pb.ServerAddress {
	return hashKeyToServer(key, servers)
}

func (dlm *DistributedLockManager) IsLocal(key string) bool {
	primary := dlm.LockRing.GetPrimary(key)
	if primary == "" {
		return true
	}
	return primary == dlm.Host
}

// AllLocks returns all non-expired locks on this node
func (dlm *DistributedLockManager) AllLocks() []*Lock {
	return dlm.lockManager.AllLocks()
}

// PromoteLock promotes a backup lock to primary
func (dlm *DistributedLockManager) PromoteLock(key string) bool {
	return dlm.lockManager.PromoteLock(key)
}

// DemoteLock demotes a primary lock to backup
func (dlm *DistributedLockManager) DemoteLock(key string) bool {
	return dlm.lockManager.DemoteLock(key)
}

// GetLock returns a copy of a lock if it exists
func (dlm *DistributedLockManager) GetLock(key string) (*Lock, bool) {
	return dlm.lockManager.GetLock(key)
}

// TransferLockToOwner serializes a fresh snapshot and handoff with local
// mutations. Incoming replication bypasses admission so the receiver can
// replicate back. The retry worker also calls it without a ring change.
func (dlm *DistributedLockManager) TransferLockToOwner(key string) error {
	mutation := dlm.acquireMutation(key)
	defer dlm.mutations.ReleaseLock(key, mutation)
	_, err := dlm.transferToOwnerLocked(key)
	return err
}

// transferToOwnerLocked returns the primary that owns the lease afterwards.
func (dlm *DistributedLockManager) transferToOwnerLocked(key string) (owner pb.ServerAddress, err error) {
	defer func() {
		if err != nil && dlm.RetryTransferFn != nil {
			dlm.RetryTransferFn(key)
		}
	}()
	primary, backup := dlm.LockRing.GetPrimaryAndBackup(key)
	current, found := dlm.lockManager.GetLock(key)
	if !found {
		return primary, nil
	}
	if primary == "" {
		return "", NoLockServerError
	}
	if primary == dlm.Host {
		if current.handoff {
			dlm.lockManager.PromoteLock(key)
		}
		return primary, nil
	}
	if current.IsBackup && !current.handoff && backup == dlm.Host {
		return primary, nil
	}
	if dlm.TransferFn == nil {
		return "", LockHandoffPending
	}
	transferred, found := dlm.lockManager.beginTransfer(key)
	if !found {
		return primary, nil
	}
	// On error keep the frozen copy: the receiver may have committed.
	if err = dlm.TransferFn(primary, transferred); err != nil {
		return primary, fmt.Errorf("%w: %w", LockHandoffPending, err)
	}
	// Background retries can overlap a newer topology callback. Never evict
	// a lease now owned here or discard it before its newest owner receives it.
	currentPrimary, currentBackup := dlm.LockRing.GetPrimaryAndBackup(key)
	if currentPrimary == dlm.Host {
		dlm.lockManager.PromoteLock(key)
	} else if currentPrimary == primary {
		dlm.lockManager.finishTransfer(key, transferred.Token, currentBackup == dlm.Host)
		// the waiters here learn the lease moved
		dlm.signalRelease(key)
	} else {
		return "", LockHandoffPending
	}
	return currentPrimary, nil
}

// ReplicateLock sends an existing lease to its current backup after a topology
// change, recording that the local lease may now have a remote copy.
func (dlm *DistributedLockManager) ReplicateLock(lock *Lock) {
	dlm.replicateToBackup(lock.Key, lock.ExpiredAtNs, lock.Token, lock.PrevToken, lock.Owner, lock.Generation, lock.Seq, false)
}

// replicateToBackup asynchronously replicates a lock operation to the backup server
func (dlm *DistributedLockManager) replicateToBackup(key string, expiredAtNs int64, token string, prevToken string, owner string, generation int64, seq int64, isUnlock bool) {
	_, backup := dlm.LockRing.GetPrimaryAndBackup(key)
	if backup == "" {
		return // single-server deployment, no backup
	}
	if dlm.ReplicateFn != nil {
		if !isUnlock && !dlm.lockManager.markReplicated(key, token) {
			return
		}
		go dlm.ReplicateFn(backup, key, expiredAtNs, token, prevToken, owner, generation, seq, isUnlock)
	}
}
