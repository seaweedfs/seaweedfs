//go:build !windows

package mount

import (
	"math"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
)

// Two holders of a shared flock that both want it exclusive get it one after
// the other: flock(2) gives the shared lock up before it waits.
func TestFlockUpgradesDoNotWaitForEachOther(t *testing.T) {
	plt := NewPosixLockTable()
	lock := func(owner uint64, typ uint32) lockRange {
		return lockRange{Start: 0, End: math.MaxUint64, Typ: typ, Owner: owner, Pid: uint32(owner), IsFlock: true}
	}
	plt.SetLk(1, lock(1, syscall.F_RDLCK))
	plt.SetLk(1, lock(2, syscall.F_RDLCK))

	cancel := make(chan struct{})
	defer close(cancel)
	granted := make(chan uint64, 2)
	upgrade := func(owner uint64) {
		if plt.SetLkw(1, lock(owner, syscall.F_WRLCK), cancel) == fuse.OK {
			granted <- owner
		}
	}
	go upgrade(1)
	waitUntil(t, "the first upgrade waits", func() bool { return lockWaitersOf(plt, 1) == 1 })
	go upgrade(2)

	for n := 1; n <= 2; n++ {
		select {
		case owner := <-granted:
			if lockWaitersOf(plt, 1) != 2-n {
				t.Fatal("both hold the exclusive lock")
			}
			plt.SetLk(1, lock(owner, syscall.F_UNLCK))
		case <-time.After(2 * time.Second):
			t.Fatalf("%d of 2 upgrades were granted, the rest wait for each other", n-1)
		}
	}
}

// An fcntl lock is replaced in one step: the read lock stays while its owner
// waits for the write lock.
func TestFcntlUpgradeKeepsReadLockWhileWaiting(t *testing.T) {
	plt := NewPosixLockTable()
	lock := func(owner uint64, typ uint32) lockRange {
		return lockRange{Start: 0, End: 99, Typ: typ, Owner: owner, Pid: uint32(owner)}
	}
	plt.SetLk(1, lock(1, syscall.F_RDLCK))
	plt.SetLk(1, lock(2, syscall.F_RDLCK))

	cancel, done := make(chan struct{}), make(chan fuse.Status, 1)
	go func() { done <- plt.SetLkw(1, lock(1, syscall.F_WRLCK), cancel) }()
	waitUntil(t, "the upgrade waits", func() bool { return lockWaitersOf(plt, 1) == 1 })
	if !plt.HasPosixOwner(1, 1) {
		t.Error("the read lock is gone while the upgrade waits")
	}
	close(cancel)
	if s := <-done; s != fuse.EINTR {
		t.Errorf("interrupted upgrade: %v, want EINTR", s)
	}
	if !plt.HasPosixOwner(1, 1) {
		t.Error("the read lock is gone after the interrupted upgrade")
	}
}

func lockWaitersOf(plt *PosixLockTable, inode uint64) int {
	il := plt.getInodeLocks(inode)
	il.mu.Lock()
	defer il.mu.Unlock()
	return len(il.waiters)
}
