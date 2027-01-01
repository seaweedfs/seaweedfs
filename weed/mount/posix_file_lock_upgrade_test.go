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

// flock(2) gives the shared lock up as well when LOCK_NB makes the upgrade fail: two
// programs that try again would otherwise both be refused for ever.
func TestRefusedFlockUpgradeGivesTheSharedLockUp(t *testing.T) {
	plt := NewPosixLockTable()
	_, a, b := openLockTestFile(t)
	for name, flock := range map[string]func(typ uint32, owner uint64) fuse.Status{
		"one mount": func(typ uint32, owner uint64) fuse.Status {
			return plt.SetLk(1, lockRange{Start: 0, End: math.MaxUint64, Typ: typ, Owner: owner, Pid: uint32(owner), IsFlock: true})
		},
		"two mounts with -dlm": func(typ uint32, owner uint64) fuse.Status {
			return map[uint64]lockTestMount{1: a, 2: b}[owner].flock(typ, owner)
		},
	} {
		t.Run(name, func(t *testing.T) {
			wantStatus(t, "first shared lock", flock(f_RDLCK, 1), fuse.OK)
			wantStatus(t, "second shared lock", flock(f_RDLCK, 2), fuse.OK)
			wantStatus(t, "first upgrade", flock(f_WRLCK, 1), fuse.EAGAIN)
			wantStatus(t, "second upgrade", flock(f_WRLCK, 2), fuse.OK)
			wantStatus(t, "first upgrade again", flock(f_WRLCK, 1), fuse.EAGAIN)
			wantStatus(t, "unlock", flock(f_UNLCK, 2), fuse.OK)
			wantStatus(t, "first upgrade at last", flock(f_WRLCK, 1), fuse.OK)
		})
	}
}

// An fcntl lock stays when its upgrade is refused.
func TestRefusedFcntlUpgradeKeepsTheReadLock(t *testing.T) {
	plt := NewPosixLockTable()
	_, a, b := openLockTestFile(t)
	for name, lockf := range map[string]func(typ uint32, owner uint64) fuse.Status{
		"one mount": func(typ uint32, owner uint64) fuse.Status {
			return plt.SetLk(1, lockRange{Start: 0, End: 99, Typ: typ, Owner: owner, Pid: uint32(owner)})
		},
		"two mounts with -dlm": func(typ uint32, owner uint64) fuse.Status {
			return map[uint64]lockTestMount{1: a, 2: b}[owner].lockf(typ, owner, 0, 99)
		},
	} {
		t.Run(name, func(t *testing.T) {
			wantStatus(t, "first read lock", lockf(f_RDLCK, 1), fuse.OK)
			wantStatus(t, "second read lock", lockf(f_RDLCK, 2), fuse.OK)
			wantStatus(t, "first upgrade", lockf(f_WRLCK, 1), fuse.EAGAIN)
			wantStatus(t, "second upgrade", lockf(f_WRLCK, 2), fuse.EAGAIN)
		})
	}
}

// Two mounts with -dlm wait for the exclusive lock while both have it shared.
func TestRoutedFlockUpgradesDoNotWaitForEachOther(t *testing.T) {
	fake, a, b := openLockTestFile(t)
	cancel := make(chan struct{})
	defer close(cancel)
	granted := make(chan lockTestMount, 2)
	for _, m := range []lockTestMount{a, b} {
		wantStatus(t, "shared lock", m.flock(f_RDLCK, 7), fuse.OK)
	}
	for _, m := range []lockTestMount{a, b} {
		go func() {
			if m.SetLkw(cancel, m.lock(f_WRLCK, 7, fuse.FUSE_LK_FLOCK, 0, math.MaxUint64)) == fuse.OK {
				granted <- m
			}
		}()
	}
	for n := range 2 {
		select {
		case m := <-granted:
			wantLocksOn(t, "after the upgrade", fake, m, "/tmp")
			if held := fake.locks.Held(posixLockKeyPrefix + "/tmp"); len(held) != 1 {
				t.Fatalf("%v is locked, want the exclusive lock only", held)
			}
			wantStatus(t, "unlock", m.flock(f_UNLCK, 7), fuse.OK)
		case <-time.After(10 * time.Second):
			t.Fatalf("%d of 2 upgrades were granted, the rest wait for each other", n)
		}
	}
	for _, m := range []lockTestMount{a, b} {
		wantLocksOn(t, "after both", fake, m)
	}
}
