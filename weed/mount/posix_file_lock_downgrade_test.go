//go:build !windows

package mount

import (
	"math"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
)

// A writer that turns its lock into a read lock lets the waiting readers in.
func TestDowngradeWakesWaitingReaders(t *testing.T) {
	waiting := func(plt *PosixLockTable) int {
		il := plt.getInodeLocks(1)
		il.mu.Lock()
		defer il.mu.Unlock()
		return len(il.waiters)
	}
	for _, tc := range []struct {
		name      string
		isFlock   bool
		downgrade func(*PosixLockTable, lockRange) fuse.Status
	}{
		{"fcntl", false, func(plt *PosixLockTable, lk lockRange) fuse.Status { return plt.SetLk(1, lk) }},
		{"flock", true, func(plt *PosixLockTable, lk lockRange) fuse.Status { return plt.SetLk(1, lk) }},
		{"flock, blocking call", true, func(plt *PosixLockTable, lk lockRange) fuse.Status { return plt.SetLkw(1, lk, nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plt := NewPosixLockTable()
			lock := func(owner uint64, typ uint32) lockRange {
				return lockRange{Start: 0, End: math.MaxUint64, Typ: typ, Owner: owner, Pid: uint32(owner), IsFlock: tc.isFlock}
			}
			plt.SetLk(1, lock(1, syscall.F_WRLCK))

			cancel := make(chan struct{})
			defer close(cancel)
			reader, writer := make(chan fuse.Status, 1), make(chan fuse.Status, 1)
			go func() { reader <- plt.SetLkw(1, lock(2, syscall.F_RDLCK), cancel) }()
			go func() { writer <- plt.SetLkw(1, lock(3, syscall.F_WRLCK), cancel) }()
			waitUntil(t, "both wait for the lock", func() bool { return waiting(plt) == 2 })

			if s := tc.downgrade(plt, lock(1, syscall.F_RDLCK)); s != fuse.OK {
				t.Fatalf("downgrade: %v", s)
			}
			select {
			case s := <-reader:
				if s != fuse.OK {
					t.Fatalf("waiting reader: %v", s)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("the reader still waits although only a read lock is held")
			}
			select {
			case s := <-writer:
				t.Fatalf("the waiting writer got %v while read locks are held", s)
			default:
			}
		})
	}
}
