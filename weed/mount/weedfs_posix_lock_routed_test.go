//go:build !windows

package mount

import (
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestPosixLockTypeMapping(t *testing.T) {
	cases := []struct {
		sys  uint32
		wire uint32
	}{
		{syscall.F_RDLCK, posixlock.Read},
		{syscall.F_WRLCK, posixlock.Write},
		{syscall.F_UNLCK, posixlock.Unlock},
	}
	for _, c := range cases {
		if got := posixLockTypeToWire(c.sys); got != c.wire {
			t.Errorf("toWire(%d) = %d, want %d", c.sys, got, c.wire)
		}
		if got := posixLockTypeFromWire(c.wire); got != c.sys {
			t.Errorf("fromWire(%d) = %d, want %d", c.wire, got, c.sys)
		}
	}
}

func TestPosixPollAcquireGrantedImmediately(t *testing.T) {
	calls := 0
	st := posixPollAcquire(nil, func() (bool, error) { calls++; return true, nil })
	if st != fuse.OK || calls != 1 {
		t.Fatalf("immediate grant: status=%v calls=%d", st, calls)
	}
}

func TestPosixPollAcquireRetriesThenGrants(t *testing.T) {
	calls := 0
	st := posixPollAcquire(nil, func() (bool, error) {
		calls++
		return calls >= 3, nil
	})
	if st != fuse.OK || calls != 3 {
		t.Fatalf("retry then grant: status=%v calls=%d", st, calls)
	}
}

func TestPosixPollAcquireError(t *testing.T) {
	if st := posixPollAcquire(nil, func() (bool, error) { return false, syscall.EIO }); st != fuse.EIO {
		t.Fatalf("error should map to EIO, got %v", st)
	}
	cancel := make(chan struct{})
	if st := posixPollAcquire(cancel, func() (bool, error) { close(cancel); return false, syscall.EIO }); st != fuse.EINTR {
		t.Fatalf("error of an interrupted wait should map to EINTR, got %v", st)
	}
}

func TestPosixPollAcquireCancel(t *testing.T) {
	cancel := make(chan struct{})
	close(cancel)
	done := make(chan fuse.Status, 1)
	go func() {
		done <- posixPollAcquire(cancel, func() (bool, error) { return false, nil })
	}()
	select {
	case st := <-done:
		if st != fuse.EINTR {
			t.Fatalf("cancel should map to EINTR, got %v", st)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("poll did not return on cancel")
	}
}

func TestHeldLockKeys(t *testing.T) {
	var keys heldLockKeys
	fcntl, flock := lockHolder{inode: 1, owner: 2}, lockHolder{inode: 1, owner: 2, flock: true}
	if len(keys.of(fcntl)) != 0 {
		t.Fatal("a lock is known before one is taken")
	}
	for _, key := range []string{"s3.fuse.lock:/d/f", "s3.fuse.lock:/d/f", "s3.fuse.lock:/e"} {
		keys.add(fcntl, key, 0)
	}
	keys.add(flock, "s3.fuse.lock:/d", 0)
	if got := keys.of(fcntl); !slices.Equal(got, []string{"s3.fuse.lock:/d/f", "s3.fuse.lock:/e"}) {
		t.Fatalf("keys %v", got)
	}
	for path, want := range map[util.FullPath]int{"/d": 2, "/d/f": 1, "/e": 1, "/": 0, "/d/": 0, "/x": 0, "": 3} {
		if got := keys.at(path); len(got) != want {
			t.Errorf("%d keys at %q: %v, want %d", len(got), path, got, want)
		}
	}
	for _, lock := range []struct {
		fh, closed uint64 // the open file that it is taken through, 0 if not known, and the one that is closed then
		want       bool
	}{{0, 7, true}, {7, 7, true}, {7, 8, false}, {0, 8, false}, {8, 7, false}, {8, 8, true}, {8, 0, true}} {
		keys.add(fcntl, "s3.fuse.lock:/e", lock.fh)
		if got := keys.isOf(fcntl, lock.closed); got != lock.want {
			t.Errorf("%+v: the lock may go with that file: %v", lock, got)
		}
	}
	keys.dropEmpty(fcntl, "s3.fuse.lock:/e")
	keys.dropEmpty(fcntl, "s3.fuse.lock:/unknown")
	if got := keys.of(fcntl); !slices.Equal(got, []string{"s3.fuse.lock:/d/f"}) {
		t.Fatalf("keys %v after one was given up", got)
	}
	lk := posixlock.Range{Start: 5, End: 9, Type: posixlock.Write, Owner: 2}
	keys.add(fcntl, "s3.fuse.lock:/d/f", 0, lk)
	keys.dropEmpty(fcntl, "s3.fuse.lock:/d/f")
	if got := keys.locks(fcntl, "s3.fuse.lock:/d/f"); !slices.Equal(got, []posixlock.Range{lk}) {
		t.Fatalf("locks %v", got)
	}
	keys.release(fcntl, "s3.fuse.lock:/d/f", fcntl.everyLock(0))
	keys.dropEmpty(fcntl, "s3.fuse.lock:/d/f")
	keys.dropAll(flock)
	if len(keys.m) != 0 {
		t.Fatalf("%v is kept of holders without a lock", keys.m)
	}
}

func TestNotePosixLockLossWarnsOncePerLoss(t *testing.T) {
	wfs := &WFS{}
	lost := &filer_pb.PosixLockRange{Start: 0, End: 99, Pid: 7}
	if !wfs.notePosixLockLoss("k", lost) {
		t.Fatal("first loss on a key should warn")
	}
	if wfs.notePosixLockLoss("k", lost) {
		t.Fatal("a loss already reported should not warn again on every keepalive")
	}
	if !wfs.notePosixLockLoss("other", lost) {
		t.Fatal("a loss on another key should warn")
	}
	if wfs.notePosixLockLoss("k", nil) {
		t.Fatal("a successful re-assertion should not warn")
	}
	if !wfs.notePosixLockLoss("k", lost) {
		t.Fatal("a new loss after a successful re-assertion should warn again")
	}
}
