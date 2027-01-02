//go:build !freebsd

package mount

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	hpb "github.com/seaweedfs/seaweedfs/weed/pb/mount_handover_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protodelim"
)

// lockingFiler keeps the file locks of all mounts on it, as the filers do.
type lockingFiler struct {
	*hardLinkFiler
	locks *posixlock.Manager

	askMu sync.Mutex
	asks  []string // what the mounts asked for, such as "TRY_LOCK /tmp"
	// before, when set, runs as a request arrives. An answer or an error from it
	// is the filer's, which does nothing then.
	before func(r *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error)
	// after, when set, runs when a request is done, and its error is the answer.
	after func(r *filer_pb.PosixLockRequest) error
}

func (f *lockingFiler) hooks(asked string) (func(*filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error), func(*filer_pb.PosixLockRequest) error) {
	f.askMu.Lock()
	defer f.askMu.Unlock()
	f.asks = append(f.asks, asked)
	return f.before, f.after
}

// asked returns the requests since the last call of it.
func (f *lockingFiler) asked() []string {
	f.askMu.Lock()
	defer f.askMu.Unlock()
	asks := f.asks
	f.asks = nil
	return asks
}

func (f *lockingFiler) set(change func()) {
	f.askMu.Lock()
	defer f.askMu.Unlock()
	change()
}

func rangesOf(locks []*filer_pb.PosixLockRange) (ranges []posixlock.Range) {
	for _, l := range locks {
		ranges = append(ranges, posixlock.Range{Start: l.Start, End: l.End, Type: l.Type, Sid: l.Sid, Owner: l.Owner, Pid: l.Pid, IsFlock: l.IsFlock})
	}
	return ranges
}

var testLease = posixlock.Lease{TTL: time.Minute}

func (f *lockingFiler) PosixLock(_ context.Context, r *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
	before, after := f.hooks(r.Op.String() + " " + strings.TrimPrefix(r.Key, posixLockKeyPrefix))
	if before != nil {
		if resp, err := before(r); resp != nil || err != nil {
			return resp, err
		}
	}
	if !r.Leased {
		return nil, status.Error(codes.InvalidArgument, "the mount does not say that it names every lock it holds")
	}
	lk := rangesOf([]*filer_pb.PosixLockRange{r.Lock})[0]
	if r.ChangedTsNs > 0 {
		f.locks.NoteChange(r.Key, lk.Session(), r.ChangedTsNs)
	}
	resp := &filer_pb.PosixLockResponse{}
	switch r.Op {
	case filer_pb.PosixLockOp_TRY_LOCK:
		_, granted, err := f.locks.TryLock(r.Key, lk, testLease)
		if err != nil {
			return nil, err
		}
		if resp.Granted, resp.HasConflict = granted, !granted; granted {
			resp.AfterTsNs = f.locks.ChangedByOthers(r.Key, lk.Session())
		}
	case filer_pb.PosixLockOp_UNLOCK:
		f.locks.Unlock(r.Key, lk)
	case filer_pb.PosixLockOp_GET_LK:
		conflict, found := f.locks.GetLk(r.Key, lk)
		resp.HasConflict, resp.Conflict = found, posixRangesToPb(conflict)[0]
	case filer_pb.PosixLockOp_KEEP_ALIVE:
		if lost := f.locks.Reassert(r.Key, lk.Session(), rangesOf(r.Locks), testLease); len(lost) > 0 {
			resp.HasConflict, resp.Conflict = true, posixRangesToPb(lost...)[0]
		}
	default:
		return nil, status.Errorf(codes.InvalidArgument, "%v is not for a mount of this release", r.Op)
	}
	if after != nil {
		if err := after(r); err != nil {
			return nil, err
		}
	}
	return resp, nil
}

// DistributedLock grants the lock on a whole file, which a rename takes.
func (f *lockingFiler) DistributedLock(ctx context.Context, r *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	return grantingLockFiler{}.DistributedLock(ctx, r)
}

// lockTestMount is a mount with -dlm that has /tmp open.
type lockTestMount struct {
	*WFS
	fh *FileHandle
}

// openLockTestFile opens /tmp on two mounts of one filer.
func openLockTestFile(t *testing.T) (fake *lockingFiler, a, b lockTestMount) {
	t.Helper()
	wfs, store, fh, inode := openPeerUnlinkTestFile(t)
	fake = &lockingFiler{hardLinkFiler: store, locks: posixlock.NewManager()}
	other := newInvalidateTestWFS(t)
	other.option.FilerMountRootPath, other.option.MountMode = "/", 0o777
	other.inodeToPath.Lookup("/tmp", 1, false, false, inode, true)
	entry := store.stored("tmp")
	other.mapPbIdFromFilerToLocal(entry)
	otherFh, _, _, _ := other.fhMap.AcquireFileHandle(other, inode, entry, entry.CommitTsNs, 0)
	t.Cleanup(func() { otherFh.dirtyPages.Destroy() })
	otherFh.RememberPath("/tmp")
	a, b = lockTestMount{wfs, fh}, lockTestMount{other, otherFh}
	for _, m := range []lockTestMount{a, b} {
		startFakeFiler(t, m.WFS, fake)
		shareFileLocks(m.WFS)
	}
	return fake, a, b
}

// openSharedLockTestFile is openLockTestFile with -dlm.locks in place of -dlm.
func openSharedLockTestFile(t *testing.T) (fake *lockingFiler, a, b lockTestMount) {
	t.Helper()
	fake, a, b = openLockTestFile(t)
	for _, m := range []lockTestMount{a, b} {
		m.lockClient, m.option.SharedFileLocks, m.option.WritebackCache = nil, true, false
	}
	return fake, a, b
}

func (m lockTestMount) lock(typ uint32, owner uint64, flags uint32, start, end uint64) *fuse.LkIn {
	in := &fuse.LkIn{InHeader: rootCaller(), Fh: uint64(m.fh.fh), Owner: owner, LkFlags: flags, Lk: fuse.FileLock{Start: start, End: end, Typ: typ, Pid: uint32(owner)}}
	in.NodeId = m.fh.inode
	return in
}

// flock is flock(2) with LOCK_NB on the open file that owner stands for.
func (m lockTestMount) flock(typ uint32, owner uint64) fuse.Status {
	return m.SetLk(nil, m.lock(typ, owner, fuse.FUSE_LK_FLOCK, 0, math.MaxUint64))
}

// lockf is fcntl(2) with F_SETLK of the process that owner stands for.
func (m lockTestMount) lockf(typ uint32, owner, start, end uint64) fuse.Status {
	return m.SetLk(nil, m.lock(typ, owner, 0, start, end))
}

// close closes the open file: the process and the open file owner have no locks
// on it after that.
func (m lockTestMount) close(owner uint64) {
	flush := &fuse.FlushIn{InHeader: rootCaller(), Fh: uint64(m.fh.fh), LockOwner: owner}
	flush.NodeId = m.fh.inode
	m.Flush(nil, flush)
	release := &fuse.ReleaseIn{InHeader: rootCaller(), Fh: uint64(m.fh.fh), LockOwner: owner, ReleaseFlags: fuse.FUSE_RELEASE_FLOCK_UNLOCK}
	release.NodeId = m.fh.inode
	m.Release(nil, release)
}

func wantStatus(t *testing.T, what string, got, want fuse.Status) {
	t.Helper()
	if got != want {
		t.Fatalf("%s: %v, want %v", what, got, want)
	}
}

// wantLocksOn fails unless the filer has the locks of the mount on these files
// and no others, and the mount knows the same.
func wantLocksOn(t *testing.T, when string, fake *lockingFiler, m lockTestMount, paths ...string) {
	t.Helper()
	slices.Sort(paths)
	for who, locks := range map[string]*posixlock.Manager{"filer": fake.locks, "mount": m.posixOwn} {
		var got []string
		for key, held := range locks.Snapshot() {
			if slices.ContainsFunc(held, func(l posixlock.Range) bool { return l.Sid == m.posixSid }) {
				got = append(got, strings.TrimPrefix(key, posixLockKeyPrefix))
			}
		}
		if slices.Sort(got); !slices.Equal(got, paths) {
			t.Fatalf("%s: the %s has the locks on %v, want %v", when, who, got, paths)
		}
	}
}

// Programs lock a file of their own that they remove when they are through with
// it, before the lock is given up. The filer has the lock under the name the file
// had: left there, no program could lock a new file of that name again.
func TestLockOfARemovedFileIsGivenUp(t *testing.T) {
	for name, giveUp := range map[string]func(m lockTestMount){
		"unlocked": func(m lockTestMount) {
			wantStatus(t, "unlock", m.flock(f_UNLCK, 7), fuse.OK)
			wantStatus(t, "unlock a range", m.lockf(f_UNLCK, 7, 0, 9), fuse.OK)
		},
		"closed": func(m lockTestMount) { m.close(7) },
	} {
		t.Run(name, func(t *testing.T) {
			fake, a, b := openLockTestFile(t)
			wantStatus(t, "lock", a.flock(f_WRLCK, 7), fuse.OK)
			header := rootCaller()
			wantStatus(t, "remove the file", a.Unlink(nil, &header, "tmp"), fuse.OK)
			wantStatus(t, "lock a range of the removed file", a.lockf(f_WRLCK, 7, 0, 9), fuse.OK)
			wantLocksOn(t, "of the removed file", fake, a, "/tmp")
			wantStatus(t, "lock on another mount", b.flock(f_WRLCK, 8), fuse.EAGAIN)

			giveUp(a)
			wantLocksOn(t, "after they were given up", fake, a)
			wantStatus(t, "lock on another mount afterwards", b.flock(f_WRLCK, 8), fuse.OK)
		})
	}
}

// An unlock of one range leaves the others, for the close to give up.
func TestCloseGivesUpTheOtherRanges(t *testing.T) {
	fake, a, _ := openLockTestFile(t)
	wantStatus(t, "lock", a.lockf(f_WRLCK, 7, 0, 9), fuse.OK)
	wantStatus(t, "lock another range", a.lockf(f_WRLCK, 7, 20, 29), fuse.OK)
	wantStatus(t, "unlock one", a.lockf(f_UNLCK, 7, 0, 9), fuse.OK)
	wantLocksOn(t, "with the other range locked", fake, a, "/tmp")
	a.close(7)
	wantLocksOn(t, "after the close", fake, a)
}

// A lock is on the file, whatever name that gets. The mounts tell the filer the
// name, so the locks have to go there with it.
func TestLocksFollowTheirFile(t *testing.T) {
	for name, c := range map[string]struct {
		move func(m lockTestMount) fuse.Status
		to   func(store *hardLinkFiler) string
	}{
		"renamed here": {
			func(m lockTestMount) fuse.Status {
				return m.Rename(nil, &fuse.RenameIn{InHeader: rootCaller(), Newdir: 1}, "tmp", "new")
			}, func(*hardLinkFiler) string { return "/new" },
		},
		"linked here": {
			func(m lockTestMount) fuse.Status {
				return m.Link(nil, &fuse.LinkIn{InHeader: rootCaller(), Oldnodeid: m.fh.inode}, "new", &fuse.EntryOut{})
			}, func(store *hardLinkFiler) string { return "hl:" + hex.EncodeToString(store.stored("new").HardLinkId) },
		},
		"renamed by another mount": {
			func(m lockTestMount) fuse.Status {
				m.inodeToPath.MovePath("/tmp", "/dir/new", 0)
				m.followLockedFiles("") // as each renewal does
				return fuse.OK
			}, func(*hardLinkFiler) string { return "/dir/new" },
		},
	} {
		t.Run(name, func(t *testing.T) {
			fake, a, _ := openLockTestFile(t)
			wantStatus(t, "lock", a.flock(f_WRLCK, 7), fuse.OK)
			wantStatus(t, "lock a range", a.lockf(f_RDLCK, 8, 0, 9), fuse.OK)
			wantStatus(t, "lock another range", a.lockf(f_WRLCK, 8, 20, 29), fuse.OK)
			wantStatus(t, "move", c.move(a), fuse.OK)

			to := c.to(fake.hardLinkFiler)
			wantLocksOn(t, "of the moved file", fake, a, to)
			if held := fake.locks.Held(posixLockKeyPrefix + to); len(held) != 3 {
				t.Errorf("%d locks went with the file, want 3: %v", len(held), held)
			}
			wantStatus(t, "unlock", a.flock(f_UNLCK, 7), fuse.OK)
			wantStatus(t, "unlock the ranges", a.lockf(f_UNLCK, 8, 0, math.MaxUint64), fuse.OK)
			wantLocksOn(t, "after they were given up", fake, a)
		})
	}
}

// A file can be renamed onto the name of one that another program has locked. That
// lock goes first by this name. The locks of the renamed file stay with the name it
// had until the other one is given up.
func TestLocksWaitForANameThatIsLocked(t *testing.T) {
	fake, a, _ := openLockTestFile(t)
	other := posixlock.Range{Start: 20, End: 29, Type: posixlock.Write, Sid: 99, Owner: 1}
	if _, granted, _ := fake.locks.TryLock(posixLockKeyPrefix+"/new", other, testLease); !granted {
		t.Fatal("the other lock is not granted")
	}
	wantStatus(t, "lock", a.lockf(f_WRLCK, 7, 0, 9), fuse.OK)
	wantStatus(t, "lock a range in the way", a.lockf(f_WRLCK, 7, 20, 29), fuse.OK)
	move := func() {
		wantStatus(t, "rename", a.Rename(nil, &fuse.RenameIn{InHeader: rootCaller(), Newdir: 1}, "tmp", "new"), fuse.OK)
	}
	move()
	if held := fake.locks.Held(posixLockKeyPrefix + "/tmp"); len(held) != 1 || held[0].Start != 20 {
		t.Fatalf("%v is left where the file was, want the lock that could not follow", held)
	}
	// What the program does to the lock that did is not undone when the other follows.
	wantStatus(t, "change the lock that followed", a.lockf(f_RDLCK, 7, 0, 9), fuse.OK)
	fake.locks.Unlock(posixLockKeyPrefix+"/new", posixlock.Range{End: math.MaxUint64, Sid: 99, Owner: 1})
	a.followLockedFiles("")
	wantLocksOn(t, "once the name was free", fake, a, "/new")
	if held := fake.locks.Held(posixLockKeyPrefix + "/new"); len(held) != 2 || held[0].Type != posixlock.Read {
		t.Fatalf("%v is locked, want the first lock as it was changed", held)
	}

	// Given up while they are under both names.
	fake, a, _ = openLockTestFile(t)
	fake.locks.TryLock(posixLockKeyPrefix+"/new", other, testLease)
	wantStatus(t, "lock", a.lockf(f_WRLCK, 7, 0, 9), fuse.OK)
	wantStatus(t, "lock a range in the way", a.lockf(f_WRLCK, 7, 20, 29), fuse.OK)
	move()
	a.close(7)
	wantLocksOn(t, "after the close", fake, a)
	if keys := a.posixKeys.at(""); len(keys) != 0 {
		t.Errorf("%v is kept of a closed file", keys)
	}
}

// A filer that has just started, or whose peer is gone, cannot tell for some
// seconds whether a lock is free. "Not now" would be wrong for a program that
// tries once, and an error worse.
func TestLockWhileNoFilerCanTell(t *testing.T) {
	defer func(wait time.Duration) { posixLockUnsettledWait = wait }(posixLockUnsettledWait)
	const short = 100 * time.Millisecond
	cannotTell, gone := &filer_pb.PosixLockResponse{}, status.Error(codes.Internal, "no connection to the owner")
	began := time.Now()
	past := func(wait time.Duration) bool { return time.Since(began) > wait }
	for name, c := range map[string]struct {
		before func(ask int) (*filer_pb.PosixLockResponse, error)
		waits  bool
		limit  time.Duration // for how long it asks
		want   fuse.Status
	}{
		"for a moment": {func(ask int) (*filer_pb.PosixLockResponse, error) {
			if ask < 4 {
				return cannotTell, nil
			}
			return nil, nil
		}, false, time.Minute, fuse.OK},
		"with errors for a moment": {func(ask int) (*filer_pb.PosixLockResponse, error) {
			if ask < 4 {
				return nil, gone
			}
			return nil, nil
		}, false, time.Minute, fuse.OK},
		"until it is refused": {func(ask int) (*filer_pb.PosixLockResponse, error) {
			if ask < 4 {
				return cannotTell, nil
			}
			return &filer_pb.PosixLockResponse{HasConflict: true}, nil
		}, false, time.Minute, fuse.EAGAIN},
		"for long":             {func(int) (*filer_pb.PosixLockResponse, error) { return cannotTell, nil }, false, short, fuse.EAGAIN},
		"with errors for long": {func(int) (*filer_pb.PosixLockResponse, error) { return nil, gone }, false, short, fuse.EIO},
		"with an error for good": {func(ask int) (*filer_pb.PosixLockResponse, error) {
			if ask > 1 {
				return nil, nil
			}
			return nil, status.Error(codes.InvalidArgument, "malformed")
		}, false, time.Minute, fuse.EIO},
		"for long, waiting": {func(int) (*filer_pb.PosixLockResponse, error) {
			if !past(3 * short) {
				return cannotTell, nil
			}
			return nil, nil
		}, true, short, fuse.OK},
		"with errors for long, waiting": {func(int) (*filer_pb.PosixLockResponse, error) { return nil, gone }, true, short, fuse.EIO},
		"now and then, waiting": {func(ask int) (*filer_pb.PosixLockResponse, error) {
			if past(9 * short) {
				return nil, nil
			}
			if ask%2 == 0 {
				return nil, gone
			}
			return &filer_pb.PosixLockResponse{HasConflict: true}, nil
		}, true, 3 * short, fuse.OK},
	} {
		t.Run(name, func(t *testing.T) {
			fake, a, _ := openLockTestFile(t)
			asks := 0
			fake.before = func(r *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
				if r.Op != filer_pb.PosixLockOp_TRY_LOCK {
					return nil, nil
				}
				asks++
				return c.before(asks)
			}
			posixLockUnsettledWait, began = c.limit, time.Now()
			request := a.SetLk
			if c.waits {
				request = a.SetLkw
			}
			wantStatus(t, "lock", request(nil, a.lock(f_WRLCK, 7, fuse.FUSE_LK_FLOCK, 0, math.MaxUint64)), c.want)
			if c.want == fuse.OK {
				wantLocksOn(t, "after the grant", fake, a, "/tmp")
			}
		})
	}
}

// The time that an answer takes counts as well.
func TestLockCountsTheTimeOfTheFirstAnswer(t *testing.T) {
	defer func(wait time.Duration) { posixLockUnsettledWait = wait }(posixLockUnsettledWait)
	posixLockUnsettledWait = 50 * time.Millisecond
	fake, a, _ := openLockTestFile(t)
	fake.before = func(*filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
		time.Sleep(posixLockUnsettledWait)
		return &filer_pb.PosixLockResponse{}, nil
	}
	wantStatus(t, "lock", a.flock(f_WRLCK, 7), fuse.EAGAIN)
	if asked := fake.asked(); len(asked) != 1 {
		t.Errorf("asked %d times, want once", len(asked))
	}
}

// A filer may grant a lock whose answer the mount never gets. The program is told
// of an error, and nobody holds the lock: it is given up with the file.
func TestLockGrantedWithoutAnAnswerIsGivenUp(t *testing.T) {
	defer func(wait time.Duration) { posixLockUnsettledWait = wait }(posixLockUnsettledWait)
	posixLockUnsettledWait = 0
	for name, flags := range map[string]uint32{"flock": fuse.FUSE_LK_FLOCK, "a range": 0} {
		t.Run(name, func(t *testing.T) {
			fake, a, b := openLockTestFile(t)
			fake.after = func(r *filer_pb.PosixLockRequest) error {
				if r.Op == filer_pb.PosixLockOp_TRY_LOCK && r.Lock.Owner == 7 {
					return status.Error(codes.Internal, "connection lost")
				}
				return nil
			}
			request := func(m lockTestMount, owner uint64) fuse.Status {
				return m.SetLk(nil, m.lock(f_WRLCK, owner, flags, 0, 9))
			}
			wantStatus(t, "lock", request(a, 7), fuse.EIO)
			wantStatus(t, "lock on another mount", request(b, 8), fuse.EAGAIN)
			a.close(7)
			wantStatus(t, "lock on another mount after the close", request(b, 8), fuse.OK)
		})
	}
}

// The unlock of a program does not fail, but the filer may not have heard of it.
// The close tells it again, and the renewals do not name the lock any more. A lock
// that is still left ends with its lease: nothing is kept for the next open file.
func TestUnlockThatFailsIsTriedAgain(t *testing.T) {
	fake, a, b := openLockTestFile(t)
	wantStatus(t, "lock", a.lockf(f_WRLCK, 7, 0, 9), fuse.OK)
	fake.set(func() {
		fake.before = func(r *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
			if r.Op == filer_pb.PosixLockOp_UNLOCK {
				return nil, status.Error(codes.Internal, "no connection to the owner")
			}
			return nil, nil
		}
	})
	wantStatus(t, "unlock", a.lockf(f_UNLCK, 7, 0, 9), fuse.OK)
	wantStatus(t, "lock on another mount", b.lockf(f_WRLCK, 8, 0, 9), fuse.EAGAIN)
	fake.asked()
	a.renewPosixLeases()
	if asked := fake.asked(); len(asked) != 0 {
		t.Errorf("%v renews a lock that was given up", asked)
	}
	a.settlePosixUnlocks()
	if asked := fake.asked(); !slices.Equal(asked, []string{"UNLOCK /tmp"}) {
		t.Errorf("%v, want the unlock again", asked)
	}
	fail := fake.before
	fake.set(func() { fake.before = nil })
	a.close(7)
	wantStatus(t, "lock on another mount after the close", b.lockf(f_WRLCK, 8, 0, 9), fuse.OK)

	wantStatus(t, "lock the file", b.flock(f_WRLCK, 8), fuse.OK)
	b.lockf(f_UNLCK, 8, 0, 9)
	fake.set(func() { fake.before = fail })
	b.close(8)
	if keys := b.posixKeys.at(""); len(keys) != 0 {
		t.Errorf("%v is kept of a closed file", keys)
	}

	// The next file that is opened has the number, and a lock of its own.
	wantStatus(t, "lock of the next file", b.lockf(f_WRLCK, 8, 20, 29), fuse.OK)
	b.settlePosixUnlocks()
	fake.set(func() { fake.before = nil })
	b.settlePosixUnlocks()
	held := fake.locks.Held(posixLockKeyPrefix + "/tmp")
	if len(held) != 1 || held[0].IsFlock || held[0].Start != 20 {
		t.Errorf("%v is locked, want only the lock of the next file", held)
	}
	fake.asked()
	b.settlePosixUnlocks()
	if asked := fake.asked(); len(asked) != 0 {
		t.Errorf("%v after the filer knew", asked)
	}
}

// The kernel does not wait until a file is closed, and gives its number to the next
// one that is opened. The end of the first lock must not be that of the second: not
// when the filer hears of both at once,
func TestLockDuringTheCloseOfAnEarlierFile(t *testing.T) {
	for _, fails := range []bool{false, true} {
		t.Run(fmt.Sprintf("the unlock fails %v", fails), func(t *testing.T) {
			fake, a, b := openLockTestFile(t)
			wantStatus(t, "lock", a.flock(f_WRLCK, 7), fuse.OK)
			arrived, goOn := make(chan struct{}), make(chan struct{})
			fake.set(func() {
				fake.before = func(r *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
					if r.Op != filer_pb.PosixLockOp_UNLOCK {
						return nil, nil
					}
					close(arrived)
					<-goOn
					if fails {
						return nil, status.Error(codes.Internal, "no connection to the owner")
					}
					return nil, nil
				}
			})
			closed, locked := make(chan struct{}), make(chan fuse.Status, 1)
			go func() { a.close(7); close(closed) }()
			<-arrived
			go func() { locked <- a.flock(f_WRLCK, 7) }()
			select {
			case code := <-locked:
				t.Errorf("lock: %v while the file before was being closed", code)
				locked <- code
			case <-time.After(50 * time.Millisecond):
			}
			fake.set(func() { fake.before = nil })
			close(goOn)
			<-closed
			wantStatus(t, "lock", <-locked, fuse.OK)
			wantLocksOn(t, "of the file that was opened next", fake, a, "/tmp")
			wantStatus(t, "lock on another mount", b.flock(f_WRLCK, 8), fuse.EAGAIN)
			wantStatus(t, "unlock", a.flock(f_UNLCK, 7), fuse.OK)
			wantLocksOn(t, "after the unlock", fake, a)
		})
	}
}

// and not when the mount hears of the close last.
func TestCloseOfAnEarlierFileComesLate(t *testing.T) {
	for name, flags := range map[string]uint32{"flock": fuse.FUSE_LK_FLOCK, "a range of an open file": 0} {
		for _, unlocked := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, unlocked %v", name, unlocked), func(t *testing.T) {
				fake, a, b := openLockTestFile(t)
				open := func() uint64 {
					_, id, _, _ := a.fhMap.AcquireFileHandle(a.WFS, a.fh.inode, a.fh.entry.GetEntry(), 0, 0)
					return uint64(id)
				}
				lock := func(typ uint32, fh uint64) {
					in := a.lock(typ, 7, flags, 0, 9)
					in.Fh = fh
					wantStatus(t, "lock or unlock", a.SetLk(nil, in), fuse.OK)
				}
				release := func(fh uint64) {
					in := &fuse.ReleaseIn{InHeader: rootCaller(), Fh: fh}
					if flags != 0 {
						in.LockOwner, in.ReleaseFlags = 7, fuse.FUSE_RELEASE_FLOCK_UNLOCK
					}
					in.NodeId = a.fh.inode
					a.Release(nil, in)
				}
				first, second := open(), open()
				lock(f_WRLCK, first)
				if unlocked {
					lock(f_UNLCK, first)
				}
				lock(f_WRLCK, second)
				release(first)
				wantLocksOn(t, "after the late close", fake, a, "/tmp")
				wantStatus(t, "lock on another mount", b.SetLk(nil, b.lock(f_WRLCK, 8, flags, 0, 9)), fuse.EAGAIN)
				release(second)
				wantLocksOn(t, "after both", fake, a)
				if keys := a.posixKeys.at(""); len(keys) != 0 {
					t.Errorf("%v is kept of closed files", keys)
				}
			})
		}
	}
}

// A program that finds its lock file removed closes it, and makes and locks the next
// one of that name. The kernel can give that the number of the one before, whose
// close the mount hears of later: the lock on the new file stays.
func TestLateCloseLeavesTheLockOnTheNextFileOfThatName(t *testing.T) {
	for name, flags := range map[string]uint32{"flock": fuse.FUSE_LK_FLOCK, "a range of an open file": 0, "a range of a process": 0} {
		for _, during := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, closed during the lock %v", name, during), func(t *testing.T) {
				fake, a, b := openLockTestFile(t)
				lock := func(m lockTestMount, owner uint64) fuse.Status {
					return m.SetLk(nil, m.lock(f_WRLCK, owner, flags, 0, 9))
				}
				release := func(m lockTestMount) {
					if name == "a range of a process" {
						flush := &fuse.FlushIn{InHeader: rootCaller(), Fh: uint64(m.fh.fh), LockOwner: 7}
						flush.NodeId = m.fh.inode
						m.Flush(nil, flush)
					}
					in := &fuse.ReleaseIn{InHeader: rootCaller(), Fh: uint64(m.fh.fh)}
					if in.NodeId = m.fh.inode; flags != 0 {
						in.LockOwner, in.ReleaseFlags = 7, fuse.FUSE_RELEASE_FLOCK_UNLOCK
					}
					m.Release(nil, in)
				}
				wantStatus(t, "lock", lock(a, 7), fuse.OK)
				peerUnlink(t, a.WFS, fake.hardLinkFiler, "tmp")
				wantLocksOn(t, "of the removed file", fake, a, "/tmp")
				wantStatus(t, "another program's lock on the removed file", lock(a, 9), fuse.EAGAIN)
				wantStatus(t, "another mount's lock on the removed file", lock(b, 8), fuse.EAGAIN)

				next := a
				inode := a.inodeToPath.Lookup("/tmp", 2, false, false, a.fh.inode+1, true)
				next.fh, _, _, _ = a.fhMap.AcquireFileHandle(a.WFS, inode, &filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o600}}, 0, 0)
				next.fh.RememberPath("/tmp")
				closed := make(chan struct{})
				if during {
					fake.set(func() {
						fake.after = func(r *filer_pb.PosixLockRequest) error {
							if r.Op == filer_pb.PosixLockOp_TRY_LOCK {
								fake.set(func() { fake.after = nil })
								go func() { release(a); close(closed) }()
								time.Sleep(50 * time.Millisecond) // for the close to get ahead of the answer
							}
							return nil
						}
					})
				}
				wantStatus(t, "lock on the next file", lock(next, 7), fuse.OK)
				if !during {
					release(a)
					close(closed)
				}
				<-closed
				wantLocksOn(t, "after the late close", fake, a, "/tmp")
				wantStatus(t, "another program's lock", lock(next, 9), fuse.EAGAIN)
				wantStatus(t, "another mount's lock", lock(b, 8), fuse.EAGAIN)
				release(next)
				wantLocksOn(t, "after both", fake, a)
				if keys := a.posixKeys.at(""); len(keys) != 0 {
					t.Errorf("%v is kept of closed files", keys)
				}
			})
		}
	}
}

// A process has one number for all its files. An unlock through the removed one leaves
// what it has locked in the next one of that name, and the other way round.
func TestUnlockLeavesTheLockOnTheOtherFileOfThatName(t *testing.T) {
	for _, removedFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("the removed file first %v", removedFirst), func(t *testing.T) {
			fake, a, b := openLockTestFile(t)
			wantStatus(t, "lock", a.lockf(f_WRLCK, 7, 0, 9), fuse.OK)
			peerUnlink(t, a.WFS, fake.hardLinkFiler, "tmp")
			next := a
			inode := a.inodeToPath.Lookup("/tmp", 2, false, false, a.fh.inode+1, true)
			next.fh, _, _, _ = a.fhMap.AcquireFileHandle(a.WFS, inode, &filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o600}}, 0, 0)
			next.fh.RememberPath("/tmp")
			wantStatus(t, "lock on the next file", next.lockf(f_WRLCK, 7, 5, 14), fuse.OK)

			first, second, left := a, next, posixlock.Range{Start: 5, End: 14}
			if !removedFirst {
				first, second, left = next, a, posixlock.Range{Start: 0, End: 9}
			}
			wantStatus(t, "unlock", first.lockf(f_UNLCK, 7, 0, 19), fuse.OK)
			held := fake.locks.Held(posixLockKeyPrefix + "/tmp")
			if len(held) != 1 || held[0].Start != left.Start || held[0].End != left.End {
				t.Fatalf("%v is locked, want %d to %d", held, left.Start, left.End)
			}
			a.renewPosixLeases()
			wantStatus(t, "another mount's lock", b.lockf(f_WRLCK, 8, left.Start, left.End), fuse.EAGAIN)
			wantStatus(t, "unlock the other", second.lockf(f_UNLCK, 7, 0, 19), fuse.OK)
			wantLocksOn(t, "after both", fake, a)
			if keys := a.posixKeys.at(""); len(keys) != 0 {
				t.Errorf("%v is kept of unlocked files", keys)
			}
		})
	}
}

// A file can take the name of one that the same process has locked and still open. The
// filer knows both locks by that name and the process: the read lock of the one must not
// take the place of the write lock of the other.
func TestReadLockLeavesTheWriteLockOnTheOtherFileOfThatName(t *testing.T) {
	const key = posixLockKeyPrefix + "/new"
	for _, moves := range []bool{true, false} {
		t.Run(fmt.Sprintf("the lock moves %v", moves), func(t *testing.T) {
			fake, a, _ := openLockTestFile(t)
			inode := a.inodeToPath.Lookup("/new", 2, false, false, a.fh.inode+1, true)
			replaced := a
			replaced.fh, _, _, _ = a.fhMap.AcquireFileHandle(a.WFS, inode, &filer_pb.Entry{Name: "new", Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o600}}, 0, 0)
			replaced.fh.RememberPath("/new")
			wantStatus(t, "lock the file to replace", replaced.lockf(f_WRLCK, 7, 10, 19), fuse.OK)
			if moves {
				wantStatus(t, "lock", a.lockf(f_RDLCK, 7, 5, 24), fuse.OK)
			}
			a.inodeToPath.MovePath("/tmp", "/new", 0)
			a.fh.RememberPath("/new")

			// A lock in the way of the last part: none of it is taken.
			other := posixlock.Range{Start: 24, End: 24, Type: posixlock.Write, Sid: 99, Owner: 1}
			fake.locks.TryLock(key, other, testLease)
			wantHeld := func(when string, want ...posixlock.Range) {
				t.Helper()
				for _, renewed := range []bool{false, true} {
					var got []posixlock.Range
					for _, lk := range fake.locks.Held(key) {
						if lk.Sid == a.posixSid {
							got = append(got, posixlock.Range{Start: lk.Start, End: lk.End, Type: lk.Type})
						}
					}
					if !slices.Equal(got, want) {
						t.Fatalf("%s: %v is locked, want %v (renewed %v)", when, got, want, renewed)
					}
					a.renewPosixLeases()
				}
			}
			write := posixlock.Range{Start: 10, End: 19, Type: posixlock.Write}
			if moves {
				a.followLockedFiles("")
			} else {
				wantStatus(t, "lock what another mount has locked", a.lockf(f_RDLCK, 7, 5, 24), fuse.EAGAIN)
			}
			wantHeld("with a lock in the way", write)
			fake.locks.Unlock(key, other)

			if moves {
				a.followLockedFiles("")
			} else {
				wantStatus(t, "lock", a.lockf(f_RDLCK, 7, 5, 24), fuse.OK)
			}
			wantHeld("with both", posixlock.Range{Start: 5, End: 9, Type: posixlock.Read}, write, posixlock.Range{Start: 20, End: 24, Type: posixlock.Read})
			// Its own lock changes as before.
			wantStatus(t, "make it a write lock", a.lockf(f_WRLCK, 7, 5, 24), fuse.OK)
			wantHeld("with two write locks", posixlock.Range{Start: 5, End: 24, Type: posixlock.Write})
			wantStatus(t, "make it a read lock", a.lockf(f_RDLCK, 7, 5, 24), fuse.OK)
			wantHeld("with both again", posixlock.Range{Start: 5, End: 9, Type: posixlock.Read}, write, posixlock.Range{Start: 20, End: 24, Type: posixlock.Read})

			// Others can read once only the read lock is left.
			wantStatus(t, "unlock the replaced file", replaced.lockf(f_UNLCK, 7, 0, 99), fuse.OK)
			wantHeld("with the read lock", posixlock.Range{Start: 5, End: 24, Type: posixlock.Read})
			wantStatus(t, "unlock", a.lockf(f_UNLCK, 7, 0, 99), fuse.OK)
			wantLocksOn(t, "after both", fake, a)
			if keys := a.posixKeys.at(""); len(keys) != 0 {
				t.Errorf("%v is kept of unlocked files", keys)
			}
		})
	}
}

// The filer is asked for such a read lock in parts. When it refuses one, the process
// keeps the write lock that it wanted to lower.
func TestRefusedReadLockLeavesTheWriteLock(t *testing.T) {
	const key = posixLockKeyPrefix + "/new"
	fake, a, _ := openLockTestFile(t)
	inode := a.inodeToPath.Lookup("/new", 2, false, false, a.fh.inode+1, true)
	replaced := a
	replaced.fh, _, _, _ = a.fhMap.AcquireFileHandle(a.WFS, inode, &filer_pb.Entry{Name: "new", Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o600}}, 0, 0)
	replaced.fh.RememberPath("/new")
	wantStatus(t, "lock the file to replace", replaced.lockf(f_WRLCK, 7, 10, 19), fuse.OK)
	a.inodeToPath.MovePath("/tmp", "/new", 0)
	a.fh.RememberPath("/new")
	wantStatus(t, "lock", a.lockf(f_WRLCK, 7, 0, 5), fuse.OK)
	wantStatus(t, "lock", a.lockf(f_WRLCK, 7, 22, 24), fuse.OK)

	other := posixlock.Range{Start: 29, End: 29, Type: posixlock.Write, Sid: 99, Owner: 1}
	fake.locks.TryLock(key, other, testLease)
	wantHeld := func(when string, want ...posixlock.Range) {
		t.Helper()
		var got []posixlock.Range
		for _, lk := range fake.locks.Held(key) {
			if lk.Sid == a.posixSid {
				got = append(got, posixlock.Range{Start: lk.Start, End: lk.End, Type: lk.Type})
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s: %v is locked, want %v", when, got, want)
		}
	}
	write := posixlock.Range{Start: 10, End: 19, Type: posixlock.Write}
	wantStatus(t, "lock what another mount has locked", a.lockf(f_RDLCK, 7, 0, 29), fuse.EAGAIN)
	wantHeld("refused", posixlock.Range{Start: 0, End: 5, Type: posixlock.Write}, write, posixlock.Range{Start: 22, End: 24, Type: posixlock.Write})

	fake.locks.Unlock(key, other)
	wantStatus(t, "lock", a.lockf(f_RDLCK, 7, 0, 29), fuse.OK)
	lowered := []posixlock.Range{{Start: 0, End: 9, Type: posixlock.Read}, write, {Start: 20, End: 29, Type: posixlock.Read}}
	wantHeld("granted", lowered...)
	a.renewPosixLeases()
	wantHeld("renewed", lowered...)
}

// A call that fails once the lock is the process's, and only lowers its write lock, does
// not fail the request: part of the write lock would be lowered already, and another
// mount could read there. The next renewal lowers the rest.
func TestReadLockWhoseLastPartsFail(t *testing.T) {
	defer func(wait time.Duration) { posixLockUnsettledWait = wait }(posixLockUnsettledWait)
	posixLockUnsettledWait = 0
	const key = posixLockKeyPrefix + "/new"
	for name, answer := range map[string]func() (*filer_pb.PosixLockResponse, error){
		"with an error": func() (*filer_pb.PosixLockResponse, error) {
			return nil, status.Error(codes.Internal, "connection lost")
		},
		"as the filer can't tell": func() (*filer_pb.PosixLockResponse, error) { return &filer_pb.PosixLockResponse{}, nil },
	} {
		t.Run(name, func(t *testing.T) {
			fake, a, _ := openLockTestFile(t)
			inode := a.inodeToPath.Lookup("/new", 2, false, false, a.fh.inode+1, true)
			replaced := a
			replaced.fh, _, _, _ = a.fhMap.AcquireFileHandle(a.WFS, inode, &filer_pb.Entry{Name: "new", Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o600}}, 0, 0)
			replaced.fh.RememberPath("/new")
			wantStatus(t, "lock the file to replace", replaced.lockf(f_WRLCK, 7, 10, 19), fuse.OK)
			a.inodeToPath.MovePath("/tmp", "/new", 0)
			a.fh.RememberPath("/new")
			wantStatus(t, "lock", a.lockf(f_WRLCK, 7, 0, 5), fuse.OK)
			wantStatus(t, "lock", a.lockf(f_WRLCK, 7, 22, 24), fuse.OK)

			fake.set(func() {
				fake.before = func(r *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
					if r.Op == filer_pb.PosixLockOp_TRY_LOCK && r.Lock.Start == 22 {
						return answer()
					}
					return nil, nil
				}
			})
			wantStatus(t, "make it a read lock", a.lockf(f_RDLCK, 7, 0, 29), fuse.OK)

			tryOther := func(typ uint32, start, end uint64) bool {
				other := posixlock.Range{Start: start, End: end, Type: typ, Sid: 99, Owner: 1}
				_, granted, _ := fake.locks.TryLock(key, other, testLease)
				fake.locks.Unlock(key, other)
				return granted
			}
			for _, renewed := range []bool{false, true} {
				for start := uint64(0); start < 30; start++ {
					if tryOther(posixlock.Write, start, start) {
						t.Errorf("another mount can write at %d (renewed %v)", start, renewed)
					}
				}
				if tryOther(posixlock.Read, 10, 19) {
					t.Errorf("another mount can read what the replaced file has locked (renewed %v)", renewed)
				}
				if got := tryOther(posixlock.Read, 22, 24); got != renewed {
					t.Errorf("another mount can read the last part: %v (renewed %v)", got, renewed)
				}
				a.renewPosixLeases()
			}
			wantStatus(t, "unlock", a.lockf(f_UNLCK, 7, 0, 99), fuse.OK)
			wantStatus(t, "unlock the replaced file", replaced.lockf(f_UNLCK, 7, 0, 99), fuse.OK)
			wantLocksOn(t, "after both", fake, a)
		})
	}
}

// A handover from an earlier release tells a key's locks but not which of the files of that name has them.
// Nobody closes the others with that number, so they do not keep a lock.
func TestCloseAfterAHandoverGivesTheLockUp(t *testing.T) {
	fake, a, _ := openLockTestFile(t)
	wantStatus(t, "lock", a.flock(f_WRLCK, 7), fuse.OK)
	key := posixLockKeyPrefix + "/tmp"
	a.importRoutedLock(a.fh.inode+1, key, a.posixOwn.Held(key)[0])
	a.close(7)
	wantLocksOn(t, "after the close", fake, a)
}

// A mount that did not renew in time may have lost a lock to another one.
func TestRenewalTellsOfALostLock(t *testing.T) {
	fake, a, b := openLockTestFile(t)
	wantStatus(t, "lock", a.flock(f_WRLCK, 7), fuse.OK)
	fake.locks = posixlock.NewManager()
	wantStatus(t, "lock on another mount", b.flock(f_WRLCK, 8), fuse.OK)
	lost := func() bool {
		_, lost := a.posixLostKeys.Load(posixLockKeyPrefix + "/tmp")
		return lost
	}
	a.renewPosixLeases()
	if !lost() {
		t.Error("nobody is told of the lost lock")
	}
	wantStatus(t, "unlock on the other mount", b.flock(f_UNLCK, 8), fuse.OK)
	a.renewPosixLeases()
	wantLocksOn(t, "once the other one gave it up", fake, a, "/tmp")
	if lost() {
		t.Error("the lock is held again, but the next loss would not be reported")
	}
}

// A renewal names the locks that were held when it was made. If it reaches the filer
// after an unlock, the lock would be back with nobody to give it up.
func TestUnlockWaitsForARenewalUnderWay(t *testing.T) {
	fake, a, b := openLockTestFile(t)
	wantStatus(t, "lock", a.flock(f_WRLCK, 7), fuse.OK)
	arrived, goOn := make(chan struct{}), make(chan struct{})
	fake.set(func() {
		fake.before = func(r *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
			if r.Op == filer_pb.PosixLockOp_KEEP_ALIVE {
				close(arrived)
				<-goOn
			}
			return nil, nil
		}
	})
	renewed, unlocked := make(chan struct{}), make(chan fuse.Status, 1)
	go func() { a.renewPosixLeases(); close(renewed) }()
	<-arrived
	go func() { unlocked <- a.flock(f_UNLCK, 7) }()
	select {
	case <-unlocked:
		t.Error("the unlock overtook the renewal")
		unlocked <- fuse.OK
	case <-time.After(50 * time.Millisecond):
	}
	close(goOn)
	<-renewed
	wantStatus(t, "unlock", <-unlocked, fuse.OK)
	wantLocksOn(t, "after the unlock", fake, a)
	wantStatus(t, "lock on another mount", b.flock(f_WRLCK, 8), fuse.OK)
}

// The same while a lock is granted: a renewal that does not name it would drop it.
func TestRenewalWaitsForALockUnderWay(t *testing.T) {
	fake, a, b := openLockTestFile(t)
	wantStatus(t, "lock", a.lockf(f_WRLCK, 7, 0, 9), fuse.OK)
	granted, goOn := make(chan struct{}), make(chan struct{})
	fake.set(func() {
		fake.after = func(r *filer_pb.PosixLockRequest) error {
			if r.Op == filer_pb.PosixLockOp_TRY_LOCK {
				close(granted)
				<-goOn
			}
			return nil
		}
	})
	locked, renewed := make(chan fuse.Status, 1), make(chan struct{})
	go func() { locked <- a.lockf(f_WRLCK, 7, 20, 29) }()
	<-granted
	fake.set(func() { fake.after = nil })
	go func() { a.renewPosixLeases(); close(renewed) }()
	time.Sleep(50 * time.Millisecond)
	close(goOn)
	wantStatus(t, "lock another range", <-locked, fuse.OK)
	<-renewed
	wantStatus(t, "lock it on another mount", b.lockf(f_WRLCK, 8, 20, 29), fuse.EAGAIN)
}

// Programs that lock ranges of one file do not wait for each other's calls.
func TestUnlockDoesNotWaitForOtherPrograms(t *testing.T) {
	fake, a, _ := openLockTestFile(t)
	wantStatus(t, "lock", a.lockf(f_WRLCK, 7, 0, 9), fuse.OK)
	wantStatus(t, "lock by another program", a.lockf(f_WRLCK, 8, 20, 29), fuse.OK)
	arrived, goOn := make(chan struct{}, 2), make(chan struct{})
	fake.set(func() {
		fake.before = func(r *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
			if r.Lock.Owner != 7 {
				arrived <- struct{}{}
				<-goOn
			}
			return nil, nil
		}
	})
	others := make(chan fuse.Status, 2)
	go func() { others <- a.lockf(f_WRLCK, 9, 40, 49) }()
	go func() { others <- a.lockf(f_UNLCK, 8, 20, 29) }()
	for range 2 {
		select {
		case <-arrived:
		case <-time.After(5 * time.Second):
			t.Error("a lock and an unlock of two programs wait for each other")
		}
	}
	unlocked := make(chan fuse.Status, 1)
	go func() { unlocked <- a.lockf(f_UNLCK, 7, 0, 9) }()
	select {
	case status := <-unlocked:
		wantStatus(t, "unlock", status, fuse.OK)
	case <-time.After(5 * time.Second):
		t.Error("the unlock waits for the calls of other programs")
	}
	close(goOn)
	for range 2 {
		wantStatus(t, "call of another program", <-others, fuse.OK)
	}
}

// handOverLocks has the locks of from cross to another mount. Both have /tmp open.
func handOverLocks(t *testing.T, from, to lockTestMount) {
	t.Helper()
	var state bytes.Buffer
	if err := from.exportLocks(&handoverEncoder{w: &state, crc: crc32.NewIEEE()}, nil); err != nil {
		t.Fatalf("export: %v", err)
	}
	imp := &handoverImport{fileHandles: []*hpb.FileHandle{{Inode: to.fh.inode}}}
	for r := bufio.NewReader(&state); ; {
		frame := &hpb.HandoverFrame{}
		if protodelim.UnmarshalFrom(r, frame) != nil {
			break
		}
		if err := imp.add(frame); err != nil {
			t.Fatalf("import: %v", err)
		}
	}
	to.posixSid = from.posixSid
	to.importLocks(imp)
}

// A handover writes down which locks there are, and then who has them at which key.
func TestHandoverWaitsForALockThatMoves(t *testing.T) {
	fake, a, b := openLockTestFile(t)
	wantStatus(t, "lock", a.flock(f_WRLCK, 7), fuse.OK)
	arrived, goOn := make(chan struct{}), make(chan struct{})
	fake.set(func() {
		fake.before = func(r *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
			if r.Op == filer_pb.PosixLockOp_TRY_LOCK {
				close(arrived)
				<-goOn
			}
			return nil, nil
		}
	})
	a.inodeToPath.MovePath("/tmp", "/moved", 0)
	settled := make(chan struct{})
	go func() { a.settlePosixLocks(); close(settled) }()
	<-arrived
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := a.QuiesceBackground(ctx); err == nil {
		t.Error("the handover goes on while a lock moves")
	}
	close(goOn)
	<-settled
	if err := a.QuiesceBackground(context.Background()); err != nil {
		t.Fatal(err)
	}
	fake.set(func() { fake.before = nil })
	a.inodeToPath.MovePath("/moved", "/again", 0)
	fake.asked()
	a.settlePosixLocks()
	if asked := fake.asked(); len(asked) != 0 {
		t.Errorf("%v during the handover", asked)
	}

	handOverLocks(t, a, b)
	b.renewPosixLeases()
	if asked := fake.asked(); !slices.Equal(asked, []string{"KEEP_ALIVE /moved"}) {
		t.Errorf("%v after the handover, want the lock renewed where it is", asked)
	}
	a.ResumeBackground()
	a.settlePosixLocks()
	wantLocksOn(t, "once a handover was given up", fake, a, "/again")
}

// At an older filer, the renewals of the other locks keep one whose unlock got lost.
func TestHandoverTakesUnlocksAlongThatFailed(t *testing.T) {
	fake, a, b := openLockTestFile(t)
	wantStatus(t, "lock", a.lockf(f_WRLCK, 7, 0, 9), fuse.OK)
	wantStatus(t, "lock another range", a.lockf(f_WRLCK, 7, 20, 29), fuse.OK)
	wantStatus(t, "lock of a file that is closed", a.flock(f_WRLCK, 8), fuse.OK)
	fake.set(func() {
		fake.before = func(r *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
			if r.Op == filer_pb.PosixLockOp_UNLOCK {
				return nil, status.Error(codes.Internal, "no connection to the owner")
			}
			return nil, nil
		}
	})
	wantStatus(t, "unlock", a.lockf(f_UNLCK, 7, 0, 9), fuse.OK)
	a.releaseFlockOwner(a.fh.inode, 8, uint64(a.fh.fh))
	fake.set(func() { fake.before = nil })

	handOverLocks(t, a, b)
	b.settlePosixLocks()
	held := fake.locks.Held(posixLockKeyPrefix + "/tmp")
	if len(held) != 1 || held[0].IsFlock || held[0].Start != 20 {
		t.Errorf("%v is locked, want only the range that was not unlocked", held)
	}
}

// Release 4.60 tells under which key a lock is, but not of which file, and leaves it
// there when the file is renamed.
func TestHandoverOfARenamedFileFromAnEarlierRelease(t *testing.T) {
	fake, _, b := openLockTestFile(t)
	key := posixLockKeyPrefix + "/before"
	locks := []posixlock.Range{
		{End: 9, Type: posixlock.Write, Sid: b.posixSid, Owner: 7},
		{Start: 20, End: 29, Type: posixlock.Write, Sid: b.posixSid, Owner: 7},
		{End: math.MaxUint64, Type: posixlock.Write, Sid: b.posixSid, Owner: 8, IsFlock: true},
	}
	for _, lk := range locks {
		if _, granted, err := fake.locks.TryLock(key, lk, testLease); !granted {
			t.Fatal(err)
		}
	}
	b.importLocks(&handoverImport{
		fileHandles: []*hpb.FileHandle{{Inode: b.fh.inode}, {Inode: b.fh.inode + 1}},
		lockHints:   []*hpb.LockOwners{{Key: b.fh.inode, Owners: []uint64{7}}, {Key: b.fh.inode + 2, Owners: []uint64{7}}},
		routed:      []*hpb.RoutedKey{{Key: key, Ranges: routedRanges(locks)}},
	})
	b.renewPosixLeases()
	if asked := fake.asked(); !slices.Equal(asked, []string{"KEEP_ALIVE /before"}) {
		t.Errorf("%v, want the locks renewed", asked)
	}
	b.settlePosixLocks()
	wantLocksOn(t, "once the ranges follow their file", fake, b, "/before", "/tmp")
	if held := fake.locks.Held(key); len(held) != 1 || !held[0].IsFlock {
		t.Errorf("%v is left under the old name, want the lock without a file", held)
	}
	wantStatus(t, "change the other lock", b.flock(f_RDLCK, 8), fuse.OK)
	wantLocksOn(t, "once its file is known", fake, b, "/tmp")
	b.releasePosixOwner(b.fh.inode, 7, 0)
	b.close(8)
	wantLocksOn(t, "after the close", fake, b)
	if kept := b.posixKeys.at(""); len(kept) != 0 || len(b.posixOwn.Snapshot()) != 0 {
		t.Errorf("%v is kept", kept)
	}
}

// The close alone tells the file of a flock as well.
func TestCloseGivesUpAFlockFromAnEarlierRelease(t *testing.T) {
	fake, _, b := openLockTestFile(t)
	key := posixLockKeyPrefix + "/before"
	lk := posixlock.Range{End: math.MaxUint64, Type: posixlock.Write, Sid: b.posixSid, Owner: 8, IsFlock: true}
	fake.locks.TryLock(key, lk, testLease)
	b.importLocks(&handoverImport{routed: []*hpb.RoutedKey{{Key: key, Ranges: routedRanges([]posixlock.Range{lk})}}})
	b.flock(f_UNLCK, 9)
	wantLocksOn(t, "after the unlock of another file", fake, b, "/before")
	b.close(8)
	wantLocksOn(t, "after the close", fake, b)
}

// A filer takes a round that is not later for the one before.
func TestRoundsIncreaseWhenTheClockIsSetBack(t *testing.T) {
	_, a, _ := openLockTestFile(t)
	last := time.Now().Add(time.Hour).UnixNano()
	a.posixRound.Store(last)
	a.renewPosixLeases()
	if round := a.posixRound.Load(); round <= last {
		t.Errorf("round %d after %d", round, last)
	}
}

// What a program wrote under a lock is for the next one that gets it, on any mount.
// It has to be stored before the filer hears of the unlock, and the next one has to
// know how far to follow the changes. A read lock promises nothing.
func TestUnlockStoresTheFileFirst(t *testing.T) {
	for name, c := range map[string]struct {
		take, giveUp func(m lockTestMount) fuse.Status
		stores       bool
	}{
		"flock": {
			func(m lockTestMount) fuse.Status { return m.flock(f_WRLCK, 7) },
			func(m lockTestMount) fuse.Status { return m.flock(f_UNLCK, 7) }, true,
		},
		"a range": {
			func(m lockTestMount) fuse.Status { return m.lockf(f_WRLCK, 7, 10, 19) },
			func(m lockTestMount) fuse.Status { return m.lockf(f_UNLCK, 7, 15, 99) }, true,
		},
		"another range": {
			func(m lockTestMount) fuse.Status { return m.lockf(f_WRLCK, 7, 10, 19) },
			func(m lockTestMount) fuse.Status { return m.lockf(f_UNLCK, 7, 20, 99) }, false,
		},
		"made a read lock": {
			func(m lockTestMount) fuse.Status { return m.flock(f_WRLCK, 7) },
			func(m lockTestMount) fuse.Status { return m.flock(f_RDLCK, 7) }, true,
		},
		"read lock": {
			func(m lockTestMount) fuse.Status { return m.flock(f_RDLCK, 7) },
			func(m lockTestMount) fuse.Status { return m.flock(f_UNLCK, 7) }, false,
		},
		"locked again": {
			func(m lockTestMount) fuse.Status { return m.flock(f_WRLCK, 7) },
			func(m lockTestMount) fuse.Status { return m.flock(f_WRLCK, 7) }, false,
		},
		"made a write lock": {
			func(m lockTestMount) fuse.Status { return m.flock(f_RDLCK, 7) },
			func(m lockTestMount) fuse.Status { return m.flock(f_WRLCK, 7) }, false,
		},
		"close": {
			func(m lockTestMount) fuse.Status { return m.flock(f_WRLCK, 7) },
			func(m lockTestMount) fuse.Status { m.close(7); return fuse.OK }, true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			fake, a, _ := openSharedLockTestFile(t)
			a.ownChangeTsNs.Store(1) // of another file
			wantStatus(t, "lock", c.take(a), fuse.OK)
			writeUnstored(a.fh)
			requests := 0
			fake.set(func() {
				fake.before = func(r *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
					requests++
					stored := fake.stored("tmp")
					if (len(stored.Chunks) == 2) != c.stores {
						t.Errorf("%d chunks are stored at %v, the program wrote 2", len(stored.Chunks), r.Op)
					}
					if c.stores != (r.ChangedTsNs > 0) || r.ChangedTsNs > 0 && r.ChangedTsNs != stored.CommitTsNs {
						t.Errorf("%v names the change %d, the file was stored at %d", r.Op, r.ChangedTsNs, stored.CommitTsNs)
					}
					return nil, nil
				}
			})
			wantStatus(t, "give up", c.giveUp(a), fuse.OK)
			if requests != 1 {
				t.Errorf("%d requests, want 1", requests)
			}
		})
	}
}

// A new file is stored before it is locked, or another machine finds none of that name,
// and makes and locks one of its own. With -dlm the open has kept the name already.
func TestNewFileIsStoredBeforeItIsLocked(t *testing.T) {
	for name, c := range map[string]struct{ wholeFiles, taken, stored bool }{
		"-dlm.locks":        {stored: true},
		"-dlm":              {wholeFiles: true},
		"the name is taken": {taken: true}, // for the close to tell
	} {
		t.Run(name, func(t *testing.T) {
			fake, a, _ := openSharedLockTestFile(t)
			if c.wholeFiles {
				a.lockClient = cluster.NewLockClient(a.option.GrpcDialOption, a.option.FilerAddresses[0])
			}
			in, out := &fuse.CreateIn{InHeader: rootCaller(), Flags: syscall.O_RDWR | syscall.O_CREAT, Mode: 0o644}, &fuse.CreateOut{}
			wantStatus(t, "create", a.Create(nil, in, "new.lock", out), fuse.OK)
			a.fh = a.GetHandle(FileHandleId(out.Fh))
			if fake.stored("new.lock") != nil {
				t.Fatal("the open alone has stored the file")
			}
			if c.taken {
				other := &filer_pb.Entry{Name: "new.lock", Attributes: &filer_pb.FuseAttributes{FileMode: 0o600}}
				if _, err := fake.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: "/", Entry: other}); err != nil {
					t.Fatal(err)
				}
			}
			wantStatus(t, "lock", a.flock(f_WRLCK, 7), fuse.OK)
			if stored := !a.fh.unpublishedCreate(); stored != c.stored {
				t.Errorf("stored once it is locked: %v", stored)
			}
		})
	}
}

// The lock is granted once this mount knows what its last holder changed, and its
// kernel asks how long the file is now, and whether it still has a name. A mount has
// its own changes, and is not told of them by the log.
func TestLockWaitsForTheChangesUnderIt(t *testing.T) {
	const changedTsNs = 1000
	defer func(wait time.Duration) { posixLockFollowWait = wait }(posixLockFollowWait)
	for name, request := range map[string]func(m lockTestMount) fuse.Status{
		"tried": func(m lockTestMount) fuse.Status { return m.flock(f_RDLCK, 8) },
		"waited for": func(m lockTestMount) fuse.Status {
			return m.SetLkw(nil, m.lock(f_WRLCK, 8, 0, 0, 9))
		},
	} {
		t.Run(name, func(t *testing.T) {
			posixLockFollowWait = time.Minute
			fake, a, b := openSharedLockTestFile(t)
			a.ownChangeTsNs.Store(changedTsNs)
			kernel := recordKernelNotifies(t)
			a.fuseServer, b.fuseServer = &fuse.Server{}, &fuse.Server{}
			lockOn := func(m lockTestMount, owner uint64) {
				wantStatus(t, "lock", m.flock(f_WRLCK, owner), fuse.OK)
				wantStatus(t, "lock a range", m.lockf(f_WRLCK, owner, 0, 9), fuse.OK)
				wantStatus(t, "unlock the range", m.lockf(f_UNLCK, owner, 0, 9), fuse.OK)
				wantStatus(t, "unlock", m.flock(f_UNLCK, owner), fuse.OK)
			}
			lockOn(a, 7)
			lockOn(a, 7)

			granted := make(chan fuse.Status, 1)
			go func() { granted <- request(b) }()
			notYet := func(what string) {
				t.Helper()
				select {
				case code := <-granted:
					t.Fatalf("lock: %v before %s", code, what)
				case <-time.After(50 * time.Millisecond):
				}
			}
			b.metaCache.NoteSubscribedTsNs(changedTsNs - 1)
			notYet("the changes were known")
			// A change can wait for the file, as while that is stored.
			busy := b.fhLockTable.AcquireLock("test", b.fh.fh, util.ExclusiveLock)
			free := sync.OnceFunc(func() { b.fhLockTable.ReleaseLock(b.fh.fh, busy) })
			defer free()
			stored := fake.stored("tmp")
			change := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: stored.CommitTsNs + 1, EventNotification: &filer_pb.EventNotification{OldEntry: stored, NewEntry: stored, NewParentPath: "/"}}
			if err := b.metaCache.ApplyMetadataResponse(context.Background(), change, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
				t.Fatal(err)
			}
			b.metaCache.NoteSubscribedTsNs(changedTsNs)
			notYet("the file had them")
			f := &b.fh.formerEnd
			f.until, f.settled = time.Now().Add(time.Minute), make(chan struct{})
			free()
			b.metaCache.WaitForEntryInvalidations()
			before := kernel.count()
			notYet("the kernel may hear of the new size")
			if told := kernel.since(before); len(told) != 0 {
				t.Errorf("the kernel drops what it knows of %v before that", told)
			}
			f.forget()
			wantStatus(t, "lock", <-granted, fuse.OK)
			if told := kernel.since(before); !slices.Equal(told, []uint64{b.fh.inode}) {
				t.Errorf("the kernel drops what it knows of %v, want the locked file %d", told, b.fh.inode)
			}
			b.close(8)
			lockOn(b, 8)
			lockOn(a, 7)

			// It does not wait for ever: the filer may not get at them.
			posixLockFollowWait = 20 * time.Millisecond
			a.ownChangeTsNs.Store(changedTsNs + 1)
			lockOn(a, 7)
			before = kernel.count()
			wantStatus(t, "lock without the changes", request(b), fuse.OK)
			if kernel.count() == before {
				t.Error("the kernel goes on with what it knew of the file")
			}
		})
	}
}

func TestOwnChangesInTheLog(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	created := &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "f", CommitTsNs: 90}}
	removed := &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: "f"}}
	renamed := &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: "f"}, NewEntry: &filer_pb.Entry{Name: "g", CommitTsNs: 55}}
	for i, c := range []struct {
		event *filer_pb.SubscribeMetadataResponse
		want  int64
	}{
		{&filer_pb.SubscribeMetadataResponse{TsNs: 50, MutationTsNs: 49, EventNotification: removed}, 50},
		// Made up from an answer without the event, as of a file that another mount stored.
		{&filer_pb.SubscribeMetadataResponse{TsNs: 91, EventNotification: created}, 50},
		{&filer_pb.SubscribeMetadataResponse{TsNs: 92, EventNotification: removed}, 50},
		// The position with a rename is past its event.
		{&filer_pb.SubscribeMetadataResponse{TsNs: 99, EventNotification: renamed}, 55},
		{&filer_pb.SubscribeMetadataResponse{TsNs: 54, MutationTsNs: 54, EventNotification: removed}, 55},
		{&filer_pb.SubscribeMetadataResponse{TsNs: 60, MutationTsNs: 60, EventNotification: created}, 60},
	} {
		wfs.noteOwnChange(c.event)
		if got := wfs.ownChangeTsNs.Load(); got != c.want {
			t.Fatalf("%d after event %d, want %d", got, i, c.want)
		}
	}
}

// Programs that poll for a lock open and close the file each time. Only the try may
// cost a call, and not even that when the holder is on the same mount.
func TestLocksThatAreRefusedCostNoOtherCall(t *testing.T) {
	fake, a, b := openSharedLockTestFile(t)
	wantStatus(t, "lock", a.flock(f_WRLCK, 7), fuse.OK)
	fake.asked()
	wantStatus(t, "lock on the same mount", a.flock(f_WRLCK, 8), fuse.EAGAIN)
	out := &fuse.LkOut{}
	wantStatus(t, "ask on the same mount", a.GetLk(nil, a.lock(f_WRLCK, 8, fuse.FUSE_LK_FLOCK, 0, math.MaxUint64), out), fuse.OK)
	if out.Lk.Typ != f_WRLCK || out.Lk.Pid != 7 {
		t.Errorf("held by %+v, want the lock of process 7", out.Lk)
	}
	if asked := fake.asked(); len(asked) != 0 {
		t.Errorf("%v for a lock of the same mount", asked)
	}
	wantStatus(t, "lock on another mount", b.flock(f_WRLCK, 9), fuse.EAGAIN)
	wantStatus(t, "ask on another mount", b.GetLk(nil, b.lock(f_WRLCK, 9, fuse.FUSE_LK_FLOCK, 0, math.MaxUint64), out), fuse.OK)
	if out.Lk.Typ != f_WRLCK || out.Lk.Pid != 7 {
		t.Errorf("held by %+v on another mount, want the lock of process 7", out.Lk)
	}
	b.close(9)
	if asked := fake.asked(); !slices.Equal(asked, []string{"TRY_LOCK /tmp", "GET_LK /tmp"}) {
		t.Errorf("%v, want no call for the close", asked)
	}
	a.close(7)
	if asked := fake.asked(); !slices.Equal(asked, []string{"UNLOCK /tmp"}) {
		t.Errorf("%v, want one call for the close of the holder", asked)
	}
}

func TestLocksStayOnTheMountWithoutTheOption(t *testing.T) {
	for name, option := range map[string]func(o *Option){
		"off":             func(o *Option) { o.SharedFileLocks = false },
		"writeback cache": func(o *Option) { o.WritebackCache = true },
	} {
		t.Run(name, func(t *testing.T) {
			fake, a, b := openSharedLockTestFile(t)
			for _, m := range []lockTestMount{a, b} {
				option(m.option)
				m.posixLocks = NewPosixLockTable()
				wantStatus(t, "lock", m.flock(f_WRLCK, 7), fuse.OK)
				wantStatus(t, "lock of another program", m.flock(f_WRLCK, 8), fuse.EAGAIN)
				wantStatus(t, "lock a range", m.lockf(f_WRLCK, 7, 0, 9), fuse.OK)
				m.followLockedFiles("")
				wantStatus(t, "unlock", m.flock(f_UNLCK, 7), fuse.OK)
			}
			header := rootCaller()
			wantStatus(t, "remove the file", a.Unlink(nil, &header, "tmp"), fuse.OK)
			if asked := fake.asked(); len(asked) != 0 {
				t.Errorf("the filer is asked for %v", asked)
			}
		})
	}
}

// A filer that keeps no locks for the mount leaves it those among its own programs,
// and the next one that does hears of them.
func TestLocksWithAFilerThatKeepsNone(t *testing.T) {
	for name, refusal := range map[string]error{
		"earlier release": status.Error(codes.Unimplemented, "unknown method PosixLock"),
		"token":           status.Error(codes.PermissionDenied, "not allowed to a scoped token"),
	} {
		t.Run(name, func(t *testing.T) {
			fake, a, b := openSharedLockTestFile(t)
			// Two programs ask at once, each before the mount knows of the other's lock.
			var asked atomic.Int32
			both := make(chan struct{})
			fake.set(func() {
				fake.before = func(*filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
					if asked.Add(1) == 2 {
						close(both)
					}
					<-both
					return nil, refusal
				}
			})
			answers := make(chan fuse.Status, 2)
			for _, owner := range []uint64{5, 6} {
				go func() { answers <- a.flock(f_WRLCK, owner) }()
			}
			if one, two := <-answers, <-answers; one == two {
				t.Errorf("both programs are told %v", one)
			}
			wantStatus(t, "unlock", a.flock(f_UNLCK, 5), fuse.OK)
			wantStatus(t, "unlock", a.flock(f_UNLCK, 6), fuse.OK)

			wantStatus(t, "lock", a.flock(f_WRLCK, 7), fuse.OK)
			wantStatus(t, "lock of another program", a.flock(f_WRLCK, 8), fuse.EAGAIN)
			wantStatus(t, "lock on another mount", b.flock(f_WRLCK, 9), fuse.OK)
			wantStatus(t, "ask", a.GetLk(nil, a.lock(f_WRLCK, 8, 0, 0, 9), &fuse.LkOut{}), fuse.OK)
			a.renewPosixLeases()
			wantStatus(t, "unlock on the other mount", b.flock(f_UNLCK, 9), fuse.OK)
			if keys := b.posixKeys.at(""); len(keys) != 0 {
				t.Errorf("%v is kept of an unlocked file", keys)
			}
			wantStatus(t, "lock again", b.flock(f_WRLCK, 9), fuse.OK)
			b.close(9)
			if !a.posixLocksHere.Load() {
				t.Error("nobody is told that the locks are not shared")
			}
			if len(b.posixKeys.at("")) != 0 || len(b.posixOwn.Snapshot()) != 0 {
				t.Error("a lock is left of a closed file")
			}

			fake.set(func() { fake.before = nil })
			a.renewPosixLeases()
			wantLocksOn(t, "once a filer keeps them", fake, a, "/tmp")
			wantStatus(t, "lock on another mount afterwards", b.flock(f_WRLCK, 9), fuse.EAGAIN)
			wantStatus(t, "unlock", a.flock(f_UNLCK, 7), fuse.OK)
			wantStatus(t, "lock on another mount after the unlock", b.flock(f_WRLCK, 9), fuse.OK)
			if b.posixLocksHere.Load() {
				t.Error("the next filer without locks would not be reported")
			}
		})
	}
}

// The next holder is told of a change that the filer did not hear of with the unlock.
func TestChangeThatTheUnlockDidNotTell(t *testing.T) {
	for name, next := range map[string]func(m lockTestMount){
		"tried again":  func(m lockTestMount) { m.settlePosixUnlocks() },
		"closed":       func(m lockTestMount) { m.close(7) },
		"locked again": func(m lockTestMount) { m.flock(f_RDLCK, 7) },
		"renewed": func(m lockTestMount) {
			m.posixOwn.Track(posixLockKeyPrefix+"/tmp", posixlock.Range{End: math.MaxUint64, Type: posixlock.Read, Sid: m.posixSid, Owner: 7, IsFlock: true})
			m.renewPosixLeases()
		},
	} {
		t.Run(name, func(t *testing.T) {
			fake, a, b := openSharedLockTestFile(t)
			wantStatus(t, "lock", a.flock(f_WRLCK, 7), fuse.OK)
			a.ownChangeTsNs.Store(1000)
			fake.set(func() {
				fake.before = func(*filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
					return nil, status.Error(codes.Aborted, "not now")
				}
			})
			wantStatus(t, "unlock", a.flock(f_UNLCK, 7), fuse.OK)
			fake.set(func() { fake.before = nil })
			next(a)
			if got := fake.locks.ChangedByOthers(posixLockKeyPrefix+"/tmp", posixlock.Session{Sid: b.posixSid}); got != 1000 {
				t.Errorf("the next holder is told of %d, want 1000", got)
			}
			told := 0
			fake.set(func() {
				fake.before = func(r *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
					if r.ChangedTsNs != 0 {
						told++
					}
					return nil, nil
				}
			})
			a.lockf(f_RDLCK, 8, 0, 9)
			if told != 0 {
				t.Error("it is told again with a lock that changed nothing")
			}
		})
	}
}

// Only -dlm.locks stores the file for the next holder and waits for the last one.
func TestWholeFileLocksHandNothingOn(t *testing.T) {
	fake, a, b := openLockTestFile(t)
	a.ownChangeTsNs.Store(1000)
	wantStatus(t, "lock", a.flock(f_WRLCK, 7), fuse.OK)
	writeUnstored(a.fh)
	fake.set(func() {
		fake.before = func(r *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
			if n := len(fake.stored("tmp").Chunks); n == 2 || r.ChangedTsNs != 0 {
				t.Errorf("%v: %d chunks are stored, the change %d is named", r.Op, n, r.ChangedTsNs)
			}
			return nil, nil
		}
	})
	fake.asked()
	wantStatus(t, "lock of another program", a.flock(f_WRLCK, 8), fuse.EAGAIN)
	wantStatus(t, "unlock", a.flock(f_UNLCK, 7), fuse.OK)
	if asked := fake.asked(); !slices.Equal(asked, []string{"TRY_LOCK /tmp", "UNLOCK /tmp"}) {
		t.Errorf("the filer is asked for %v", asked)
	}
	// Another mount may have the option, and names its changes.
	fake.locks.NoteChange(posixLockKeyPrefix+"/tmp", posixlock.Session{Sid: a.posixSid}, math.MaxInt64)
	began := time.Now()
	wantStatus(t, "lock on another mount", b.flock(f_WRLCK, 9), fuse.OK)
	if took := time.Since(began); took >= posixLockFollowWait {
		t.Errorf("the lock waits for %v", took)
	}
}

// The unlock has no error for bytes that an append gave up. The close has.
func TestUnlockLeavesALostAppendToTheClose(t *testing.T) {
	_, a, _ := openSharedLockTestFile(t)
	wantStatus(t, "lock", a.flock(f_WRLCK, 7), fuse.OK)
	a.fh.fhs[a.fh.fh] = true // O_APPEND
	a.fhMap.giveUpAppend(a.fh)
	writeUnstored(a.fh)
	wantStatus(t, "unlock", a.flock(f_UNLCK, 7), fuse.OK)
	flush := &fuse.FlushIn{InHeader: rootCaller(), Fh: uint64(a.fh.fh), LockOwner: 7}
	flush.NodeId = a.fh.inode
	wantStatus(t, "close", a.Flush(nil, flush), fuse.EIO)
}

// The kernel writes the pages of a shared mapping after the Flush of the close, and
// then sends the Release, which gives the locks up.
func TestReleaseStoresTheFileFirst(t *testing.T) {
	for name, lock := range map[string]func(m lockTestMount) fuse.Status{
		"flock":   func(m lockTestMount) fuse.Status { return m.flock(f_WRLCK, 7) },
		"a range": func(m lockTestMount) fuse.Status { return m.lockf(f_WRLCK, 7, 10, 19) },
	} {
		t.Run(name, func(t *testing.T) {
			fake, a, _ := openSharedLockTestFile(t)
			wantStatus(t, "lock", lock(a), fuse.OK)
			writeUnstored(a.fh)
			fake.asked()
			fake.set(func() {
				fake.before = func(r *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
					if stored := fake.stored("tmp"); len(stored.Chunks) != 2 || r.ChangedTsNs != stored.CommitTsNs {
						t.Errorf("%v names the change %d with %d chunks stored at %d, the program wrote 2", r.Op, r.ChangedTsNs, len(stored.Chunks), stored.CommitTsNs)
					}
					return nil, nil
				}
			})
			release := &fuse.ReleaseIn{InHeader: rootCaller(), Fh: uint64(a.fh.fh), LockOwner: 7, ReleaseFlags: fuse.FUSE_RELEASE_FLOCK_UNLOCK}
			release.NodeId = a.fh.inode
			a.Release(nil, release)
			if asked := fake.asked(); !slices.Equal(asked, []string{"UNLOCK /tmp"}) {
				t.Errorf("%v, want one unlock", asked)
			}
		})
	}
}

// The filer did not hear of an unlock, and so neither of the change, before the handover.
func TestHandoverTakesAChangeAlongThatWasNotTold(t *testing.T) {
	fake, a, b := openSharedLockTestFile(t)
	wantStatus(t, "lock", a.flock(f_WRLCK, 7), fuse.OK)
	a.ownChangeTsNs.Store(1000)
	fake.set(func() {
		fake.before = func(*filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
			return nil, status.Error(codes.Aborted, "not now")
		}
	})
	wantStatus(t, "unlock", a.flock(f_UNLCK, 7), fuse.OK)
	fake.set(func() { fake.before = nil })

	handOverLocks(t, a, b)
	b.ownChangeTsNs.Store(a.ownChangeTsNs.Load()) // crosses with the identity
	b.settlePosixLocks()
	if got := fake.locks.ChangedByOthers(posixLockKeyPrefix+"/tmp", posixlock.Session{Sid: a.posixSid + 1}); got != 1000 {
		t.Errorf("the next holder is told of %d, want 1000", got)
	}
}
