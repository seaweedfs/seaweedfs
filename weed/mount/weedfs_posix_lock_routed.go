package mount

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// randomPosixSid returns a process-stable, cluster-unique-enough session id for
// this mount, used to namespace lock owners so the same FUSE owner value on a
// different mount never aliases, and to scope lease-based reaping.
func randomPosixSid() uint64 {
	return binary.BigEndian.Uint64(util.RandomBytes(8))
}

// Routed POSIX locking: with -dlm or -dlm.locks, advisory locks are serialized on
// the inode's owner filer instead of in this mount's local table, so locks are
// honored across mounts. The mount calls its filer and relies on filer-side
// forwarding to reach the owner. Blocking (SetLkw) is client-side polling — there
// is no server-side wait queue.
//
// With -dlm.locks, what a program wrote under a lock is there for whoever gets the
// lock next, on any mount that has the option: before it gives a write lock up, a
// mount stores the file, and tells the filer how far its own changes go in the
// metadata log. The mount that is granted the lock waits until it has followed the
// log that far.

const (
	posixLockMinBackoff = 5 * time.Millisecond
	posixLockMaxBackoff = 200 * time.Millisecond
	posixLockFollowPoll = 2 * time.Millisecond
	posixLockKeyPrefix  = "s3.fuse.lock:"
	// posixLockCallTimeout bounds each lock RPC. Unlocks and releases run off the
	// syscall path (close/flush) and must not be cancelled by an interrupt, but a
	// deadline keeps a slow or unreachable filer from blocking close indefinitely,
	// and the renewal of a lock from waiting for it.
	posixLockCallTimeout = 5 * time.Second
	// posixKeepaliveInterval renews the leases well within the filer's
	// posixLockSessionTTL (15s) so the locks of a live mount are never reaped.
	posixKeepaliveInterval = 5 * time.Second
)

// posixLockUnsettledWait is how long a request goes on asking for a lock while no
// filer can tell whether it is free: the one that has the lock table is gone, or
// started a moment ago and waits for the mounts to name their locks. It outlasts
// both. "Not now" would be for the program to believe that another one is at work,
// and an error would fail it. The last call is not cut short: the filer could grant
// a lock then that nobody holds.
var posixLockUnsettledWait = 15 * time.Second

// posixLockFollowWait bounds how long a lock that was granted waits for the changes
// its last holder made. They take a fraction of a second, but much longer while one
// of several filers does not answer.
var posixLockFollowWait = 2 * time.Second

// posixLockKeyForInode resolves a FUSE inode to its cluster-stable lock identity:
// the HardLinkId for a hardlinked file (so all names share one owner and table),
// else the path. POSIX locks are inode-scoped, so this must never be the FUSE
// NodeId (mount-local) for a multi-named inode. An open file that was removed
// goes by its last path.
func (wfs *WFS) posixLockKeyForInode(inode uint64) (string, bool) {
	var path util.FullPath
	var hardLinkId []byte
	if fh, open := wfs.fhMap.FindFileHandle(inode); open {
		path = fh.FullPath()
		fh.entry.RLock()
		hardLinkId = fh.entry.GetHardLinkId()
		fh.entry.RUnlock()
	} else {
		var status fuse.Status
		if path, status = wfs.inodeToPath.GetPath(inode); status != fuse.OK {
			return "", false
		}
		if entry, _, st := wfs.maybeLoadEntry(context.Background(), path); st == fuse.OK {
			hardLinkId = entry.GetHardLinkId()
		}
	}
	if len(hardLinkId) > 0 {
		return posixLockKeyPrefix + "hl:" + hex.EncodeToString(hardLinkId), true
	}
	return posixLockKeyPrefix + string(path), path != ""
}

func posixLockTypeToWire(typ uint32) uint32 {
	switch typ {
	case f_RDLCK:
		return posixlock.Read
	case f_WRLCK:
		return posixlock.Write
	default:
		return posixlock.Unlock
	}
}

func posixLockTypeFromWire(typ uint32) uint32 {
	switch typ {
	case posixlock.Read:
		return f_RDLCK
	case posixlock.Write:
		return f_WRLCK
	default:
		return f_UNLCK
	}
}

func (wfs *WFS) posixRangeFromLkIn(in *fuse.LkIn) posixlock.Range {
	return posixlock.Range{
		Start:   in.Lk.Start,
		End:     in.Lk.End,
		Type:    posixLockTypeToWire(in.Lk.Typ),
		Sid:     wfs.posixSid,
		Owner:   in.Owner,
		Pid:     in.Lk.Pid,
		IsFlock: in.LkFlags&fuse.FUSE_LK_FLOCK != 0,
	}
}

func posixRangesToPb(locks ...posixlock.Range) []*filer_pb.PosixLockRange {
	pbLocks := make([]*filer_pb.PosixLockRange, 0, len(locks))
	for _, l := range locks {
		pbLocks = append(pbLocks, &filer_pb.PosixLockRange{
			Start: l.Start, End: l.End, Type: l.Type,
			Sid: l.Sid, Owner: l.Owner, Pid: l.Pid, IsFlock: l.IsFlock,
		})
	}
	return pbLocks
}

// callPosixLock makes one call about lk on key. changedTsNs, if not 0, is for the
// next holder of the lock, see awaitPeerChanges: the calls after one that failed tell
// it as well. A KEEP_ALIVE names all locks that the mount holds there.
func (wfs *WFS) callPosixLock(ctx context.Context, key string, op filer_pb.PosixLockOp, lk posixlock.Range, changedTsNs int64, held ...posixlock.Range) (*filer_pb.PosixLockResponse, error) {
	untold, late := wfs.posixUntold.Load(key)
	if late {
		changedTsNs = wfs.ownChangeTsNs.Load()
	}
	ctx, cancel := context.WithTimeout(ctx, posixLockCallTimeout)
	defer cancel()
	var resp *filer_pb.PosixLockResponse
	err := wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		var e error
		resp, e = client.PosixLock(ctx, &filer_pb.PosixLockRequest{
			Key:         key,
			Op:          op,
			Lock:        posixRangesToPb(lk)[0],
			Locks:       posixRangesToPb(held...),
			Leased:      true,
			Round:       wfs.posixRound.Load(),
			ChangedTsNs: changedTsNs,
		})
		return e
	})
	if wfs.sharedFileLocks() && locksNotShared(err) {
		resp, err = wfs.lockHere(key, op, lk, err), nil
	} else if err == nil {
		wfs.posixLocksHere.Store(false)
	}
	if err != nil && changedTsNs != 0 {
		wfs.posixUntold.Store(key, new(int64))
	} else if late {
		// Not if another call has failed since.
		wfs.posixUntold.CompareAndDelete(key, untold)
	}
	return resp, err
}

// locksNotShared reports whether err says that the filers keep no locks for this
// mount: a release without the call, or a token that may not lock the file.
func locksNotShared(err error) bool {
	code := status.Code(err)
	return code == codes.Unimplemented || code == codes.PermissionDenied
}

// lockHere answers in place of such a filer. The locks hold among the programs of this
// mount then, as without the option.
func (wfs *WFS) lockHere(key string, op filer_pb.PosixLockOp, lk posixlock.Range, why error) *filer_pb.PosixLockResponse {
	if !wfs.posixLocksHere.Swap(true) {
		glog.Warningf("file locks hold on this mount only: the filer does not keep them for it: %v", why)
	}
	if op != filer_pb.PosixLockOp_TRY_LOCK {
		return &filer_pb.PosixLockResponse{}
	}
	_, granted, _ := wfs.posixOwn.TryLock(key, lk, posixlock.Lease{})
	return &filer_pb.PosixLockResponse{Granted: granted, HasConflict: !granted}
}

// posixLockCallStatus answers a failed lock call: EINTR once its request was
// interrupted and given up on, else EIO.
func posixLockCallStatus(ctx context.Context) fuse.Status {
	if ctx.Err() != nil {
		return fuse.EINTR
	}
	return fuse.EIO
}

func (wfs *WFS) routedGetLk(cancel <-chan struct{}, in *fuse.LkIn, out *fuse.LkOut) fuse.Status {
	key, ok := wfs.posixLockKeyForInode(in.NodeId)
	if !ok {
		return fuse.EINVAL
	}
	lk := wfs.posixRangeFromLkIn(in)
	if c, found := wfs.lockedHere(key, lk); found {
		out.Lk = fuse.FileLock{Start: c.Start, End: c.End, Typ: posixLockTypeFromWire(c.Type), Pid: c.Pid}
		return fuse.OK
	}
	ctx, done := ctxFromCancel(cancel)
	defer done()
	resp, err := wfs.callPosixLock(ctx, key, filer_pb.PosixLockOp_GET_LK, lk, 0)
	if err != nil {
		glog.Warningf("routed GetLk %s: %v", key, err)
		return posixLockCallStatus(ctx)
	}
	if resp.GetHasConflict() {
		c := resp.GetConflict()
		out.Lk.Start, out.Lk.End, out.Lk.Pid = c.GetStart(), c.GetEnd(), c.GetPid()
		out.Lk.Typ = posixLockTypeFromWire(c.GetType())
	} else {
		out.Lk.Typ = f_UNLCK
	}
	return fuse.OK
}

// lockedHere is the lock of another program on this mount that is in the way of lk. The
// filer need not say so with -dlm.locks.
func (wfs *WFS) lockedHere(key string, lk posixlock.Range) (posixlock.Range, bool) {
	if !wfs.sharedFileLocks() {
		return posixlock.Range{}, false
	}
	return wfs.posixOwn.GetLk(key, lk)
}

func (wfs *WFS) routedSetLk(cancel <-chan struct{}, in *fuse.LkIn) fuse.Status {
	return wfs.routedLock(cancel, in, false)
}

func (wfs *WFS) routedSetLkw(cancel <-chan struct{}, in *fuse.LkIn) fuse.Status {
	return wfs.routedLock(cancel, in, true)
}

// routedLock locks or unlocks. While another program holds a lock in the way, it
// waits if wait is set, and else answers EAGAIN.
func (wfs *WFS) routedLock(cancel <-chan struct{}, in *fuse.LkIn, wait bool) fuse.Status {
	lk := wfs.posixRangeFromLkIn(in)
	holder := lockHolder{inode: in.NodeId, owner: lk.Owner, flock: lk.IsFlock}
	wfs.storeLockedFile(&in.InHeader, holder, lk)
	if lk.Type == posixlock.Unlock {
		// If the filer does not hear of it, it is told again. That is no error for the
		// program, which is through with the lock.
		wfs.routedUnlock(holder, lk, 0)
		return fuse.OK
	}
	key, ok := wfs.posixLockKeyForInode(in.NodeId)
	if !ok {
		return fuse.EINVAL
	}
	if wait {
		wfs.routedLockWaiters.Add(1)
		defer wfs.routedLockWaiters.Add(-1)
	}
	// The wait ends at once when it is interrupted, but not in the middle of a
	// call: the filer may grant a lock then that nobody holds.
	ctx, done := ctxFromCancel(cancel)
	defer done()
	refused := false
	var unsettled time.Time // since when no filer can tell
	status := posixPollAcquire(cancel, func() (bool, error) {
		asked := time.Now()
		resp, err := wfs.tryRoutedLock(ctx, holder, lk, in.Fh)
		if resp.GetGranted() {
			wfs.awaitPeerChanges(cancel, in.NodeId, resp.GetAfterTsNs())
			return true, nil
		}
		if err == nil && (wait || resp.GetHasConflict()) {
			refused, unsettled = !wait, time.Time{}
			return refused, nil
		}
		if unsettled.IsZero() {
			unsettled = asked
		}
		if time.Since(unsettled) < posixLockUnsettledWait && (err == nil || isRetryableFilerError(err)) {
			return false, nil
		}
		if err != nil {
			glog.Warningf("lock %s: %v", key, err)
			return false, err
		}
		refused = true
		return true, nil
	})
	if refused && status == fuse.OK {
		return fuse.EAGAIN
	}
	return status
}

// holderTurn waits for the calls of holder that lock or unlock, and keeps others off
// until done is called. Two at once could reach the filer in the other order. The one
// before can be of an open file that is being closed, see heldLockKeys.isOf.
func (wfs *WFS) holderTurn(holder lockHolder) (done func()) {
	turn := wfs.posixHolderTurns.AcquireLock("posix lock", holder, util.ExclusiveLock)
	return func() { wfs.posixHolderTurns.ReleaseLock(holder, turn) }
}

// keyTurn does the same for key: calls that lock or unlock share it, and a renewal
// has it alone. A list of locks from before a call that reached the filer after it
// would undo the call.
func (wfs *WFS) keyTurn(key string, how util.LockType) (done func()) {
	turn := wfs.posixKeyTurns.AcquireLock("posix lock", key, how)
	return func() { wfs.posixKeyTurns.ReleaseLock(key, turn) }
}

// changeTurn is the turn to lock or unlock on key. The filer knows holder by its owner
// number only, and so do other files with the same key: one at a time for a number, as
// each has to know what the others locked. Other numbers do not wait.
func (wfs *WFS) changeTurn(holder lockHolder, key string) (done func()) {
	number := wfs.keyTurn(fmt.Sprintf("%d %t %s", holder.owner, holder.flock, key), util.ExclusiveLock)
	shared := wfs.keyTurn(key, util.SharedLock)
	return func() {
		shared()
		number()
	}
}

// tryRoutedLock asks once for lk, a read or a write lock. Neither a grant nor a
// conflict is the answer when the filer cannot tell yet. fh is the open file that
// the lock is asked for through. A refused flock takes the one along that it was to
// convert, see giveUpRefusedFlock.
func (wfs *WFS) tryRoutedLock(ctx context.Context, holder lockHolder, lk posixlock.Range, fh uint64) (*filer_pb.PosixLockResponse, error) {
	defer wfs.holderTurn(holder)()
	wfs.posixKeys.adopt(holder)
	resp, err := wfs.lockKey(ctx, wfs.followFile(ctx, holder), holder, lk, fh)
	if lk.IsFlock && resp.GetHasConflict() {
		for _, key := range wfs.posixKeys.of(holder) {
			wfs.unlockKey(context.Background(), key, holder, holder.everyLock(wfs.posixSid))
		}
	}
	return resp, err
}

// lockKey is tryRoutedLock for the key that the file goes by. The caller has the
// holder's turn. After an error the lock may be granted.
func (wfs *WFS) lockKey(ctx context.Context, key string, holder lockHolder, lk posixlock.Range, fh uint64) (*filer_pb.PosixLockResponse, error) {
	defer wfs.changeTurn(holder, key)()
	if _, found := wfs.lockedHere(key, lk); found {
		return &filer_pb.PosixLockResponse{HasConflict: true}, nil
	}
	changedTsNs, afterTsNs := wfs.changeUnder(holder, key, lk), int64(0)
	asked, lowered := wfs.posixKeys.asked(holder, key, lk)
	needed := len(asked)
	asked = append(asked, lowered...)
	for n, part := range asked {
		resp, err := wfs.callPosixLock(ctx, key, filer_pb.PosixLockOp_TRY_LOCK, part, changedTsNs)
		if resp.GetGranted() {
			afterTsNs = max(afterTsNs, resp.AfterTsNs)
			continue
		}
		if n >= needed && !resp.GetHasConflict() {
			// The write lock there does as well, and the next renewal lowers it.
			glog.V(1).Infof("lower the lock on %s: %v", key, err)
			continue
		}
		if err != nil {
			wfs.posixKeys.add(holder, key, fh)
		}
		if n > 0 && !wfs.giveUp(context.Background(), key, wfs.posixKeys.leftover(holder, key, wfs.posixSid), 0) {
			wfs.posixUnsettled.Store(keyOfHolder{holder, key}, struct{}{})
		}
		return resp, err
	}
	for _, part := range asked {
		wfs.posixOwn.Track(key, part)
	}
	wfs.posixKeys.add(holder, key, fh, lk)
	return &filer_pb.PosixLockResponse{Granted: true, AfterTsNs: afterTsNs}, nil
}

// givesUpWriteLock reports whether lk takes the place of a write lock that holder
// has on key, or of a part of one.
func (wfs *WFS) givesUpWriteLock(holder lockHolder, key string, lk posixlock.Range) bool {
	return lk.Type != posixlock.Write && slices.ContainsFunc(wfs.posixKeys.locks(holder, key), func(own posixlock.Range) bool {
		_, both := overlapOf(own, lk)
		return both && own.Type == posixlock.Write
	})
}

// changeUnder is what the filer is to tell the next holder of a lock on key when lk
// takes the place of holder's: how far this mount's changes go, if it may have made
// some under a write lock.
func (wfs *WFS) changeUnder(holder lockHolder, key string, lk posixlock.Range) (tsNs int64) {
	if wfs.sharedFileLocks() && wfs.givesUpWriteLock(holder, key, lk) {
		return wfs.ownChangeTsNs.Load()
	}
	return 0
}

// storeLockedFile stores the open file that lk is for, if other machines need it: what
// was written under a write lock that lk gives up, for the next one who gets the lock to
// read, and a file that is new, or else another machine makes and locks one of its own.
// As with NFS, the lock call does not fail with it: an fsync or the close tells.
func (wfs *WFS) storeLockedFile(in *fuse.InHeader, holder lockHolder, lk posixlock.Range) {
	if !wfs.sharedFileLocks() {
		return
	}
	fh, open := wfs.fhMap.FindFileHandle(in.NodeId)
	if !open {
		return
	}
	// With -dlm as well, the open of a new file has its name already.
	isNew := lk.Type != posixlock.Unlock && wfs.lockClient == nil && fh.unpublishedCreate()
	if !isNew && !slices.ContainsFunc(wfs.posixKeys.of(holder), func(key string) bool { return wfs.givesUpWriteLock(holder, key, lk) }) {
		return
	}
	// For no open file: bytes that an O_APPEND one has lost are for its close to tell.
	if status := wfs.flushAndFollow(fh, 0, in.Uid, in.Gid, false); status != fuse.OK {
		glog.Warningf("lock %s: what was written is not stored: %v", fh.FullPath(), status)
	}
}

// noteOwnChange remembers how far this mount's own changes go in the metadata log.
// Whoever gets a write lock after this mount follows the log up to there. No other
// position will do: a mount is not told of what it changed itself.
func (wfs *WFS) noteOwnChange(event *filer_pb.SubscribeMetadataResponse) {
	var tsNs int64
	switch {
	case event.GetEventNotification() == nil:
	case filer_pb.IsRename(event):
		// The answer to a rename carries a position from after its event, which the
		// log gets to with a later change only.
		tsNs = event.EventNotification.NewEntry.CommitTsNs
	case event.MutationTsNs != 0: // else made up here, for an answer without the event
		tsNs = event.TsNs
	}
	for was := wfs.ownChangeTsNs.Load(); was < tsNs && !wfs.ownChangeTsNs.CompareAndSwap(was, tsNs); was = wfs.ownChangeTsNs.Load() {
	}
}

// awaitPeerChanges waits until this mount has followed the metadata log to tsNs,
// so that the program that got a lock on inode finds what the holders before it
// changed.
func (wfs *WFS) awaitPeerChanges(cancel <-chan struct{}, inode uint64, tsNs int64) {
	if tsNs == 0 || !wfs.sharedFileLocks() {
		return
	}
	deadline := time.Now().Add(posixLockFollowWait)
	for wfs.metaCache.SubscribedTsNs() < tsNs {
		if time.Now().After(deadline) {
			glog.Warningf("a lock is granted, but the changes that its last holder made up to %v are not known here after %v", time.Unix(0, tsNs), posixLockFollowWait)
			break
		}
		time.Sleep(posixLockFollowPoll)
	}
	wfs.metaCache.WaitForEntryInvalidationsWithin(time.Until(deadline))
	if fh, open := wfs.fhMap.FindFileHandle(inode); open {
		fh.formerEnd.await(cancel)
	}
	// What the kernel was told of the file before, such as its size, or that it still
	// has a name, would be good for a second.
	if wfs.fuseServer != nil {
		kernelInodeNotify(wfs.fuseServer, inode, -1, 0)
	}
}

// routedUnlock gives up what lk names of holder's locks, and reports whether the
// filers know. A key whose filer does not stays with holder, for the next unlock or
// close, and settlePosixUnlocks tries again. When the open file fh is closed, only
// its own locks go. fh is 0 for an unlock and the close of a descriptor.
func (wfs *WFS) routedUnlock(holder lockHolder, lk posixlock.Range, fh uint64) (known bool) {
	defer wfs.holderTurn(holder)()
	wfs.posixKeys.adopt(holder)
	if !wfs.posixKeys.isOf(holder, fh) {
		return true
	}
	known = true
	for _, key := range wfs.posixKeys.of(holder) {
		// An interrupt does not cancel the call: that would leave the lock at the filer.
		known = wfs.unlockKey(context.Background(), key, holder, lk) && known
	}
	if fh != 0 {
		wfs.posixKeys.dropAll(holder)
	}
	return known
}

// unlockKey is routedUnlock for one key. The caller has the holder's turn.
func (wfs *WFS) unlockKey(ctx context.Context, key string, holder lockHolder, lk posixlock.Range) bool {
	defer wfs.changeTurn(holder, key)()
	changedTsNs := wfs.changeUnder(holder, key, lk)
	free, reads := wfs.posixKeys.release(holder, key, lk)
	for _, left := range reads {
		// If this fails, the next renewal tells the filer.
		wfs.posixOwn.Track(key, left)
		if _, err := wfs.callPosixLock(ctx, key, filer_pb.PosixLockOp_TRY_LOCK, left, changedTsNs); err != nil {
			glog.V(1).Infof("lower the lock on %s: %v", key, err)
		}
	}
	// The renewals do not name it any more, whether or not the filer hears of this.
	if !wfs.giveUp(ctx, key, free, changedTsNs) {
		wfs.posixUnsettled.Store(keyOfHolder{holder, key}, struct{}{})
		return false
	}
	wfs.posixKeys.dropEmpty(holder, key)
	return true
}

// giveUp unlocks ranges on key, and reports whether the filer knows. The caller has
// the turn to change locks there. changedTsNs is as for callPosixLock.
func (wfs *WFS) giveUp(ctx context.Context, key string, ranges []posixlock.Range, changedTsNs int64) (known bool) {
	known = true
	for _, lk := range ranges {
		wfs.posixOwn.Unlock(key, lk)
		if _, err := wfs.callPosixLock(ctx, key, filer_pb.PosixLockOp_UNLOCK, lk, changedTsNs); err != nil {
			glog.Warningf("unlock %s: %v", key, err)
			known = false
		}
	}
	return known
}

// settlePosixUnlocks tells the filers of the unlocks again that they did not hear of.
// Where one lease is for several keys, as for a scoped mount or at an older filer,
// that of such a lock does not end by itself.
func (wfs *WFS) settlePosixUnlocks() {
	wfs.posixUnsettled.Range(func(left, _ any) bool {
		if wfs.BackgroundQuiesced() {
			return false
		}
		held := left.(keyOfHolder)
		defer wfs.holderTurn(held.lockHolder)()
		defer wfs.changeTurn(held.lockHolder, held.key)()
		if wfs.giveUp(context.Background(), held.key, wfs.posixKeys.leftover(held.lockHolder, held.key, wfs.posixSid), 0) {
			wfs.posixUnsettled.Delete(left)
			wfs.posixKeys.dropEmpty(held.lockHolder, held.key)
		}
		return true
	})
}

// followFile moves the locks of holder to the key that its file goes by now, and
// returns that. The caller has the holder's turn.
func (wfs *WFS) followFile(ctx context.Context, holder lockHolder) string {
	key, ok := wfs.posixLockKeyForInode(holder.inode)
	for _, was := range wfs.posixKeys.of(holder) {
		if ok && was != key {
			wfs.moveLocks(ctx, holder, was, key)
		}
	}
	return key
}

// moveLocks is followFile for one key. A lock stays where it is, until the next
// time, while another holder has one in the way at the new key. One that moved is
// gone from the old key at once: the program may change it under the new one before
// the others follow.
func (wfs *WFS) moveLocks(ctx context.Context, holder lockHolder, from, to string) {
	locks := wfs.posixKeys.locks(holder, from)
	for n, lk := range locks {
		if resp, err := wfs.lockKey(ctx, to, holder, lk, 0); !resp.GetGranted() {
			glog.V(1).Infof("the lock on %s does not follow the file to %s yet: %v", from, to, err)
			return
		}
		if n < len(locks)-1 {
			lk.Type = posixlock.Unlock
			wfs.unlockKey(ctx, from, holder, lk)
		}
	}
	wfs.unlockKey(ctx, from, holder, holder.everyLock(wfs.posixSid))
}

// followLockedFiles is followFile for the locks on files that were at path or below
// it, or on all files with "".
func (wfs *WFS) followLockedFiles(path util.FullPath) {
	ctx, cancel := context.WithTimeout(context.Background(), posixLockCallTimeout)
	defer cancel()
	for _, held := range wfs.posixKeys.at(path) {
		done := wfs.holderTurn(held.lockHolder)
		wfs.followFile(ctx, held.lockHolder)
		done()
	}
}

// posixPollAcquire retries try with capped, jittered backoff until it is granted,
// the cancel channel fires (EINTR), or try errors (EIO). This is the client-side
// stand-in for a server-side wait queue.
func posixPollAcquire(cancel <-chan struct{}, try func() (bool, error)) fuse.Status {
	backoff := posixLockMinBackoff
	for {
		granted, err := try()
		if err != nil {
			select {
			case <-cancel:
				return fuse.EINTR
			default:
				return fuse.EIO
			}
		}
		if granted {
			return fuse.OK
		}
		timer := time.NewTimer(backoff + time.Duration(rand.Int64N(int64(backoff))))
		select {
		case <-cancel:
			timer.Stop()
			return fuse.EINTR
		case <-timer.C:
		}
		if backoff < posixLockMaxBackoff {
			if backoff *= 2; backoff > posixLockMaxBackoff {
				backoff = posixLockMaxBackoff
			}
		}
	}
}

// crossMountLocks reports whether advisory locks are routed to the inode's owner
// filer rather than served from the per-mount local table: with -dlm, where lock
// coordination rides the same switch as whole-file write coordination, or with
// -dlm.locks. Not under writeback cache, which implies single-writer (lockClient is
// nil then).
func (wfs *WFS) crossMountLocks() bool {
	return wfs.lockClient != nil || wfs.sharedFileLocks()
}

// sharedFileLocks reports whether -dlm.locks is in effect, alone or with -dlm.
func (wfs *WFS) sharedFileLocks() bool {
	return wfs.option.SharedFileLocks && !wfs.option.WritebackCache
}

// releasePosixOwner / releaseFlockOwner / hasPosixOwner dispatch to the routed
// authority or the local table based on crossMountLocks, keeping the Flush and
// Release call sites flag-agnostic.

// releasePosixOwner reports whether the owner's locks were released. A false
// return means a routed release failed and the close-time owner records must
// be kept so a later Flush or the final Release retries instead of stranding
// a live lock on the owner filer. fh is the open file that is released, or 0.
func (wfs *WFS) releasePosixOwner(inode, owner, fh uint64) bool {
	if wfs.crossMountLocks() {
		holder := lockHolder{inode: inode, owner: owner}
		return wfs.routedUnlock(holder, holder.everyLock(wfs.posixSid), fh)
	}
	wfs.posixLocks.ReleasePosixOwner(inode, owner)
	return true
}

func (wfs *WFS) releaseFlockOwner(inode, owner, fh uint64) {
	if wfs.crossMountLocks() {
		holder := lockHolder{inode: inode, owner: owner, flock: true}
		wfs.routedUnlock(holder, holder.everyLock(wfs.posixSid), fh)
		return
	}
	wfs.posixLocks.ReleaseFlockOwner(inode, owner)
}

func (wfs *WFS) hasPosixOwner(inode, owner uint64) bool {
	if wfs.crossMountLocks() {
		return owner != 0 && len(wfs.posixKeys.of(lockHolder{inode: inode, owner: owner})) > 0
	}
	return wfs.posixLocks.HasPosixOwner(inode, owner)
}

// notePosixLockLoss warns once when a re-assertion finds that another session
// holds a lock this mount still believes it holds on key, typically after the
// mount's lease lapsed, and forgets the loss once a re-assertion succeeds. The
// application is not told: POSIX has no signal for a lost lock. It reports
// whether it warned.
func (wfs *WFS) notePosixLockLoss(key string, lost *filer_pb.PosixLockRange) bool {
	if lost == nil {
		wfs.posixLostKeys.Delete(key)
		return false
	}
	if _, warned := wfs.posixLostKeys.LoadOrStore(key, struct{}{}); warned {
		return false
	}
	glog.Warningf("posix lock on %s lost: another session holds [%d, %d]; this mount's application may still believe it holds the lock", key, lost.GetStart(), lost.GetEnd())
	return true
}

// posixKeepaliveConcurrency bounds the parallel keepalive RPCs per tick. A mount
// holding locks on many inodes must renew every lease well within the filer TTL;
// dispatching them concurrently keeps the round trip from scaling with lock count.
const posixKeepaliveConcurrency = 32

// loopRenewPosixLeases re-asserts this mount's held locks to the owner filer of
// every key, which renews their leases and rebuilds the owner's state after a
// ring change or owner restart. A dead mount stops re-asserting and the owners'
// sweepers reclaim its locks after the TTL.
func (wfs *WFS) loopRenewPosixLeases() {
	go wfs.loopSettlePosixLocks()
	if wfs.sharedFileLocks() {
		// For the locks that a mount which this one took over kept to itself.
		wfs.renewPosixLeases()
	}
	ticker := time.NewTicker(posixKeepaliveInterval)
	defer ticker.Stop()
	for range ticker.C {
		wfs.renewPosixLeases()
	}
}

// loopSettlePosixLocks does what the renewals do not wait for.
func (wfs *WFS) loopSettlePosixLocks() {
	ticker := time.NewTicker(posixKeepaliveInterval)
	defer ticker.Stop()
	for range ticker.C {
		wfs.settlePosixLocks()
	}
}

// settlePosixLocks moves and gives up what is left to. Not during a handover: a lock
// that moves while it is written down could be missing at both keys.
func (wfs *WFS) settlePosixLocks() {
	if !wfs.beginBackgroundWork() {
		return
	}
	defer wfs.endBackgroundWork()
	// Other mounts may have renamed files.
	wfs.followLockedFiles("")
	wfs.settlePosixUnlocks()
}

func (wfs *WFS) renewPosixLeases() {
	// Later than the last one, also when the clock was set back.
	wfs.posixRound.Store(max(wfs.posixRound.Load()+1, time.Now().UnixNano()))
	held := wfs.posixOwn.Snapshot()
	var wg sync.WaitGroup
	sem := make(chan struct{}, posixKeepaliveConcurrency)
	for key := range held {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			wfs.renewPosixLease(key)
		}()
	}
	wg.Wait()
	// Forget losses on keys this mount no longer holds locks on.
	wfs.posixLostKeys.Range(func(key, _ any) bool {
		if _, stillHeld := held[key.(string)]; !stillHeld {
			wfs.posixLostKeys.Delete(key)
		}
		return true
	})
}

// renewPosixLease re-asserts the locks on key, once no lock or unlock is under way.
func (wfs *WFS) renewPosixLease(key string) {
	defer wfs.keyTurn(key, util.ExclusiveLock)()
	locks := wfs.posixOwn.Held(key)
	if len(locks) == 0 {
		return
	}
	resp, err := wfs.callPosixLock(context.Background(), key, filer_pb.PosixLockOp_KEEP_ALIVE, posixlock.Range{Sid: wfs.posixSid}, 0, locks...)
	if err != nil {
		glog.V(2).Infof("posix reassert %s: %v", key, err)
		return
	}
	// Filers that do not report losses answer without a conflict.
	wfs.notePosixLockLoss(key, resp.GetConflict())
}
