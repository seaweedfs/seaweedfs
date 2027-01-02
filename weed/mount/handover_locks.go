package mount

import (
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	hpb "github.com/seaweedfs/seaweedfs/weed/pb/mount_handover_pb"
)

// How the lock state crosses a handover:
//
//	PosixLockTable.inodes[].locks    crosses: the held byte-range and flock locks.
//	PosixLockTable.inodes[].waiters  empty: a blocked SETLKW is a request in flight. It is never
//	                                 answered with EINTR: the kernel turns that into a restart
//	                                 (ERESTARTSYS) only when the caller has a signal pending, and
//	                                 otherwise the application can see errno 512. Export refuses
//	                                 while one is blocked; the caller resumes serving and retries.
//	inodeLocks.wakeRefs, dead        empty/rebuilt: a woken waiter still retrying is a waiter.
//	WFS.routedLockWaiters            empty: the same for SETLKW polling a routed (-dlm, -dlm.locks) lock.
//	WFS.fhLocks                      crosses: the owners per open fh, which RELEASE drains (the
//	                                 kernel sends no cleanup for OFD locks).
//	WFS.posixSid                     crosses (identity): routed locks live on the filer under this
//	                                 session id with a 15 s lease renewed every 5 s; the importer
//	                                 takes the id, so the filer sees one continuous session. The
//	                                 keepalive loop only starts in StartBackgroundTasks, after the
//	                                 import, and reads the id at each tick.
//	WFS.posixOwn                     crosses: the mirror of routed locks the keepalive re-asserts.
//	                                 Without -dlm also as local locks, so that -dlm.locks may be
//	                                 on in one process only. The importer that has it on shares
//	                                 the locks with its first keepalive. One that has it off lets
//	                                 their leases at the filers end.
//	WFS.posixKeys                    crosses: which file has which of them.
//	WFS.posixUnsettled               crosses: an older filer has one lease for all locks of the
//	                                 session, so such a lock would not end by itself. Settling
//	                                 them, and moving locks, stops before the export.
//	WFS.posixRound                   crosses: the next one is later than any of the old mount,
//	                                 whatever the clock says.
//	WFS.posixHolderTurns             empty: held during a lock call.
//	WFS.posixKeyTurns                empty: the same.
//	WFS.posixLostKeys                dropped: only de-duplicates a warning.
//	WFS.posixLocksHere               rebuilt: the next lock tells.
//	WFS.ownChangeTsNs                crosses: the unlock may come with no change after the handover.
//	WFS.posixUntold                  rebuilt: for the keys of posixUnsettled.
//
// Whether -dlm is in effect crosses in the identity, and the importer refuses
// another mode.

// captureLocalLocks copies the held locks of the local table, and reports the
// waiters that would be dropped.
func (wfs *WFS) captureLocalLocks() (sets []*hpb.LockSet, blockers handoverBlockers) {
	plt := wfs.posixLocks
	plt.mu.Lock()
	defer plt.mu.Unlock()
	for inode, il := range plt.inodes {
		il.mu.Lock()
		if il.dead {
			il.mu.Unlock()
			continue
		}
		if len(il.waiters) > 0 || il.wakeRefs > 0 {
			blockers.add("inode %d: %d lock waiters still blocked", inode, len(il.waiters)+il.wakeRefs)
		}
		if len(il.locks) > 0 {
			set := &hpb.LockSet{Inode: inode}
			for _, l := range il.locks {
				set.Locks = append(set.Locks, &hpb.Lock{Start: l.Start, End: l.End, Typ: l.Typ, Owner: l.Owner, Pid: l.Pid, IsFlock: l.IsFlock})
			}
			sets = append(sets, set)
		}
		il.mu.Unlock()
	}
	if wfs.lockClient == nil {
		sets = append(sets, wfs.captureSharedLocks()...)
	}
	return sets, blockers
}

// captureSharedLocks lists the held -dlm.locks as captureLocalLocks does, one set for
// a file: an importer of an earlier release takes the last one.
func (wfs *WFS) captureSharedLocks() (sets []*hpb.LockSet) {
	byInode := make(map[uint64]*hpb.LockSet)
	for _, held := range wfs.posixKeys.at("") {
		for _, l := range wfs.posixKeys.locks(held.lockHolder, held.key) {
			set := byInode[held.inode]
			if set == nil {
				set = &hpb.LockSet{Inode: held.inode}
				byInode[held.inode] = set
				sets = append(sets, set)
			}
			set.Locks = append(set.Locks, &hpb.Lock{Start: l.Start, End: l.End, Typ: posixLockTypeFromWire(l.Type), Owner: l.Owner, Pid: l.Pid, IsFlock: l.IsFlock})
		}
	}
	return sets
}

func (wfs *WFS) exportLocks(e *handoverEncoder, local []*hpb.LockSet) error {
	for _, set := range local {
		if err := e.write(&hpb.HandoverFrame{Body: &hpb.HandoverFrame_LockSet{LockSet: set}}); err != nil {
			return err
		}
	}
	var owners []*hpb.LockOwners
	wfs.fhLocks.mu.Lock()
	for fh, set := range wfs.fhLocks.m {
		owners = append(owners, &hpb.LockOwners{Key: fh, Owners: sortedKeys(set)})
	}
	wfs.fhLocks.mu.Unlock()
	for _, o := range owners {
		if err := e.write(&hpb.HandoverFrame{Body: &hpb.HandoverFrame_FhLockOwners{FhLockOwners: o}}); err != nil {
			return err
		}
	}
	for _, held := range wfs.posixKeys.at("") {
		if held.flock {
			continue
		}
		// Only an importer of an earlier release needs them.
		if err := e.write(&hpb.HandoverFrame{Body: &hpb.HandoverFrame_LockHint{LockHint: &hpb.LockOwners{Key: held.inode, Owners: []uint64{held.owner}}}}); err != nil {
			return err
		}
	}
	routed := wfs.posixOwn.Snapshot()
	holders := make(map[string][]*hpb.RoutedHolder)
	known := wfs.posixKeys.at("")
	// That of a closed file is only here.
	wfs.posixUnsettled.Range(func(left, _ any) bool {
		if held := left.(keyOfHolder); !slices.Contains(known, held) {
			known = append(known, held)
		}
		return true
	})
	for _, held := range known {
		_, unsettled := wfs.posixUnsettled.Load(held)
		holders[held.key] = append(holders[held.key], &hpb.RoutedHolder{Inode: held.inode, Owner: held.owner, IsFlock: held.flock,
			Fh: wfs.posixKeys.openFile(held.lockHolder), Ranges: routedRanges(wfs.posixKeys.locks(held.lockHolder, held.key)), Unsettled: unsettled})
		if _, locked := routed[held.key]; !locked {
			routed[held.key] = nil
		}
	}
	for key, ranges := range routed {
		rec := &hpb.RoutedKey{Key: key, Ranges: routedRanges(ranges), Holders: holders[key]}
		if err := e.write(&hpb.HandoverFrame{Body: &hpb.HandoverFrame_RoutedKey{RoutedKey: rec}}); err != nil {
			return err
		}
	}
	return nil
}

func routedRanges(ranges []posixlock.Range) (recs []*hpb.RoutedRange) {
	for _, r := range ranges {
		recs = append(recs, &hpb.RoutedRange{Start: r.Start, End: r.End, Type: r.Type, Sid: r.Sid, Owner: r.Owner, Pid: r.Pid, IsFlock: r.IsFlock, Principal: r.Principal})
	}
	return recs
}

func rangesOfRouted(recs []*hpb.RoutedRange) (ranges []posixlock.Range) {
	for _, r := range recs {
		ranges = append(ranges, posixlock.Range{Start: r.Start, End: r.End, Type: r.Type, Sid: r.Sid, Owner: r.Owner, Pid: r.Pid, IsFlock: r.IsFlock, Principal: r.Principal})
	}
	return ranges
}

func sortedKeys(set map[uint64]struct{}) []uint64 {
	keys := make([]uint64, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func (wfs *WFS) importLocks(imp *handoverImport) {
	local := imp.localLocks
	share := wfs.lockClient == nil && wfs.sharedFileLocks()
	if share {
		local = nil
	}
	plt := wfs.posixLocks
	plt.mu.Lock()
	for _, set := range local {
		il := &inodeLocks{locks: make([]lockRange, len(set.Locks))}
		for n, l := range set.Locks {
			il.locks[n] = lockRange{Start: l.Start, End: l.End, Typ: l.Typ, Owner: l.Owner, Pid: l.Pid, IsFlock: l.IsFlock}
		}
		plt.inodes[set.Inode] = il
	}
	plt.mu.Unlock()

	for _, rec := range imp.fhLocks {
		for _, owner := range rec.Owners {
			wfs.fhLocks.add(rec.Key, owner)
		}
	}
	if !wfs.crossMountLocks() {
		return // all of them are local ones here
	}
	unclaimed := make(map[string][]posixlock.Range)
	for _, rec := range imp.routed {
		if len(rec.Holders) == 0 {
			unclaimed[rec.Key] = rangesOfRouted(rec.Ranges)
			continue
		}
		for _, lk := range rangesOfRouted(rec.Ranges) {
			wfs.posixOwn.Track(rec.Key, lk)
		}
		for _, h := range rec.Holders {
			holder := lockHolder{inode: h.Inode, owner: h.Owner, flock: h.IsFlock}
			wfs.posixKeys.add(holder, rec.Key, h.Fh, rangesOfRouted(h.Ranges)...)
			if h.Unsettled {
				wfs.posixUnsettled.Store(keyOfHolder{holder, rec.Key}, struct{}{})
				if wfs.sharedFileLocks() {
					wfs.posixUntold.Store(rec.Key, new(int64))
				}
			}
		}
	}
	if len(unclaimed) > 0 {
		wfs.importUnclaimedLocks(imp, unclaimed)
	}
	if share {
		wfs.shareLocalLocks(imp.localLocks)
	}
}

// shareLocalLocks takes over the locks of a mount without -dlm.locks. One that has it
// has told them by key already.
func (wfs *WFS) shareLocalLocks(sets []*hpb.LockSet) {
	for _, set := range sets {
		key, _ := wfs.posixLockKeyForInode(set.Inode)
		locks := slices.DeleteFunc(slices.Clone(set.Locks), func(l *hpb.Lock) bool {
			return len(wfs.posixKeys.of(lockHolder{inode: set.Inode, owner: l.Owner, flock: l.IsFlock})) > 0
		})
		for _, l := range locks {
			wfs.importRoutedLock(set.Inode, key, posixlock.Range{Start: l.Start, End: l.End, Type: posixLockTypeToWire(l.Typ), Sid: wfs.posixSid, Owner: l.Owner, Pid: l.Pid, IsFlock: l.IsFlock})
		}
	}
}

// importUnclaimedLocks finds the files of locks from an earlier release, which tells
// a key's locks but not whose they are: those that go by the key, or else, as the
// file was renamed since, those that the owner has locks on.
func (wfs *WFS) importUnclaimedLocks(imp *handoverImport, unclaimed map[string][]posixlock.Range) {
	open := make(map[uint64]bool)
	claimed := make(map[string]bool)
	for _, fh := range imp.fileHandles {
		open[fh.Inode] = true
		key, _ := wfs.posixLockKeyForInode(fh.Inode)
		for _, lk := range unclaimed[key] {
			wfs.importRoutedLock(fh.Inode, key, lk)
			claimed[key] = true
		}
	}
	lockedBy := func(lk posixlock.Range) (inodes []uint64) {
		if lk.IsFlock {
			return []uint64{0} // see heldLockKeys.adopt
		}
		var others []uint64
		for _, hint := range imp.lockHints {
			if !open[hint.Key] || !slices.Contains(hint.Owners, lk.Owner) {
				continue
			}
			if len(wfs.posixKeys.of(lockHolder{inode: hint.Key, owner: lk.Owner})) == 0 {
				inodes = append(inodes, hint.Key)
			} else {
				others = append(others, hint.Key)
			}
		}
		if len(inodes) == 0 {
			return others
		}
		return inodes
	}
	var found []func()
	for key, locks := range unclaimed {
		if claimed[key] {
			continue
		}
		for _, lk := range locks {
			for _, inode := range lockedBy(lk) {
				found = append(found, func() { wfs.importRoutedLock(inode, key, lk) })
			}
		}
	}
	for _, add := range found {
		add()
	}
}

func (wfs *WFS) importRoutedLock(inode uint64, key string, lk posixlock.Range) {
	wfs.posixOwn.Track(key, lk)
	wfs.posixKeys.add(lockHolder{inode: inode, owner: lk.Owner, flock: lk.IsFlock}, key, 0, lk)
}
