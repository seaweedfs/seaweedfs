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
//	WFS.routedLockWaiters            empty: the same for SETLKW polling a routed (-dlm) lock.
//	WFS.fhLocks                      crosses: the owners per open fh, which RELEASE drains (the
//	                                 kernel sends no cleanup for OFD locks).
//	WFS.posixSid                     crosses (identity): routed locks live on the filer under this
//	                                 session id with a 15 s lease renewed every 5 s; the importer
//	                                 takes the id, so the filer sees one continuous session. The
//	                                 keepalive loop only starts in StartBackgroundTasks, after the
//	                                 import, and reads the id at each tick.
//	WFS.posixOwn                     crosses: the mirror of routed locks the keepalive re-asserts.
//	WFS.posixHint                    crosses: which owners FLUSH must release.
//	WFS.posixLostKeys                dropped: only de-duplicates a warning.
//
// Whether locks are routed (crossMountLocks: -dlm without writeback cache)
// crosses in the identity, and the importer refuses another mode: it would look
// for the held locks in the place the exporter did not put them.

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
	return sets, blockers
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
	var hints []*hpb.LockOwners
	wfs.posixHint.mu.Lock()
	for inode, set := range wfs.posixHint.m {
		hints = append(hints, &hpb.LockOwners{Key: inode, Owners: sortedKeys(set)})
	}
	wfs.posixHint.mu.Unlock()
	for _, o := range hints {
		if err := e.write(&hpb.HandoverFrame{Body: &hpb.HandoverFrame_LockHint{LockHint: o}}); err != nil {
			return err
		}
	}
	for key, ranges := range wfs.posixOwn.Snapshot() {
		rec := &hpb.RoutedKey{Key: key}
		for _, r := range ranges {
			rec.Ranges = append(rec.Ranges, &hpb.RoutedRange{Start: r.Start, End: r.End, Type: r.Type, Sid: r.Sid, Owner: r.Owner, Pid: r.Pid, IsFlock: r.IsFlock, Principal: r.Principal})
		}
		if err := e.write(&hpb.HandoverFrame{Body: &hpb.HandoverFrame_RoutedKey{RoutedKey: rec}}); err != nil {
			return err
		}
	}
	return nil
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
	plt := wfs.posixLocks
	plt.mu.Lock()
	for _, set := range imp.localLocks {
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
	for _, rec := range imp.lockHints {
		for _, owner := range rec.Owners {
			wfs.posixHint.add(rec.Key, owner)
		}
	}
	for _, rec := range imp.routed {
		for _, r := range rec.Ranges {
			wfs.posixOwn.Track(rec.Key, posixlock.Range{Start: r.Start, End: r.End, Type: r.Type, Sid: r.Sid, Owner: r.Owner, Pid: r.Pid, IsFlock: r.IsFlock, Principal: r.Principal})
		}
	}
}
