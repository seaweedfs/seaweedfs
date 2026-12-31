package mount

import (
	"errors"
	"fmt"
	"time"

	hpb "github.com/seaweedfs/seaweedfs/weed/pb/mount_handover_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// What of InodeToPath crosses a handover, field by field:
//
//	inode2path (path, extraPaths, nlookup)  crosses: the kernel holds these ids and counts.
//	path2inode                              rebuilt from the paths of inode2path; the few
//	                                        names it maps differently (a name kept for an inode
//	                                        that no longer lists it, or the reverse) cross as
//	                                        name fixups, normally none.
//	dirStates (which inodes are directories) crosses as a flag, with subdirCount, the in-memory
//	                                        link count that readdir has not recomputed yet.
//	dirStates.isChildrenCached, readDirDirect, cachedExpiresTime, lastAccess, lastRefresh,
//	lastRebuildAttempt, lastSectionAttempts dropped: the meta cache starts empty, so every
//	                                        listing reloads from the filer.
//	fileInodes                              crosses, and with it the number of a directory that
//	                                        differs from its inode: hasLeft needs it before the
//	                                        next lookup tells it.
//	dirStates.fileInode, fileInodeNs        dropped: the next lookup of the directory tells it.
//	dirStates.sameAs, heldAs                dropped: a request in the inode without the path has
//	                                        the directory looked up again.
//	dirStates.moves, storedNs, numberNs     dropped, as are dirMoves and dirMoved: the events
//	                                        still to come move what is in a renamed directory.
//	dirStates.namesTaken                    dropped: the next name that another client takes notes it.
//	dirPaths                                rebuilt from dirStates and the primary path.
//	wasCachedDirs, wasCachedOrder, wasCachedGen dropped: a hint for rebuilding dropped listings.
//	lostNames                               crosses, and its second begins anew: the kernel still
//	                                        resolves paths by the names lost during the handover.
//	lostNamesSwept, lostNamesKept           dropped: the next lost name sweeps.
//	changedNames, changedNamesSwept         dropped: lookups start without a cache.
//	forgotten, forgottenInodes              cross when the importer retains them (-nfsExport):
//	                                        a handle the NFS server holds resolves through them.
//	elsewhere                               dropped: an event it waits for comes within moments. After
//	                                        one that comes later, the old path is stale until
//	                                        the name is looked up again.
//	removedNames                            dropped: for a lookup under way when the event of the
//	                                        removal came.
//	onDirectoryFound                        rebuilt: the new process sets its own.
//	inodes                                  rebuilt: the new process counts from its own start.
//	cacheMetaTtlSec                         configuration of the new process.

func (i *InodeToPath) exportHandover(e *handoverEncoder) error {
	i.RLock()
	defer i.RUnlock()

	var fixups []*hpb.NameFixup
	agreeing := 0
	for inode, ie := range i.inode2path {
		rec := &hpb.Inode{Inode: inode, Nlookup: ie.nlookup, Path: string(ie.path)}
		if ie.extraPaths != nil {
			rec.Extra = make([]string, len(*ie.extraPaths))
			for n, p := range *ie.extraPaths {
				rec.Extra[n] = string(p)
			}
		}
		if d, isDir := i.dirStates[inode]; isDir {
			rec.IsDir, rec.Subdirs = true, d.subdirCount
		}
		if number := i.storedNumber(inode); number != inode {
			rec.FileInode = number
		}
		if lost, found := i.lostNames[inode]; found {
			rec.LostName = &hpb.LostName{}
			for user := range lost.refused {
				rec.LostName.Told = append(rec.LostName.Told, &hpb.LostNameUser{Pid: user.pid, Name: user.name})
			}
		}
		for _, p := range ie.appendPaths(nil) {
			if mapped, found := i.path2inode[p]; found && mapped == inode {
				agreeing++
			} else {
				fixups = append(fixups, &hpb.NameFixup{Path: string(p), Inode: mapped})
			}
		}
		if err := e.write(&hpb.HandoverFrame{Body: &hpb.HandoverFrame_Inode{Inode: rec}}); err != nil {
			return err
		}
	}
	if agreeing != len(i.path2inode) {
		for p, inode := range i.path2inode {
			if !i.listsPath(inode, p) {
				fixups = append(fixups, &hpb.NameFixup{Path: string(p), Inode: inode})
			}
		}
	}
	for _, f := range fixups {
		if err := e.write(&hpb.HandoverFrame{Body: &hpb.HandoverFrame_NameFixup{NameFixup: f}}); err != nil {
			return err
		}
	}
	if i.forgotten == nil {
		return nil
	}
	// Oldest first, so the importer's LRU ends in the same order.
	for _, inode := range i.forgotten.Keys() {
		path, _ := i.forgotten.Peek(inode)
		if err := e.write(&hpb.HandoverFrame{Body: &hpb.HandoverFrame_Forgotten{Forgotten: &hpb.Forgotten{Inode: inode, Path: string(path)}}}); err != nil {
			return err
		}
	}
	return nil
}

// listsPath reports whether the inode's entry lists path. Requires the lock.
func (i *InodeToPath) listsPath(inode uint64, path util.FullPath) bool {
	ie := i.inode2path[inode]
	if ie == nil {
		return false
	}
	for _, p := range ie.appendPaths(nil) {
		if p == path {
			return true
		}
	}
	return false
}

// handoverInodeTable is an inode table being decoded, in the final shapes of
// the maps it will become.
type handoverInodeTable struct {
	inode2path map[uint64]*InodeEntry
	path2inode map[util.FullPath]uint64
	dirStates  map[uint64]*dirState
	dirPaths   map[util.FullPath]*dirState
	fileInodes map[uint64]uint64
	lostNames  map[uint64]lostName
	fixups     []*hpb.NameFixup
	forgotten  []*hpb.Forgotten
}

func newHandoverInodeTable() *handoverInodeTable {
	return &handoverInodeTable{
		inode2path: make(map[uint64]*InodeEntry),
		path2inode: make(map[util.FullPath]uint64),
		dirStates:  make(map[uint64]*dirState),
		dirPaths:   make(map[util.FullPath]*dirState),
		fileInodes: make(map[uint64]uint64),
		lostNames:  make(map[uint64]lostName),
	}
}

func (t *handoverInodeTable) addInode(rec *hpb.Inode) error {
	if _, dup := t.inode2path[rec.Inode]; dup {
		return fmt.Errorf("inode %d appears twice", rec.Inode)
	}
	ie := &InodeEntry{path: util.FullPath(rec.Path), nlookup: rec.Nlookup}
	if len(rec.Extra) > 0 {
		extra := make([]util.FullPath, len(rec.Extra))
		for n, p := range rec.Extra {
			extra[n] = util.FullPath(p)
		}
		ie.extraPaths = &extra
	}
	t.inode2path[rec.Inode] = ie
	for _, p := range ie.appendPaths(nil) {
		t.path2inode[p] = rec.Inode
	}
	if rec.IsDir {
		d := &dirState{path: ie.path, subdirCount: rec.Subdirs}
		t.dirStates[rec.Inode] = d
		if ie.path != "" {
			t.dirPaths[ie.path] = d
		}
	}
	if rec.FileInode != 0 {
		t.fileInodes[rec.Inode] = rec.FileInode
	}
	if rec.LostName != nil {
		told := make(map[lostNameUser]bool, len(rec.LostName.Told))
		for _, user := range rec.LostName.Told {
			told[lostNameUser{user.Pid, user.Name}] = true
		}
		t.lostNames[rec.Inode] = lostName{refused: told}
	}
	return nil
}

// check refuses a table the kernel could not be served from.
func (t *handoverInodeTable) check() error {
	if t.inode2path[1] == nil {
		return errors.New("handover state has no root inode")
	}
	return nil
}

// installHandover replaces the tables of a fresh InodeToPath with the decoded
// ones. The caller has checked the table holds nothing but its root.
func (i *InodeToPath) installHandover(t *handoverInodeTable) {
	for _, f := range t.fixups {
		if f.Inode == 0 {
			delete(t.path2inode, util.FullPath(f.Path))
		} else {
			t.path2inode[util.FullPath(f.Path)] = f.Inode
		}
	}
	now := time.Now()
	for inode, lost := range t.lostNames {
		t.lostNames[inode] = lostName{now, lost.refused}
	}
	i.Lock()
	defer i.Unlock()
	i.lostNames = t.lostNames
	i.inode2path = t.inode2path
	i.path2inode = t.path2inode
	i.dirStates = t.dirStates
	i.dirPaths = t.dirPaths
	i.fileInodes = t.fileInodes
	i.wasCachedDirs = make(map[util.FullPath]uint64)
	i.wasCachedOrder = nil
	if i.forgotten == nil {
		return
	}
	for _, f := range t.forgotten {
		path := util.FullPath(f.Path)
		i.forgotten.Add(f.Inode, path)
		i.forgottenInodes[path] = f.Inode
	}
}
