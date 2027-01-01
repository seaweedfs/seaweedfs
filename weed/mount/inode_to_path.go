package mount

import (
	"cmp"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const nfsExportForgottenInodes = 1 << 16

type InodeToPath struct {
	sync.RWMutex
	inodes          util.InodeRun
	forgotten       *lru.Cache[uint64, util.FullPath]
	forgottenInodes map[util.FullPath]uint64
	cacheMetaTtlSec time.Duration
	inode2path      map[uint64]*InodeEntry
	path2inode      map[util.FullPath]uint64
	// dirStates holds directory-only readdir-cache state, keyed by inode. An
	// inode is a directory iff it has an entry here, registered at creation.
	dirStates map[uint64]*dirState
	// dirPaths indexes the same states by path, so a directory lookup never
	// goes through the map that holds one full path per inode.
	dirPaths map[util.FullPath]*dirState
	// fileInodes has the number a file is stored with, by its inode, if they
	// differ: another file had that number here, or had the name before. After a
	// handover also that of a directory, until a lookup tells dirState.
	fileInodes map[uint64]uint64
	// wasCachedDirs remembers directories that once held a fully cached
	// listing. Unlike the flags on dirState it survives invalidation, idle
	// eviction, and the state drop on kernel Forget, so a lookup can rebuild
	// a dropped listing instead of reading through per entry forever.
	// MarkDirectoryReadThrough removes oversized directories from it,
	// RemovePath drops deleted ones, and wasCachedOrder bounds the retained
	// history with FIFO eviction. Records are tagged with an insertion
	// generation so a stale queue slot can never evict a path's newer record.
	wasCachedDirs  map[util.FullPath]uint64
	wasCachedOrder []wasCachedEntry
	wasCachedGen   uint64
	// elsewhere has names that events may still give an inode which the table
	// has at another; see NoteElsewhere.
	elsewhere *lru.Cache[eventName, knownElsewhere]
	// removedNames has the directories other clients removed lately, by name; see
	// RemovedFrom.
	removedNames *lru.Cache[util.FullPath, *filer_pb.Entry]
	// onDirectoryFound runs under the table lock when a directory is found at the
	// name of inode, so that it cannot undo what a later NoteRemoved did. fileInode
	// is the number it is stored with, or 0 if the kernel does not hold inode, and
	// removed is what NoteRemoved got if it is that directory, else nil.
	onDirectoryFound func(inode, fileInode uint64, removed *filer_pb.Entry)
	// dirMoves has the last directories that other clients renamed, the n-th one at
	// n%maxDirMoves, and dirMoved counts them all; see followMoves and MoveToCome.
	dirMoves [maxDirMoves]dirMove
	dirMoved uint64
	// lostNames has the inodes another client took a name from, until the
	// kernel looks them up again; see OpenedByLostName.
	lostNames      map[uint64]lostName
	lostNamesSwept time.Time
	lostNamesKept  bool // see KeepLostNames
	// changedNames has when another client last renamed what was at a name, or a
	// request here found it gone; see ChangedLately.
	changedNames      map[util.FullPath]time.Time
	changedNamesSwept time.Time
}

// eventName is what an event calls a file: a name, and the number it is stored with.
type eventName struct {
	name      util.FullPath
	fileInode uint64
}

// knownElsewhere is an inode and the path the table has it at.
type knownElsewhere struct {
	path  util.FullPath
	inode uint64
}

// maxElsewhere bounds the names NoteElsewhere keeps.
const maxElsewhere = 1 << 14

// maxRemovedNames bounds the names NoteRemoved keeps.
const maxRemovedNames = 1 << 10

// dirMove is a directory that another client renamed, the commit stamp of its entry
// at the new name, 0 from a filer that stamps none, and when its event was here.
type dirMove struct {
	from, to util.FullPath
	tsNs     int64
	at       time.Time
}

// maxDirMoves bounds the renames dirMoves keeps. One matters until the events of
// what is in the directory are here as well.
const maxDirMoves = 1 << 8

// lostNameWait is how long a request the kernel resolved by a name before it
// was taken may take to arrive.
const lostNameWait = time.Second

// namesTakenWait is how long after another client took the name of a file an open for
// writing in that directory asks the filer: files that are replaced or rotated once
// mostly are again.
const namesTakenWait = time.Hour

type lostName struct {
	at      time.Time
	refused map[lostNameUser]bool // told to look their path up again
}

// lostNameUser is a thread, or for a directory what a thread of another pid
// namespace wants in it: those all have pid 0.
type lostNameUser struct {
	pid  uint32
	name string
}

// wasCachedEntry pairs a queued path with the insertion generation that put
// it there; removals leave the slot behind, and only a matching generation
// may evict the live record.
type wasCachedEntry struct {
	path util.FullPath
	gen  uint64
}

// InodeEntry exists per inode the kernel references. Directory cache state is
// kept out in dirStates so a file entry stays in the 32-byte size class — the
// dominant cost on a mount with millions of files. A hard link's extra paths
// hang off a pointer for the same reason.
type InodeEntry struct {
	path       util.FullPath
	nlookup    uint64
	extraPaths *[]util.FullPath
}

type dirState struct {
	path util.FullPath
	// fileInode is the number the directory is stored with, as a lookup, a
	// mkdir or a rename to path gave it at fileInodeNs, zero if unknown. Its
	// inode here can be another: that stays when a new directory takes the
	// name, and a number in use here is not given twice.
	fileInode          uint64
	fileInodeNs        int64
	moves              uint64 // dirMoved when the directory was last known to be at path
	storedNs           int64  // the commit stamp of its entry as last known, 0 if there is none
	numberNs           int64  // the last one of an entry with the number fileInode, which a listing need not have
	isChildrenCached   bool
	readDirDirect      bool
	cachedExpiresTime  time.Time
	lastAccess         time.Time
	lastRefresh        time.Time
	lastRebuildAttempt time.Time
	// lastSectionAttempts backs off section refreshes per section (keyed by
	// the section's lower bound) so one failing range does not stall the
	// rest of the directory.
	lastSectionAttempts map[string]time.Time
	subdirCount         int32 // tracked in-memory for POSIX directory nlink
	// namesTaken is when another client last took the name of a file in the
	// directory; see NamesTakenLately.
	namesTaken time.Time
	// The kernel can hold one directory by several inodes, see
	// joinSeenDirectory. One has the path; it is sameAs of the others, and
	// heldAs lists them there.
	sameAs uint64
	heldAs []uint64
}

func (d *dirState) resetCacheState() {
	d.isChildrenCached = false
	d.readDirDirect = false
	d.cachedExpiresTime = time.Time{}
	d.lastRebuildAttempt = time.Time{}
	d.lastSectionAttempts = nil
}

// appendPaths appends every path the inode is reachable by, primary first.
func (ie *InodeEntry) appendPaths(dst []util.FullPath) []util.FullPath {
	if ie.path == "" {
		return dst
	}
	dst = append(dst, ie.path)
	if ie.extraPaths != nil {
		dst = append(dst, *ie.extraPaths...)
	}
	return dst
}

func (ie *InodeEntry) addPath(p util.FullPath) {
	if ie.path == "" {
		ie.path = p
		return
	}
	if ie.extraPaths == nil {
		ie.extraPaths = &[]util.FullPath{p}
		return
	}
	*ie.extraPaths = append(*ie.extraPaths, p)
}

func (ie *InodeEntry) replacePath(from, to util.FullPath) {
	if ie.path == from {
		ie.path = to
	}
	if ie.extraPaths == nil {
		return
	}
	for i, p := range *ie.extraPaths {
		if p == from {
			(*ie.extraPaths)[i] = to
		}
	}
}

func (ie *InodeEntry) setExtraPaths(extra []util.FullPath) {
	if len(extra) == 0 {
		ie.extraPaths = nil
		return
	}
	ie.extraPaths = &extra
}

// removeOnePath promotes an extra path when the primary is the one going away,
// so an entry that still has a path always has a primary one.
func (ie *InodeEntry) removeOnePath(p util.FullPath) bool {
	if ie.path == "" {
		return false
	}
	if ie.path == p {
		if ie.extraPaths == nil {
			ie.path = ""
			return true
		}
		extra := *ie.extraPaths
		ie.path = extra[0]
		ie.setExtraPaths(extra[1:])
		return true
	}
	if ie.extraPaths == nil {
		return false
	}
	extra := *ie.extraPaths
	for i, x := range extra {
		if x != p {
			continue
		}
		ie.setExtraPaths(append(extra[:i], extra[i+1:]...))
		return true
	}
	return false
}

func NewInodeToPath(root util.FullPath, ttlSec int) *InodeToPath {
	t := &InodeToPath{
		inode2path:      make(map[uint64]*InodeEntry),
		path2inode:      make(map[util.FullPath]uint64),
		dirStates:       make(map[uint64]*dirState),
		dirPaths:        make(map[util.FullPath]*dirState),
		fileInodes:      make(map[uint64]uint64),
		wasCachedDirs:   make(map[util.FullPath]uint64),
		lostNames:       make(map[uint64]lostName),
		changedNames:    make(map[util.FullPath]time.Time),
		cacheMetaTtlSec: time.Second * time.Duration(ttlSec),
	}
	t.elsewhere, _ = lru.New[eventName, knownElsewhere](maxElsewhere)
	t.removedNames, _ = lru.New[util.FullPath, *filer_pb.Entry](maxRemovedNames)
	t.inode2path[1] = &InodeEntry{
		path:    root,
		nlookup: 1,
	}
	t.setDirState(1, &dirState{path: root, lastAccess: time.Now()})
	t.path2inode[root] = 1

	return t
}

// RetainForgotten keeps the paths of the last n inodes the kernel forgot, so a
// file handle it decodes after evicting the inode can still be resolved.
func (i *InodeToPath) RetainForgotten(n int) {
	i.forgottenInodes = make(map[util.FullPath]uint64)
	i.forgotten, _ = lru.NewWithEvict(n, func(inode uint64, path util.FullPath) {
		if i.forgottenInodes[path] == inode {
			delete(i.forgottenInodes, path)
		}
	})
}

// moveForgotten keeps a forgotten inode's retained path current across a
// rename, reporting whether it moved one. A fileInode that is not zero names
// the file the rename moved, as for MovePath. Requires the table lock.
func (i *InodeToPath) moveForgotten(sourcePath, targetPath util.FullPath, fileInode uint64) bool {
	inode, found := i.forgottenInodes[sourcePath]
	if !found || (fileInode != 0 && inode != fileInode) {
		return false
	}
	delete(i.forgottenInodes, sourcePath)
	if path, retained := i.forgotten.Peek(inode); !retained || path != sourcePath {
		return false
	}
	i.forgotten.Add(inode, targetPath)
	i.forgottenInodes[targetPath] = inode
	return true
}

// RememberForgotten retains path as that of a forgotten inode, one an earlier
// mount handed out, unless the table already knows the inode or the path. An
// inode still retained at stale, a name it was renamed away from, moves to path.
func (i *InodeToPath) RememberForgotten(inode uint64, path, stale util.FullPath) {
	i.Lock()
	defer i.Unlock()
	if i.forgotten == nil {
		return
	}
	if _, live := i.inode2path[inode]; live {
		return
	}
	if _, taken := i.forgottenInodes[path]; taken {
		return
	}
	if _, held := i.path2inode[path]; held {
		return
	}
	if retained, found := i.forgotten.Peek(inode); found {
		if retained != stale {
			return
		}
		if i.forgottenInodes[stale] == inode {
			delete(i.forgottenInodes, stale)
		}
	}
	i.forgotten.Add(inode, path)
	i.forgottenInodes[path] = inode
}

// GetForgottenPath returns the path of an inode the kernel forgot, if retained.
func (i *InodeToPath) GetForgottenPath(inode uint64) (util.FullPath, bool) {
	if i.forgotten == nil {
		return "", false
	}
	return i.forgotten.Get(inode)
}

// EnsurePath make sure the full path is tracked, used by symlink.
func (i *InodeToPath) EnsurePath(path util.FullPath, isDirectory bool) bool {
	dir, _ := path.DirAndName()
	if dir == "/" {
		return true
	}
	if i.EnsurePath(util.FullPath(dir), true) {
		i.Lookup(path, time.Now().Unix(), isDirectory, false, 0, false)
		return true
	}
	return false
}

func (i *InodeToPath) Lookup(path util.FullPath, unixTime int64, isDirectory bool, isHardlink bool, possibleInode uint64, isLookup bool) uint64 {
	return i.LookupStored(0, path, unixTime, isDirectory, isHardlink, possibleInode, isLookup, 0, i.DirMoves())
}

// DirMoves is what a request that finds directories notes before it resolves its
// path: a rename that comes in after that can be of what it finds.
func (i *InodeToPath) DirMoves() uint64 {
	i.RLock()
	defer i.RUnlock()
	return i.dirMoved
}

// LookupStored is Lookup by an entry with the commit stamp commitTsNs, read since
// DirMoves was moves, which counts for a directory; see followMoves. It enters
// nothing and returns 0 if path has left with the directory dirInode; see hasLeft.
func (i *InodeToPath) LookupStored(dirInode uint64, path util.FullPath, unixTime int64, isDirectory bool, isHardlink bool, possibleInode uint64, isLookup bool, commitTsNs int64, moves uint64) uint64 {
	i.Lock()
	defer i.Unlock()
	if i.hasLeft(dirInode, path, possibleInode) {
		return 0
	}
	if inode, found := i.path2inode[path]; found && isLookup && !isHardlink && possibleInode != inode {
		// An inode with other names is a hard-linked file, and this entry is
		// not: another file has the name now.
		i.removeAlias(inode, path)
	}
	inode := i.lookup(path, unixTime, isDirectory, isHardlink, possibleInode, isLookup, moves)
	if d := i.dirStates[inode]; d != nil && isLookup {
		i.foundDirectory(d, possibleInode, commitTsNs, moves)
	} else if isLookup {
		i.noteFileInode(inode, possibleInode)
	}
	if isDirectory && isLookup {
		i.directoryFound(path, inode, possibleInode)
	}
	return inode
}

// hasLeft reports whether what a request found at path, in the directory dirInode,
// may have moved along with that since: the directory is at another path by now. The
// events of what is in it come after its own, and may all have been: at its old path,
// a file would stay for good, and lead to what is there next. One the table still has
// there is moved by its event, and one stored without a number is taken for that.
// Without dirInode, nothing tells. Requires the table lock.
func (i *InodeToPath) hasLeft(dirInode uint64, path util.FullPath, fileInode uint64) bool {
	if dirInode == 0 {
		return false
	}
	dir, _ := path.DirAndName()
	// The root is as the mount was given it, maybe with a slash at the end.
	if _, now := i.pathOf(dirInode); strings.TrimRight(string(now), "/") == strings.TrimRight(dir, "/") {
		return false
	}
	inode, found := i.path2inode[path]
	if !found || fileInode == 0 {
		return !found
	}
	return i.storedNumber(inode) != fileInode
}

// storedNumber returns the number inode is stored with, as far as known, else inode.
// Requires the table lock.
func (i *InodeToPath) storedNumber(inode uint64) uint64 {
	if d := i.dirStates[inode]; d != nil && d.fileInode != 0 {
		return d.fileInode
	}
	if number, differs := i.fileInodes[inode]; differs {
		return number
	}
	return inode
}

// StoredNumber is storedNumber for a caller without the table lock.
func (i *InodeToPath) StoredNumber(inode uint64) uint64 {
	i.RLock()
	defer i.RUnlock()
	return i.storedNumber(inode)
}

// noteFileInode notes the number the file inode is stored with. Requires the table
// lock.
func (i *InodeToPath) noteFileInode(inode, fileInode uint64) {
	if fileInode == 0 || fileInode == inode {
		delete(i.fileInodes, inode)
	} else {
		i.fileInodes[inode] = fileInode
	}
}

// directoryFound notes that the directory stored with the number fileInode was
// found at path. The filer can have answered before that one was removed, and the
// answer come between NoteRemoved and ForgetFileInode, which leaves RemovedFrom
// nothing to go by. Requires the table lock.
func (i *InodeToPath) directoryFound(path util.FullPath, inode, fileInode uint64) {
	if i.onDirectoryFound == nil {
		return
	}
	if held := i.inode2path[inode]; held == nil || held.nlookup == 0 {
		fileInode = 0
	}
	removed, _ := i.removedNames.Peek(path)
	if fileInode == 0 || removed.GetAttributes().GetInode() != fileInode {
		removed = nil
	}
	i.onDirectoryFound(inode, fileInode, removed)
}

// LookupListed takes the lookup reference of a listed entry. A listing hands
// out entries it read earlier, maybe from before the name was linked here, so
// the name stays with the inode that has it. It takes none and returns 0 if path
// has left with the directory dirInode; see hasLeft.
func (i *InodeToPath) LookupListed(dirInode uint64, path util.FullPath, unixTime int64, isDirectory bool, isHardlink bool, possibleInode uint64, commitTsNs int64, moves uint64) uint64 {
	i.Lock()
	defer i.Unlock()
	if i.hasLeft(dirInode, path, possibleInode) {
		return 0
	}
	inode := i.lookup(path, unixTime, isDirectory, isHardlink, possibleInode, true, moves)
	if d := i.dirStates[inode]; d != nil {
		d.storedNs = max(d.storedNs, commitTsNs)
		if d.fileInode == possibleInode {
			d.numberNs = max(d.numberNs, commitTsNs)
		}
	}
	return inode
}

// ListedAnother reports whether a listing with the directory stored with the
// number fileInode at path may tell of one that took the name since
// joinSeenDirectory, or was made after the one noted as removed there, and when a
// lookup last found one there. The entry can also be from before that: only what
// has the name now tells, see FoundDirectory.
func (i *InodeToPath) ListedAnother(path util.FullPath, fileInode uint64) (seenNs int64, another bool) {
	entry, noted := i.removedNames.Peek(path)
	removed := entry.GetAttributes().GetInode()
	i.RLock()
	defer i.RUnlock()
	d := i.dirStateOf(path)
	if d == nil {
		return 0, false
	}
	if noted && fileInode != 0 && fileInode != removed && (d.fileInode == removed || d.fileInode == 0) {
		return d.fileInodeNs, true
	}
	return d.fileInodeNs, slices.ContainsFunc(d.heldAs, func(inode uint64) bool { return i.dirStates[inode].fileInode != fileInode })
}

// FoundDirectory notes that the directory at path is the one stored with the
// number fileInode and the commit stamp commitTsNs, as a lookup does. It reports
// false if a lookup has found one since seenNs.
func (i *InodeToPath) FoundDirectory(path util.FullPath, seenNs int64, fileInode uint64, commitTsNs int64, moves uint64) bool {
	i.Lock()
	defer i.Unlock()
	d := i.dirStateOf(path)
	if d == nil || d.fileInodeNs != seenNs {
		return false
	}
	i.foundDirectory(d, fileInode, commitTsNs, moves)
	i.directoryFound(path, i.path2inode[path], fileInode)
	return true
}

// foundDirectory requires the table lock.
func (i *InodeToPath) foundDirectory(d *dirState, fileInode uint64, commitTsNs int64, moves uint64) {
	i.partFrom(d, fileInode)
	if d.fileInode != fileInode {
		d.numberNs = 0
	}
	d.fileInode, d.fileInodeNs = fileInode, time.Now().UnixNano()
	d.storedNs, d.numberNs = max(d.storedNs, commitTsNs), max(d.numberNs, commitTsNs)
	if d.moves < moves {
		d.moves = moves
	}
}

// lookup requires the table lock.
func (i *InodeToPath) lookup(path util.FullPath, unixTime int64, isDirectory bool, isHardlink bool, possibleInode uint64, isLookup bool, moves uint64) uint64 {
	inode, found := i.path2inode[path]
	if isLookup {
		defer func() { delete(i.lostNames, inode) }()
	}
	if !found {
		if possibleInode == 0 {
			inode = path.AsInode(unixTime)
		} else {
			inode = possibleInode
		}
		if !isHardlink {
			for _, found := i.inode2path[inode]; found; inode++ {
				_, found = i.inode2path[inode+1]
			}
		}
	}
	i.path2inode[path] = inode

	if ie, known := i.inode2path[inode]; known {
		// Another name of a hard link the table already holds.
		if !found {
			ie.addPath(path)
		}
		if isLookup {
			ie.nlookup++
		}
	} else {
		nlookup := uint64(0)
		if isLookup {
			nlookup = 1
		}
		i.inode2path[inode] = &InodeEntry{
			path:    path,
			nlookup: nlookup,
		}
		if isDirectory {
			i.setDirState(inode, &dirState{path: path, fileInode: possibleInode, fileInodeNs: time.Now().UnixNano(), moves: moves})
		} else {
			i.noteFileInode(inode, possibleInode)
		}
		if i.forgotten != nil {
			i.forgotten.Remove(inode)
		}
	}

	return inode
}

// LookupHandle takes a lookup reference on inode, the node id of a file handle
// being decoded, entering it at path when it was forgotten. It reports false,
// changing nothing, when the inode is forgotten and path is no longer its
// retained path or now names another inode. A file has a handle by the number it is
// stored with. commitTsNs and moves are as for LookupStored.
func (i *InodeToPath) LookupHandle(path util.FullPath, inode uint64, isDirectory bool, commitTsNs int64, moves uint64) bool {
	i.Lock()
	defer i.Unlock()
	if ie, known := i.inode2path[inode]; known {
		ie.nlookup++
		if isDirectory && i.path2inode[path] == inode { // else it was removed or renamed here since
			if d := i.dirStates[inode]; d != nil {
				d.storedNs = max(d.storedNs, commitTsNs)
				if d.fileInode == inode {
					d.numberNs = max(d.numberNs, commitTsNs)
				}
				if d.moves < moves {
					d.moves = moves
				}
			}
			i.directoryFound(path, inode, inode)
		}
		return true
	}
	if i.forgotten != nil {
		if retained, found := i.forgotten.Peek(inode); !found || retained != path {
			return false
		}
	}
	if current, taken := i.path2inode[path]; taken && current != inode {
		return false
	}
	i.path2inode[path] = inode
	i.inode2path[inode] = &InodeEntry{path: path, nlookup: 1}
	if isDirectory {
		i.setDirState(inode, &dirState{path: path, fileInode: inode, fileInodeNs: time.Now().UnixNano(), moves: moves, storedNs: commitTsNs, numberNs: commitTsNs})
		i.directoryFound(path, inode, inode)
	}
	if i.forgotten != nil {
		i.forgotten.Remove(inode)
	}
	return true
}

// IncrementNlookup takes one more reference on an inode already in the table,
// reporting false if it is not there.
func (i *InodeToPath) IncrementNlookup(inode uint64) bool {
	i.Lock()
	defer i.Unlock()
	entry, found := i.inode2path[inode]
	if !found {
		return false
	}
	entry.nlookup++
	return true
}

// InodeForListing returns the inode number a readdir should report for path
// without entering it in the table. Nothing is reserved, so the collision probe
// Lookup does is skipped: the worst case is a repeated st_ino in one listing.
func (i *InodeToPath) InodeForListing(path util.FullPath, unixTime int64, possibleInode uint64) uint64 {
	i.RLock()
	inode, found := i.path2inode[path]
	i.RUnlock()
	if found {
		return inode
	}
	if possibleInode != 0 {
		return possibleInode
	}
	return path.AsInode(unixTime)
}

// AllocateInode picks the inode number of a file about to be created. It is
// stored with the file, and mounts tell files apart by it.
func (i *InodeToPath) AllocateInode() uint64 {
	i.RLock()
	defer i.RUnlock()
	for {
		inode := i.inodes.Next()
		if _, found := i.inode2path[inode]; !found {
			return inode
		}
	}
}

func (i *InodeToPath) GetInode(path util.FullPath) (uint64, bool) {
	if path == "/" {
		return 1, true
	}
	i.Lock()
	defer i.Unlock()
	inode, found := i.path2inode[path]
	if !found {
		// glog.Fatalf("GetInode unknown inode for %s", path)
		// this could be the parent for mount point
	}
	return inode, found
}

func (i *InodeToPath) GetPath(inode uint64) (util.FullPath, fuse.Status) {
	i.RLock()
	holder, path := i.pathOf(inode)
	d := i.dirStates[holder]
	behind := d != nil && d.moves != i.dirMoved
	i.RUnlock()
	if behind {
		path = i.followMoves(inode)
	}
	if path == "" {
		return "", fuse.ENOENT
	}
	return path, fuse.OK
}

// pathOf returns the path of inode, empty if it has none, and the inode that has
// it: another one for a directory the kernel holds by several. Requires the table
// lock.
func (i *InodeToPath) pathOf(inode uint64) (holder uint64, path util.FullPath) {
	entry := i.inode2path[inode]
	if entry != nil && entry.path == "" {
		if d := i.dirStates[inode]; d != nil && d.sameAs != 0 {
			inode, entry = d.sameAs, i.inode2path[d.sameAs]
		}
	}
	if entry == nil {
		return inode, ""
	}
	return inode, entry.path
}

// followMoves moves a directory to where it is now that other clients renamed
// directories above it, as the event for it will, and returns its path. The filer
// reports a rename entry by entry, a directory before what is in it, and the kernel
// takes what it holds below along with the directory. Until the event of one there
// is here, a request in it would go by the old name: a lookup finds nothing, and a
// mkdir makes the old name again. One that was stored after the rename is not the
// one that went along: the old name was made again. Without a stamp nothing tells.
// If another inode has the new name, and is not known to be the same directory's,
// the move is left to the event.
func (i *InodeToPath) followMoves(inode uint64) util.FullPath {
	i.Lock()
	defer i.Unlock()
	holder, path := i.pathOf(inode)
	d := i.dirStates[holder]
	if d == nil {
		return path // it was forgotten meanwhile
	}
	to := path
	for n := max(int64(d.moves), int64(i.dirMoved)-maxDirMoves); n < int64(i.dirMoved); n++ {
		if move := i.dirMoves[n%maxDirMoves]; to.IsUnder(move.from) && move.tsNs != 0 && d.storedNs <= move.tsNs {
			to = move.to + to[len(move.from):]
		}
	}
	d.moves = i.dirMoved
	if to == path {
		return path
	}
	if _, taken := i.path2inode[to]; !taken {
		i.movePath(path, to, holder)
	} else {
		i.joinSeenDirectory(path, to, d.fileInode)
	}
	_, path = i.pathOf(inode)
	return path
}

// MoveToCome reports whether a file went along with a directory above it that another
// client has just renamed, and the event which gives it its new path is still to come.
// The kernel may have resolved it by the new name already. If the old name was made
// again and is known here, the file may be a later one there.
func (i *InodeToPath) MoveToCome(inode uint64) bool {
	i.RLock()
	defer i.RUnlock()
	entry := i.inode2path[inode]
	if entry == nil || i.dirStates[inode] != nil {
		return false
	}
	for n := i.dirMoved; n > 0 && n+maxDirMoves > i.dirMoved; n-- {
		move := &i.dirMoves[(n-1)%maxDirMoves]
		if time.Since(move.at) > lostNameWait {
			break
		}
		if _, again := i.path2inode[move.from]; !again && entry.path.IsUnder(move.from) {
			return true
		}
	}
	return false
}

// NoteStored notes that a rename made here gives a directory another name, and its
// entry the commit stamp commitTsNs: like a lookup of the new name, for
// laterDirectoryAt and followMoves. fileInode is the number it is stored with, zero
// if no filer told.
func (i *InodeToPath) NoteStored(inode, fileInode uint64, commitTsNs int64) {
	i.Lock()
	defer i.Unlock()
	if d := i.dirStates[inode]; d != nil {
		i.foundDirectory(d, cmp.Or(fileInode, d.fileInode), commitTsNs, d.moves)
	}
}

// CatchUp gives path to the file or directory stored there with the number fileInode
// if the table has it where it was before another client renamed a directory above
// it. That is for a rename made here from path: the event which would move it to path
// is still to come, and would take it back there afterwards.
func (i *InodeToPath) CatchUp(path util.FullPath, fileInode uint64) {
	i.Lock()
	defer i.Unlock()
	if _, found := i.path2inode[path]; found || fileInode == 0 {
		return
	}
	was := path
	for n := i.dirMoved; n > 0 && n+maxDirMoves > i.dirMoved; n-- {
		move := &i.dirMoves[(n-1)%maxDirMoves]
		if !was.IsUnder(move.to) {
			continue
		}
		was = move.from + was[len(move.to):]
		inode, found := i.path2inode[was]
		if !found {
			continue
		}
		number := inode
		if d := i.dirStates[inode]; d != nil {
			number = d.fileInode
		}
		if number == fileInode {
			i.movePath(was, path, inode)
			return
		}
	}
}

// GetAllPaths returns a copy of all paths associated with an inode. For a
// hard-linked file, this includes every link that the mount currently knows
// about. Returns nil if the inode is unknown.
func (i *InodeToPath) GetAllPaths(inode uint64) []util.FullPath {
	i.RLock()
	defer i.RUnlock()
	ie, found := i.inode2path[inode]
	if !found {
		return nil
	}
	return ie.appendPaths(nil)
}

func (i *InodeToPath) setDirState(inode uint64, d *dirState) {
	i.dirStates[inode] = d
	i.dirPaths[d.path] = d
}

// dropDirPath drops the path index only; Forget releases the state itself. A
// released directory's state keeps the path it had, so drop the index only
// while it is still the one that path resolves to: a new directory may have
// taken the name in the meantime.
func (i *InodeToPath) dropDirPath(inode uint64) {
	if d := i.dirStates[inode]; d != nil && i.dirPaths[d.path] == d {
		delete(i.dirPaths, d.path)
	}
}

func (i *InodeToPath) dirStateOf(fullpath util.FullPath) *dirState {
	return i.dirPaths[fullpath]
}

// ForgetFileInode notes that the directory stored with the number fileInode
// left path: which one has the name next, the next lookup tells.
func (i *InodeToPath) ForgetFileInode(path util.FullPath, fileInode uint64) {
	i.Lock()
	defer i.Unlock()
	if d := i.dirStateOf(path); d != nil && d.fileInode == fileInode {
		d.fileInode = 0
	}
}

func (i *InodeToPath) HasPath(path util.FullPath) bool {
	i.RLock()
	defer i.RUnlock()
	_, found := i.path2inode[path]
	return found
}

func (i *InodeToPath) MarkChildrenCached(fullpath util.FullPath) {
	i.Lock()
	defer i.Unlock()
	d := i.dirStateOf(fullpath)
	if d == nil {
		// https://github.com/seaweedfs/seaweedfs/issues/4968
		// glog.Fatalf("MarkChildrenCached not found inode %v", fullpath)
		glog.Warningf("MarkChildrenCached not a tracked directory: %v", fullpath)
		return
	}
	d.isChildrenCached = true
	d.readDirDirect = false
	now := time.Now()
	d.lastAccess = now
	d.lastRefresh = now
	d.lastRebuildAttempt = time.Time{}
	d.lastSectionAttempts = nil
	i.markWasCached(fullpath)
	if i.cacheMetaTtlSec > 0 {
		d.cachedExpiresTime = now.Add(i.cacheMetaTtlSec)
	}
}

// maxWasCachedDirs bounds how many dropped listings a lookup may rebuild:
// past it the oldest record is evicted and that directory reads through per
// entry, the same end state as a never-cached one.
const maxWasCachedDirs = 16384

// markWasCached records a directory as once-cached, evicting the oldest
// record past maxWasCachedDirs. Callers hold the write lock.
func (i *InodeToPath) markWasCached(fullpath util.FullPath) {
	if _, ok := i.wasCachedDirs[fullpath]; ok {
		return
	}
	i.wasCachedGen++
	i.wasCachedDirs[fullpath] = i.wasCachedGen
	i.wasCachedOrder = append(i.wasCachedOrder, wasCachedEntry{path: fullpath, gen: i.wasCachedGen})
	for len(i.wasCachedOrder) > maxWasCachedDirs {
		oldest := i.wasCachedOrder[0]
		i.wasCachedOrder = i.wasCachedOrder[1:]
		if gen, ok := i.wasCachedDirs[oldest.path]; ok && gen == oldest.gen {
			delete(i.wasCachedDirs, oldest.path)
		}
	}
}

func (i *InodeToPath) IsChildrenCached(fullpath util.FullPath) bool {
	i.RLock()
	defer i.RUnlock()
	d := i.dirStateOf(fullpath)
	if d == nil {
		return false
	}
	if d.isChildrenCached {
		return d.cachedExpiresTime.IsZero() || time.Now().Before(d.cachedExpiresTime)
	}
	return false
}

// ShouldRebuildExpiredDir reports whether a lookup should re-list the
// directory into the cache, backing off for cooldown after a failed attempt.
// It covers a fully cached directory whose TTL elapsed — a plain expiry keeps
// isChildrenCached set, unlike invalidation or eviction — and a directory
// whose previously cached listing was dropped by invalidation, idle eviction,
// or a kernel Forget. A never-cached or read-through directory keeps reading
// through: caching one on a single lookup is how oversized listings get
// pinned, so only a directory that proved cacheable earns the rebuild.
func (i *InodeToPath) ShouldRebuildExpiredDir(fullpath util.FullPath, cooldown time.Duration) bool {
	i.RLock()
	defer i.RUnlock()
	d := i.dirStateOf(fullpath)
	if d == nil || d.readDirDirect {
		return false
	}
	if d.isChildrenCached {
		if d.cachedExpiresTime.IsZero() || time.Now().Before(d.cachedExpiresTime) {
			return false
		}
	} else if _, was := i.wasCachedDirs[fullpath]; !was {
		return false
	}
	return d.lastRebuildAttempt.IsZero() || time.Since(d.lastRebuildAttempt) >= cooldown
}

// MarkRebuildAttempt records that a rebuild was attempted at now, so
// ShouldRebuildExpiredDir backs off for the cooldown before retrying.
func (i *InodeToPath) MarkRebuildAttempt(fullpath util.FullPath, now time.Time) {
	i.Lock()
	defer i.Unlock()
	if d := i.dirStateOf(fullpath); d != nil {
		d.lastRebuildAttempt = now
	}
}

// ShouldRefreshStaleSection reports whether a lookup should re-list the
// stale section of a still-cached directory, backing off for cooldown after
// a failed attempt on that same section — a neighbouring range's failure
// does not stall this one. sectionKey is the section's lower bound.
func (i *InodeToPath) ShouldRefreshStaleSection(fullpath util.FullPath, sectionKey string, cooldown time.Duration) bool {
	i.RLock()
	defer i.RUnlock()
	d := i.dirStateOf(fullpath)
	if d == nil || d.readDirDirect || !d.isChildrenCached {
		return false
	}
	last, ok := d.lastSectionAttempts[sectionKey]
	return !ok || time.Since(last) >= cooldown
}

// MarkSectionRefreshAttempt records that a refresh of the section keyed by
// sectionKey was attempted at now — the section-level analog of
// MarkRebuildAttempt.
func (i *InodeToPath) MarkSectionRefreshAttempt(fullpath util.FullPath, sectionKey string, now time.Time) {
	i.Lock()
	defer i.Unlock()
	d := i.dirStateOf(fullpath)
	if d == nil {
		return
	}
	if d.lastSectionAttempts == nil {
		d.lastSectionAttempts = make(map[string]time.Time)
	}
	d.lastSectionAttempts[sectionKey] = now
}

func (i *InodeToPath) HasInode(inode uint64) bool {
	if inode == 1 {
		return true
	}
	i.RLock()
	defer i.RUnlock()
	_, found := i.inode2path[inode]
	return found
}

// DirectoryInodes returns the inodes of the directories the kernel holds.
func (i *InodeToPath) DirectoryInodes() []uint64 {
	i.RLock()
	defer i.RUnlock()
	inodes := make([]uint64, 0, len(i.dirStates))
	for inode := range i.dirStates {
		inodes = append(inodes, inode)
	}
	return inodes
}

// InodesOf returns the inodes the kernel can hold the directory at path by: the
// one with the path, and those that are the same directory.
func (i *InodeToPath) InodesOf(path util.FullPath) []uint64 {
	if path == "/" {
		return []uint64{1}
	}
	i.RLock()
	defer i.RUnlock()
	inode, found := i.path2inode[path]
	if !found {
		return nil
	}
	inodes := []uint64{inode}
	if d := i.dirStates[inode]; d != nil {
		inodes = append(inodes, d.heldAs...)
	}
	return inodes
}

// SameDirectory returns the inodes the kernel holds the directory of inode by,
// also when it has no path any more.
func (i *InodeToPath) SameDirectory(inode uint64) []uint64 {
	i.RLock()
	defer i.RUnlock()
	d := i.dirStates[inode]
	if d != nil && d.sameAs != 0 {
		inode, d = d.sameAs, i.dirStates[d.sameAs]
	}
	inodes := []uint64{inode}
	if d != nil {
		inodes = append(inodes, d.heldAs...)
	}
	return inodes
}

func (i *InodeToPath) InvalidateAllChildrenCache() {
	i.Lock()
	defer i.Unlock()
	for _, d := range i.dirStates {
		if d.isChildrenCached {
			d.resetCacheState()
		}
	}
}

func (i *InodeToPath) InvalidateChildrenCache(fullpath util.FullPath) {
	i.Lock()
	defer i.Unlock()
	if d := i.dirStateOf(fullpath); d != nil {
		d.resetCacheState()
	}
}

// UncacheChildren drops a directory's cached listing as if it had never been
// cached: a lookup does not rebuild it, which lists its parents as well.
func (i *InodeToPath) UncacheChildren(fullpath util.FullPath) {
	i.Lock()
	defer i.Unlock()
	delete(i.wasCachedDirs, fullpath)
	if d := i.dirStateOf(fullpath); d != nil {
		d.resetCacheState()
	}
}

// AdjustSubdirCount adjusts the subdirectory count for a directory inode.
// delta is typically +1 (mkdir) or -1 (rmdir).
func (i *InodeToPath) AdjustSubdirCount(dirPath util.FullPath, delta int32) {
	i.Lock()
	defer i.Unlock()
	d := i.dirStateOf(dirPath)
	if d == nil {
		return
	}
	d.subdirCount += delta
	if d.subdirCount < 0 {
		d.subdirCount = 0
	}
}

// GetSubdirCount returns the tracked subdirectory count for a directory.
func (i *InodeToPath) GetSubdirCount(dirPath util.FullPath) int32 {
	i.RLock()
	defer i.RUnlock()
	d := i.dirStateOf(dirPath)
	if d == nil {
		return 0
	}
	return d.subdirCount
}

// SetSubdirCount sets the subdirectory count for a directory (used after readdir).
func (i *InodeToPath) SetSubdirCount(dirPath util.FullPath, count int32) {
	i.Lock()
	defer i.Unlock()
	if d := i.dirStateOf(dirPath); d != nil {
		d.subdirCount = count
	}
}

func (i *InodeToPath) TouchDirectory(fullpath util.FullPath) {
	i.Lock()
	defer i.Unlock()
	if d := i.dirStateOf(fullpath); d != nil {
		d.lastAccess = time.Now()
	}
}

func (i *InodeToPath) MarkDirectoryReadThrough(fullpath util.FullPath, now time.Time) bool {
	i.Lock()
	defer i.Unlock()
	d := i.dirStateOf(fullpath)
	if d == nil {
		return false
	}
	d.isChildrenCached = false
	d.readDirDirect = true
	d.cachedExpiresTime = time.Time{}
	d.lastAccess = now
	d.lastRefresh = time.Time{}
	delete(i.wasCachedDirs, fullpath)
	return true
}

func (i *InodeToPath) ShouldReadDirectoryDirect(fullpath util.FullPath) bool {
	i.RLock()
	defer i.RUnlock()
	d := i.dirStateOf(fullpath)
	if d == nil {
		return false
	}
	return d.readDirDirect
}

// MarkDirectoryRefreshed ends the read-through mode of a directory whose
// listing was read from the filer to its end, so the next listing tries to
// cache it again. It leaves the expiry alone: a listing the local store
// refused to hold is read through as well, and that says nothing about the
// expired listing the directory may still carry.
func (i *InodeToPath) MarkDirectoryRefreshed(fullpath util.FullPath, now time.Time) {
	i.Lock()
	defer i.Unlock()
	d := i.dirStateOf(fullpath)
	if d == nil {
		return
	}
	d.lastRefresh = now
	d.lastAccess = now
	d.readDirDirect = false
}

func (i *InodeToPath) CollectEvictableDirs(now time.Time, idle time.Duration) []util.FullPath {
	if idle <= 0 {
		return nil
	}
	i.Lock()
	defer i.Unlock()
	var dirs []util.FullPath
	for inode, d := range i.dirStates {
		if !d.isChildrenCached {
			continue
		}
		if d.lastAccess.IsZero() || now.Sub(d.lastAccess) < idle {
			continue
		}
		d.resetCacheState()
		if entry, ok := i.inode2path[inode]; ok {
			dirs = entry.appendPaths(dirs)
		}
	}
	return dirs
}

func (i *InodeToPath) AddPath(inode uint64, path util.FullPath) {
	i.Lock()
	defer i.Unlock()
	current, mapped := i.path2inode[path]
	held := mapped && current == inode
	if mapped && !held {
		// The table still has a file there that another client removed.
		i.dropMovedOver(path)
	}
	i.path2inode[path] = inode

	ie, found := i.inode2path[inode]
	if found {
		if !held {
			ie.addPath(path)
		}
		ie.nlookup++
	} else {
		i.inode2path[inode] = &InodeEntry{
			path:    path,
			nlookup: 1,
		}
	}
}

// AddAlias makes path one more name of inode and reports whether it did: not
// when the path is taken or the table no longer has the inode. The kernel did
// not look the name up, so the inode's references stay as they are.
func (i *InodeToPath) AddAlias(inode uint64, path util.FullPath) bool {
	i.Lock()
	defer i.Unlock()
	entry, found := i.inode2path[inode]
	if _, taken := i.path2inode[path]; taken || !found {
		return false
	}
	i.path2inode[path] = inode
	entry.addPath(path)
	return true
}

// RemovePathOf takes path away from inode when the path is still the inode's,
// and reports whether it was. Checked and removed under one lock: a rename on
// this mount may have given the path to another inode since the caller looked,
// and that mapping is not the caller's to drop. Another client took the name.
func (i *InodeToPath) RemovePathOf(inode uint64, path util.FullPath) bool {
	i.Lock()
	defer i.Unlock()
	if current, found := i.path2inode[path]; !found || current != inode {
		return false
	}
	delete(i.path2inode, path)
	i.dropDirPath(inode)
	i.removePathFromInode2Path(inode, path)
	i.loseName(inode)
	return true
}

// LoseName notes that another client took a name from each of the inodes.
func (i *InodeToPath) LoseName(inodes ...uint64) {
	if len(inodes) == 0 {
		return
	}
	i.Lock()
	defer i.Unlock()
	i.loseName(inodes...)
}

// loseName requires the table lock.
func (i *InodeToPath) loseName(inodes ...uint64) {
	now := time.Now()
	if !i.lostNamesKept && now.Sub(i.lostNamesSwept) > lostNameWait {
		i.sweepLostNames(now)
	}
	for _, inode := range inodes {
		lost, found := i.lostNames[inode]
		if !found || now.Sub(lost.at) > lostNameWait {
			lost.refused = make(map[lostNameUser]bool)
		}
		// a thread already told is not told again
		i.lostNames[inode] = lostName{now, lost.refused}
	}
}

// sweepLostNames requires the table lock.
func (i *InodeToPath) sweepLostNames(now time.Time) {
	maps.DeleteFunc(i.lostNames, func(_ uint64, lost lostName) bool { return now.Sub(lost.at) > lostNameWait })
	i.lostNamesSwept = now
}

// KeepLostNames has the notes wait while a handover serves no request. What
// matters no more is dropped before, and lostNameWait begins anew afterwards.
func (i *InodeToPath) KeepLostNames(keep bool) {
	i.Lock()
	defer i.Unlock()
	now := time.Now()
	if keep {
		i.sweepLostNames(now)
	} else {
		for inode, lost := range i.lostNames {
			i.lostNames[inode] = lostName{now, lost.refused}
		}
	}
	i.lostNamesKept = keep
}

// KeepName takes the note off the inode that has path.
func (i *InodeToPath) KeepName(path util.FullPath) {
	i.Lock()
	defer i.Unlock()
	delete(i.lostNames, i.path2inode[path])
}

// NoteChanged notes that another client has renamed what was at path, or that a
// request here found it gone.
func (i *InodeToPath) NoteChanged(path util.FullPath) {
	i.Lock()
	defer i.Unlock()
	now := time.Now()
	if now.Sub(i.changedNamesSwept) > lostNameWait {
		maps.DeleteFunc(i.changedNames, func(_ util.FullPath, at time.Time) bool { return now.Sub(at) > lostNameWait })
		i.changedNamesSwept = now
	}
	i.changedNames[path] = now
	i.noteNameTaken(path, now)
}

// NoteNameTaken notes that another client has taken the name path from a file, by a
// rename or a delete.
func (i *InodeToPath) NoteNameTaken(path util.FullPath) {
	i.Lock()
	defer i.Unlock()
	i.noteNameTaken(path, time.Now())
}

func (i *InodeToPath) noteNameTaken(path util.FullPath, now time.Time) {
	if d := i.dirStateAbove(path); d != nil {
		d.namesTaken = now
	}
}

// dirStateAbove returns the state of path's directory, or nil. The mount root can end
// in a slash, which DirAndName drops.
func (i *InodeToPath) dirStateAbove(path util.FullPath) *dirState {
	dir, _ := path.DirAndName()
	if d := i.dirStateOf(util.FullPath(dir)); d != nil {
		return d
	}
	return i.dirStateOf(util.FullPath(dir + "/"))
}

// NamesTakenLately reports whether another client took a name in path's directory
// within namesTakenWait, see NoteNameTaken.
func (i *InodeToPath) NamesTakenLately(path util.FullPath) bool {
	i.RLock()
	defer i.RUnlock()
	d := i.dirStateAbove(path)
	return d != nil && time.Since(d.namesTaken) <= namesTakenWait
}

// ChangedLately reports whether NoteChanged was told of path within lostNameWait.
// Programs on several machines that save through one temporary name rename the next
// file as well before the event of that is here. The kernel looks a name up a second
// time where the file it found has lost it, and not a third: so what the cache has at
// the name is asked for on the filer.
func (i *InodeToPath) ChangedLately(path util.FullPath) bool {
	i.RLock()
	defer i.RUnlock()
	at, found := i.changedNames[path]
	return found && time.Since(at) <= lostNameWait
}

// LostNameSince reports whether path is not the inode's, or the inode lost a
// name to another client at since or later.
func (i *InodeToPath) LostNameSince(inode uint64, path util.FullPath, since time.Time) bool {
	i.RLock()
	defer i.RUnlock()
	if current, found := i.path2inode[path]; !found || current != inode {
		return true
	}
	lost, found := i.lostNames[inode]
	return found && !lost.at.Before(since)
}

// OpenedByLostName reports whether a request of thread pid, which gives only
// the inode, may be for a name the inode has just lost, or for one in a
// directory that has: the kernel resolved it before, and has not looked it up
// since. Told to look the path up, a thread that comes back without doing so
// has none, as when it reopens a descriptor through /proc, and means the inode.
func (i *InodeToPath) OpenedByLostName(inode uint64, pid uint32) bool {
	i.Lock()
	defer i.Unlock()
	entry, found := i.inode2path[inode]
	if len(i.lostNames) == 0 || !found {
		return false
	}
	dir, name := entry.path.DirAndName()
	// Told once for both.
	itself := i.resolvedLostName(inode, lostNameUser{pid: pid})
	directory := i.resolvedLostName(i.path2inode[util.FullPath(dir)], lostNameUser{pid, name})
	return itself || directory
}

// CreatedByLostName is OpenedByLostName for a request to create name in the
// directory dirInode.
func (i *InodeToPath) CreatedByLostName(dirInode uint64, name string, pid uint32) bool {
	i.Lock()
	defer i.Unlock()
	return i.resolvedLostName(dirInode, lostNameUser{pid, name})
}

// resolvedLostName requires the table lock.
func (i *InodeToPath) resolvedLostName(inode uint64, user lostNameUser) bool {
	lost, found := i.lostNames[inode]
	if user.pid != 0 {
		user.name = ""
	}
	if !found || time.Since(lost.at) > lostNameWait || lost.refused[user] {
		return false
	}
	if user != (lostNameUser{}) {
		lost.refused[user] = true
	}
	return true
}

// RestorePathOf gives path back to inode after RemovePathOf took it, unless
// the inode is gone or the path names another inode by now.
func (i *InodeToPath) RestorePathOf(inode uint64, path util.FullPath) bool {
	i.Lock()
	defer i.Unlock()
	ie, known := i.inode2path[inode]
	if _, taken := i.path2inode[path]; taken || !known {
		return false
	}
	i.path2inode[path] = inode
	ie.addPath(path)
	return true
}

// RemovePath drops the name. onStillReferenced, if given, runs under the
// table's lock when the kernel still holds lookup references to the inode:
// such an inode keeps receiving requests until the final forget, and holding
// the lock is what keeps that forget from racing whatever per-inode state the
// callback installs — Forget releases under the same lock.
func (i *InodeToPath) RemovePath(path util.FullPath, onStillReferenced func(inode uint64)) {
	i.Lock()
	defer i.Unlock()
	inode, found := i.path2inode[path]
	if found {
		delete(i.path2inode, path)
		i.dropDirPath(inode)
		i.removePathFromInode2Path(inode, path)
		if ie := i.inode2path[inode]; ie != nil && ie.nlookup > 0 && onStillReferenced != nil {
			onStillReferenced(inode)
			if d := i.dirStates[inode]; d != nil {
				for _, held := range d.heldAs {
					onStillReferenced(held)
				}
			}
		}
	}
	// A deleted name must never justify a listing rebuild; the record is
	// keyed by path, so drop it even when the inode was already forgotten.
	delete(i.wasCachedDirs, path)
}

// NoteRemoved notes that another client removed from path, at tsNs, the directory
// that had entry. Its inodes keep the path. onStillReferenced runs as RemovePath
// runs it, with each inode the kernel holds the directory by, but not if a later
// directory was seen at path since.
func (i *InodeToPath) NoteRemoved(path util.FullPath, entry *filer_pb.Entry, tsNs int64, onStillReferenced func(inode uint64)) {
	i.Lock()
	defer i.Unlock()
	fileInode := entry.GetAttributes().GetInode()
	i.noteRemoved(path, entry, tsNs, onStillReferenced)
	// A later directory can have kept the name from it, see MoveDirectory.
	if at, noted := i.elsewhere.Peek(eventName{path, fileInode}); noted && fileInode != 0 && i.path2inode[at.path] == at.inode {
		i.noteRemoved(at.path, entry, tsNs, onStillReferenced)
	}
}

// noteRemoved requires the table lock.
func (i *InodeToPath) noteRemoved(path util.FullPath, entry *filer_pb.Entry, tsNs int64, onStillReferenced func(inode uint64)) {
	i.removedNames.Add(path, entry)
	inode, found := i.path2inode[path]
	if !found || i.laterDirectoryAt(path, entry.GetAttributes().GetInode(), tsNs) {
		return
	}
	d := i.dirStates[inode]
	if d == nil { // a file that took the name was not removed
		return
	}
	for _, inode := range append([]uint64{inode}, d.heldAs...) {
		if held := i.inode2path[inode]; held != nil && held.nlookup > 0 {
			onStillReferenced(inode)
		}
	}
}

// RemovedFrom hands found the entry that NoteRemoved got for the directory inode
// was looked up as at path, if any. found runs under the table lock, so that no
// later directory is found or removed there before it is done. A lookup that the filer answered before the
// removal can enter the inode after it was noted. A directory stored without a
// number cannot be told from a later one.
func (i *InodeToPath) RemovedFrom(path util.FullPath, inode uint64, found func(entry *filer_pb.Entry)) {
	i.Lock()
	defer i.Unlock()
	entry, noted := i.removedNames.Peek(path)
	if d := i.dirStates[inode]; noted && d != nil && d.fileInode != 0 && d.fileInode == entry.GetAttributes().GetInode() {
		found(entry)
	}
}

// IsDirectory reports whether inode is that of a directory.
func (i *InodeToPath) IsDirectory(inode uint64) bool {
	i.RLock()
	defer i.RUnlock()
	return i.dirStates[inode] != nil
}

// IsOtherDirectory reports whether the directory last seen by inode is not the
// one stored with the number fileInode.
func (i *InodeToPath) IsOtherDirectory(inode, fileInode uint64) bool {
	i.RLock()
	defer i.RUnlock()
	d := i.dirStates[inode]
	return d != nil && d.fileInode != 0 && fileInode != 0 && d.fileInode != fileInode
}

// laterDirectoryAt reports whether a lookup found another directory at path than
// the one stored with the number fileInode, which an event of tsNs is about, or a
// rename brought it there. One seen there long before tells nothing: the name can
// have changed hands without a lookup here. Requires the table lock.
func (i *InodeToPath) laterDirectoryAt(path util.FullPath, fileInode uint64, tsNs int64) bool {
	d := i.dirStateOf(path)
	return d != nil && d.fileInode != 0 && fileInode != 0 && d.fileInode != fileInode && tsNs < d.fileInodeNs+int64(clockSlack)
}

// directoryStoredAfter reports whether path has another directory than the one stored
// with the number fileInode, and the filer stored it after tsNs, a commit stamp as
// well: this needs no clockSlack. Requires the table lock.
func (i *InodeToPath) directoryStoredAfter(path util.FullPath, fileInode uint64, tsNs int64) bool {
	d := i.dirStateOf(path)
	return d != nil && d.fileInode != 0 && d.fileInode != fileInode && tsNs != 0 && tsNs < d.numberNs
}

// DirectoryStoredAfter is directoryStoredAfter for a caller without the table lock.
func (i *InodeToPath) DirectoryStoredAfter(path util.FullPath, fileInode uint64, tsNs int64) bool {
	i.RLock()
	defer i.RUnlock()
	return i.directoryStoredAfter(path, fileInode, tsNs)
}

// RemoveAlias drops a name only while its inode keeps another one, returning
// the inode's primary path afterwards. A sole name stays for a delayed rename
// to move.
func (i *InodeToPath) RemoveAlias(path util.FullPath) (util.FullPath, bool) {
	i.Lock()
	defer i.Unlock()
	inode, found := i.path2inode[path]
	if !found {
		return "", false
	}
	return i.removeAlias(inode, path)
}

// RemoveAliasOf drops path only while it still names inode and the inode
// keeps another name. Ownership is checked under the same lock as removal.
func (i *InodeToPath) RemoveAliasOf(inode uint64, path util.FullPath) (util.FullPath, bool) {
	i.Lock()
	defer i.Unlock()
	if current, found := i.path2inode[path]; !found || current != inode {
		return "", false
	}
	return i.removeAlias(inode, path)
}

// removeAlias requires the table lock and a path that belongs to inode.
// Another client took the name.
func (i *InodeToPath) removeAlias(inode uint64, path util.FullPath) (util.FullPath, bool) {
	ie := i.inode2path[inode]
	if ie == nil {
		return "", false
	}
	survives := false
	for _, p := range ie.appendPaths(nil) {
		survives = survives || p != path
	}
	if !survives {
		return "", false
	}
	delete(i.path2inode, path)
	ie.removeOnePath(path)
	i.loseName(inode)
	return ie.path, true
}

func (i *InodeToPath) removePathFromInode2Path(inode uint64, path util.FullPath) {
	ie, found := i.inode2path[inode]
	if !found {
		return
	}
	if !ie.removeOnePath(path) {
		return
	}
}

// MovePath moves the inode at sourcePath to targetPath, reporting it and the
// inode it displaced there. fileInode, when not zero, is the inode number the
// moved file's creator stored, as this mount's own rename event reports it. A
// source that maps to, or retains, another inode holds another file, one the
// rename did not move, and stays: a delayed event about an earlier file of the
// name finds a later one there when a writer recreates the name, as one
// renaming tmp files into place does every few seconds. The table need not
// know fileInode any more: the kernel forgets the earlier file once the next
// rename displaces it, and the events a mount replays after a takeover come
// that late.
func (i *InodeToPath) MovePath(sourcePath, targetPath util.FullPath, fileInode uint64) (sourceInode, targetInode uint64) {
	i.Lock()
	defer i.Unlock()
	return i.movePath(sourcePath, targetPath, fileInode)
}

// MoveSeenPath is MovePath while sourcePath is inode's, or no inode's when inode
// is 0. Checked and moved under one lock: an inode that got the name since the
// caller looked has a later file, and stays.
func (i *InodeToPath) MoveSeenPath(inode uint64, sourcePath, targetPath util.FullPath) (targetInode uint64) {
	i.Lock()
	defer i.Unlock()
	if current, found := i.path2inode[sourcePath]; found && current != inode {
		return 0
	}
	_, targetInode = i.movePath(sourcePath, targetPath, inode)
	return targetInode
}

// MovePathOf moves sourcePath of inode to targetPath unless targetPath names
// another inode, checked under the same lock as the move. It reports whether
// targetPath is the inode's now.
func (i *InodeToPath) MovePathOf(inode uint64, sourcePath, targetPath util.FullPath) bool {
	i.Lock()
	defer i.Unlock()
	if held, taken := i.path2inode[targetPath]; taken && held != inode {
		return false
	}
	i.movePath(sourcePath, targetPath, inode)
	return i.path2inode[targetPath] == inode
}

// clockSlack is how far apart the clocks of a filer and a mount may be for the
// mount to tell a late event.
const clockSlack = time.Second

// MoveDirectory is MoveSeenPath for a directory another mount renamed at tsNs, one
// stored with the number fileInode. If another was seen at sourcePath since,
// that one stays, and moved is false. One seen long before tells nothing: the
// name can have changed hands without a lookup here. targetInode had the new
// name before, and lost it. renamedNs is the commit stamp of the entry at the new
// name, 0 from a filer that stamps none. If the filer stored another directory
// there after that, the renamed one has left the new name again: its inode stays
// where it is, for the event that tells how it left.
func (i *InodeToPath) MoveDirectory(inode uint64, sourcePath, targetPath util.FullPath, fileInode uint64, tsNs, renamedNs int64) (targetInode uint64, moved bool) {
	i.Lock()
	defer i.Unlock()
	if current, found := i.path2inode[sourcePath]; found && current != inode {
		return 0, false
	}
	if i.laterDirectoryAt(sourcePath, fileInode, tsNs) {
		return 0, false
	}
	removed, _ := i.removedNames.Peek(targetPath)
	wasRemoved := fileInode != 0 && removed.GetAttributes().GetInode() == fileInode
	if fileInode != 0 && i.directoryStoredAfter(targetPath, fileInode, renamedNs) {
		if at := cmp.Or(inode, i.forgottenInodes[sourcePath]); at != 0 {
			i.elsewhere.Add(eventName{targetPath, fileInode}, knownElsewhere{sourcePath, at})
		}
		if wasRemoved {
			i.removedNames.Add(sourcePath, removed)
			i.directoryFound(sourcePath, inode, fileInode)
		}
		return 0, true
	}
	if !i.joinSeenDirectory(sourcePath, targetPath, fileInode) {
		_, targetInode = i.movePath(sourcePath, targetPath, inode)
	}
	if d := i.dirStates[inode]; d != nil {
		d.storedNs = max(d.storedNs, renamedNs)
		if d.fileInode == fileInode {
			d.fileInodeNs, d.numberNs = max(d.fileInodeNs, tsNs), max(d.numberNs, renamedNs)
		}
	}
	// It can have been removed from the new name before it came to have that here.
	if wasRemoved {
		i.directoryFound(targetPath, inode, fileInode)
	}
	// Not one that went along with a directory above it: that has left its name.
	parent, _ := sourcePath.DirAndName()
	if _, found := i.path2inode[util.FullPath(parent)]; found && inode != 0 {
		i.dirMoves[i.dirMoved%maxDirMoves] = dirMove{sourcePath, targetPath, renamedNs, time.Now()}
		i.dirMoved++
	}
	return targetInode, true
}

// DirectoryNumber returns the number the directory inode is stored with, zero if
// that is not known.
func (i *InodeToPath) DirectoryNumber(inode uint64) uint64 {
	i.RLock()
	defer i.RUnlock()
	if d := i.dirStates[inode]; d != nil {
		return d.fileInode
	}
	return 0
}

// IsDirectoryOf reports whether inode was found to be the directory stored with the
// number fileInode.
func (i *InodeToPath) IsDirectoryOf(inode, fileInode uint64) bool {
	i.RLock()
	defer i.RUnlock()
	d := i.dirStates[inode]
	return d != nil && fileInode != 0 && d.fileInode == fileInode
}

// joinSeenDirectory applies the rename of a directory that was looked up by its
// new name before the event of the rename came here. The lookup gave it another
// inode, as the old name still had the directory's, and the kernel goes on with
// both: a program that finds the new name works in the later one, one that was
// in the directory before in the earlier one. The later one keeps the new name,
// and the earlier one goes by it. Not with -nfsExport, where an inode has to
// lead to its path after the kernel forgot it as well. Requires the table lock.
func (i *InodeToPath) joinSeenDirectory(sourcePath, targetPath util.FullPath, fileInode uint64) bool {
	earlier, later := i.path2inode[sourcePath], i.path2inode[targetPath]
	source, target := i.dirStates[earlier], i.dirStates[later]
	if source == nil || target == nil || fileInode == 0 || target.fileInode != fileInode || i.forgotten != nil {
		return false
	}
	if _, wasCached := i.wasCachedDirs[sourcePath]; wasCached {
		delete(i.wasCachedDirs, sourcePath)
		i.markWasCached(targetPath)
	}
	source.resetCacheState()
	i.dropMovedOver(sourcePath)
	target.heldAs = append(append(target.heldAs, earlier), source.heldAs...)
	source.heldAs = nil
	target.subdirCount += source.subdirCount
	if source.namesTaken.After(target.namesTaken) {
		target.namesTaken = source.namesTaken
	}
	for _, inode := range target.heldAs {
		d := i.dirStates[inode]
		d.sameAs, d.fileInode = later, fileInode
	}
	return true
}

// partFrom ends what joinSeenDirectory did for the inodes held for d, except
// those of the directory stored with the number fileInode: a lookup found that
// one at the name of d, and the others are not to lead to it. Requires the table
// lock.
func (i *InodeToPath) partFrom(d *dirState, fileInode uint64) {
	d.heldAs = slices.DeleteFunc(d.heldAs, func(inode uint64) bool {
		held := i.dirStates[inode]
		if held.fileInode == fileInode {
			return false
		}
		held.sameAs = 0
		return true
	})
}

// passOnName has another inode of the directory take path over from the one the
// kernel forgot, whose state was d. Requires the table lock.
func (i *InodeToPath) passOnName(forgotten uint64, d *dirState, path util.FullPath) {
	if holder := i.dirStates[d.sameAs]; holder != nil {
		holder.heldAs = slices.DeleteFunc(holder.heldAs, func(inode uint64) bool { return inode == forgotten })
	}
	if len(d.heldAs) == 0 {
		return
	}
	heir := d.heldAs[0]
	state := i.dirStates[heir]
	state.sameAs, state.heldAs = 0, d.heldAs[1:]
	state.subdirCount, state.namesTaken = d.subdirCount, d.namesTaken
	state.fileInodeNs, state.moves, state.storedNs, state.numberNs = d.fileInodeNs, d.moves, d.storedNs, d.numberNs
	for _, inode := range state.heldAs {
		i.dirStates[inode].sameAs = heir
	}
	if path != "" {
		i.path2inode[path] = heir
		i.inode2path[heir].path = path
		state.path = path
		i.dirPaths[path] = state
	}
}

// movePath requires the table lock.
func (i *InodeToPath) movePath(sourcePath, targetPath util.FullPath, fileInode uint64) (sourceInode, targetInode uint64) {
	sourceInode, sourceFound := i.path2inode[sourcePath]
	if sourceFound && fileInode != 0 && sourceInode != fileInode {
		return 0, 0
	}
	if !sourceFound && !i.moveForgotten(sourcePath, targetPath, fileInode) {
		// Nothing of ours to move: the source was never visited here, or a
		// redelivery already moved it. Whatever sits at the target is not ours
		// to take apart on the strength of an absent source, and deciding that
		// outside this lock would race a concurrent move to the same target.
		return 0, 0
	}
	targetInode = i.dropMovedOver(targetPath)
	if !sourceFound {
		return 0, targetInode
	}
	// The rebuild eligibility travels with the directory: the target keeps it
	// when the source earned it, and an overwritten target loses its own.
	_, sourceWasCached := i.wasCachedDirs[sourcePath]
	delete(i.wasCachedDirs, sourcePath)
	delete(i.wasCachedDirs, targetPath)
	if sourceWasCached {
		i.markWasCached(targetPath)
	}
	delete(i.path2inode, sourcePath)
	i.path2inode[targetPath] = sourceInode
	if entry, entryFound := i.inode2path[sourceInode]; entryFound {
		entry.replacePath(sourcePath, targetPath)
		if d := i.dirStates[sourceInode]; d != nil {
			i.dropDirPath(sourceInode)
			d.path = targetPath
			i.dirPaths[targetPath] = d
			d.moves = i.dirMoved
			d.resetCacheState()
		}
	} else {
		glog.Errorf("MovePath %s to %s: sourceInode %d not found", sourcePath, targetPath, sourceInode)
	}
	return
}

// MoveForgotten moves the retained path of fileInode, forgotten at sourcePath,
// to targetPath, as MovePath does for a source the table no longer maps. A
// name the table maps at sourcePath stays, whatever its number.
func (i *InodeToPath) MoveForgotten(sourcePath, targetPath util.FullPath, fileInode uint64) bool {
	i.Lock()
	defer i.Unlock()
	if _, live := i.path2inode[sourcePath]; live || fileInode == 0 || !i.moveForgotten(sourcePath, targetPath, fileInode) {
		return false
	}
	i.dropMovedOver(targetPath)
	return true
}

// pathBelow is the inode at a path, and the number its directory or forgotten
// file is stored with, 0 if the table cannot tell.
type pathBelow struct {
	inode, fileInode uint64
}

// Below returns the paths the table has below dir with their inodes, those of
// forgotten inodes too, and which of them are directories.
func (i *InodeToPath) Below(dir util.FullPath) (known map[util.FullPath]pathBelow, dirs []util.FullPath) {
	i.RLock()
	defer i.RUnlock()
	known = make(map[util.FullPath]pathBelow)
	for path, inode := range i.forgottenInodes {
		if path.IsUnder(dir) {
			known[path] = pathBelow{inode, inode}
		}
	}
	for path, inode := range i.path2inode {
		if path.IsUnder(dir) {
			known[path] = pathBelow{inode: inode}
		}
	}
	for path, d := range i.dirPaths {
		if path.IsUnder(dir) {
			dirs = append(dirs, path)
			if at, found := known[path]; found {
				known[path] = pathBelow{at.inode, d.fileInode}
			}
		}
	}
	return known, dirs
}

// NoteElsewhere notes that an event may name the file stored with the number
// fileInode at name, while the table has its inode at path.
func (i *InodeToPath) NoteElsewhere(name, path util.FullPath, inode, fileInode uint64) {
	i.elsewhere.Add(eventName{name, fileInode}, knownElsewhere{path, inode})
}

// TakeElsewhere returns the path the table has for the file fileInode that an
// event took from name, if NoteElsewhere noted one and it is still there.
func (i *InodeToPath) TakeElsewhere(name util.FullPath, fileInode uint64) (util.FullPath, bool) {
	at, noted := i.elsewhere.Peek(eventName{name, fileInode})
	if !noted {
		return "", false
	}
	i.elsewhere.Remove(eventName{name, fileInode})
	i.RLock()
	defer i.RUnlock()
	inode, found := i.path2inode[at.path]
	if !found {
		inode, found = i.forgottenInodes[at.path]
	}
	return at.path, found && inode == at.inode
}

// dropMovedOver drops the name a rename moved over, or the one a directory had
// before, returning its inode, 0 if the table did not map it. Requires the table
// lock.
func (i *InodeToPath) dropMovedOver(targetPath util.FullPath) uint64 {
	targetInode, targetFound := i.path2inode[targetPath]
	if !targetFound {
		return 0
	}
	i.removePathFromInode2Path(targetInode, targetPath)
	delete(i.path2inode, targetPath)
	i.dropDirPath(targetInode)
	return targetInode
}

// Forget drops nlookup references. onRelease, if given, runs at the moment the
// inode is released and while the table is still locked: state keyed by the
// inode number has to be dropped there, because the number is derived from the
// path and a lookup arriving after the unlock would be handed the same one.
func (i *InodeToPath) Forget(inode, nlookup uint64, onRelease func(inode uint64), onForgetDir func(dir util.FullPath)) {
	var dirPaths []util.FullPath
	callOnForgetDir := false

	i.Lock()
	path, found := i.inode2path[inode]
	if found {
		if nlookup > path.nlookup {
			glog.Errorf("kernel forget over-decrement: inode %d path %v current %d forget %d", inode, path.path, path.nlookup, nlookup)
			path.nlookup = 0
		} else {
			path.nlookup -= nlookup
		}
		glog.V(4).Infof("kernel forget: inode %d path %v nlookup %d", inode, path.path, path.nlookup)
		if path.nlookup == 0 {
			if onRelease != nil {
				onRelease(inode)
			}
			if i.forgotten != nil {
				i.forgotten.Add(inode, path.path)
				i.forgottenInodes[path.path] = inode
			}
			if _, isDir := i.dirStates[inode]; isDir && onForgetDir != nil {
				dirPaths = path.appendPaths(nil)
				callOnForgetDir = true
			}
			delete(i.path2inode, path.path)
			if path.extraPaths != nil {
				for _, p := range *path.extraPaths {
					delete(i.path2inode, p)
				}
			}
			delete(i.inode2path, inode)
			i.dropDirPath(inode)
			if d := i.dirStates[inode]; d != nil {
				delete(i.dirStates, inode)
				i.passOnName(inode, d, path.path)
			}
			delete(i.lostNames, inode)
			delete(i.fileInodes, inode)
		} else {
			glog.V(4).Infof("kernel forget but nlookup not zero: inode %d path %v nlookup %d", inode, path.path, path.nlookup)
		}
	} else {
		glog.Warningf("kernel forget but inode not found: inode %d", inode)
	}
	i.Unlock()

	if callOnForgetDir {
		for _, p := range dirPaths {
			onForgetDir(p)
		}
	}
}
