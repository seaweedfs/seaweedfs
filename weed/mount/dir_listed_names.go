package mount

import (
	"container/list"
	"strings"
	"sync"
)

// listedNamesLimit is how many names listedNames keeps, over all directories.
const listedNamesLimit = 1 << 20

// listedNames remembers the name each readdir offset of a directory was last
// sent with.
//
// An offset counts the entries of the listing it was sent in, and the kernel
// keeps it longer than the handle that sent it. With FOPEN_CACHE_DIR a later
// open reads the cached listing without asking the mount, and when that cache
// is dropped halfway through, because the directory changed or memory ran
// short, the kernel asks the new handle to carry on from the cached offset. A
// seekdir likewise goes back before the entries a handle still holds. Counting
// that many entries into the directory as it is now comes out one name early
// for every name added before that point since the listing was sent, and one
// late for every name removed: names nobody touched are listed twice, or not
// at all. The name the offset was sent with tells where the listing stood,
// whatever changed around it.
//
// Past listedNamesLimit the directories listed longest ago are dropped; a
// listing resuming in one of those counts entries, as it does for an offset
// this mount never sent.
type listedNames struct {
	sync.Mutex
	dirs   map[uint64]*list.Element // of *listedDir, by directory inode
	recent list.List                // most recently listed first
	total  int
}

type listedDir struct {
	inode uint64
	// names[i] was sent with offset directoryStreamBaseOffset+1+i, and is
	// empty when not known.
	names []string
}

// record notes that names were sent in this order, the first with firstOffset.
func (l *listedNames) record(inode, firstOffset uint64, names []string) {
	if len(names) == 0 || firstOffset <= directoryStreamBaseOffset {
		return
	}
	first := firstOffset - directoryStreamBaseOffset - 1
	if first >= listedNamesLimit {
		return
	}
	if room := listedNamesLimit - int(first); len(names) > room {
		names = names[:room]
	}

	l.Lock()
	defer l.Unlock()
	elem := l.dirs[inode]
	if elem == nil {
		if l.dirs == nil {
			l.dirs = make(map[uint64]*list.Element)
		}
		elem = l.recent.PushFront(&listedDir{inode: inode})
		l.dirs[inode] = elem
	} else {
		l.recent.MoveToFront(elem)
	}
	d := elem.Value.(*listedDir)
	if grow := int(first) + len(names) - len(d.names); grow > 0 {
		d.names = append(d.names, make([]string, grow)...)
		l.total += grow
	}
	// A name is cut from its entry's full path: keep the name alone.
	for i, name := range names {
		if at := int(first) + i; d.names[at] != name {
			d.names[at] = strings.Clone(name)
		}
	}
	// One directory never holds more than the limit, so this stops short of
	// the directory just recorded.
	for l.total > listedNamesLimit {
		l.dropLocked(l.recent.Back())
	}
}

// sentWith returns the name offset was sent with: the name a listing resuming
// at offset carries on after.
func (l *listedNames) sentWith(inode, offset uint64) (name string, found bool) {
	if offset <= directoryStreamBaseOffset {
		return "", false
	}
	l.Lock()
	defer l.Unlock()
	elem := l.dirs[inode]
	if elem == nil {
		return "", false
	}
	names := elem.Value.(*listedDir).names
	i := offset - directoryStreamBaseOffset - 1
	if i >= uint64(len(names)) || names[i] == "" {
		return "", false
	}
	return names[i], true
}

// forget drops what is kept for a directory the kernel no longer holds.
func (l *listedNames) forget(inode uint64) {
	l.Lock()
	defer l.Unlock()
	if elem := l.dirs[inode]; elem != nil {
		l.dropLocked(elem)
	}
}

func (l *listedNames) dropLocked(elem *list.Element) {
	d := l.recent.Remove(elem).(*listedDir)
	delete(l.dirs, d.inode)
	l.total -= len(d.names)
}
