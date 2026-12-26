package mount

import (
	"hash/maphash"
	"sync/atomic"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// fileEvents tells an open whether an event about the file came while it read
// the file's entry. There was no handle for the event to go to, and the one
// the open makes would stay on what it read, however long it is open.
type fileEvents struct {
	count atomic.Int64
	// last has the count at the last event, for all files that share a slot.
	last [8192]atomic.Int64
}

func (e *fileEvents) slot(file string) *atomic.Int64 {
	return &e.last[maphash.String(lookupAnswerSeed, file)%uint64(len(e.last))]
}

// note goes before the event looks for a handle, and the count moves on only
// once it has, by calling what note returns: an open that read the count before
// then finds the note, or the event finds the handle. Events come one at a
// time. It has the link id as well as the names: the open may go by another
// name of the file.
func (e *fileEvents) note(event meta_cache.EntryInvalidation) (looked func()) {
	at := e.count.Load() + 1
	for _, file := range [...]string{string(event.Path), string(event.RenamedTo), string(event.HardLinkId), string(event.LiveHardLinkId)} {
		if file != "" {
			e.slot(file).Store(at)
		}
	}
	return func() { e.count.Store(at) }
}

// since reports whether an event about the file came after the count was read.
func (e *fileEvents) since(count int64, path util.FullPath, hardLinkId []byte) bool {
	return e.slot(string(path)).Load() > count || len(hardLinkId) > 0 && e.slot(string(hardLinkId)).Load() > count
}
