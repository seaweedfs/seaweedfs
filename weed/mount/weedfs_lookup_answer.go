package mount

import (
	"hash/maphash"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// The kernel looks a name up and opens the inode right after: in a directory
// that is not cached, both would ask the filer for the same entry.
// lookupAnswers keeps what the filer answered to a lookup for the open that
// follows it. An answer serves one read-only open, within lookupAnswerLife,
// and only in a directory where nothing changed for lookupAnswerQuiet: files
// of a data set, and not files someone works on.
type lookupAnswers struct {
	answers [256]atomic.Pointer[lookupAnswer] // by inode
	// changes has the time of the last change in a directory that this mount
	// made or heard of, for all directories that share a slot. A mount that has
	// just started heard of none yet: the zero time is its start.
	changes [8192]atomic.Int64
}

type lookupAnswer struct {
	path    util.FullPath
	inode   uint64
	entry   *filer.Entry
	version entryVersion
	at      int64
}

// lookupAnswerLife is well over the time an open takes to follow its lookup.
// A stat looks the name up as well: an open that soon after it may have the
// file the stat saw, where another client has closed a newer one since.
const lookupAnswerLife = 2 * time.Millisecond

const lookupAnswerQuiet = time.Minute

// These bound the memory of the answers no open came for.
const (
	lookupAnswerMaxChunks  = 100
	lookupAnswerMaxContent = 16 << 10
)

var (
	lookupAnswerSeed  = maphash.MakeSeed()
	lookupAnswerStart = time.Now()
)

func lookupAnswerNow() int64 {
	return int64(time.Since(lookupAnswerStart))
}

// changedIn is the slot of path's directory.
func (a *lookupAnswers) changedIn(path util.FullPath) *atomic.Int64 {
	dir, _ := path.DirAndName()
	return &a.changes[maphash.String(lookupAnswerSeed, dir)%uint64(len(a.changes))]
}

// change goes around a request that changes the entry at path.
func (a *lookupAnswers) change(path util.FullPath) (done func()) {
	a.changed(path)
	return func() { a.changed(path) }
}

func (a *lookupAnswers) changed(path util.FullPath) {
	a.changedIn(path).Store(lookupAnswerNow())
}

func (a *lookupAnswers) slot(inode uint64) *atomic.Pointer[lookupAnswer] {
	return &a.answers[inode%uint64(len(a.answers))]
}

// keep has a filer's answer to a lookup serve the open that follows it.
func (a *lookupAnswers) keep(answer *lookupAnswer) {
	answer.at = lookupAnswerNow()
	if len(answer.entry.GetChunks()) > lookupAnswerMaxChunks || inlineBytes(answer.entry) > lookupAnswerMaxContent {
		return
	}
	// A hard-linked file changes in the directories of its other names as well.
	if !a.quiet(answer) || len(answer.entry.HardLinkId) > 0 {
		return
	}
	a.slot(answer.inode).Store(answer)
}

// inlineBytes counts the content and the extended attributes an entry holds.
func inlineBytes(entry *filer.Entry) int {
	n := len(entry.Content)
	for k, v := range entry.Extended {
		n += len(k) + len(v)
	}
	return n
}

// take returns the answer to the lookup that an open of inode, at path,
// follows, or nil.
func (a *lookupAnswers) take(path util.FullPath, inode uint64) *lookupAnswer {
	slot := a.slot(inode)
	answer := slot.Load()
	if answer == nil || answer.inode != inode || !slot.CompareAndSwap(answer, nil) {
		return nil
	}
	if answer.path != path || !a.serves(answer) {
		return nil
	}
	return answer
}

// serves reports whether the answer may still be what an open has of the file.
func (a *lookupAnswers) serves(answer *lookupAnswer) bool {
	return lookupAnswerNow()-answer.at <= int64(lookupAnswerLife) && a.quiet(answer)
}

// quiet reports whether nothing changed in the directory for lookupAnswerQuiet
// before the answer came, which is longer than a filer has to answer, nor since.
func (a *lookupAnswers) quiet(answer *lookupAnswer) bool {
	return answer.at-a.changedIn(answer.path).Load() > int64(lookupAnswerQuiet)
}
