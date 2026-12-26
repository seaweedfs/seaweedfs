package mount

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// dirTimesDelay is how long the new times of a directory whose entries changed
// wait before they are saved to the filer. The changes made in that while
// cost one save of the directory.
const dirTimesDelay = time.Second

// dirTimesMaxPending bounds the directories waiting for their times to be
// saved. A change to a directory beyond it saves the times itself, as every
// change did before.
const dirTimesMaxPending = 8192

// dirTimesMaxSaves bounds the saves that touchNow leaves in progress. Its
// callers go on meanwhile: with a slow filer, every directory that they make a
// file in would add one. A change beyond it saves the times itself as well.
const dirTimesMaxSaves = 128

// dirTimesSavers is how many directories a batch saves at once.
const dirTimesSavers = 8

// dirTimes saves to the filer, in the background, the mtime and ctime of the
// directories this mount created or removed entries in. The operation that
// changed a directory does not wait for the save, so it does not hold the
// kernel's lock on the directory for a filer round trip either, and the changes
// a directory has while it waits cost one save, with the latest time: on a
// filer store where the writers in a directory share its entry, every save is a
// write that conflicts with theirs. Until its save ends, the mount shows a
// directory's new times from here (latest); other mounts see them once the save
// lands.
//
// A timer saves the waiting directories dirTimesDelay after the first of them
// changed, one batch at a time: the changes made while a batch is saved wait
// for the next one. saveNow saves them at once, alongside. A change recorded by
// touchNow does not wait for the timer.
//
// Directories are known by inode, so one renamed before its save is saved under
// its new name. The name of its latest change serves one the kernel forgot.
type dirTimes struct {
	save  func(inode uint64, path util.FullPath, t time.Time)
	delay time.Duration

	mu sync.Mutex
	// pending holds the latest change of each directory waiting for its save
	pending map[uint64]dirChange
	// saving holds the latest time of each directory being saved
	saving map[uint64]time.Time
	// saves counts the saves in progress; idle is closed when it drops to 0
	saves int
	idle  chan struct{}
	// scheduled is set while a timer will save the pending directories, and
	// while it saves them
	scheduled bool
	// stopped is set once the mount is going away
	stopped bool
}

// dirChange is the latest change of a directory: the name it was made under,
// and its time.
type dirChange struct {
	path util.FullPath
	t    time.Time
	// saved is closed once the save of the change has ended. nil when no
	// touchNow waits for it.
	saved chan struct{}
}

func newDirTimes(save func(inode uint64, path util.FullPath, t time.Time), delay time.Duration) *dirTimes {
	return &dirTimes{
		save:    save,
		delay:   delay,
		pending: make(map[uint64]dirChange),
		saving:  make(map[uint64]time.Time),
	}
}

// touch records that an entry of the directory inode, at path, was created or
// removed at t. It reports false, recording nothing, when dirTimesMaxPending
// directories wait already, or after stop: the caller then saves the times
// itself.
func (d *dirTimes) touch(inode uint64, path util.FullPath, t time.Time) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.record(inode, path, t) {
		return false
	}
	if !d.scheduled {
		d.scheduled = true
		time.AfterFunc(d.delay, d.saveScheduled)
	}
	return true
}

// touchNow is touch without the delay, for a caller that waits for the save:
// the channel it returns is closed once the save has ended, and is nil where
// touch returns false, or with dirTimesMaxSaves in progress. A directory is
// saved once at a time. The changes it has during a save share the next one.
func (d *dirTimes) touchNow(inode uint64, path util.FullPath, t time.Time) <-chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.saves >= dirTimesMaxSaves || !d.record(inode, path, t) {
		return nil
	}
	change := d.pending[inode]
	if change.saved == nil {
		change.saved = make(chan struct{})
		d.pending[inode] = change
	}
	d.saveAwaited(inode)
	return change.saved
}

// record adds a change to the ones waiting, for touch. d.mu is held.
func (d *dirTimes) record(inode uint64, path util.FullPath, t time.Time) bool {
	change, found := d.pending[inode]
	if d.stopped || !found && len(d.pending) >= dirTimesMaxPending {
		return false
	}
	if !found || t.After(change.t) {
		change.path, change.t = path, t
		d.pending[inode] = change
	}
	return true
}

// saveAwaited starts the save of the directory inode if a touchNow waits for
// it, unless one is in progress: saved starts the next then. d.mu is held.
func (d *dirTimes) saveAwaited(inode uint64) {
	change, found := d.pending[inode]
	if _, saving := d.saving[inode]; saving || !found || change.saved == nil {
		return
	}
	delete(d.pending, inode)
	batch := map[uint64]dirChange{inode: change}
	d.begin(batch)
	go d.saveBatch(batch)
}

// latest is the time of the latest change of the directory inode whose save
// has not ended.
func (d *dirTimes) latest(inode uint64) (time.Time, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	change, pending := d.pending[inode]
	t, saving := d.saving[inode]
	if pending && (!saving || change.t.After(t)) {
		return change.t, true
	}
	return t, saving
}

// saveScheduled saves the directories waiting when its timer fires, and sets
// the next timer when more changed meanwhile.
func (d *dirTimes) saveScheduled() {
	d.saveBatch(d.take())

	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.pending) > 0 {
		time.AfterFunc(d.delay, d.saveScheduled)
	} else {
		d.scheduled = false
	}
}

// saveNow saves the waiting directories at once, and returns once no save is
// in progress, or with ctx's error when ctx is done first. The saves go on
// regardless, and count as unsaved until they end.
func (d *dirTimes) saveNow(ctx context.Context) error {
	if batch := d.take(); len(batch) > 0 {
		go d.saveBatch(batch)
	}
	for {
		d.mu.Lock()
		idle := d.idle
		d.mu.Unlock()
		if idle == nil {
			return nil
		}
		select {
		case <-idle:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// drop forgets the change waiting for the save of the directory inode, which
// was removed: the inode may be given to a directory made at its name.
func (d *dirTimes) drop(inode uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if change := d.pending[inode]; change.saved != nil {
		close(change.saved)
	}
	delete(d.pending, inode)
}

// moved follows the rename of the directory at oldPath, and of the directories
// below it, in the names kept for the changes waiting: one the kernel forgets
// before its save is saved under the name it has now.
func (d *dirTimes) moved(oldPath, newPath util.FullPath) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for inode, change := range d.pending {
		if rest, found := strings.CutPrefix(string(change.path), string(oldPath)); found && (rest == "" || rest[0] == '/') {
			change.path = util.FullPath(string(newPath) + rest)
			d.pending[inode] = change
		}
	}
}

// stop leaves the changes made from now on to their callers to save, before
// the mount goes away: a last saveNow then leaves nothing behind.
func (d *dirTimes) stop() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.stopped = true
}

// unsaved is how many directories wait for their save or are being saved.
func (d *dirTimes) unsaved() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.pending) + d.saves
}

// take moves the waiting directories to the ones being saved.
func (d *dirTimes) take() map[uint64]dirChange {
	d.mu.Lock()
	defer d.mu.Unlock()
	batch := d.pending
	if len(batch) == 0 {
		return nil
	}
	d.pending = make(map[uint64]dirChange)
	d.begin(batch)
	return batch
}

// begin counts the changes of batch as being saved. d.mu is held.
func (d *dirTimes) begin(batch map[uint64]dirChange) {
	if d.saves == 0 {
		d.idle = make(chan struct{})
	}
	d.saves += len(batch)
	for inode, change := range batch {
		if t, found := d.saving[inode]; !found || change.t.After(t) {
			d.saving[inode] = change.t
		}
	}
}

func (d *dirTimes) saveBatch(batch map[uint64]dirChange) {
	var wg sync.WaitGroup
	savers := make(chan struct{}, dirTimesSavers)
	for inode, change := range batch {
		savers <- struct{}{}
		wg.Go(func() {
			defer func() { <-savers }()
			d.save(inode, change.path, change.t)
			d.saved(inode, change)
		})
	}
	wg.Wait()
}

// saved ends the save of the change of the directory inode.
func (d *dirTimes) saved(inode uint64, change dirChange) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if latest, found := d.saving[inode]; found && !latest.After(change.t) {
		delete(d.saving, inode)
	}
	if change.saved != nil {
		close(change.saved)
	}
	d.saveAwaited(inode)
	d.saves--
	if d.saves == 0 {
		close(d.idle)
		d.idle = nil
	}
}
