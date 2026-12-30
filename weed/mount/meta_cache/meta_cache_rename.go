package meta_cache

import (
	"cmp"
	"context"
	"iter"
	"slices"
	"strings"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/hashicorp/golang-lru/v2/simplelru"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// HoldEventsOfRename is called before this mount renames a directory to newPath.
// What other clients do at that name and below it they do after the rename, but
// their events can come before the mount has applied the rename's responses, and
// would not find the directory here yet. They wait for the returned function, to
// be called once the responses are applied.
func (mc *MetaCache) HoldEventsOfRename(newPath util.FullPath) (release func()) {
	mc.renameHoldsMu.Lock()
	mc.renameHolds = append(mc.renameHolds, newPath)
	mc.renameHoldsMu.Unlock()
	return func() {
		// On the apply loop, so that a later event does not overtake them.
		if err := mc.enqueueAndWait(context.Background(), metadataApplyRequest{kind: metadataReleaseRename, renamedTo: newPath}); err != nil {
			glog.V(1).Infof("events held for the rename to %s: %v", newPath, err)
		}
	}
}

// HoldsRenameEvents reports whether a directory rename here has not ended yet:
// the events it holds count as taken, so a position past them is not one to
// resume from.
func (mc *MetaCache) HoldsRenameEvents() bool {
	mc.renameHoldsMu.Lock()
	defer mc.renameHoldsMu.Unlock()
	return len(mc.renameHolds) > 0
}

// holdForRename keeps another client's event for the end of a rename in flight
// whose new name it is about, and reports whether it did. An event about a name
// that a kept one has elsewhere, the other end of a move, waits behind it.
func (mc *MetaCache) holdForRename(req metadataApplyRequest) bool {
	if !req.options.InvalidateEntries {
		return false // this mount's own
	}
	mc.renameHoldsMu.Lock()
	defer mc.renameHoldsMu.Unlock()
	if len(mc.renameHolds) == 0 {
		return false
	}
	names := eventNames(req.resp)
	elsewhere := slices.DeleteFunc(slices.Clone(names), func(name util.FullPath) bool {
		return slices.ContainsFunc(mc.renameHolds, func(newPath util.FullPath) bool { return name == newPath || name.IsUnder(newPath) })
	})
	if len(elsewhere) == len(names) && !slices.ContainsFunc(names, mc.behindHeld) {
		return false
	}
	mc.heldEvents = append(mc.heldEvents, req)
	if mc.heldNames == nil {
		mc.heldNames = make(map[util.FullPath]bool)
	}
	for _, name := range elsewhere {
		mc.heldNames[name] = true
		for dir := range dirsAbove(name) {
			if _, found := mc.heldNames[dir]; !found {
				mc.heldNames[dir] = false
			}
		}
	}
	return true
}

// behindHeld reports whether a kept event is about name elsewhere, about what
// is below it, or about a directory above it.
func (mc *MetaCache) behindHeld(name util.FullPath) bool {
	if _, found := mc.heldNames[name]; found {
		return true
	}
	for dir := range dirsAbove(name) {
		if mc.heldNames[dir] {
			return true
		}
	}
	return false
}

func (mc *MetaCache) releaseRenameNow(newPath util.FullPath) {
	mc.renameHoldsMu.Lock()
	if i := slices.Index(mc.renameHolds, newPath); i >= 0 {
		mc.renameHolds = slices.Delete(mc.renameHolds, i, i+1)
	}
	held := mc.heldEvents
	mc.heldEvents, mc.heldNames = nil, nil
	mc.renameHoldsMu.Unlock()
	for _, event := range held {
		if mc.holdForRename(event) { // for another rename in flight
			continue
		}
		if err := mc.applyMetadataResponseNow(event.ctx, event.resp, event.options); err != nil {
			glog.Warningf("apply an event held for the rename to %s: %v", newPath, err)
		}
	}
}

// eventNames are the names resp is about: two for a move.
func eventNames(resp *filer_pb.SubscribeMetadataResponse) (names []util.FullPath) {
	event := resp.GetEventNotification()
	if entry := event.GetOldEntry(); entry != nil {
		names = append(names, util.NewFullPath(resp.GetDirectory(), entry.Name))
	}
	if entry := event.GetNewEntry(); entry != nil {
		names = append(names, util.NewFullPath(cmp.Or(event.GetNewParentPath(), resp.GetDirectory()), entry.Name))
	}
	return names
}

// dirsAbove goes from the directory name is in up to the one below the root.
func dirsAbove(name util.FullPath) iter.Seq[util.FullPath] {
	return func(yield func(util.FullPath) bool) {
		for i := strings.LastIndexByte(string(name), '/'); i > 0; i = strings.LastIndexByte(string(name[:i]), '/') {
			if !yield(name[:i]) {
				return
			}
		}
	}
}

// renameHalves joins the two events in which a filer before 4.18 tells of a
// rename, a create at the new name and then a delete of the old one. Alone, the
// delete reads as an unlink: what a program goes on writing to the file it has
// open would be dropped. It has, by inode number, where the events put a file or
// a directory, the last recentEventDedupWindow of them. For the apply loop only.
type renameHalves struct {
	*simplelru.LRU[uint64, putAt]
	// names has, by name, the file the events put there last.
	names *simplelru.LRU[util.FullPath, heldBy]
	// movedDirs has the stamp of the rename that moved each directory away.
	movedDirs *simplelru.LRU[util.FullPath, int64]
	// renamedDirs has, by number, where the last rename put each directory. Others
	// than the apply loop read it (see RenamedDir).
	renamedDirs *lru.Cache[uint64, putAt]
}

// putAt is where an event put a file, at the event's commit stamp.
type putAt struct {
	path util.FullPath
	tsNs int64
}

// heldBy is the number of the file an event put at a name, zero if the events
// cannot tell, at the event's commit stamp.
type heldBy struct {
	inode uint64
	tsNs  int64
}

func newRenameHalves() renameHalves {
	put, _ := simplelru.NewLRU[uint64, putAt](recentEventDedupWindow, nil)
	names, _ := simplelru.NewLRU[util.FullPath, heldBy](recentEventDedupWindow, nil)
	dirs, _ := simplelru.NewLRU[util.FullPath, int64](recentEventDedupWindow, nil)
	renamed, _ := lru.New[uint64, putAt](recentEventDedupWindow)
	return renameHalves{put, names, dirs, renamed}
}

// notePut notes which file an event put at name, by number: none for one told
// by a link id, nor once an older event of another client puts another file
// there than the one noted, as filers stamp by their own clocks. What this
// mount did comes after what it has heard of.
func (r renameHalves) notePut(name util.FullPath, entry *filer_pb.Entry, tsNs int64, own bool) {
	inode := entry.GetAttributes().GetInode()
	if len(entry.HardLinkId) > 0 {
		inode = 0
	}
	last, found := r.names.Peek(name)
	if found && !own && tsNs != 0 && last.tsNs > tsNs {
		if last.inode != inode {
			r.names.Add(name, heldBy{0, last.tsNs})
		}
		return
	}
	r.names.Add(name, heldBy{inode, max(tsNs, last.tsNs)})
}

// holds reports whether the file was the last the events put at name.
func (r renameHalves) holds(name util.FullPath, inode uint64) bool {
	last, found := r.names.Peek(name)
	return found && last.inode == inode
}

// movedTo takes the next event, own if this mount made the change, and returns
// where the entry it deletes has been moved, or nothing if it is any other event.
// An unlink has the filer delete the chunks, a rename does not. The names of a
// hard-linked file go by its link id.
func (r renameHalves) movedTo(resp *filer_pb.SubscribeMetadataResponse, own bool) util.FullPath {
	event := resp.GetEventNotification()
	old := event.GetOldEntry()
	entry := cmp.Or(event.GetNewEntry(), old)
	inode := entry.GetAttributes().GetInode()
	// the subscription delivers a late event at a position past its commit
	tsNs := cmp.Or(resp.MutationTsNs, resp.TsNs)
	from := util.NewFullPath(resp.GetDirectory(), old.GetName())
	to := util.NewFullPath(cmp.Or(event.NewParentPath, resp.GetDirectory()), entry.GetName())
	// what this mount stores in place puts no file at the name, and its answer
	// may come after events of others; a link it makes there still tells none
	if event.NewEntry != nil && !(own && old != nil && from == to && len(entry.HardLinkId) == 0) {
		r.notePut(to, entry, tsNs, own)
	}
	if inode == 0 || len(entry.HardLinkId) > 0 {
		return ""
	}
	if event.NewEntry != nil {
		if displaced := old.GetAttributes().GetInode(); displaced != inode {
			if last, found := r.Peek(displaced); found && last.path == from {
				r.Remove(displaced) // another file has taken its name
			}
		}
		// Between the two events, a writer that has not heard yet stores the file
		// at the old name, this mount too. That does not put it back there.
		if old != nil && from != to || !own && old.GetAttributes().GetInode() != inode {
			// A create the subscription brings late does not undo a later rename.
			// Filers stamp by their own clocks: a rename from where the file was
			// put comes after, whatever its stamp.
			last, found := r.Peek(inode)
			later := !found || last.tsNs <= tsNs || old != nil && last.path == from
			if tsNs == 0 || later && !r.movedAfter(to, tsNs) {
				r.Add(inode, putAt{to, tsNs})
			} else if last.path == from {
				r.Remove(inode) // it has left there, for a directory that is gone since
			}
		}
		if old != nil && from != to && entry.IsDirectory {
			r.renamedDir(inode, from, to, tsNs)
		}
		return ""
	}
	switch last, _ := r.Peek(inode); {
	case last.path == from:
		r.Remove(inode)
	case !own && !event.DeleteChunks && r.holds(last.path, inode):
		if entry.IsDirectory {
			r.renamedDir(inode, from, last.path, tsNs)
		}
		return last.path // unless another file has had the name since
	}
	return ""
}

// renamedDir notes that a rename at tsNs has moved the directory inode. An older one
// that the subscription brings late does not undo a later one; see movedTo.
func (r renameHalves) renamedDir(inode uint64, from, to util.FullPath, tsNs int64) {
	r.movedAway(from, tsNs)
	if last, found := r.renamedDirs.Peek(inode); !found || tsNs == 0 || last.tsNs <= tsNs || last.path == from {
		r.renamedDirs.Add(inode, putAt{to, tsNs})
	}
}

// movedAway notes that a rename at tsNs has moved the directory dir away, with
// all that is below it.
func (r renameHalves) movedAway(dir util.FullPath, tsNs int64) {
	r.forgetBelow(dir, tsNs)
	if movedTsNs, _ := r.movedDirs.Peek(dir); tsNs > movedTsNs {
		r.movedDirs.Add(dir, tsNs)
	}
}

// movedAfter reports whether a directory above name was renamed away after
// tsNs: what an event of then put there has gone along.
func (r renameHalves) movedAfter(name util.FullPath, tsNs int64) bool {
	for dir := range dirsAbove(name) {
		if movedTsNs, found := r.movedDirs.Peek(dir); found && movedTsNs > tsNs {
			return true
		}
	}
	return false
}

// forgetBelow drops where events up to tsNs put what is below dir, as a rename
// told in one event has moved it all.
func (r renameHalves) forgetBelow(dir util.FullPath, tsNs int64) {
	for _, inode := range r.Keys() {
		if last, _ := r.Peek(inode); last.tsNs <= tsNs && last.path.IsUnder(dir) {
			r.Remove(inode)
		}
	}
}

// RenamedDir returns the path that the last rename of the directory stored with the
// number inode gave it, if that is not long ago. It is known here as soon as the
// event is, whose invalidation can have to wait for the kernel.
func (mc *MetaCache) RenamedDir(inode uint64) (path util.FullPath, found bool) {
	last, found := mc.renameHalves.renamedDirs.Get(inode)
	return last.path, found
}
