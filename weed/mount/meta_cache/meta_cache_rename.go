package meta_cache

import (
	"cmp"
	"context"
	"iter"
	"slices"
	"strings"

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
