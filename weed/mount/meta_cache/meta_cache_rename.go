package meta_cache

import (
	"context"
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// renameHold is a directory rename this mount has in flight, with the events
// that wait for its end.
type renameHold struct {
	newPath util.FullPath
	events  []metadataApplyRequest
}

// HoldEventsOfRename is called before this mount renames a directory to newPath.
// What other clients do at that name and below it they do after the rename, but
// their events can come before the mount has applied the rename's responses, and
// would not find the directory here yet. They wait for the returned function, to
// be called once the responses are applied.
func (mc *MetaCache) HoldEventsOfRename(newPath util.FullPath) (release func()) {
	hold := &renameHold{newPath: newPath}
	mc.renameHoldsMu.Lock()
	mc.renameHolds = append(mc.renameHolds, hold)
	mc.renameHoldsMu.Unlock()
	return func() {
		// On the apply loop, so that a later event does not overtake them.
		if err := mc.enqueueAndWait(context.Background(), metadataApplyRequest{kind: metadataReleaseRename, rename: hold}); err != nil {
			glog.V(1).Infof("events held for the rename to %s: %v", newPath, err)
		}
	}
}

// holdForRename keeps another client's event for the end of a rename in flight
// whose new name it is about, with the events held behind it, and reports
// whether it did.
func (mc *MetaCache) holdForRename(req metadataApplyRequest, behind ...metadataApplyRequest) bool {
	if !req.options.InvalidateEntries {
		return false // this mount's own
	}
	mc.renameHoldsMu.Lock()
	defer mc.renameHoldsMu.Unlock()
	for _, hold := range mc.renameHolds {
		if hold.concerns(req.resp) {
			hold.events = append(append(hold.events, req), behind...)
			return true
		}
	}
	return false
}

func (hold *renameHold) concerns(resp *filer_pb.SubscribeMetadataResponse) bool {
	covers := func(dir string, entry *filer_pb.Entry) bool {
		if entry == nil {
			return false
		}
		path := util.NewFullPath(dir, entry.Name)
		return path == hold.newPath || path.IsUnder(hold.newPath)
	}
	event := resp.GetEventNotification()
	newDir := event.GetNewParentPath()
	if newDir == "" {
		newDir = resp.GetDirectory()
	}
	return covers(resp.GetDirectory(), event.GetOldEntry()) || covers(newDir, event.GetNewEntry())
}

func (mc *MetaCache) releaseRenameNow(hold *renameHold) {
	mc.renameHoldsMu.Lock()
	mc.renameHolds = slices.DeleteFunc(mc.renameHolds, func(other *renameHold) bool { return other == hold })
	mc.renameHoldsMu.Unlock()
	for i, event := range hold.events {
		if mc.holdForRename(event, hold.events[i+1:]...) { // for another rename in flight
			return
		}
		if err := mc.applyMetadataResponseNow(event.ctx, event.resp, event.options); err != nil {
			glog.Warningf("apply an event held for the rename to %s: %v", hold.newPath, err)
		}
	}
}
