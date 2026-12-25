package meta_cache

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestRenameHoldConcerns(t *testing.T) {
	hold := &renameHold{newPath: "/dir/new"}
	entry := func(name string) *filer_pb.Entry { return &filer_pb.Entry{Name: name} }
	for _, c := range []struct {
		name  string
		dir   string
		event *filer_pb.EventNotification
		want  bool
	}{
		{"a file made below", "/dir/new/sub", &filer_pb.EventNotification{NewEntry: entry("file"), NewParentPath: "/dir/new/sub"}, true},
		{"one without a parent path", "/dir/new", &filer_pb.EventNotification{NewEntry: entry("file")}, true},
		{"a file removed below", "/dir/new", &filer_pb.EventNotification{OldEntry: entry("file")}, true},
		{"the directory itself", "/dir", &filer_pb.EventNotification{OldEntry: entry("new"), NewEntry: entry("new"), NewParentPath: "/dir"}, true},
		{"a file moved in", "/dir", &filer_pb.EventNotification{OldEntry: entry("file"), NewEntry: entry("file"), NewParentPath: "/dir/new"}, true},
		{"a file moved out", "/dir/new", &filer_pb.EventNotification{OldEntry: entry("file"), NewEntry: entry("file"), NewParentPath: "/dir"}, true},
		{"the old name", "/dir/old", &filer_pb.EventNotification{NewEntry: entry("file"), NewParentPath: "/dir/old"}, false},
		{"a name that begins like it", "/dir/new2", &filer_pb.EventNotification{OldEntry: entry("file")}, false},
	} {
		if got := hold.concerns(&filer_pb.SubscribeMetadataResponse{Directory: c.dir, EventNotification: c.event}); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// What another client moves from one directory renamed here to another waits for
// both renames, whichever ends first, and what it does after that waits too.
func TestEventOfTwoRenamesWaitsForBoth(t *testing.T) {
	file := func(mtime int64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{Mtime: mtime, FileMode: 0o644}}
	}
	for _, first := range []int{0, 1} {
		mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/a": true, "/b": true})
		defer mc.Shutdown()
		mtime := func(path util.FullPath) int64 {
			entry, err := mc.localStore.FindEntry(context.Background(), path)
			if err != nil {
				return 0
			}
			return entry.Mtime.Unix()
		}
		release := []func(){mc.HoldEventsOfRename("/a"), mc.HoldEventsOfRename("/b")}
		now := time.Now().UnixNano()
		for i, event := range []*filer_pb.EventNotification{
			{OldEntry: file(1), NewParentPath: "/b", NewEntry: file(1)},
			{NewParentPath: "/a", NewEntry: file(2)},
		} {
			if err := mc.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
				Directory: "/a", TsNs: now + int64(i), EventNotification: event,
			}, SubscriberMetadataResponseApplyOptions); err != nil {
				t.Fatal(err)
			}
		}
		release[first]()
		if a, b := mtime("/a/file"), mtime("/b/file"); a != 0 || b != 0 {
			t.Errorf("%d ended: the files are of %d and %d, want none yet", first, a, b)
		}
		release[1-first]()
		if a, b := mtime("/a/file"), mtime("/b/file"); a != 2 || b != 1 {
			t.Errorf("both ended: the files are of %d and %d, want 2 and 1", a, b)
		}
	}
}
