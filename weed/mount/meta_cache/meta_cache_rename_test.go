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
// both renames, whichever ends first.
func TestEventOfTwoRenamesWaitsForBoth(t *testing.T) {
	for _, first := range []int{0, 1} {
		mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/a": true, "/b": true})
		defer mc.Shutdown()
		release := []func(){mc.HoldEventsOfRename("/a"), mc.HoldEventsOfRename("/b")}
		if err := mc.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
			Directory: "/a", TsNs: time.Now().UnixNano(),
			EventNotification: &filer_pb.EventNotification{
				OldEntry: &filer_pb.Entry{Name: "file"}, NewParentPath: "/b",
				NewEntry: &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{Mtime: 1, FileMode: 0o644}},
			},
		}, SubscriberMetadataResponseApplyOptions); err != nil {
			t.Fatal(err)
		}
		release[first]()
		if entry, err := mc.localStore.FindEntry(context.Background(), "/b/file"); err == nil {
			t.Errorf("%d ended: the event was applied, %v", first, entry)
		}
		release[1-first]()
		if _, err := mc.localStore.FindEntry(context.Background(), "/b/file"); err != nil {
			t.Errorf("both ended: /b/file: %v", err)
		}
	}
}
