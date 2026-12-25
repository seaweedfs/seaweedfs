package meta_cache

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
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
