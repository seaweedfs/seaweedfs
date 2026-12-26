package meta_cache

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestEventsThatWaitForARename(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	mc.HoldEventsOfRename("/dir/new")
	waits := func(dir string, event *filer_pb.EventNotification) bool {
		return mc.holdForRename(metadataApplyRequest{options: SubscriberMetadataResponseApplyOptions,
			resp: &filer_pb.SubscribeMetadataResponse{Directory: dir, EventNotification: event}})
	}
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
		// behind the move of a directory from there to /other/sub and of a
		// file into that
		{"where that went", "/other", &filer_pb.EventNotification{OldEntry: entry("sub")}, true},
		{"below where that went", "/other/sub", &filer_pb.EventNotification{NewEntry: entry("file")}, true},
		{"above where that went", "/", &filer_pb.EventNotification{OldEntry: entry("other"), NewEntry: entry("third"), NewParentPath: "/"}, true},
		{"next to where that went", "/other", &filer_pb.EventNotification{NewEntry: entry("sub2")}, false},
		{"the directory of where that went", "/", &filer_pb.EventNotification{OldEntry: entry("other"), NewEntry: entry("other")}, true},
	} {
		mc.heldEvents, mc.heldNames = nil, nil
		waits("/dir/new", &filer_pb.EventNotification{OldEntry: entry("sub"), NewEntry: entry("sub"), NewParentPath: "/other"})
		waits("/dir/new", &filer_pb.EventNotification{OldEntry: entry("file2"), NewEntry: entry("file2"), NewParentPath: "/other/sub"})
		if got := waits(c.dir, c.event); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// What another client moves from one directory renamed here to another waits for
// both renames, whichever ends first, and so does what it does to either name
// after that: an open file follows the events by its name, so they stay in
// order. Other names wait for their own rename alone.
func TestEventOfTwoRenamesWaitsForBoth(t *testing.T) {
	entry := func(name string, mtime int64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: mtime, FileMode: 0o644}}
	}
	for _, first := range []int{0, 1} {
		mc, _, _, invalidations := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/a": true, "/b": true})
		defer mc.Shutdown()
		check := func(when string, want map[util.FullPath]int64) {
			t.Helper()
			for path, mtime := range want {
				got := int64(0)
				if found, err := mc.localStore.FindEntry(context.Background(), path); err == nil {
					got = found.Mtime.Unix()
				}
				if got != mtime {
					t.Errorf("rename %d ended first, %s: %s is of %d, want %d", first, when, path, got, mtime)
				}
			}
		}
		now := time.Now().UnixNano()
		arrive := func(events ...*filer_pb.EventNotification) {
			t.Helper()
			for _, event := range events {
				now++
				if err := mc.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
					Directory: "/a", TsNs: now, EventNotification: event,
				}, SubscriberMetadataResponseApplyOptions); err != nil {
					t.Fatal(err)
				}
			}
		}

		release := []func(){mc.HoldEventsOfRename("/a"), mc.HoldEventsOfRename("/b")}
		arrive(
			&filer_pb.EventNotification{OldEntry: entry("file", 1), NewEntry: entry("file", 1), NewParentPath: "/b"},
			&filer_pb.EventNotification{NewEntry: entry("file", 2), NewParentPath: "/a"},
			&filer_pb.EventNotification{NewEntry: entry("file", 3), NewParentPath: "/b"},
			&filer_pb.EventNotification{NewEntry: entry("other", 4), NewParentPath: "/a"},
			&filer_pb.EventNotification{NewEntry: entry("other", 4), NewParentPath: "/b"},
		)
		release[first]()
		arrive(
			&filer_pb.EventNotification{NewEntry: entry("file", 5), NewParentPath: "/a"},
			&filer_pb.EventNotification{NewEntry: entry("file", 6), NewParentPath: "/b"},
		)
		check("the other goes on", map[util.FullPath]int64{"/a/file": 0, "/b/file": 0,
			"/a/other": int64(4 * (1 - first)), "/b/other": int64(4 * first)})
		release[1-first]()
		check("both done", map[util.FullPath]int64{"/a/file": 5, "/b/file": 6, "/a/other": 4, "/b/other": 4})
		mc.WaitForEntryInvalidations()
		told := slices.DeleteFunc(invalidations.paths(), func(path util.FullPath) bool { return path.Name() == "other" })
		if want := []util.FullPath{"/a/file", "/b/file", "/a/file", "/b/file", "/a/file", "/b/file"}; !slices.Equal(told, want) {
			t.Errorf("rename %d ended first: open files were told of %v, want %v", first, told, want)
		}

		defer mc.HoldEventsOfRename("/c")()
		arrive(&filer_pb.EventNotification{NewEntry: entry("file", 7), NewParentPath: "/b"})
		check("a later rename", map[util.FullPath]int64{"/b/file": 7})
	}
}

// A request can reach the queue as the apply loop ends, after the loop took its
// last look there. A rename waits without a limit for the events it held.
func TestHeldEventsLetGoAsTheLoopEnds(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	mc.Shutdown()
	mc.applyClosed = false // as the sender found it
	released := make(chan struct{})
	go func() {
		defer close(released)
		for range 20 {
			mc.HoldEventsOfRename("/a")()
		}
	}()
	select {
	case <-released:
	case <-time.After(10 * time.Second):
		t.Fatal("a rename waits for a loop that has ended")
	}
}
