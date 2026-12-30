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

// A filer before 4.18 tells of a rename in two events, a create at the new name
// and then a delete of the old one: that delete is no unlink.
func TestRenameToldInTwoEvents(t *testing.T) {
	const keepChunks, deleteChunks = false, true
	type event struct {
		*filer_pb.SubscribeMetadataResponse
		own bool
	}
	entry := func(name string, inode uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Inode: inode}}
	}
	change := func(dir string, old *filer_pb.Entry, newDir string, made *filer_pb.Entry) event {
		return event{&filer_pb.SubscribeMetadataResponse{Directory: dir, EventNotification: &filer_pb.EventNotification{OldEntry: old, NewEntry: made, NewParentPath: newDir}}, false}
	}
	put := func(dir, name string, inode uint64) event { return change(dir, nil, dir, entry(name, inode)) }
	remove := func(dir, name string, inode uint64, chunks bool) event {
		e := change(dir, entry(name, inode), "", nil)
		e.EventNotification.DeleteChunks = chunks
		return e
	}
	own := func(e event) event { e.own = true; return e }
	at := func(tsNs int64, e event) event { e.TsNs = tsNs; return e }
	stamped := func(mutationTsNs int64, e event) event { e.MutationTsNs = mutationTsNs; return e }
	folder := func(name string, inode uint64) *filer_pb.Entry {
		e := entry(name, inode)
		e.IsDirectory = true
		return e
	}
	move := change("/dir", entry("old", 7), "/dir/sub", entry("new", 7))
	flush := change("/dir", entry("old", 7), "/dir", entry("old", 7))
	link, unlink := put("/dir", "new", 7), remove("/dir", "old", 7, keepChunks)
	link.EventNotification.NewEntry.HardLinkId, unlink.EventNotification.OldEntry.HardLinkId = []byte("link"), []byte("link")
	linkMoved := change("/dir", entry("other", 9), "/dir", entry("new", 9))
	linkMoved.EventNotification.OldEntry.HardLinkId, linkMoved.EventNotification.NewEntry.HardLinkId = []byte("link"), []byte("link")
	linkedOver := own(change("/dir", &filer_pb.Entry{Name: "other"}, "/dir", entry("new", 9)))
	linkedOver.EventNotification.NewEntry.HardLinkId = []byte("other link")
	linkedHere, linkedHereAnswered := own(change("/dir", &filer_pb.Entry{Name: "new"}, "/dir", entry("new", 7))), own(change("/dir", entry("new", 7), "/dir", entry("new", 7)))
	linkedHere.EventNotification.NewEntry.HardLinkId, linkedHereAnswered.EventNotification.NewEntry.HardLinkId = []byte("link"), []byte("link")
	linkedAway := change("/dir", entry("new", 7), "/dir", entry("moved", 7))
	linkedAway.EventNotification.OldEntry.HardLinkId, linkedAway.EventNotification.NewEntry.HardLinkId = []byte("link"), []byte("link")
	for _, c := range []struct {
		name   string
		events []event
		want   util.FullPath // where the last one says that the file went
	}{
		{"a rename", []event{put("/dir", "new", 7), remove("/dir", "old", 7, keepChunks)}, "/dir/new"},
		{"into another directory", []event{put("/dir/sub", "old", 7), remove("/dir", "old", 7, keepChunks)}, "/dir/sub/old"},
		{"over another file", []event{change("/dir", entry("taken", 9), "/dir", entry("taken", 7)), remove("/dir", "old", 7, keepChunks)}, "/dir/taken"},
		{"to a name another file has taken since", []event{put("/dir", "new", 7), change("/dir", entry("new", 7), "/dir", entry("new", 9)), remove("/dir", "old", 7, keepChunks)}, ""},
		{"to a name this mount has renamed another file to since", []event{put("/dir", "new", 7), own(change("/dir", &filer_pb.Entry{Name: "other"}, "/dir", entry("new", 9))), remove("/dir", "old", 7, keepChunks)}, ""},
		{"to a name another client has renamed another file to since", []event{put("/dir", "new", 7), change("/dir", entry("other", 9), "/dir", entry("new", 9)), remove("/dir", "old", 7, keepChunks)}, ""},
		{"to a name this mount has renamed another file to, told late", []event{own(at(200, change("/dir", &filer_pb.Entry{Name: "other"}, "/dir", entry("new", 9)))), at(100, put("/dir", "new", 7)), at(300, remove("/dir", "old", 7, keepChunks))}, ""},
		{"to a name another client has renamed another file to since, stamped by a slower clock", []event{at(200, put("/dir", "new", 7)), at(150, change("/dir", entry("other", 9), "/dir", entry("new", 9))), at(300, remove("/dir", "old", 7, keepChunks))}, ""},
		{"to a name this mount has made another file at since, told late", []event{own(at(200, put("/dir", "new", 9))), at(100, put("/dir", "new", 7)), at(101, remove("/dir", "old", 7, keepChunks))}, ""},
		{"to a name a hard-linked file has been renamed to since", []event{put("/dir", "new", 7), linkMoved, remove("/dir", "old", 7, keepChunks)}, ""},
		{"to a name this mount has renamed a hard-linked file to since", []event{put("/dir", "new", 7), linkedOver, remove("/dir", "old", 7, keepChunks)}, ""},
		{"to a name a file without a number has taken since", []event{put("/dir", "new", 7), change("/dir", entry("other", 0), "/dir", entry("new", 0)), remove("/dir", "old", 7, keepChunks)}, ""},
		{"to a name another file has taken since, after this mount's answer to a store there", []event{at(100, put("/dir", "new", 7)), at(300, change("/dir", entry("other", 9), "/dir", entry("new", 9))), own(at(200, change("/dir", &filer_pb.Entry{Name: "new"}, "/dir", entry("new", 7)))), at(301, remove("/dir", "old", 7, keepChunks))}, ""},
		{"to a name another file has taken since, after the filer's answer to this mount's store there", []event{at(100, put("/dir", "new", 7)), at(300, change("/dir", entry("other", 9), "/dir", entry("new", 9))), own(at(200, change("/dir", entry("new", 7), "/dir", entry("new", 7)))), at(301, remove("/dir", "old", 7, keepChunks))}, ""},
		{"to a name this mount has linked the file at and it has left since", []event{put("/dir", "new", 7), linkedHere, linkedAway, remove("/dir", "old", 7, keepChunks)}, ""},
		{"to a name this mount has linked the file at and it has left since, as the filer answered", []event{put("/dir", "new", 7), linkedHereAnswered, linkedAway, remove("/dir", "old", 7, keepChunks)}, ""},
		{"after a late event about the file there", []event{at(200, put("/dir", "new", 7)), at(150, change("/dir", entry("new", 7), "/dir", entry("new", 7))), at(300, remove("/dir", "old", 7, keepChunks))}, "/dir/new"},
		{"over a file a rename put there before", []event{at(100, put("/dir", "new", 9)), at(200, put("/dir", "new", 7)), at(300, remove("/dir", "old", 7, keepChunks))}, "/dir/new"},
		{"of a directory", []event{put("/dir", "new", 7), put("/dir/new", "file", 8), remove("/dir/old", "file", 8, keepChunks), remove("/dir", "old", 7, keepChunks)}, "/dir/new"},
		{"while a writer stores the file", []event{put("/dir", "new", 7), flush, remove("/dir", "old", 7, keepChunks)}, "/dir/new"},
		{"while this mount stores the file", []event{put("/dir", "new", 7), own(put("/dir", "old", 7)), remove("/dir", "old", 7, keepChunks)}, "/dir/new"},
		{"while other files are made", []event{put("/dir", "new", 7), put("/dir", "other", 7+recentEventDedupWindow), remove("/dir", "old", 7, keepChunks)}, "/dir/new"},
		{"there and back", []event{put("/dir", "new", 7), remove("/dir", "old", 7, keepChunks), put("/dir", "old", 7), remove("/dir", "new", 7, keepChunks)}, "/dir/old"},
		{"after a rename told in one event", []event{move, put("/dir", "third", 7), remove("/dir/sub", "new", 7, keepChunks)}, "/dir/third"},
		{"an unlink", []event{put("/dir", "old", 7), remove("/dir", "old", 7, deleteChunks)}, ""},
		{"an unlink that keeps the chunks", []event{put("/dir", "old", 7), remove("/dir", "old", 7, keepChunks)}, ""},
		{"such an unlink after a rename told in one event", []event{put("/dir", "old", 7), move, remove("/dir/sub", "new", 7, keepChunks)}, ""},
		{"such an unlink after a rename by this mount", []event{put("/dir", "old", 7), own(change("/dir", &filer_pb.Entry{Name: "old"}, "/dir/sub", entry("new", 7))), remove("/dir/sub", "new", 7, keepChunks)}, ""},
		{"such an unlink in a directory renamed in one event", []event{put("/dir/old", "file", 8), change("/dir", folder("old", 7), "/dir", folder("new", 7)), remove("/dir/new", "file", 8, keepChunks)}, ""},
		{"such an unlink in a directory renamed in two events", []event{put("/dir/old", "file", 8), change("/dir", nil, "/dir", folder("new", 7)), change("/dir", folder("old", 7), "", nil), remove("/dir/new", "file", 8, keepChunks)}, ""},
		{"a rename in a directory renamed in two events, told by a slower clock", []event{at(150, put("/dir/old", "file", 8)), at(200, change("/dir", nil, "/dir", folder("new", 7))), at(201, change("/dir", folder("old", 7), "", nil)), at(140, put("/dir/new", "x", 8)), at(300, remove("/dir/new", "file", 8, keepChunks))}, "/dir/new/x"},
		{"such an unlink in a directory renamed by this mount", []event{put("/dir/old", "file", 8), own(change("/dir", &filer_pb.Entry{Name: "old"}, "/dir", folder("new", 7))), remove("/dir/new", "file", 8, keepChunks)}, ""},
		{"such an unlink in a directory renamed by this mount after a late create", []event{own(at(200, change("/dir", &filer_pb.Entry{Name: "old"}, "/dir", folder("new", 7)))), at(100, put("/dir/old", "file", 8)), at(300, remove("/dir/new", "file", 8, keepChunks))}, ""},
		{"into a directory made again at the old name", []event{own(at(200, change("/dir", &filer_pb.Entry{Name: "old"}, "/dir", folder("new", 7)))), at(300, put("/dir/old", "file", 8)), at(301, remove("/dir/x", "file", 8, keepChunks))}, "/dir/old/file"},
		{"such an unlink after a rename by this mount and a late create", []event{own(at(200, change("/dir", &filer_pb.Entry{Name: "old"}, "/dir/sub", entry("new", 7)))), at(100, put("/dir", "old", 7)), at(300, remove("/dir/sub", "new", 7, keepChunks))}, ""},
		{"such an unlink after a rename by this mount and a create delivered past it", []event{own(at(200, change("/dir", &filer_pb.Entry{Name: "old"}, "/dir/sub", entry("new", 7)))), stamped(100, at(300, put("/dir", "old", 7))), at(400, remove("/dir/sub", "new", 7, keepChunks))}, ""},
		{"such an unlink after a rename by this mount stamped by a slower clock", []event{at(200, put("/dir", "old", 7)), own(at(150, change("/dir", &filer_pb.Entry{Name: "old"}, "/dir/sub", entry("new", 7)))), at(300, remove("/dir/sub", "new", 7, keepChunks))}, ""},
		{"into a directory made again at the old name, before its rename is told", []event{at(300, put("/dir/old", "file", 8)), stamped(100, at(301, change("/dir", folder("old", 7), "/dir", folder("new", 7)))), at(302, remove("/dir/x", "file", 8, keepChunks))}, "/dir/old/file"},
		{"such an unlink after a late rename into a directory that was renamed since", []event{at(100, put("/dir", "file", 8)), at(300, change("/dir", folder("old", 7), "/dir", folder("new", 7))), stamped(200, at(301, change("/dir", entry("file", 8), "/dir/old", entry("file", 8)))), at(302, remove("/dir/new", "file", 8, keepChunks))}, ""},
		{"a late delete half after a rename by this mount", []event{own(at(200, change("/dir", &filer_pb.Entry{Name: "old"}, "/dir/sub", entry("new", 7)))), at(100, put("/dir", "old", 7)), at(101, remove("/dir", "first", 7, keepChunks))}, "/dir/sub/new"},
		{"such an unlink by this mount", []event{put("/dir", "new", 7), own(remove("/dir", "old", 7, keepChunks))}, ""},
		{"an unlink of another file with the number", []event{put("/dir", "new", 7), remove("/dir", "old", 7, deleteChunks)}, ""},
		{"removed at the new name already", []event{put("/dir", "new", 7), remove("/dir", "new", 7, deleteChunks), remove("/dir", "old", 7, keepChunks)}, ""},
		{"another file", []event{put("/dir", "new", 8), remove("/dir", "old", 7, keepChunks)}, ""},
		{"files without a number", []event{change("/dir", entry("taken", 9), "/dir", entry("taken", 0)), remove("/dir", "old", 0, keepChunks)}, ""},
		{"names of a hard-linked file", []event{link, unlink}, ""},
	} {
		halves, got := newRenameHalves(), util.FullPath("")
		for _, e := range c.events {
			got = halves.movedTo(e.SubscribeMetadataResponse, e.own)
		}
		if got != c.want {
			t.Errorf("%s: moved to %q, want %q", c.name, got, c.want)
		}
	}
}

// RenamedDir tells where the last rename put a directory, whether another client made
// it or this mount, and in however many events the filer tells of it.
func TestRenamedDir(t *testing.T) {
	mc, file := &MetaCache{renameHalves: newRenameHalves()}, &filer_pb.FuseAttributes{Inode: 9}
	folder := func(name string, inode uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Inode: inode}}
	}
	for _, step := range []struct {
		name      string
		tsNs      int64
		old, made *filer_pb.Entry
		own       bool
		want      util.FullPath
	}{
		{"it is made", 1, nil, folder("a", 7), false, ""},
		{"it is renamed", 5, folder("a", 7), folder("b", 7), false, "/dir/b"},
		{"it is changed in place", 5, folder("a", 7), folder("a", 7), false, "/dir/b"},
		{"this mount renames it", 6, &filer_pb.Entry{Name: "b"}, folder("c", 7), true, "/dir/c"},
		{"an older rename is told late", 4, folder("0", 7), folder("a", 7), false, "/dir/c"},
		{"it is made at another name", 7, nil, folder("d", 7), false, "/dir/c"},
		{"and removed from the old one", 7, folder("c", 7), nil, false, "/dir/d"},
		{"another one gets the old name", 8, folder("e", 8), folder("c", 8), false, "/dir/d"},
		{"a file is renamed", 8, &filer_pb.Entry{Attributes: file}, &filer_pb.Entry{Name: "f", Attributes: file}, false, "/dir/d"},
		{"a filer whose clock is behind renames it", 3, folder("d", 7), folder("g", 7), false, "/dir/g"},
		{"a rename comes with no stamp", 0, folder("h", 7), folder("i", 7), false, "/dir/i"},
	} {
		mc.renameHalves.movedTo(&filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: step.tsNs,
			EventNotification: &filer_pb.EventNotification{OldEntry: step.old, NewEntry: step.made, NewParentPath: "/dir"}}, step.own)
		if got, found := mc.RenamedDir(7); got != step.want || found != (step.want != "") {
			t.Errorf("%s: the last rename put it at %q, %v; want %q", step.name, got, found, step.want)
		}
	}
	if path, found := mc.RenamedDir(file.Inode); found {
		t.Errorf("the file is noted at %q, and takes the place of a directory", path)
	}
}
