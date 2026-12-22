package mount

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestListedNamesKeepsTheNameEachOffsetWasLastSentWith(t *testing.T) {
	var listed listedNames
	const first = directoryStreamBaseOffset + 1

	listed.record(7, first, []string{"a", "b", "c"})
	// A reply further on, with nothing known in between.
	listed.record(7, first+5, []string{"f"})
	// A later listing reaches the second offset with another name.
	listed.record(7, first+1, []string{"bb"})

	for offset, want := range map[uint64]string{first: "a", first + 1: "bb", first + 2: "c", first + 5: "f"} {
		if name, found := listed.sentWith(7, offset); !found || name != want {
			t.Errorf("offset %d was sent with %q (found %v), want %q", offset, name, found, want)
		}
	}
	// "." and "..", the gap, past the end, and another directory.
	for _, at := range []struct{ inode, offset uint64 }{{7, 1}, {7, 2}, {7, first + 3}, {7, first + 6}, {8, first}} {
		if name, found := listed.sentWith(at.inode, at.offset); found {
			t.Errorf("directory %d offset %d was sent with %q, want nothing known", at.inode, at.offset, name)
		}
	}

	listed.forget(7)
	if _, found := listed.sentWith(7, first); found {
		t.Error("a forgotten directory still has names")
	}
	if listed.total != 0 || len(listed.dirs) != 0 || listed.recent.Len() != 0 {
		t.Errorf("after forgetting the only directory: %d names, %d directories", listed.total, len(listed.dirs))
	}
}

func TestListedNamesDropsTheDirectoriesListedLongestAgo(t *testing.T) {
	var listed listedNames
	const first = directoryStreamBaseOffset + 1
	names := make([]string, listedNamesLimit*2/5)
	for i := range names {
		names[i] = "n"
	}

	listed.record(1, first, names)
	listed.record(2, first, names)
	// Listing the first again makes the second the one listed longest ago.
	listed.record(1, first, names[:1])
	listed.record(3, first, names)

	if _, found := listed.sentWith(2, first); found {
		t.Error("the directory listed longest ago was kept past the limit")
	}
	for _, inode := range []uint64{1, 3} {
		if _, found := listed.sentWith(inode, first); !found {
			t.Errorf("directory %d was dropped, though listed after the one that was", inode)
		}
	}
	if listed.total > listedNamesLimit {
		t.Errorf("%d names kept, want at most %d", listed.total, listedNamesLimit)
	}

	// One directory longer than the limit keeps its first names only.
	listed.record(4, first+listedNamesLimit-1, []string{"last", "beyond"})
	if name, found := listed.sentWith(4, first+listedNamesLimit-1); !found || name != "last" {
		t.Errorf("the last offset within the limit was sent with %q (found %v), want \"last\"", name, found)
	}
	if _, found := listed.sentWith(4, first+listedNamesLimit); found {
		t.Error("a name past the limit was kept")
	}
	listed.record(4, first+listedNamesLimit, []string{"beyond"})
	if listed.total > listedNamesLimit {
		t.Errorf("%d names kept, want at most %d", listed.total, listedNamesLimit)
	}
}

// The names go when the kernel forgets the directory: it holds none of the
// directory's offsets any more, and the inode number can be handed out again.
func TestForgetDropsTheListedNamesOfTheDirectory(t *testing.T) {
	dir := util.FullPath("/d")
	wfs := newPagingWFS(t, dir, []string{"a", "b", "c"}, 0)
	dirInode, _ := wfs.inodeToPath.GetInode(dir)

	dhid, _ := wfs.AcquireDirectoryHandle()
	names, offsets := readDirOn(t, wfs, dir, dhid, 0, 64, 0)
	wfs.ReleaseDirectoryHandle(dhid)
	if len(names) != 3 {
		t.Fatalf("listed %v, want 3 names", names)
	}
	if name, found := wfs.listedNames.sentWith(dirInode, offsets[1]); !found || name != "b" {
		t.Fatalf("offset %d was sent with %q (found %v), want \"b\"", offsets[1], name, found)
	}

	wfs.Forget(dirInode, 1)
	if name, found := wfs.listedNames.sentWith(dirInode, offsets[1]); found {
		t.Errorf("after the forget offset %d is still known as %q", offsets[1], name)
	}
}
