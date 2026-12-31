//go:build !freebsd

package mount

import (
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// make opens a new file in the directory dir for a program that writes it.
func (m *movedDirTest) make(dir uint64, name string) *FileHandle {
	m.Helper()
	in := &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: dir}, Flags: syscall.O_WRONLY | syscall.O_CREAT, Mode: 0o644}
	var out fuse.CreateOut
	if code := m.wfs.Create(nil, in, name, &out); code != fuse.OK {
		m.Fatalf("create of %s: %v", name, code)
	}
	return m.wfs.GetHandle(FileHandleId(out.Fh))
}

// find returns the inode the kernel gets for name in the directory dir, 0 for none.
func (m *movedDirTest) find(dir uint64, name string) uint64 {
	var out fuse.EntryOut
	m.wfs.Lookup(nil, &fuse.InHeader{NodeId: dir}, name, &out)
	return out.NodeId
}

func (m *movedDirTest) close(fh *FileHandle) fuse.Status {
	return m.wfs.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(fh.fh)})
}

// requireAt checks that the open file is at path, and is stored there when it is closed.
func (m *movedDirTest) requireAt(fh *FileHandle, path util.FullPath) {
	m.Helper()
	if at, code := m.wfs.inodeToPath.GetPath(fh.inode); code != fuse.OK || at != path {
		m.Errorf("the open file is at %q, %v, want %s", at, code, path)
	}
	if code := m.close(fh); code != fuse.OK {
		m.Errorf("close: %v", code)
	}
	if m.srv.stored(path) == nil {
		m.Errorf("not stored at %s, but as %+v", path, m.srv.recorded())
	}
}

// addSub has the filer store a directory in the one of the test, and returns its inode
// for the kernel.
func (m *movedDirTest) addSub(name string) uint64 {
	m.Helper()
	dir := storedDirs(oldDirName.Child(name))[oldDirName.Child(name)]
	dir.Attributes.Inode, dir.CommitTsNs = dirNumber+7, 1
	m.create(oldDirName.Child(name), dir)()
	m.names = append(m.names, name)
	return m.find(m.dir, name)
}

// Another client renames a directory in which a program here has made a file that no
// filer has yet. The file goes along: stored at its old path, it would be missing in the
// renamed directory, and the filer would make one of the old name again for it.
func TestNewFileGoesAlongWithItsDirectory(t *testing.T) {
	const name = "new"
	for what, tc := range map[string]struct {
		sub string // the directory the file is made in, below the renamed one
		// make makes the file, with the rename at some moment.
		make func(m *movedDirTest, dir uint64, renamed func()) *FileHandle
	}{
		"open": {make: func(m *movedDirTest, dir uint64, renamed func()) *FileHandle {
			fh := m.make(dir, name)
			renamed()
			return fh
		}},
		"in a directory below": {sub: "sub", make: func(m *movedDirTest, dir uint64, renamed func()) *FileHandle {
			fh := m.make(dir, name)
			renamed()
			return fh
		}},
		"in a directory below, by a filer that stamps nothing": {sub: "sub", make: func(m *movedDirTest, dir uint64, renamed func()) *FileHandle {
			m.srv.entries[oldDirName].CommitTsNs, m.srv.entries[oldDirName+"/sub"].CommitTsNs = 0, 0
			fh := m.make(dir, name)
			renamed()
			return fh
		}},
		"when the name leads to the file": {make: func(m *movedDirTest, dir uint64, renamed func()) *FileHandle {
			at(m.T, &createNamed, func(run func()) func(uint64) { return func(uint64) { run() } }, renamed)
			return m.make(dir, name)
		}},
		"when the file can be found": {make: func(m *movedDirTest, dir uint64, renamed func()) *FileHandle {
			at(m.T, &createHandleVisible, func(run func()) func(*FileHandle) { return func(*FileHandle) { run() } }, renamed)
			return m.make(dir, name)
		}},
	} {
		t.Run(what, func(t *testing.T) {
			m := newMovedDirTest(t, 3)
			m.wfs.metaCache.SetPinnedChildFn(m.wfs.isLocalOnlyEntry)
			from, to, dir := oldDirName, newDirName, m.dir
			if tc.sub != "" {
				dir = m.addSub(tc.sub)
				from, to = from.Child(tc.sub), to.Child(tc.sub)
			}
			fh := tc.make(m, dir, func() {
				m.rename(oldDirName, newDirName)()
				m.wfs.metaCache.WaitForEntryInvalidations()
			})
			if found := m.find(dir, name); found != fh.inode {
				t.Errorf("a lookup finds %d, want %d", found, fh.inode)
			}
			dhid, _ := m.wfs.AcquireDirectoryHandle()
			if listed := (&listedPlus{}); listed.read(m.wfs, dir, dhid, true) != fuse.OK || !slices.Contains(listed.names, name) {
				t.Errorf("a listing has %v", listed.names)
			}
			m.requireAt(fh, to.Child(name))
			if m.srv.stored(from.Child(name)) != nil {
				t.Errorf("stored at the old path as well: %+v", m.srv.recorded())
			}
			if m.srv.stored(to).Attributes.Mtime == 1 {
				t.Error("the create left the directory's times as they were")
			}
		})
	}
}

// The file is closed when the mount has the directory at its new path, and has not come
// to what is open in it.
func TestNewFileIsStoredInTheRenamedDirectory(t *testing.T) {
	m := newMovedDirTest(t, 0)
	fh := m.make(m.dir, "new")
	m.rename(oldDirName, newDirName)
	m.wfs.inodeToPath.MovePath(oldDirName, newDirName, 0)
	if code := m.close(fh); code != fuse.OK {
		t.Errorf("close: %v", code)
	}
	if m.srv.stored(newDirName+"/new") == nil || m.srv.stored(oldDirName+"/new") != nil {
		t.Errorf("stored as %+v", m.srv.recorded())
	}
	if path, _ := m.wfs.inodeToPath.GetPath(fh.inode); path != newDirName+"/new" {
		t.Errorf("the file is at %q", path)
	}
}

// Another directory has the old name by then, and a program here makes a file of the
// same name in that one.
func TestNewFileInADirectoryAtTheOldNameStays(t *testing.T) {
	m := newMovedDirTest(t, 0)
	first := m.make(m.dir, "new")
	m.rename(oldDirName, newDirName)()
	m.another()()
	m.wfs.metaCache.WaitForEntryInvalidations()
	above, _ := m.wfs.inodeToPath.GetInode("/run")
	second := m.make(m.find(above, oldDirName.Name()), "new")
	if first == second {
		t.Fatal("both names lead to one file")
	}
	m.requireAt(first, newDirName+"/new")
	m.requireAt(second, oldDirName+"/new")
}

// A file that the filer has is moved by its own event, and by nothing before that: until
// then, a change of it goes to the old path and is refused there.
func TestStoredFileWaitsForItsOwnEvent(t *testing.T) {
	m := newMovedDirTest(t, 0)
	fh := m.make(m.dir, "new")
	if code := m.close(fh); code != fuse.OK {
		t.Fatalf("close: %v", code)
	}
	tell := m.rename(oldDirName, newDirName)
	tell()
	m.wfs.metaCache.WaitForEntryInvalidations()
	if path, _ := m.wfs.inodeToPath.GetPath(fh.inode); path != oldDirName+"/new" {
		t.Errorf("without its event the file is at %q", path)
	}
	if was, now := m.wfs.placeInDirectory(fh); was != now {
		t.Errorf("a flush would take the file from %s to %s", was, now)
	}
	m.event(oldDirName+"/new", newDirName+"/new", m.srv.stored(newDirName+"/new"))()
	m.wfs.metaCache.WaitForEntryInvalidations()
	if path, _ := m.wfs.inodeToPath.GetPath(fh.inode); path != newDirName+"/new" {
		t.Errorf("after its event the file is at %q", path)
	}
}

// theirs has the filer store a file of another client's, and returns its inode for the
// kernel, which has found it before any event of it was here.
func (m *movedDirTest) theirs(dir util.FullPath, name string) uint64 {
	m.Helper()
	m.create(dir.Child(name), &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{
		FileMode: 0o644, Mtime: time.Now().Unix(), Crtime: time.Now().Unix(), Inode: 4000,
	}})
	above, _ := m.wfs.inodeToPath.GetInode("/run")
	found := m.find(m.find(above, dir.Name()), name)
	if found == 0 {
		m.Fatalf("no %s in %s", name, dir)
	}
	return found
}

// Another client has put a file at the new name. The one made here is refused: at once
// if the other is open here, or else by the filer.
func TestNewFileWhoseNameIsTakenInTheRenamedDirectory(t *testing.T) {
	for _, open := range []bool{true, false} {
		m := newMovedDirTest(t, 0)
		fh := m.make(m.dir, "new")
		tell := m.rename(oldDirName, newDirName)
		found := m.theirs(newDirName, "new")
		fh.dirtyContent = true // without content it goes on with the file that is there
		if open {
			m.wfs.openMtimeCache = make(map[uint64][2]int64)
			var out fuse.OpenOut
			if code := m.wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: found}}, &out); code != fuse.OK {
				t.Fatalf("open: %v", code)
			}
		}
		tell()
		m.wfs.metaCache.WaitForEntryInvalidations()
		if path, _ := m.wfs.inodeToPath.GetPath(found); open && path != newDirName+"/new" {
			t.Errorf("the other file is at %q", path)
		}
		if code := m.close(fh); code != fuse.EIO {
			t.Errorf("open %v: close: %v, want EIO", open, code)
		}
		if number := m.srv.stored(newDirName + "/new").GetAttributes().GetInode(); number != 4000 || m.srv.stored(oldDirName+"/new") != nil {
			t.Errorf("open %v: the file at the new name is %d after %+v", open, number, m.srv.recorded())
		}
	}
}

// An earlier directory had the new name, with a file in it that was looked up here. The
// other client has removed both, and renamed the new directory into their place.
func TestNewFileTakesTheNameOfARemovedOne(t *testing.T) {
	m := newMovedDirTest(t, 0)
	earlier := storedDirs(newDirName)[newDirName]
	earlier.Attributes.Inode = dirNumber + 1
	m.create(newDirName, earlier)()
	m.theirs(newDirName, "new")
	fh := m.make(m.dir, "new")
	for _, path := range []util.FullPath{newDirName + "/new", newDirName} {
		gone := m.srv.stored(path)
		m.srv.mu.Lock()
		delete(m.srv.entries, path)
		m.srv.mu.Unlock()
		m.event(path, "", gone)()
	}
	m.rename(oldDirName, newDirName)()
	m.wfs.metaCache.WaitForEntryInvalidations()
	if found := m.find(m.dir, "new"); found != fh.inode {
		t.Errorf("a lookup finds %d, want %d", found, fh.inode)
	}
	m.requireAt(fh, newDirName+"/new")
}

// The other client has made a directory at the new name, and a program here is in it: the
// directory keeps the name, unless it was removed before the rename.
func TestNewFileLeavesTheNameToADirectory(t *testing.T) {
	const name = newDirName + "/new"
	for _, removed := range []bool{false, true} {
		m := newMovedDirTest(t, 0)
		theirs := storedDirs(newDirName, name)
		theirs[newDirName].Attributes.Inode, theirs[name].Attributes.Inode = dirNumber+1, dirNumber+2
		above, _ := m.wfs.inodeToPath.GetInode("/run")
		fh := m.make(m.dir, "new")
		var tell func()
		if removed {
			m.create(newDirName, theirs[newDirName])()
		} else {
			tell = m.rename(oldDirName, newDirName)
		}
		m.create(name, theirs[name])
		found := m.find(m.find(above, newDirName.Name()), "new")
		if found == 0 {
			t.Fatal("no directory at the new name")
		}
		if removed {
			m.srv.mu.Lock()
			delete(m.srv.entries, name)
			delete(m.srv.entries, newDirName)
			m.srv.mu.Unlock()
			m.event(name, "", theirs[name])()
			m.event(newDirName, "", theirs[newDirName])()
			tell = m.rename(oldDirName, newDirName)
		}
		tell()
		m.wfs.metaCache.WaitForEntryInvalidations()
		if removed {
			m.requireAt(fh, name)
			continue
		}
		if path, _ := m.wfs.inodeToPath.GetPath(found); path != name {
			t.Errorf("the directory is at %q", path)
		}
		if code := m.close(fh); code != fuse.EIO {
			t.Errorf("close: %v, want EIO", code)
		}
		if !m.srv.stored(name).GetIsDirectory() || m.srv.stored(oldDirName+"/new") != nil {
			t.Errorf("stored as %+v", m.srv.recorded())
		}
	}
}

// A program here removes the file while the directory is renamed: it is not put back.
func TestRemovedNewFileDoesNotGoAlong(t *testing.T) {
	m := newMovedDirTest(t, 0)
	fh := m.make(m.dir, "new")
	m.wfs.markHandleDeleted(fh.inode)
	m.rename(oldDirName, newDirName)()
	m.wfs.metaCache.WaitForEntryInvalidations()
	if path, _ := m.wfs.inodeToPath.GetPath(fh.inode); path == newDirName+"/new" {
		t.Error("the removed file is in the renamed directory")
	}
	if found := m.find(m.dir, "new"); found != 0 {
		t.Errorf("a lookup finds %d", found)
	}
}
