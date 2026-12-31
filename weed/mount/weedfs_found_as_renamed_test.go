//go:build !freebsd

package mount

import (
	"bytes"
	"context"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// answeringFiler runs a function, once, when it has looked up a path and is about to
// answer.
type answeringFiler struct {
	*pagingFiler
	path     util.FullPath
	lookedUp func()
}

func (s *answeringFiler) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	resp, err := s.pagingFiler.LookupDirectoryEntry(ctx, r)
	if run := s.lookedUp; run != nil && util.FullPath(r.Directory).Child(r.Name) == s.path {
		s.lookedUp = nil
		run()
	}
	return resp, err
}

func newFoundFileTest(t *testing.T) (m *movedDirTest, srv *answeringFiler) {
	m = newMovedDirTest(t, 3)
	srv = &answeringFiler{pagingFiler: m.srv, path: oldDirName.Child(m.names[0])}
	startFakeFiler(t, m.wfs, srv)
	return m, srv
}

// lookup returns the inode the kernel gets for name in the directory dir.
func (m *movedDirTest) lookup(dir uint64, name string) uint64 {
	m.Helper()
	var out fuse.EntryOut
	if code := m.wfs.Lookup(nil, &fuse.InHeader{NodeId: dir}, name, &out); code != fuse.OK {
		m.Errorf("lookup of %s: %v", name, code)
	}
	return out.NodeId
}

// handOverInodes has the mount go on with the inode table that a new process gets.
func (m *movedDirTest) handOverInodes() {
	m.Helper()
	from, to := newHandoverWFS(m.T), newHandoverWFS(m.T)
	from.inodeToPath, to.inodeToPath = m.wfs.inodeToPath, NewInodeToPath("/", 0)
	if err := to.ImportHandoverState(bytes.NewReader(exportToBytes(m.T, from))); err != nil {
		m.Fatal(err)
	}
	m.wfs.inodeToPath = to.inodeToPath
	m.wfs.metaCache.SetDropListingFn(m.wfs.inodeToPath.InvalidateChildrenCache)
	m.wfs.metaCache.SetUncacheFn(m.wfs.inodeToPath.UncacheChildren)
	m.wfs.inodeToPath.onDirectoryFound = m.wfs.foundDirAgain
}

// Another client renames a directory once the filer has told what is in it, and the
// events are here before the mount enters that in the inode table. Entered at the old
// path, a file would stay there, as its own event has been: the kernel would open for
// it, in the renamed directory, what a new one at the old path has by that name.
func TestFileFoundAsItsDirectoryIsRenamed(t *testing.T) {
	list := func(m *movedDirTest, listed *listedPlus) (nodes []uint64) {
		m.wfs.inodeToPath.MarkDirectoryReadThrough(oldDirName, time.Now())
		dhid, _ := m.wfs.AcquireDirectoryHandle()
		if code := listed.read(m.wfs, m.dir, dhid, true); code != fuse.OK || !slices.Equal(listed.names, m.names) {
			m.Fatalf("listed %v, %v", listed.names, code)
		}
		for _, node := range listed.nodes {
			nodes = append(nodes, node.NodeId)
		}
		return nodes
	}
	for name, find := range map[string]func(m *movedDirTest, srv *answeringFiler, renamed func()) (nodes []uint64){
		"looked up": func(m *movedDirTest, srv *answeringFiler, renamed func()) []uint64 {
			srv.lookedUp = renamed
			return []uint64{m.lookup(m.dir, m.names[0])}
		},
		"looked up, and the one in the new directory as well": func(m *movedDirTest, srv *answeringFiler, renamed func()) []uint64 {
			srv.lookedUp = func() {
				renamed()
				parent, _ := m.wfs.inodeToPath.GetInode("/run")
				if other := m.lookup(m.lookup(parent, oldDirName.Name()), m.names[0]); other != 3000 {
					m.Errorf("the file in the new directory is %d", other)
				}
			}
			return []uint64{m.lookup(m.dir, m.names[0])}
		},
		"listed": func(m *movedDirTest, srv *answeringFiler, renamed func()) []uint64 {
			srv.pageRead = func(util.FullPath) {
				srv.pageRead = nil
				renamed()
			}
			return list(m, &listedPlus{})
		},
		"listed on, with nothing in the reply yet": func(m *movedDirTest, srv *answeringFiler, renamed func()) []uint64 {
			srv.pageRead = func(util.FullPath) {
				srv.pageRead = nil
				renamed()
			}
			return list(m, &listedPlus{offset: directoryStreamBaseOffset})
		},
		"listed, with one in the reply": func(m *movedDirTest, srv *answeringFiler, renamed func()) []uint64 {
			listed := &listedPlus{}
			listed.taken = func() {
				listed.taken = nil
				renamed()
			}
			return list(m, listed)
		},
	} {
		t.Run(name, func(t *testing.T) {
			m, srv := newFoundFileTest(t)
			nodes := find(m, srv, func() {
				m.rename(oldDirName, newDirName)()
				m.another(m.names...)()
				m.wfs.metaCache.WaitForEntryInvalidations()
			})
			for n, node := range nodes {
				if path, code := m.wfs.inodeToPath.GetPath(node); code != fuse.OK || path != newDirName.Child(m.names[n]) {
					t.Errorf("%s is at %q, %v", m.names[n], path, code)
				}
			}
			checkDirectoryAt(t, m.wfs, m.dir, newDirName)
		})
	}
}

// Until its own event is here, a file that the kernel has already keeps its inode.
func TestFileFoundAgainAsItsDirectoryIsRenamed(t *testing.T) {
	for name, number := range map[string]uint64{"stored with a number": 1000, "stored without one": 0} {
		t.Run(name, func(t *testing.T) {
			m, srv := newFoundFileTest(t)
			m.srv.entries[srv.path].Attributes.Inode = number
			node := m.lookup(m.dir, m.names[0])
			var tell func()
			srv.lookedUp = func() {
				tell = m.rename(oldDirName, newDirName)
				peerRenamesDir(m.wfs, oldDirName, newDirName)
			}
			if again := m.lookup(m.dir, m.names[0]); again != node {
				t.Errorf("the file is %d, and was %d", again, node)
			}
			tell()
			m.wfs.metaCache.WaitForEntryInvalidations()
			if path, code := m.wfs.inodeToPath.GetPath(node); code != fuse.OK || path != newDirName.Child(m.names[0]) {
				t.Errorf("the file is at %q, %v", path, code)
			}
		})
	}
}

// So does one the kernel has by another inode than the number it is stored with.
func TestFoundAgainWithAnotherNumber(t *testing.T) {
	const number = 1000
	taken := func(m *movedDirTest) { m.wfs.inodeToPath.Lookup("/other", 1, false, false, number, true) }
	looked := func(m *movedDirTest) uint64 { return m.lookup(m.dir, m.names[0]) }
	listed := func(m *movedDirTest) uint64 {
		m.wfs.inodeToPath.MarkDirectoryReadThrough(oldDirName, time.Now())
		dhid, _ := m.wfs.AcquireDirectoryHandle()
		var reply listedPlus
		if code := reply.read(m.wfs, m.dir, dhid, true); code != fuse.OK || !slices.Equal(reply.names, m.names) {
			m.Fatalf("listed %v, %v", reply.names, code)
		}
		return reply.nodes[0].NodeId
	}
	for name, tc := range map[string]struct {
		before      func(m *movedDirTest)
		first, then func(m *movedDirTest) uint64
		isDirectory bool
		handover    bool // between the two
	}{
		"a file, looked up twice":       {before: taken, first: looked, then: looked},
		"a file, listed and looked up":  {before: taken, first: listed, then: looked},
		"a file, looked up and listed":  {before: taken, first: looked, then: listed},
		"a directory, looked up twice":  {before: taken, first: looked, then: looked, isDirectory: true},
		"a file, after a handover":      {before: taken, first: looked, then: looked, handover: true},
		"a directory, after a handover": {before: taken, first: looked, then: looked, isDirectory: true, handover: true},
		"a file that replaced a known one": {before: func(m *movedDirTest) {
			m.wfs.inodeToPath.Lookup(oldDirName.Child(m.names[0]), 1, false, false, number+500, true)
		}, first: looked, then: looked},
	} {
		t.Run(name, func(t *testing.T) {
			m, srv := newFoundFileTest(t)
			if tc.isDirectory {
				m.srv.entries[srv.path].IsDirectory = true
				m.srv.entries[srv.path].Attributes.FileMode = uint32(os.ModeDir | 0o755)
			}
			tc.before(m)
			node := tc.first(m)
			if node == number {
				t.Fatalf("it has the inode it is stored with")
			}
			if tc.handover {
				m.handOverInodes()
			}
			var tell func()
			renamed := func() {
				srv.lookedUp, srv.pageRead = nil, nil
				tell = m.rename(oldDirName, newDirName)
				peerRenamesDir(m.wfs, oldDirName, newDirName)
			}
			srv.lookedUp, srv.pageRead = renamed, func(util.FullPath) { renamed() }
			if again := tc.then(m); again != node {
				t.Errorf("it is %d, and was %d", again, node)
			}
			tell()
			m.wfs.metaCache.WaitForEntryInvalidations()
			if path, code := m.wfs.inodeToPath.GetPath(node); code != fuse.OK || path != newDirName.Child(m.names[0]) {
				t.Errorf("it is at %q, %v", path, code)
			}
			table := m.wfs.inodeToPath
			table.Forget(node, table.inode2path[node].nlookup, nil, nil)
			if stored, noted := table.fileInodes[node]; noted {
				t.Errorf("number %d is still noted for the forgotten inode", stored)
			}
		})
	}
}

// An NFS server asks for the directory above one, and that is not in it.
func TestDirectoryAboveIsFoundAtItsPath(t *testing.T) {
	m := newMovedDirTest(t, 0)
	above, _ := m.wfs.inodeToPath.GetInode("/run")
	m.srv.entries["/run"].Attributes.Inode = above + 1
	if found := m.lookup(m.dir, ".."); found != above {
		t.Errorf("the directory above is %d, want %d", found, above)
	}
}

// The mount can rename the directory itself in the meantime.
func TestFileFoundAsItsDirectoryIsRenamedHere(t *testing.T) {
	m, srv := newFoundFileTest(t)
	srv.lookedUp = func() {
		parent, _ := m.wfs.inodeToPath.GetInode("/run")
		in := &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: parent}, Newdir: parent}
		if code := m.wfs.Rename(nil, in, oldDirName.Name(), newDirName.Name()); code != fuse.OK {
			t.Errorf("rename: %v", code)
		}
	}
	node := m.lookup(m.dir, m.names[0])
	if path, code := m.wfs.inodeToPath.GetPath(node); code != fuse.OK || path != newDirName.Child(m.names[0]) {
		t.Errorf("the file is at %q, %v", path, code)
	}
}

// Only the last slash of -filer.path is cut off.
func TestFileFoundInTheRootAsGiven(t *testing.T) {
	for _, root := range []util.FullPath{"/", "", "/run", "/run/", "/run//"} {
		table := NewInodeToPath(root, 0)
		if inode := table.LookupStored(1, root.Child("looked up"), 1, false, false, 1000, true, 0, 0); inode != 1000 {
			t.Errorf("looked up in %q: %d", root, inode)
		}
		if inode := table.LookupListed(1, root.Child("listed"), 1, false, false, 1001, 0, 0); inode != 1001 {
			t.Errorf("listed in %q: %d", root, inode)
		}
	}
}
