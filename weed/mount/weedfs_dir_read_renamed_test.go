//go:build !freebsd

package mount

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// pagingFiler reads a directory in pages, each at one moment, as a filer does.
type pagingFiler struct {
	*renameRaceFiler
	pageRead func(dir util.FullPath) // runs after each page that has entries, if set
	lookups  atomic.Int32
	// Answers the nth lookup with an error, if set and not nil.
	lookupErr func(ctx context.Context, n int32, path util.FullPath) error
}

var errStoreFails = errors.New("the store does not answer")

type sentPage struct {
	filer_pb.SeaweedFiler_ListEntriesServer
	entries uint32
	last    string
}

func (p *sentPage) Send(r *filer_pb.ListEntriesResponse) error {
	p.entries, p.last = p.entries+1, r.Entry.Name
	return p.SeaweedFiler_ListEntriesServer.Send(r)
}

func (s *pagingFiler) ListEntries(r *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	for left := r.Limit; left > 0; {
		page := &sentPage{SeaweedFiler_ListEntriesServer: stream}
		if r.Limit = left; r.Limit > filer.PaginationSize {
			r.Limit = filer.PaginationSize
		}
		if err := s.renameRaceFiler.ListEntries(r, page); err != nil || page.entries == 0 {
			return err
		}
		if s.pageRead != nil {
			s.pageRead(util.FullPath(r.Directory))
		}
		left -= page.entries
		r.StartFromFileName, r.InclusiveStartFrom = page.last, false
	}
	return nil
}

func (s *pagingFiler) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	n := s.lookups.Add(1)
	if s.lookupErr != nil {
		if err := s.lookupErr(ctx, n, util.FullPath(r.Directory).Child(r.Name)); err != nil {
			return nil, err
		}
	}
	return s.renameRaceFiler.LookupDirectoryEntry(ctx, r)
}

// CreateEntry refuses a new file at a name that has one, as a filer does.
func (s *pagingFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	path := util.NewFullPath(r.Directory, r.Entry.GetName())
	if clauses := r.GetCondition().GetClauses(); len(clauses) == 1 && clauses[0].Kind == filer_pb.WriteCondition_IF_NOT_EXISTS && s.stored(path) != nil {
		return &filer_pb.CreateEntryResponse{Error: "exists", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
	}
	return s.renameRaceFiler.CreateEntry(ctx, r)
}

// movedDirTest is a mount whose kernel has looked up the directory oldDirName, with
// these files in it, and whose filer another client uses as well.
type movedDirTest struct {
	*testing.T
	wfs      *WFS
	srv      *pagingFiler
	dir      uint64
	names    []string
	told     sync.WaitGroup
	answered chan struct{} // closed once the listing has ended
}

func newMovedDirTest(t *testing.T, files int) *movedDirTest {
	t.Helper()
	m := &movedDirTest{T: t, wfs: newInvalidateTestWFS(t), answered: make(chan struct{})}
	m.wfs.option.FilerMountRootPath = "/"
	m.wfs.dhMap = NewDirectoryHandleToInode()
	m.wfs.metaCache.SetDropListingFn(m.wfs.inodeToPath.InvalidateChildrenCache)
	m.wfs.metaCache.SetUncacheFn(m.wfs.inodeToPath.UncacheChildren)
	m.wfs.metaCache.SetRemovedDirFn(m.wfs.noteRemovedDir)
	m.wfs.metaCache.SetDirLeftFn(m.wfs.leftPath)
	m.wfs.inodeToPath.onDirectoryFound = m.wfs.foundDirAgain
	entries := storedDirs("/run", oldDirName)
	entries[oldDirName].Attributes.Inode, entries[oldDirName].CommitTsNs = dirNumber, 1
	for n := range files {
		m.names = append(m.names, fmt.Sprintf("f%05d", n))
		entries[oldDirName.Child(m.names[n])] = &filer_pb.Entry{Name: m.names[n], Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Mtime: 1, Crtime: 1, Inode: 1000 + uint64(n)}}
	}
	m.srv = &pagingFiler{renameRaceFiler: &renameRaceFiler{entries: entries}}
	startFakeFiler(t, m.wfs, m.srv)
	m.dir = 1
	for _, path := range []util.FullPath{"/run", oldDirName} {
		var out fuse.EntryOut
		if code := m.wfs.Lookup(nil, &fuse.InHeader{NodeId: m.dir}, path.Name(), &out); code != fuse.OK {
			t.Fatalf("lookup of %s: %v", path, code)
		}
		m.dir = out.NodeId
	}
	return m
}

// rename has the filer move the directory at from, with all that is in it, and
// returns what applies the events: the one of the directory, and then the others.
func (m *movedDirTest) rename(from, to util.FullPath) (tell func()) {
	m.srv.mu.Lock()
	moved := make(map[util.FullPath]*filer_pb.Entry, len(m.srv.entries))
	for path, entry := range m.srv.entries {
		if path == from || path.IsUnder(from) {
			path = to + path[len(from):]
			entry.Name = path.Name()
		}
		moved[path] = entry
	}
	m.srv.entries = moved
	m.srv.mu.Unlock()
	events := []func(){m.event(from, to, m.srv.stored(to))}
	for _, name := range m.names {
		events = append(events, m.event(from.Child(name), to.Child(name), m.srv.stored(to.Child(name))))
	}
	return func() {
		for _, tell := range events {
			tell()
		}
	}
}

// create has the filer store entry at path, and returns what applies the event.
func (m *movedDirTest) create(path util.FullPath, entry *filer_pb.Entry) (tell func()) {
	m.srv.mu.Lock()
	m.srv.entries[path] = entry
	m.srv.mu.Unlock()
	return m.event("", path, entry)
}

// another has the filer store a new directory where the first one was, with these new
// files in it, and returns what applies the events.
func (m *movedDirTest) another(files ...string) (tell func()) {
	dir := storedDirs(oldDirName)[oldDirName]
	dir.Attributes.Inode = dirNumber + 1
	events := []func(){m.create(oldDirName, dir)}
	for n, name := range files {
		events = append(events, m.create(oldDirName.Child(name), &filer_pb.Entry{Name: name,
			Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Mtime: time.Now().Unix(), Crtime: time.Now().Unix(), Inode: 3000 + uint64(n)}}))
	}
	return func() {
		for _, tell := range events {
			tell()
		}
	}
}

// event returns what applies the event of a rename, or of a removal or a creation if
// one of the paths is empty, of entry.
func (m *movedDirTest) event(from, to util.FullPath, entry *filer_pb.Entry) (tell func()) {
	resp := &filer_pb.SubscribeMetadataResponse{TsNs: time.Now().UnixNano(), EventNotification: &filer_pb.EventNotification{}}
	if to != "" {
		dir, name := to.DirAndName()
		resp.Directory, resp.EventNotification.NewParentPath = dir, dir
		resp.EventNotification.NewEntry = proto.Clone(entry).(*filer_pb.Entry)
		resp.EventNotification.NewEntry.Name = name
	}
	if from != "" {
		dir, name := from.DirAndName()
		resp.Directory = dir
		resp.EventNotification.OldEntry = proto.Clone(entry).(*filer_pb.Entry)
		resp.EventNotification.OldEntry.Name = name
	}
	return func() {
		if err := m.wfs.metaCache.ApplyMetadataResponse(context.Background(), resp, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
			m.Errorf("event %s -> %s: %v", from, to, err)
		}
	}
}

// soon has the events applied a moment later.
func (m *movedDirTest) soon(events ...func()) {
	m.told.Add(1)
	time.AfterFunc(20*time.Millisecond, func() {
		defer m.told.Done()
		for _, tell := range events {
			tell()
		}
	})
}

// Another client renames a directory while a program lists it, and the filer has it
// at the new name before the event is here. All that is in it is listed: an entry
// that is missing without an error is a file the program does not know of.
func TestListingOfADirectoryThatAnotherClientRenames(t *testing.T) {
	const last = util.FullPath("/run/ckpt-1")
	// The kernel has the directory locked, and takes no word on what is in it. So the
	// inode table does not have the rename before the listing ends, and the cache has it.
	untold := func(m *movedDirTest) {
		oldEntry, oldInode := kernelEntryNotify, kernelInodeNotify
		kernelEntryNotify = func(*fuse.Server, uint64, string) fuse.Status { <-m.answered; return fuse.OK }
		kernelInodeNotify = func(*fuse.Server, uint64, int64, int64) fuse.Status { return fuse.OK }
		m.Cleanup(func() { kernelEntryNotify, kernelInodeNotify = oldEntry, oldInode })
		m.wfs.fuseServer = &fuse.Server{}
		m.event(oldDirName+"/tmp", oldDirName+"/f00000", m.srv.stored(oldDirName+"/f00000"))()
		renamed := m.rename(oldDirName, newDirName)
		made := &filer_pb.Entry{Name: "g", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Mtime: 1, Crtime: 1, Inode: 2000}}
		m.names = append(m.names, made.Name)
		renamed()
		m.create(newDirName.Child(made.Name), made)()
	}
	// The filer tells that the directory is not there, and then no more until the event is here.
	silent := func(m *movedDirTest) {
		var told atomic.Bool
		renamed := m.rename(oldDirName, newDirName)
		m.srv.lookups.Store(0)
		m.srv.lookupErr = func(_ context.Context, n int32, _ util.FullPath) error {
			if n == 1 {
				m.soon(renamed, func() { told.Store(true) })
			} else if !told.Load() {
				return errStoreFails
			}
			return nil
		}
	}
	for name, tc := range map[string]struct {
		files  int
		from   int                   // how many of them another handle has listed
		listed []bool                // whether it was listed before, both if nil
		begin  func(m *movedDirTest) // before the listing begins
		path   util.FullPath         // of the directory in the end
	}{
		"before it is read": {files: 3, begin: func(m *movedDirTest) {
			m.soon(m.rename(oldDirName, newDirName))
		}, path: newDirName},
		"before a new handle goes on with it": {files: 5, from: 2, begin: func(m *movedDirTest) {
			m.soon(m.rename(oldDirName, newDirName))
		}, path: newDirName},
		"between two pages of it": {files: filer.PaginationSize + 10, listed: []bool{false}, begin: func(m *movedDirTest) {
			var once sync.Once
			m.srv.pageRead = func(dir util.FullPath) {
				if dir == oldDirName {
					once.Do(func() { m.soon(m.rename(oldDirName, newDirName)) })
				}
			}
		}, path: newDirName},
		"as it is read through": {files: batchSize + 10, begin: func(m *movedDirTest) {
			m.wfs.inodeToPath.MarkDirectoryReadThrough(oldDirName, time.Now())
			var once sync.Once
			m.srv.pageRead = func(dir util.FullPath) {
				if dir == oldDirName {
					once.Do(func() { m.soon(m.rename(oldDirName, newDirName)) })
				}
			}
		}, path: newDirName},
		"and the filer does not say where to":                              {files: 3, listed: []bool{false}, begin: silent, path: newDirName},
		"before a new handle goes on, and the filer does not say where to": {files: 5, from: 2, listed: []bool{false}, begin: silent, path: newDirName},
		"as it is read through, and the filer does not say where to": {files: 3, begin: func(m *movedDirTest) {
			m.wfs.inodeToPath.MarkDirectoryReadThrough(oldDirName, time.Now())
			silent(m)
		}, path: newDirName},
		"and renames it on": {files: 3, begin: func(m *movedDirTest) {
			m.soon(m.rename(oldDirName, newDirName), m.rename(newDirName, last))
		}, path: last},
		"and back": {files: 3, begin: func(m *movedDirTest) {
			m.soon(m.rename(oldDirName, newDirName), func() { m.rename(newDirName, oldDirName)() })
		}, path: oldDirName},
		"and makes another one there": {files: 3, begin: func(m *movedDirTest) {
			m.soon(m.rename(oldDirName, newDirName), m.another())
		}, path: newDirName},
		"and makes another one there, with files in it": {files: 3, begin: func(m *movedDirTest) {
			m.soon(m.rename(oldDirName, newDirName), m.another("a", "g"))
		}, path: newDirName},
		"and makes another one there before a new handle goes on": {files: 5, from: 2, begin: func(m *movedDirTest) {
			m.soon(m.rename(oldDirName, newDirName), m.another("a", "b", "c"))
		}, path: newDirName},
		"and makes another one there before the next page": {files: batchSize + 10, begin: func(m *movedDirTest) {
			m.wfs.inodeToPath.MarkDirectoryReadThrough(oldDirName, time.Now())
			var once sync.Once
			m.srv.pageRead = func(dir util.FullPath) {
				if dir == oldDirName {
					once.Do(func() { m.soon(m.rename(oldDirName, newDirName), m.another("g")) })
				}
			}
		}, path: newDirName},
		"and the kernel is not told before the listing ends": {files: 3, listed: []bool{true}, begin: untold, path: newDirName},
		"nor is it told, and the directory above is not listed": {files: 3, listed: []bool{true}, begin: func(m *movedDirTest) {
			m.wfs.inodeToPath.InvalidateChildrenCache("/run")
			untold(m)
		}, path: newDirName},
		"nor is it told, and the filer says but once that it left": {files: 2*batchSize + 10, from: batchSize, listed: []bool{true}, begin: func(m *movedDirTest) {
			m.wfs.inodeToPath.MarkDirectoryReadThrough(oldDirName, time.Now())
			untold(m)
			var asked atomic.Int32
			m.srv.lookupErr = func(_ context.Context, _ int32, path util.FullPath) error {
				if path == oldDirName && asked.Add(1) > 1 {
					return errStoreFails
				}
				return nil
			}
		}, path: newDirName},
	} {
		if tc.listed == nil {
			tc.listed = []bool{false, true}
		}
		for _, listedBefore := range tc.listed {
			t.Run(fmt.Sprintf("%s, listed before %v", name, listedBefore), func(t *testing.T) {
				m := newMovedDirTest(t, tc.files)
				dhid, _ := m.wfs.AcquireDirectoryHandle()
				if listed := (&listedPlus{}); listedBefore {
					if code := listed.read(m.wfs, m.dir, dhid, true); code != fuse.OK || !slices.Equal(listed.names, m.names) {
						t.Fatalf("listed %d names, %v", len(listed.names), code)
					}
				}
				listed := &listedPlus{}
				if tc.from > 0 {
					dhid, _ = m.wfs.AcquireDirectoryHandle()
					listed.offset = directoryStreamBaseOffset + uint64(tc.from)
				}
				tc.begin(m)
				start, want := time.Now(), m.names[tc.from:]
				if code := listed.read(m.wfs, m.dir, dhid, true); code != fuse.OK || !slices.Equal(listed.names, want) {
					t.Errorf("listed %d of %d names, %v", len(listed.names), len(want), code)
				}
				if took := time.Since(start); took > lostNameWait {
					t.Errorf("it took %v", took)
				}
				close(m.answered)
				m.told.Wait()
				m.wfs.metaCache.WaitForEntryInvalidations()
				checkDirectoryAt(t, m.wfs, m.dir, tc.path)
				m.srv.lookups.Store(0)
				again := &listedPlus{}
				if code := again.read(m.wfs, m.dir, dhid, true); code != fuse.OK || !slices.Equal(again.names, m.names) || m.srv.lookups.Load() > 2 {
					t.Errorf("listed again: %d of %d names, %v, after %d lookups", len(again.names), len(m.names), code, m.srv.lookups.Load())
				}
				if tc.path != newDirName {
					return // the first rename can still be the last that a reply knows of
				}
				for n, node := range listed.nodes {
					// One found before its own event loses the name to the inode the event is about.
					if path, code := m.wfs.inodeToPath.GetPath(node.NodeId); code == fuse.OK && path != newDirName.Child(want[n]) {
						t.Fatalf("%s is at %q", want[n], path)
					}
				}
			})
		}
	}
}

// The listing of a directory that is nowhere ends as that of any removed one, and
// with an error if no event tells: a program would take it for an empty one.
func TestListingOfADirectoryThatIsGone(t *testing.T) {
	remove := func(m *movedDirTest) (tell func()) {
		entry := m.srv.stored(oldDirName)
		m.srv.swapEntries(storedDirs("/run"))
		return m.event(oldDirName, "", entry)
	}
	// The build finds that the directory left, and the lookups after that fail.
	onceLeft := func(m *movedDirTest, fail func(ctx context.Context) error) {
		m.rename(oldDirName, newDirName)
		m.srv.lookups.Store(0)
		m.srv.lookupErr = func(ctx context.Context, n int32, _ util.FullPath) error {
			if n > 1 {
				return fail(ctx)
			}
			return nil
		}
	}
	for name, tc := range map[string]struct {
		begin   func(m *movedDirTest, interrupt func())
		want    fuse.Status
		atLeast time.Duration
	}{
		"removed": {begin: func(m *movedDirTest, _ func()) { m.soon(remove(m)) }, want: fuse.ENOENT},
		"renamed and removed": {begin: func(m *movedDirTest, _ func()) {
			renamed, entry := m.rename(oldDirName, newDirName), m.srv.stored(newDirName)
			m.srv.swapEntries(storedDirs("/run"))
			m.soon(renamed, m.event(newDirName, "", entry))
		}, want: fuse.ENOENT},
		"no event": {begin: func(m *movedDirTest, _ func()) { m.rename(oldDirName, newDirName) }, want: fuse.Status(syscall.ESTALE), atLeast: lostNameWait},
		"no event, and then no answer": {begin: func(m *movedDirTest, _ func()) {
			onceLeft(m, func(context.Context) error { return errStoreFails })
		}, want: fuse.Status(syscall.ESTALE), atLeast: lostNameWait},
		"interrupted": {begin: func(m *movedDirTest, interrupt func()) { m.rename(oldDirName, newDirName); m.soon(interrupt) }, want: fuse.EINTR},
		"interrupted as it waits": {begin: func(m *movedDirTest, interrupt func()) {
			m.wfs.inodeToPath.MarkDirectoryReadThrough(oldDirName, time.Now())
			m.rename(oldDirName, newDirName)
			m.soon(interrupt)
		}, want: fuse.EINTR},
		"interrupted in a lookup that outlasts the wait": {begin: func(m *movedDirTest, interrupt func()) {
			onceLeft(m, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
			time.AfterFunc(lostNameWait*11/10, interrupt)
		}, want: fuse.EINTR, atLeast: lostNameWait},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMovedDirTest(t, 3)
			ctx, interrupt := context.WithCancel(context.Background())
			defer interrupt()
			tc.begin(m, interrupt)
			dhid, _ := m.wfs.AcquireDirectoryHandle()
			start, listed := time.Now(), &listedPlus{}
			in := &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: m.dir}, Fh: uint64(dhid), Offset: directoryStreamBaseOffset, Size: 4096}
			if code := m.wfs.doReadDirectory(ctx, in, listed, true); code != tc.want || len(listed.names) != 0 {
				t.Errorf("listed %v, %v; want %v", listed.names, code, tc.want)
			}
			if took := time.Since(start); took < tc.atLeast || tc.atLeast == 0 && took > lostNameWait {
				t.Errorf("it took %v", took)
			}
			m.told.Wait()
		})
	}
}

// A directory is asked for once if it is empty, or has none but new entries, and else
// not at all. No answer leaves it as listed, and the root of the mount is not asked for.
func TestListingAsksOnlyWhenTheDirectoryCanHaveLeft(t *testing.T) {
	made := func(entry *filer_pb.Entry) { entry.Attributes.Crtime = time.Now().Unix() }
	for name, tc := range map[string]struct {
		files int
		first func(entry *filer_pb.Entry) // what is changed of the first file
		root  bool
		err   error
		asked int32
	}{
		"empty":                          {asked: 1},
		"no answer":                      {asked: 1, err: errStoreFails},
		"with files in it":               {files: 3},
		"with a new file":                {files: 1, first: made, asked: 1},
		"with a new file and no answer":  {files: 1, first: made, asked: 1, err: errStoreFails},
		"with a new file and an old one": {files: 2, first: made},
		"with a file just moved into it": {files: 1, first: func(entry *filer_pb.Entry) { entry.CommitTsNs = time.Now().UnixNano() }, asked: 1},
		"the root":                       {root: true},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMovedDirTest(t, tc.files)
			if tc.first != nil {
				tc.first(m.srv.entries[oldDirName.Child(m.names[0])])
			}
			if tc.root {
				m.dir = 1
				m.srv.swapEntries(nil)
			}
			dhid, _ := m.wfs.AcquireDirectoryHandle()
			m.srv.lookupErr = func(context.Context, int32, util.FullPath) error { return tc.err }
			before, listed := m.srv.lookups.Load(), &listedPlus{}
			if code := listed.read(m.wfs, m.dir, dhid, true); code != fuse.OK || len(listed.names) != tc.files {
				t.Errorf("listed %v, %v", listed.names, code)
			}
			if asked := m.srv.lookups.Load() - before; asked != tc.asked {
				t.Errorf("%d lookups, want %d", asked, tc.asked)
			}
		})
	}
}
