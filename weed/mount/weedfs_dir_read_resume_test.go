package mount

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// offsetSink collects each name with the offset it was sent with, accepting at
// most limit entries per reply.
type offsetSink struct {
	limit, round int
	names        []string
	offsets      []uint64
}

func (s *offsetSink) AddEntry(entry fuse.DirEntry) bool {
	if s.round >= s.limit {
		return false
	}
	s.round++
	s.names = append(s.names, entry.Name)
	s.offsets = append(s.offsets, entry.Off)
	return true
}

func (s *offsetSink) AddEntryPlus(entry fuse.DirEntry) *fuse.EntryOut { return nil }
func (s *offsetSink) TakesLookupRef() bool                            { return true }

// readDirOn reads dir on the handle from offset, in replies of at most
// sinkLimit entries, until the directory ends or atLeast entries came back. It
// returns the names without "." and "..", and the offset each was sent with.
func readDirOn(t *testing.T, wfs *WFS, dir util.FullPath, dhid DirectoryHandleId, offset uint64, sinkLimit, atLeast int) (names []string, offsets []uint64) {
	t.Helper()
	dirInode, found := wfs.inodeToPath.GetInode(dir)
	if !found {
		t.Fatalf("no inode for %s", dir)
	}
	sink := &offsetSink{limit: sinkLimit}
	for reply := 0; reply < 100000; reply++ {
		sink.round = 0
		status := wfs.doReadDirectory(context.Background(), &fuse.ReadIn{
			InHeader: fuse.InHeader{NodeId: dirInode},
			Fh:       uint64(dhid),
			Offset:   offset,
			Size:     1 << 20,
		}, sink, false)
		if status != fuse.OK {
			t.Fatalf("readdir at %d: %v", offset, status)
		}
		if sink.round == 0 {
			break
		}
		offset = sink.offsets[len(sink.offsets)-1]
		if atLeast > 0 && len(sink.names) >= atLeast {
			break
		}
	}
	for i, name := range sink.names {
		if name != "." && name != ".." {
			names = append(names, name)
			offsets = append(offsets, sink.offsets[i])
		}
	}
	return names, offsets
}

// changingFilerServer lists a directory whose names change between listings.
type changingFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu    sync.Mutex
	names []string
}

func (s *changingFilerServer) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	s.mu.Lock()
	names := append([]string(nil), s.names...)
	s.mu.Unlock()
	return (&listingFilerServer{names: names}).ListEntries(req, stream)
}

func (s *changingFilerServer) change(added, removed []string) {
	gone := map[string]bool{}
	for _, name := range removed {
		gone[name] = true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var names []string
	for _, name := range s.names {
		if !gone[name] {
			names = append(names, name)
		}
	}
	s.names = append(names, added...)
	sort.Strings(s.names)
}

// resumeDir is a directory of names nobody touches, behind names another
// client keeps creating and removing, which all sort before them.
type resumeDir struct {
	wfs       *WFS
	dir       util.FullPath
	untouched []string
	// change applies what another client did to the directory: to the meta
	// cache as the metadata subscription does, or to the filer the listing is
	// read through from.
	change func(t *testing.T, added, removed []string)
	// beforeRequest runs ahead of every request that reaches the mount.
	beforeRequest func()
}

const (
	resumeCached       = "cached"
	resumeReadThrough  = "read through"
	resumeTooLargeEach = "too large to cache"
)

var resumeModes = []string{resumeCached, resumeReadThrough, resumeTooLargeEach}

func newResumeDir(t *testing.T, mode string) *resumeDir {
	t.Helper()
	d := &resumeDir{dir: util.FullPath("/d"), beforeRequest: func() {}}
	var names []string
	for i := 0; i < 400; i++ {
		names = append(names, fmt.Sprintf("m-a-%03d", i))
	}
	for i := 0; i < 2000; i++ {
		d.untouched = append(d.untouched, fmt.Sprintf("p%05d", i))
	}
	names = append(names, d.untouched...)

	if mode == resumeCached {
		d.wfs = newPagingWFS(t, d.dir, names, 0)
		tsNs := int64(1000)
		d.change = func(t *testing.T, added, removed []string) {
			t.Helper()
			apply := func(event *filer_pb.EventNotification) {
				tsNs++
				resp := &filer_pb.SubscribeMetadataResponse{Directory: string(d.dir), EventNotification: event, TsNs: tsNs}
				if err := d.wfs.metaCache.ApplyMetadataResponse(context.Background(), resp, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
					t.Fatalf("apply event: %v", err)
				}
			}
			for _, name := range added {
				apply(&filer_pb.EventNotification{NewEntry: &filer_pb.Entry{
					Name:       name,
					Attributes: &filer_pb.FuseAttributes{Crtime: 1, Mtime: 1, FileMode: 0o100644, FileSize: 1},
				}})
			}
			for _, name := range removed {
				apply(&filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: name}})
			}
		}
		return d
	}

	d.wfs = newPagingWFS(t, d.dir, nil, 0)
	server := &changingFilerServer{names: names}
	startFakeFiler(t, d.wfs, server)
	d.change = func(t *testing.T, added, removed []string) { server.change(added, removed) }
	if mode == resumeReadThrough {
		// In read-through mode at every request, as while another listing of
		// the directory is under way.
		d.beforeRequest = func() { d.wfs.inodeToPath.MarkDirectoryReadThrough(d.dir, time.Now()) }
	} else {
		// Every attempt to cache the directory finds it too large, and hands
		// the request over to the filer.
		d.wfs.option.CacheDirMaxEntries = 100
		d.wfs.inodeToPath.InvalidateChildrenCache(d.dir)
	}
	return d
}

// requireUntouchedOnce fails unless listed holds every untouched name exactly
// once, in order, whatever else it holds.
func (d *resumeDir) requireUntouchedOnce(t *testing.T, listed []string) {
	t.Helper()
	untouched := map[string]bool{}
	for _, name := range d.untouched {
		untouched[name] = true
	}
	var got []string
	for _, name := range listed {
		if untouched[name] {
			got = append(got, name)
		}
	}
	requireListing(t, got, d.untouched)
}

var resumeChanges = []struct {
	name           string
	added, removed []string
}{
	{"names added before the position", []string{"m-b-000", "m-b-001", "m-b-002", "m-b-003", "m-b-004"}, nil},
	{"names removed before the position", nil, []string{"m-a-010", "m-a-011", "m-a-012"}},
	{"names renamed before the position", []string{"m-b-000", "m-b-001"}, []string{"m-a-010", "m-a-011"}},
	{"names added after the position", []string{"z-000", "z-001"}, nil},
}

// A pass that stays on its own handle carries on after the last name the
// handle sent, in the cache, read through, and handed over to the filer on
// every request alike: a change between two replies moves none of the names
// nobody touched.
func TestReadDirKeepsItsPlaceWhenNamesChangeBetweenReplies(t *testing.T) {
	for _, mode := range resumeModes {
		for _, change := range resumeChanges {
			t.Run(mode+"/"+change.name, func(t *testing.T) {
				d := newResumeDir(t, mode)
				dhid, _ := d.wfs.AcquireDirectoryHandle()
				defer d.wfs.ReleaseDirectoryHandle(dhid)

				d.beforeRequest()
				names, offsets := readDirOn(t, d.wfs, d.dir, dhid, 0, 64, 1900)
				d.change(t, change.added, change.removed)
				d.beforeRequest()
				rest, _ := readDirOn(t, d.wfs, d.dir, dhid, offsets[len(offsets)-1], 64, 0)

				d.requireUntouchedOnce(t, append(names, rest...))
			})
		}
	}
}

// With FOPEN_CACHE_DIR the kernel keeps a listing and serves the next open of
// the directory from it without asking the mount. When that cache is dropped
// halfway through a pass, as the metadata subscription drops it for a change
// another client made, the kernel asks the pass's own handle, which has listed
// nothing yet, to carry on from the offset it took from the cached listing.
// Whatever was created or removed since that listing was sent, the names nobody
// touched come back exactly once.
func TestReadDirResumesANewHandleAfterTheNameItsOffsetWasSentWith(t *testing.T) {
	for _, mode := range resumeModes {
		for _, change := range resumeChanges {
			t.Run(mode+"/"+change.name, func(t *testing.T) {
				d := newResumeDir(t, mode)

				// The listing the kernel caches.
				first, _ := d.wfs.AcquireDirectoryHandle()
				d.beforeRequest()
				cached, offsets := readDirOn(t, d.wfs, d.dir, first, 0, 64, 0)
				d.wfs.ReleaseDirectoryHandle(first)
				d.requireUntouchedOnce(t, cached)

				d.change(t, change.added, change.removed)

				// The next pass reads this much from the kernel's cache before
				// the cache is dropped, and the rest from the mount.
				fromCache := sort.SearchStrings(cached, "p01500")
				second, _ := d.wfs.AcquireDirectoryHandle()
				defer d.wfs.ReleaseDirectoryHandle(second)
				d.beforeRequest()
				rest, _ := readDirOn(t, d.wfs, d.dir, second, offsets[fromCache-1], 64, 0)

				d.requireUntouchedOnce(t, append(cached[:fromCache:fromCache], rest...))
			})
		}
	}
}

// A seekdir back to a position the handle has already dropped the entries of
// starts the handle over. It carries on after the name that position was sent
// with, not after as many entries as the directory now has before it.
func TestReadDirSeeksBackToTheNameAnOffsetWasSentWith(t *testing.T) {
	for _, mode := range []string{resumeCached, resumeReadThrough} {
		for _, change := range resumeChanges {
			t.Run(mode+"/"+change.name, func(t *testing.T) {
				d := newResumeDir(t, mode)
				dhid, dh := d.wfs.AcquireDirectoryHandle()
				defer d.wfs.ReleaseDirectoryHandle(dhid)

				// Read most of the directory, remembering a position on the
				// way as telldir does.
				d.beforeRequest()
				names, offsets := readDirOn(t, d.wfs, d.dir, dhid, 0, 64, 2000)
				told := sort.SearchStrings(names, "p00500")
				if dh.entryStreamOffset <= offsets[told] {
					t.Fatalf("the handle still holds offset %d: its entries start at %d", offsets[told], dh.entryStreamOffset)
				}

				d.change(t, change.added, change.removed)

				d.beforeRequest()
				rest, _ := readDirOn(t, d.wfs, d.dir, dhid, offsets[told], 64, 0)
				d.requireUntouchedOnce(t, append(names[:told+1:told+1], rest...))
			})
		}
	}
}

// A seekdir ahead of everything a handle holds, to a position another listing
// sent, carries on after the name that position was sent with.
func TestReadDirSeeksAheadToTheNameAnOffsetWasSentWith(t *testing.T) {
	for _, mode := range []string{resumeCached, resumeReadThrough} {
		for _, change := range resumeChanges {
			t.Run(mode+"/"+change.name, func(t *testing.T) {
				d := newResumeDir(t, mode)

				first, _ := d.wfs.AcquireDirectoryHandle()
				d.beforeRequest()
				listed, offsets := readDirOn(t, d.wfs, d.dir, first, 0, 64, 0)
				d.wfs.ReleaseDirectoryHandle(first)

				d.change(t, change.added, change.removed)

				dhid, dh := d.wfs.AcquireDirectoryHandle()
				defer d.wfs.ReleaseDirectoryHandle(dhid)
				d.beforeRequest()
				readDirOn(t, d.wfs, d.dir, dhid, 0, 64, 1)
				told := sort.SearchStrings(listed, "p01500")
				if held := dh.entryStreamOffset + uint64(len(dh.entryStream)); held+1 >= offsets[told] {
					t.Fatalf("the handle holds up to offset %d, not short of %d", held, offsets[told])
				}

				d.beforeRequest()
				rest, _ := readDirOn(t, d.wfs, d.dir, dhid, offsets[told], 64, 0)
				d.requireUntouchedOnce(t, append(listed[:told+1:told+1], rest...))
			})
		}
	}
}

// A resume by name that failed leaves its handle holding nothing. An offset
// with no name on record is then counted from the directory's first child, not
// from the offset the failed resume started at.
func TestReadDirCountsAnUnrecordedOffsetFromTheFirstChild(t *testing.T) {
	d := newResumeDir(t, resumeReadThrough)
	dirInode, _ := d.wfs.inodeToPath.GetInode(d.dir)

	first, _ := d.wfs.AcquireDirectoryHandle()
	d.beforeRequest()
	listed, offsets := readDirOn(t, d.wfs, d.dir, first, 0, 64, 0)
	d.wfs.ReleaseDirectoryHandle(first)

	dhid, _ := d.wfs.AcquireDirectoryHandle()
	defer d.wfs.ReleaseDirectoryHandle(dhid)
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	d.beforeRequest()
	if status := d.wfs.doReadDirectory(canceled, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: dirInode},
		Fh:       uint64(dhid),
		Offset:   offsets[sort.SearchStrings(listed, "p00500")],
		Size:     1 << 20,
	}, &offsetSink{limit: 64}, false); status == fuse.OK {
		t.Fatal("a readdir with a canceled context succeeded")
	}

	d.wfs.listedNames.forget(dirInode)
	told := sort.SearchStrings(listed, "p01500")
	d.beforeRequest()
	rest, _ := readDirOn(t, d.wfs, d.dir, dhid, offsets[told], 64, 0)
	d.requireUntouchedOnce(t, append(listed[:told+1:told+1], rest...))
}

// A whole batch of expired children between a handle's position and the next
// live one does not end the listing there: an empty reply would.
func TestReadDirResumesPastABatchOfExpiredChildren(t *testing.T) {
	dir := util.FullPath("/d")
	var expired []string
	for i := 0; i < 2*batchSize; i++ {
		expired = append(expired, fmt.Sprintf("m%05d", i))
	}
	wfs := newPagingWFS(t, dir, expired, 30)
	now := time.Now()
	for _, name := range []string{"a", "z"} {
		child := dir.Child(name)
		if err := wfs.metaCache.InsertEntry(context.Background(), &filer.Entry{
			FullPath: child,
			Attr:     filer.Attr{Mode: 0o644, Mtime: now, Crtime: now, FileSize: 1, Inode: child.AsInode(now.Unix())},
		}, 0); err != nil {
			t.Fatalf("insert %s: %v", name, err)
		}
	}

	first, _ := wfs.AcquireDirectoryHandle()
	listed, offsets := readDirOn(t, wfs, dir, first, 0, 64, 0)
	wfs.ReleaseDirectoryHandle(first)
	requireListing(t, listed, []string{"a", "z"})

	second, _ := wfs.AcquireDirectoryHandle()
	defer wfs.ReleaseDirectoryHandle(second)
	rest, _ := readDirOn(t, wfs, dir, second, offsets[0], 64, 0)
	requireListing(t, rest, []string{"z"})
}

// A seekdir past the end of a handle that listed the whole directory, to a
// position a later and longer listing sent, carries on after the name that
// position was sent with.
func TestReadDirSeeksPastTheEndOfAFinishedHandle(t *testing.T) {
	for _, mode := range []string{resumeCached, resumeReadThrough} {
		t.Run(mode, func(t *testing.T) {
			d := newResumeDir(t, mode)
			dhid, dh := d.wfs.AcquireDirectoryHandle()
			defer d.wfs.ReleaseDirectoryHandle(dhid)
			d.beforeRequest()
			readDirOn(t, d.wfs, d.dir, dhid, 0, 64, 0)
			if !dh.isFinished {
				t.Fatal("the handle did not reach the end of the directory")
			}

			added := []string{"z-000", "z-001", "z-002"}
			d.change(t, added, nil)
			later, _ := d.wfs.AcquireDirectoryHandle()
			d.beforeRequest()
			listed, offsets := readDirOn(t, d.wfs, d.dir, later, 0, 64, 0)
			d.wfs.ReleaseDirectoryHandle(later)

			told := sort.SearchStrings(listed, added[0])
			d.beforeRequest()
			rest, _ := readDirOn(t, d.wfs, d.dir, dhid, offsets[told], 64, 0)
			requireListing(t, rest, added[1:])
		})
	}
}

// A canceled request stops after the batch it is listing rather than going on
// through every expired child behind it.
func TestReadDirStopsListingExpiredChildrenWhenCanceled(t *testing.T) {
	dir := util.FullPath("/d")
	var expired []string
	for i := 0; i < 2*batchSize; i++ {
		expired = append(expired, fmt.Sprintf("m%05d", i))
	}
	wfs := newPagingWFS(t, dir, expired, 30)
	dirInode, _ := wfs.inodeToPath.GetInode(dir)
	dhid, _ := wfs.AcquireDirectoryHandle()
	defer wfs.ReleaseDirectoryHandle(dhid)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	status := wfs.doReadDirectory(canceled, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: dirInode},
		Fh:       uint64(dhid),
		Offset:   directoryStreamBaseOffset,
		Size:     1 << 20,
	}, &offsetSink{limit: 64}, false)
	if status != fuse.EINTR {
		t.Fatalf("a canceled readdir returned %v, want %v", status, fuse.EINTR)
	}
}
