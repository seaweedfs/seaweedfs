package mount

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// pagingSink collects names, accepting at most limit per round the way a kernel
// reply buffer does.
type pagingSink struct {
	limit   int
	names   []string
	lastOff uint64
	round   int
}

func (s *pagingSink) AddEntry(entry fuse.DirEntry) bool {
	if s.round >= s.limit {
		return false
	}
	s.round++
	s.names = append(s.names, entry.Name)
	s.lastOff = entry.Off
	return true
}

func (s *pagingSink) AddEntryPlus(entry fuse.DirEntry) *fuse.EntryOut { return nil }
func (s *pagingSink) TakesLookupRef() bool                            { return true }

func newPagingWFS(tb testing.TB, dir util.FullPath, names []string, ttlSec int32) *WFS {
	tb.Helper()
	uidGidMapper, err := meta_cache.NewUidGidMapper("", "")
	if err != nil {
		tb.Fatalf("uid/gid mapper: %v", err)
	}
	root := util.FullPath("/")
	wfs := &WFS{
		option: &Option{
			ChunkSizeLimit: 1024, ConcurrentReaders: 1, VolumeServerAccess: "filerProxy",
			FilerAddresses:     []pb.ServerAddress{pb.NewServerAddressWithGrpcPort("127.0.0.1:1", 1)},
			GrpcDialOption:     grpc.WithTransportCredentials(insecure.NewCredentials()),
			FilerMountRootPath: "/", MountUid: 99, MountGid: 100, MountMode: 0o777,
			MountMtime: time.Now(), MountCtime: time.Now(), UidGidMapper: uidGidMapper,
		},
		signature: 1, inodeToPath: NewInodeToPath(root, 0),
		fhMap: NewFileHandleToInode(), dhMap: NewDirectoryHandleToInode(),
		fhLockTable: util.NewLockTable[FileHandleId](), hardLinkLockTable: util.NewLockTable[string](),
	}
	wfs.metaCache = meta_cache.NewMetaCache(
		filepath.Join(tb.TempDir(), "meta"), uidGidMapper, root, false,
		func(p util.FullPath) { wfs.inodeToPath.MarkChildrenCached(p) },
		func(p util.FullPath) bool { return wfs.inodeToPath.IsChildrenCached(p) },
		func(meta_cache.EntryInvalidation) {}, nil,
	)
	tb.Cleanup(wfs.metaCache.Shutdown)

	now := time.Now()
	ctx := context.Background()
	if err := wfs.metaCache.InsertEntry(ctx, &filer.Entry{
		FullPath: dir,
		Attr:     filer.Attr{Mode: os.ModeDir | 0o755, Mtime: now, Crtime: now},
	}, 0); err != nil {
		tb.Fatalf("insert dir: %v", err)
	}
	for _, name := range names {
		child := dir.Child(name)
		attr := filer.Attr{Mode: 0o644, Mtime: now, Crtime: now, FileSize: 1, Inode: child.AsInode(now.Unix())}
		if ttlSec > 0 {
			// Expired well in the past, so the meta cache drops it after the
			// store has already counted it against the limit.
			attr.TtlSec = ttlSec
			attr.Crtime = now.Add(-time.Duration(ttlSec+60) * time.Second)
		}
		if err := wfs.metaCache.InsertEntry(ctx, &filer.Entry{FullPath: child, Attr: attr}, 0); err != nil {
			tb.Fatalf("insert %s: %v", name, err)
		}
	}
	wfs.inodeToPath.MarkChildrenCached(root)
	wfs.inodeToPath.Lookup(dir, now.Unix(), true, false, 0, true)
	wfs.inodeToPath.MarkChildrenCached(dir)
	return wfs
}

// TestReadDirResumePastShrunkDirectory covers a client resuming a fresh handle
// at a cookie from an earlier, larger listing. The directory has since shrunk
// past that offset, and the readdir used to fall back to listing from the first
// child again, handing back names the client had already consumed.
func TestReadDirResumePastShrunkDirectory(t *testing.T) {
	dir := util.FullPath("/d")
	var names []string
	for i := 0; i < 100; i++ {
		names = append(names, fmt.Sprintf("f%03d", i))
	}
	wfs := newPagingWFS(t, dir, names, 0)
	dirInode, _ := wfs.inodeToPath.GetInode(dir)

	dhid, _ := wfs.AcquireDirectoryHandle()
	defer wfs.ReleaseDirectoryHandle(dhid)

	sink := &pagingSink{limit: 4096}
	status := wfs.doReadDirectory(context.Background(), &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: dirInode},
		Fh:       uint64(dhid),
		Offset:   152, // past the end of a directory that now holds 100
		Size:     1 << 20,
	}, sink, false)
	if status != fuse.OK {
		t.Fatalf("readdir: %v", status)
	}
	if len(sink.names) != 0 {
		t.Errorf("resuming past the end returned %d entries (first %q), want none", len(sink.names), sink.names[0])
	}
}

// TestReadDirWithExpiredEntries covers a batch the store fills to the limit but
// whose entries the meta cache then drops as expired. The post-filter count used
// to be read as end-of-directory, silently hiding every later child.
func TestReadDirWithExpiredEntries(t *testing.T) {
	dir := util.FullPath("/d")
	// One full store batch of entries that all expire, then live ones behind
	// them. Nothing survives the first batch, which is the case that latched.
	var names []string
	for i := 0; i < batchSize; i++ {
		names = append(names, fmt.Sprintf("a%05d", i))
	}
	wfs := newPagingWFS(t, dir, names, 30)

	live := []string{"z001", "z002", "z003"}
	now := time.Now()
	for _, name := range live {
		child := dir.Child(name)
		if err := wfs.metaCache.InsertEntry(context.Background(), &filer.Entry{
			FullPath: child,
			Attr:     filer.Attr{Mode: 0o644, Mtime: now, Crtime: now, FileSize: 1, Inode: child.AsInode(now.Unix())},
		}, 0); err != nil {
			t.Fatalf("insert %s: %v", name, err)
		}
	}

	dirInode, _ := wfs.inodeToPath.GetInode(dir)
	dhid, _ := wfs.AcquireDirectoryHandle()
	defer wfs.ReleaseDirectoryHandle(dhid)

	sink := &pagingSink{limit: 4096}
	var offset uint64
	for round := 0; round < 20; round++ {
		sink.round = 0
		status := wfs.doReadDirectory(context.Background(), &fuse.ReadIn{
			InHeader: fuse.InHeader{NodeId: dirInode},
			Fh:       uint64(dhid),
			Offset:   offset,
			Size:     1 << 20,
		}, sink, false)
		if status != fuse.OK {
			t.Fatalf("readdir: %v", status)
		}
		if sink.lastOff <= offset {
			break
		}
		offset = sink.lastOff
	}

	var seen []string
	for _, n := range sink.names {
		if n != "." && n != ".." {
			seen = append(seen, n)
		}
	}
	if len(seen) != len(live) {
		t.Fatalf("listed %d entries %v, want the %d live ones %v", len(seen), seen, len(live), live)
	}
}

// TestReadDirTrimsConsumedEntries checks that a walk does not accumulate the
// whole directory in the handle. Offsets index into the stream from
// entryStreamOffset, so the two have to advance together or the listing
// silently misaligns.
func TestReadDirTrimsConsumedEntries(t *testing.T) {
	dir := util.FullPath("/d")
	const total = 5000
	var names []string
	for i := 0; i < total; i++ {
		names = append(names, fmt.Sprintf("f%05d", i))
	}
	wfs := newPagingWFS(t, dir, names, 0)
	dirInode, _ := wfs.inodeToPath.GetInode(dir)

	dhid, dh := wfs.AcquireDirectoryHandle()
	defer wfs.ReleaseDirectoryHandle(dhid)

	// A small sink forces many rounds, which is when the stream would grow.
	sink := &pagingSink{limit: 64}
	var offset uint64
	var seen []string
	peak := 0
	for round := 0; round < 500; round++ {
		sink.round = 0
		before := len(sink.names)
		status := wfs.doReadDirectory(context.Background(), &fuse.ReadIn{
			InHeader: fuse.InHeader{NodeId: dirInode},
			Fh:       uint64(dhid),
			Offset:   offset,
			Size:     1 << 20,
		}, sink, false)
		if status != fuse.OK {
			t.Fatalf("readdir: %v", status)
		}
		if n := len(dh.entryStream); n > peak {
			peak = n
		}
		if len(sink.names) == before || sink.lastOff <= offset {
			break
		}
		offset = sink.lastOff
	}
	for _, n := range sink.names {
		if n != "." && n != ".." {
			seen = append(seen, n)
		}
	}

	if len(seen) != total {
		t.Fatalf("listed %d entries, want %d", len(seen), total)
	}
	for i, name := range seen {
		if want := fmt.Sprintf("f%05d", i); name != want {
			t.Fatalf("entry %d is %q, want %q -- trimming misaligned the offsets", i, name, want)
		}
	}
	// Without trimming the handle ends up holding every entry.
	if peak >= total {
		t.Errorf("handle held %d entries at peak, want well under the %d in the directory", peak, total)
	}
}

// listingFilerServer serves a fixed, sorted child list the way the filer
// paginates one.
type listingFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	names []string
}

func (s *listingFilerServer) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	var sent uint32
	for _, name := range s.names {
		if name < req.StartFromFileName || (name == req.StartFromFileName && !req.InclusiveStartFrom) {
			continue
		}
		if req.Limit > 0 && sent >= req.Limit {
			break
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: &filer_pb.Entry{
			Name:       name,
			Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, FileSize: 1},
		}}); err != nil {
			return err
		}
		sent++
	}
	return nil
}

// TestReadDirDirectTrimsConsumedEntries is the same check for a directory read
// through to the filer. That path is taken precisely for directories too big to
// cache, so holding the whole walk in the handle is where a listing turns into
// gigabytes of resident memory.
func TestReadDirDirectTrimsConsumedEntries(t *testing.T) {
	dir := util.FullPath("/d")
	const total = 5000
	var names []string
	for i := 0; i < total; i++ {
		names = append(names, fmt.Sprintf("f%05d", i))
	}
	wfs := newPagingWFS(t, dir, nil, 0)
	startFakeFiler(t, wfs, &listingFilerServer{names: names})
	dirInode, _ := wfs.inodeToPath.GetInode(dir)
	if !wfs.inodeToPath.MarkDirectoryReadThrough(dir, time.Now()) {
		t.Fatal("directory did not enter read-through mode")
	}

	dhid, dh := wfs.AcquireDirectoryHandle()
	defer wfs.ReleaseDirectoryHandle(dhid)

	sink := &pagingSink{limit: 64}
	var offset uint64
	var seen []string
	peak := 0
	for round := 0; round < 500; round++ {
		sink.round = 0
		before := len(sink.names)
		status := wfs.doReadDirectory(context.Background(), &fuse.ReadIn{
			InHeader: fuse.InHeader{NodeId: dirInode},
			Fh:       uint64(dhid),
			Offset:   offset,
			Size:     1 << 20,
		}, sink, false)
		if status != fuse.OK {
			t.Fatalf("readdir: %v", status)
		}
		if n := len(dh.entryStream); n > peak {
			peak = n
		}
		if len(sink.names) == before || sink.lastOff <= offset {
			break
		}
		offset = sink.lastOff
	}
	for _, n := range sink.names {
		if n != "." && n != ".." {
			seen = append(seen, n)
		}
	}

	if len(seen) != total {
		t.Fatalf("listed %d entries, want %d", len(seen), total)
	}
	for i, name := range seen {
		if want := fmt.Sprintf("f%05d", i); name != want {
			t.Fatalf("entry %d is %q, want %q -- trimming misaligned the offsets", i, name, want)
		}
	}
	if peak >= total {
		t.Errorf("handle held %d entries at peak, want well under the %d in the directory", peak, total)
	}
}

// The table has to key on the sanitized name, not the stored bytes.
func TestReadDirPlusSanitizedName(t *testing.T) {
	dir := util.FullPath("/images")
	const rawName = "bad\xffname.jpg"
	wfs := newPagingWFS(t, dir, []string{"good.jpg", rawName}, 0)
	dirInode, _ := wfs.inodeToPath.GetInode(dir)

	sink := &benchSink{plus: true, takesRef: true, sinkLimit: 16}
	if got := walkOnce(t, wfs, dirInode, sink, false); got != 4 {
		t.Fatalf("listed %d entries, want 4 (. .. and two children)", got)
	}

	sanitized := dir.Child(util.SanitizeUTF8Name(rawName))
	if !wfs.inodeToPath.HasPath(sanitized) {
		t.Errorf("%s not in the inode table", sanitized)
	}
	if wfs.inodeToPath.HasPath(dir.Child(rawName)) {
		t.Errorf("%s keyed on the unsanitized name", dir.Child(rawName))
	}
}

// A listing that began from the cache hands over to the filer when the
// directory stops being cacheable partway: here its cached listing is dropped
// and the rebuild finds it too large. The hand-over resumed the direct walk at
// the request's offset, so the entries the cached walk had just put in the same
// reply were sent again and the client saw names twice. A full cache disk
// takes the same hand-over on every request.
func TestReadDirHandOverToTheFilerMidWalkSendsEachNameOnce(t *testing.T) {
	dir := util.FullPath("/d")
	const total = 2500
	var names []string
	for i := 0; i < total; i++ {
		names = append(names, fmt.Sprintf("f%05d", i))
	}
	// The cache holds the first 1500 names, the filer all of them: a walk
	// that lists every name finished from the filer.
	wfs := newPagingWFS(t, dir, names[:1500], 0)
	wfs.option.CacheDirMaxEntries = 100
	startFakeFiler(t, wfs, &listingFilerServer{names: names})
	dirInode, _ := wfs.inodeToPath.GetInode(dir)

	dhid, _ := wfs.AcquireDirectoryHandle()
	defer wfs.ReleaseDirectoryHandle(dhid)

	sink := &pagingSink{limit: 64}
	var offset uint64
	dropped := false
	for round := 0; round < 1000; round++ {
		sink.round = 0
		before := len(sink.names)
		status := wfs.doReadDirectory(context.Background(), &fuse.ReadIn{
			InHeader: fuse.InHeader{NodeId: dirInode},
			Fh:       uint64(dhid),
			Offset:   offset,
			Size:     1 << 20,
		}, sink, false)
		if status != fuse.OK {
			t.Fatalf("readdir: %v", status)
		}
		if !dropped {
			// The cached listing goes away after the first reply.
			wfs.inodeToPath.InvalidateChildrenCache(dir)
			dropped = true
		}
		if len(sink.names) == before || sink.lastOff <= offset {
			break
		}
		offset = sink.lastOff
	}

	seen := map[string]int{}
	var listed []string
	for _, n := range sink.names {
		if n == "." || n == ".." {
			continue
		}
		seen[n]++
		listed = append(listed, n)
	}
	for n, count := range seen {
		if count > 1 {
			t.Errorf("%s listed %d times", n, count)
		}
	}
	if len(seen) != total {
		t.Fatalf("listed %d distinct names (%d in all), want %d", len(seen), len(listed), total)
	}
}

// listWholeDirectory lists dir through one handle in replies of at most
// sinkLimit entries, calling afterReply after each, and returns the names in
// listing order without "." and "..".
func listWholeDirectory(t *testing.T, wfs *WFS, dir util.FullPath, sinkLimit int, afterReply func(reply int)) []string {
	t.Helper()
	return listDirectoryFrom(t, wfs, dir, 0, sinkLimit, afterReply)
}

// listDirectoryFrom is listWholeDirectory for a handle that starts at offset.
func listDirectoryFrom(t *testing.T, wfs *WFS, dir util.FullPath, offset uint64, sinkLimit int, afterReply func(reply int)) []string {
	t.Helper()
	dirInode, found := wfs.inodeToPath.GetInode(dir)
	if !found {
		t.Fatalf("no inode for %s", dir)
	}
	dhid, _ := wfs.AcquireDirectoryHandle()
	defer wfs.ReleaseDirectoryHandle(dhid)

	sink := &pagingSink{limit: sinkLimit}
	for reply := 0; reply < 100000; reply++ {
		sink.round = 0
		before := len(sink.names)
		status := wfs.doReadDirectory(context.Background(), &fuse.ReadIn{
			InHeader: fuse.InHeader{NodeId: dirInode},
			Fh:       uint64(dhid),
			Offset:   offset,
			Size:     1 << 20,
		}, sink, false)
		if status != fuse.OK {
			t.Fatalf("readdir: %v", status)
		}
		if afterReply != nil {
			afterReply(reply)
		}
		if len(sink.names) == before || sink.lastOff <= offset {
			break
		}
		offset = sink.lastOff
	}
	var names []string
	for _, name := range sink.names {
		if name != "." && name != ".." {
			names = append(names, name)
		}
	}
	return names
}

// requireListing fails unless got is want: every name once, in order.
func requireListing(t *testing.T, got, want []string) {
	t.Helper()
	if slices.Equal(got, want) {
		return
	}
	seen := map[string]int{}
	for _, name := range got {
		seen[name]++
	}
	var twice, missing []string
	for name, count := range seen {
		if count > 1 {
			twice = append(twice, name)
		}
	}
	for _, name := range want {
		if seen[name] == 0 {
			missing = append(missing, name)
		}
	}
	sort.Strings(twice)
	first := func(names []string) []string {
		if len(names) > 5 {
			return names[:5]
		}
		return names
	}
	t.Fatalf("listed %d names, want %d; listed more than once: %d %v; missing: %d %v", len(got), len(want), len(twice), first(twice), len(missing), first(missing))
}

// createUnflushed leaves dir/name as Create leaves a file before its first
// flush: a placeholder in the local store, and an open handle with dirty
// metadata.
func createUnflushed(t *testing.T, wfs *WFS, dir util.FullPath, name string) {
	t.Helper()
	path := dir.Child(name)
	now := time.Now()
	inode := wfs.inodeToPath.Lookup(path, now.Unix(), false, false, 0, true)
	entry := &filer_pb.Entry{
		Name:       name,
		Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Mtime: now.Unix(), Crtime: now.Unix(), Inode: inode},
	}
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry(string(dir), entry), 0); err != nil {
		t.Fatalf("insert placeholder %s: %v", path, err)
	}
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, entry, 0, 0)
	fh.dirtyMetadata.Store(true)
	t.Cleanup(fh.dirtyPages.Destroy)
}

// A directory read through from the filer lists the files this mount created
// and has not flushed, as a cached listing does, though the filer has none of
// them yet: each once and in name order, wherever it falls among the filer's
// pages. One the filer has by now is listed once.
func TestReadDirReadThroughListsUnflushedCreates(t *testing.T) {
	dir := util.FullPath("/d")
	var filerNames []string
	for i := 0; i < 2500; i++ {
		filerNames = append(filerNames, fmt.Sprintf("f%05d", i))
	}
	// Before the first page, right after a page's last name, inside a page, a
	// name the filer has by now, and past the last page.
	unflushed := []string{"a-new", "f00999x", "f01500x", "f02000", "z-new"}
	want := append(append([]string{}, filerNames...), "a-new", "f00999x", "f01500x", "z-new")
	sort.Strings(want)

	for _, sinkLimit := range []int{64, 5000} {
		t.Run(fmt.Sprintf("replies of %d", sinkLimit), func(t *testing.T) {
			wfs := newPagingWFS(t, dir, nil, 0)
			wfs.metaCache.SetPinnedChildFn(wfs.isLocalOnlyEntry)
			startFakeFiler(t, wfs, &listingFilerServer{names: filerNames})
			for _, name := range unflushed {
				createUnflushed(t, wfs, dir, name)
			}
			// Too large to cache: listings read it through.
			wfs.inodeToPath.MarkDirectoryReadThrough(dir, time.Now())
			requireListing(t, listWholeDirectory(t, wfs, dir, sinkLimit, nil), want)
		})
	}
}

// The mount's root read through from the filer. The loader leaves out the
// hidden system entries, etc and topics, so a full page from the filer that
// held one came back short and was taken for the end of the directory.
func TestReadDirReadThroughRootPastHiddenEntries(t *testing.T) {
	root := util.FullPath("/")
	var visible []string
	for _, prefix := range []string{"d", "s", "u"} {
		for i := 0; i < 500; i++ {
			visible = append(visible, fmt.Sprintf("%s%04d", prefix, i))
		}
	}
	// etc falls inside the first page of 1000, topics inside the second.
	filerNames := append([]string{"etc", "topics"}, visible...)
	sort.Strings(filerNames)

	wfs := newPagingWFS(t, "/x", nil, 0)
	startFakeFiler(t, wfs, &listingFilerServer{names: filerNames})
	wfs.inodeToPath.MarkDirectoryReadThrough(root, time.Now())
	requireListing(t, listWholeDirectory(t, wfs, root, 5000, nil), visible)
}

// A listing walking the cache hands over to the filer when a section of the
// directory changed so much that refreshing it would list more than a
// refresh may (ErrRefreshRangeTooLarge). That hand-over, too, resumed at the
// request's offset and sent again the entries the cached walk had just put in
// the reply.
func TestReadDirHandOverOnOvergrownSectionSendsEachNameOnce(t *testing.T) {
	ctx := context.Background()
	dir := util.FullPath("/d")
	var cached, filerNames, burst []string
	for i := 0; i < 2000; i++ {
		cached = append(cached, fmt.Sprintf("f%05d", i))
	}
	// Far more than one refresh may list.
	for i := 0; i < 6000; i++ {
		filerNames = append(filerNames, fmt.Sprintf("f%05d", i))
	}
	// Enough changes in one go to make a section stale.
	for i := 0; i < 64; i++ {
		burst = append(burst, fmt.Sprintf("g-%03d", i))
	}
	filerNames = append(filerNames, burst...)

	wfs := newPagingWFS(t, dir, cached, 0)
	startFakeFiler(t, wfs, &listingFilerServer{names: filerNames})
	// One section over the directory, as a build of it leaves.
	if err := wfs.metaCache.BeginDirectoryBuild(ctx, dir); err != nil {
		t.Fatalf("begin build: %v", err)
	}
	if err := wfs.metaCache.CompleteDirectoryBuild(ctx, dir, 1000, nil); err != nil {
		t.Fatalf("complete build: %v", err)
	}

	got := listWholeDirectory(t, wfs, dir, 64, func(reply int) {
		if reply != 0 {
			return
		}
		// After the first reply other clients create a burst of files: the
		// section goes stale, and refreshing it would list too much.
		for i, name := range burst {
			resp := &filer_pb.SubscribeMetadataResponse{
				Directory: string(dir),
				EventNotification: &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{
					Name:       name,
					Attributes: &filer_pb.FuseAttributes{Crtime: 1, Mtime: 1, FileMode: 0o100644, FileSize: 1},
				}},
				TsNs: 2000 + int64(i),
			}
			if err := wfs.metaCache.ApplyMetadataResponse(ctx, resp, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
				t.Fatalf("apply %s: %v", name, err)
			}
		}
	})
	requireListing(t, got, filerNames)
}

// droppingFilerServer lets the cached listing go when it is asked to list.
type droppingFilerServer struct {
	listingFilerServer
	once sync.Once
	drop func()
}

func (s *droppingFilerServer) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	s.once.Do(s.drop)
	return s.listingFilerServer.ListEntries(req, stream)
}

// A request finds the directory cached and first refreshes a part of the listing
// that many changes have made stale. Meanwhile the cached listing expires and is
// wiped, for another program that lists the directory. The end of the empty
// cache was taken for the end of the directory, and names were missing.
func TestReadDirOfAListingDroppedMeanwhile(t *testing.T) {
	ctx := context.Background()
	dir := util.FullPath("/d")
	var names []string
	for i := 0; i < 2000; i++ {
		names = append(names, fmt.Sprintf("f%05d", i))
	}
	for _, tc := range []struct {
		name    string
		first   int // the handle starts at this name
		replies int // before the listing goes
	}{
		{"before the first reply", 0, 0},
		{"between two replies", 0, 3},
		{"for a handle that starts in the middle", 500, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newPagingWFS(t, dir, names, 0)
			startFakeFiler(t, wfs, &droppingFilerServer{listingFilerServer: listingFilerServer{names: names}, drop: func() {
				wfs.purgeDirectoryCache(dir)
				waitUntil(t, "the cached listing to go", func() bool { return !wfs.metaCache.IsDirectoryCached(dir) })
			}})
			// One section over the directory, as a build of it leaves.
			if err := wfs.metaCache.BeginDirectoryBuild(ctx, dir); err != nil {
				t.Fatalf("begin build: %v", err)
			}
			if err := wfs.metaCache.CompleteDirectoryBuild(ctx, dir, 1000, nil); err != nil {
				t.Fatalf("complete build: %v", err)
			}
			makeStale := func() { makeListingStale(t, wfs, dir, names) }
			if tc.replies == 0 {
				makeStale()
			}
			from := uint64(0)
			if tc.first > 0 {
				from = directoryStreamBaseOffset + uint64(tc.first)
			}
			requireListing(t, listDirectoryFrom(t, wfs, dir, from, 64, func(reply int) {
				if reply+1 == tc.replies {
					makeStale()
				}
			}), names[tc.first:])
		})
	}
}

// makeListingStale changes the last 64 names after a build at 1000, so that a
// listing refreshes that part from the filer first.
func makeListingStale(t *testing.T, wfs *WFS, dir util.FullPath, names []string) {
	t.Helper()
	for i := range 64 {
		resp := &filer_pb.SubscribeMetadataResponse{
			Directory: string(dir),
			EventNotification: &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{
				Name:       names[len(names)-1-i],
				Attributes: &filer_pb.FuseAttributes{Crtime: 1, Mtime: 1, FileMode: 0o100644, FileSize: 1},
			}},
			TsNs: 2000 + int64(i),
		}
		if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), resp, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
			t.Fatalf("apply: %v", err)
		}
	}
}

// failingFilerServer drops the cached listing and serves one listing, and
// fails every one after it.
type failingFilerServer struct {
	listingFilerServer
	served atomic.Bool
	drop   func()
}

func (s *failingFilerServer) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if s.served.Swap(true) {
		return errors.New("filer went away")
	}
	s.drop()
	return s.listingFilerServer.ListEntries(req, stream)
}

// A READDIRPLUS reply that starts from the cache and that the filer then
// cannot finish never reaches the kernel, which so never forgets the entries
// it carried: their references go back with the failed reply.
func TestFailedReadDirPlusGivesItsLookupsBack(t *testing.T) {
	ctx := context.Background()
	dir := util.FullPath("/d")
	var names []string
	for i := 0; i < 2000; i++ {
		names = append(names, fmt.Sprintf("f%05d", i))
	}
	wfs := newPagingWFS(t, dir, names, 0)
	startFakeFiler(t, wfs, &failingFilerServer{listingFilerServer: listingFilerServer{names: names}, drop: func() {
		wfs.purgeDirectoryCache(dir)
		waitUntil(t, "the cached listing to go", func() bool { return !wfs.metaCache.IsDirectoryCached(dir) })
	}})
	if err := wfs.metaCache.BeginDirectoryBuild(ctx, dir); err != nil {
		t.Fatalf("begin build: %v", err)
	}
	if err := wfs.metaCache.CompleteDirectoryBuild(ctx, dir, 1000, nil); err != nil {
		t.Fatalf("complete build: %v", err)
	}
	dirInode, found := wfs.inodeToPath.GetInode(dir)
	if !found {
		t.Fatalf("no inode for %s", dir)
	}
	dhid, _ := wfs.AcquireDirectoryHandle()
	defer wfs.ReleaseDirectoryHandle(dhid)

	sink := &benchSink{plus: true, takesRef: true, sinkLimit: 64}
	in := &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: dirInode}, Fh: uint64(dhid), Size: 1 << 20}
	if code := wfs.doReadDirectory(ctx, in, sink, true); code != fuse.OK {
		t.Fatalf("first reply: %v", code)
	}
	makeListingStale(t, wfs, dir, names)
	held := inodeTableSize(wfs.inodeToPath)

	in.Offset = sink.lastOff
	sink.reset()
	if code := wfs.doReadDirectory(ctx, in, sink, true); code == fuse.OK {
		t.Fatalf("the reply succeeded with the filer gone")
	}
	if sink.count == 0 {
		t.Fatalf("the failed reply carried no cached entry")
	}
	if got := inodeTableSize(wfs.inodeToPath); got != held {
		t.Errorf("the inode table holds %d inodes after the failed reply, want %d", got, held)
	}
}

// countingListingFilerServer counts the listings it serves.
type countingListingFilerServer struct {
	listingFilerServer
	listings atomic.Int32
}

func (s *countingListingFilerServer) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	s.listings.Add(1)
	return s.listingFilerServer.ListEntries(req, stream)
}

// A page listed from the filer stays on the handle until the client has read
// it. A listing in small replies then lists each filer page once, and merges
// the unflushed creates once per page, rather than again for every reply.
func TestReadDirReadThroughListsEachFilerPageOnce(t *testing.T) {
	dir := util.FullPath("/d")
	var names []string
	for i := 0; i < 2500; i++ {
		names = append(names, fmt.Sprintf("f%05d", i))
	}
	wfs := newPagingWFS(t, dir, nil, 0)
	server := &countingListingFilerServer{listingFilerServer: listingFilerServer{names: names}}
	startFakeFiler(t, wfs, server)
	wfs.inodeToPath.MarkDirectoryReadThrough(dir, time.Now())

	requireListing(t, listWholeDirectory(t, wfs, dir, 64, nil), names)
	// Three pages, and the empty one that finds the end.
	if n := server.listings.Load(); n > 4 {
		t.Errorf("the filer was asked for %d listings, want one per page of %d", n, batchSize)
	}
}
