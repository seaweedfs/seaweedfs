package mount

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// formerTest is an open file that another client replaces.
type formerTest struct {
	*kernelAttrTest
	fh    uint64
	mtime int64
	ends  []*formerEnd // of the handles opened
}

func formerTestEntry(fill byte, size int, mtime int64) *filer_pb.Entry {
	entry := kernelAttrTestEntry(uint64(size), mtime, 0)
	entry.Content = bytes.Repeat([]byte{fill}, size)
	return entry
}

// newFormerTest opens a file of size bytes, all of them fill, which the kernel
// has looked up before.
func newFormerTest(t *testing.T, fill byte, size int) *formerTest {
	f := &formerTest{kernelAttrTest: newKernelAttrTest(t), mtime: 1000}
	t.Cleanup(f.settle) // before newKernelAttrTest's
	f.version++
	if err := f.wfs.metaCache.InsertEntry(t.Context(), filer.FromPbEntry("/dir", formerTestEntry(fill, size, f.mtime)), f.version); err != nil {
		t.Fatalf("store entry: %v", err)
	}
	f.getAttr()
	f.openFile()
	f.fileNotifies()
	return f
}

func (f *formerTest) openFile() {
	f.t.Helper()
	out := &fuse.OpenOut{}
	if status := f.wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: f.inode}, Flags: syscall.O_RDWR}, out); status != fuse.OK {
		f.t.Fatalf("Open: %v", status)
	}
	f.fh = out.Fh
	f.ends = append(f.ends, &f.wfs.GetHandle(FileHandleId(f.fh)).formerEnd)
}

// settle waits for the pages that are being dropped.
func (f *formerTest) settle() {
	for _, end := range f.ends {
		end.awaitDrops(f.t)
	}
}

// awaitDrops waits until no page is being dropped, which calls kernelInodeNotify.
func (f *formerEnd) awaitDrops(t *testing.T) {
	for deadline := time.Now().Add(10 * time.Second); f.dropping(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Error("a page is still being dropped")
			return
		}
	}
}

func (f *formerEnd) dropping() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.pages) > 0 || f.settled != nil
}

func (f *formerTest) replace(fill byte, size int) {
	f.mtime++
	f.apply(&filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: time.Now().UnixNano(), EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: "file"}, NewEntry: formerTestEntry(fill, size, f.mtime), NewParentPath: "/dir", Signatures: []int32{2}}})
}

func (f *formerTest) read(what string, offset, size, flags int, want []byte, wantStatus fuse.Status) {
	f.t.Helper()
	buff := make([]byte, size)
	res, status := f.wfs.Read(make(chan struct{}), &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: f.inode}, Fh: f.fh,
		Offset: uint64(offset), Size: uint32(size), ReadFlags: uint32(flags)}, buff)
	if status != wantStatus {
		f.t.Fatalf("%s: status %v, want %v", what, status, wantStatus)
	}
	if status != fuse.OK {
		return
	}
	if got, _ := res.Bytes(nil); !bytes.Equal(got, want) {
		f.t.Fatalf("%s: %d bytes, %d of them zeros, want %d bytes of %d zeros", what, len(got), bytes.Count(got, []byte{0}), len(want), bytes.Count(want, []byte{0}))
	}
}

func (f *formerTest) former() *formerContent {
	return f.wfs.GetHandle(FileHandleId(f.fh)).former.Load()
}

// Another client makes a file shorter while a program here reads it. The
// kernel goes by the size of the last attribute reply, and hands out zeros
// where an answer is short of it: until it has the new size, what it asks for
// is what the longer file held.
func TestReadOfAFileMadeShorterByAPeer(t *testing.T) {
	const page, was, is = 4096, 300000, 100000
	estale := fuse.Status(syscall.ESTALE)
	a, b := bytes.Repeat([]byte{'a'}, was), bytes.Repeat([]byte{'b'}, is)
	f := newFormerTest(t, 'a', was)
	f.read("before", 131072, 131072, 0, a[:131072], fuse.OK)
	f.replace('b', is)
	f.wantAttrNotify("the peer's change of an open file")

	f.read("within the new file", 0, 65536, 0, b[:65536], fuse.OK)
	f.read("past the new end", 131072, 131072, 0, a[:131072], fuse.OK)
	f.read("across the new end", 65536, 131072, 0, a[:131072], fuse.OK)
	f.read("the page of the new end", is/page*page, page, 0, a[:page], fuse.OK)
	f.read("the last page of the former file", was/page*page, page, 0, a[:was%page], fuse.OK)
	f.read("direct, past the new end", 131072, 131072, fuse.READ_LOCKOWNER, nil, fuse.OK)

	if attr := f.getAttr(); attr.Size != is {
		t.Fatalf("attribute reply size %d, want %d", attr.Size, is)
	}
	f.read("the page of the end the kernel knows", is/page*page, page, 0, b[:is%page], fuse.OK)
	f.read("sent before the reply", 131072, 131072, 0, a[:131072], fuse.OK)
	f.read("a page of it by itself", 131072, page, 0, a[:page], fuse.OK)
	f.read("the page after the end by itself", (is/page+1)*page, page, 0, a[:page], fuse.OK)

	former := f.former()
	former.giveUp()
	f.read("a page past the end a program tries, with the former file gone", 131072, page, 0, nil, fuse.OK)
	f.read("the page after the end, with the former file gone", (is/page+1)*page, page, 0, nil, fuse.OK)
	f.read("with the former file gone", 131072, 131072, 0, nil, estale)
	// The kernel asks again for the first page of a read that failed.
	f.read("a page of it by itself, with the former file gone", 131072, page, 0, nil, estale)
	f.read("the page of the end, with the former file gone", is/page*page, page, 0, b[:is%page], fuse.OK)
	former.late.Store(true)
	f.read("a page past the end, long after", 131072, page, 0, nil, fuse.OK)

	f.wfs.ReleaseHandle(FileHandleId(f.fh))
	f.openFile()
	f.read("opened since", 65536, 131072, 0, b[:is-65536], fuse.OK)
}

// The kernel asks for the page that follows a file of whole pages, to find that
// nothing is there.
func TestReadPastAFileOfWholePagesMadeShorterByAPeer(t *testing.T) {
	const page, is = 4096, 8192
	f := newFormerTest(t, 'a', 300000)
	f.replace('b', is)
	f.getAttr()
	f.read("the page after the end", is, page, 0, nil, fuse.OK)
	f.read("the one after that", is+page, page, 0, bytes.Repeat([]byte{'a'}, page), fuse.OK)
}

// The program that asked for the attributes has to get to run before the kernel
// goes by the new size, so a short answer waits for that.
func TestShortReadWaitsForTheSizeToldLast(t *testing.T) {
	const page, is = 4096, 5000
	f := newFormerTest(t, 'a', 300000)
	told := func() time.Time {
		f.getAttr()
		return f.wfs.GetHandle(FileHandleId(f.fh)).kernelSizeSince.Load().(time.Time)
	}
	f.replace('b', is)
	at := told()
	f.read("the page of the end, right after the reply", page, page, 0, bytes.Repeat([]byte{'b'}, is-page), fuse.OK)
	if passed := time.Since(at); passed < attrReplyTime {
		t.Fatalf("answered %v after the reply, want at least %v", passed, attrReplyTime)
	}
	if again := told(); again != at {
		t.Fatalf("a reply with the same size counts as a new one")
	}
}

// A mapped file is read without its attributes being asked for: what it still
// has cannot be refused for good.
func TestReadOfAMappedFileMadeShorterByAPeer(t *testing.T) {
	const page, is = 4096, 100000
	f := newFormerTest(t, 'a', 300000)
	f.replace('b', is)
	former := f.former()
	former.giveUp()
	f.read("the page of the new end, with the former file gone", is/page*page, page, 0, nil, fuse.Status(syscall.ESTALE))
	former.late.Store(true)
	f.read("the page of the new end, long after", is/page*page, page, 0, bytes.Repeat([]byte{'b'}, is%page), fuse.OK)

	// Shorter once more. What is kept now ends before the kernel takes it to.
	f.replace('c', 50000)
	f.read("the page of the second end", 50000/page*page, page, 0, bytes.Repeat([]byte{'b'}, page), fuse.OK)
	f.read("the last page of the one before", is/page*page, page, 0, nil, fuse.Status(syscall.ESTALE))
	f.read("the page after that", (is/page+1)*page, page, 0, nil, fuse.Status(syscall.ESTALE))
}

// The kernel may go by a longer file than the handle has served, when a reply of
// just before the open fails, or did not come alone.
func TestReadOfAFileOpenedAfterAnUnsureAttrReply(t *testing.T) {
	const page, was, is, now = 4096, 300000, 100000, 50000
	stale := fuse.Status(syscall.ESTALE)
	b, c := bytes.Repeat([]byte{'b'}, page), bytes.Repeat([]byte{'c'}, page)
	for _, tc := range []struct {
		name  string
		apart time.Duration
		fails string // before or after the open
		want  int64
	}{
		{"one that came alone", time.Minute, "", is + 1},
		{"one that fails", time.Minute, "after", kernelSizeUnsure},
		{"one that has failed", time.Minute, "before", kernelSizeUnsure},
		{"two at a time", 0, "", kernelSizeUnsure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFormerTest(t, 'a', was)
			f.wfs.ReleaseHandle(FileHandleId(f.fh))
			f.replace('b', is)
			reply := func(size uint64) { f.wfs.noteKernelAttr(f.inode, &fuse.Attr{Mode: syscall.S_IFREG, Size: size}) }
			reply(was)
			f.advance(tc.apart)
			began := f.wfs.kernelAttrClock()
			reply(is)
			if tc.fails == "before" {
				f.wfs.distrustKernelReply(f.inode, began)
			}
			f.openFile()
			if tc.fails == "after" {
				f.wfs.distrustKernelReply(f.inode, began)
			}
			if told := f.wfs.GetHandle(FileHandleId(f.fh)).kernelSize.Load(); told != tc.want {
				t.Fatalf("the handle takes the kernel's size for %d, want %d", told, tc.want)
			}
			f.replace('c', now)
			f.read("before the end", 0, page, 0, c, fuse.OK)
			f.read("a page past the end", (now/page+1)*page, page, 0, b, fuse.OK)
			if tc.want == kernelSizeUnsure {
				f.read("the page of the end", now/page*page, page, 0, nil, stale)
				f.read("the last page of the one before", is/page*page, page, 0, nil, stale)
			} else {
				f.read("the page of the end", now/page*page, page, 0, b, fuse.OK)
				f.read("the last page of the one before", is/page*page, page, 0, b[:is%page], fuse.OK)
			}
		})
	}
}

// Two replies can still be on their way to the handle when an open finds the
// record of both. Neither makes the size sure again, and the next one does.
func TestAttrRepliesOvertakenByAnOpen(t *testing.T) {
	const was, is = 300000, 100000
	f := newFormerTest(t, 'a', was)
	f.wfs.ReleaseHandle(FileHandleId(f.fh))
	reply := func(size uint64) uint64 {
		f.wfs.noteKernelAttr(f.inode, &fuse.Attr{Mode: syscall.S_IFREG, Size: size})
		return f.wfs.kernelAttrReplies
	}
	first, second := reply(was), reply(is)
	f.openFile()
	told := func(what string, want int64) {
		t.Helper()
		if got := f.wfs.GetHandle(FileHandleId(f.fh)).kernelSize.Load(); got != want {
			t.Fatalf("%s: the handle takes the kernel's size for %d, want %d", what, got, want)
		}
	}
	told("opened", kernelSizeUnsure)
	f.wfs.noteKernelSize(f.inode, is, second)
	told("the second reply", kernelSizeUnsure)
	f.wfs.noteKernelSize(f.inode, was, first)
	told("the first reply", kernelSizeUnsure)
	third := reply(is)
	told("a later reply", is+1)
	f.wfs.noteKernelSize(f.inode, was, third-1)
	told("one from before that", is+1)
}

// A file can grow and be made shorter again before the kernel hears of the one
// or the other. What it asks for then is the file as it is.
func TestReadOfAFileLongerForAMoment(t *testing.T) {
	const size = 10000
	f := newFormerTest(t, 'a', size)
	f.replace('b', 300000)
	f.replace('c', size+100)
	f.read("the whole file, by the size it had", 0, 12288, 0, bytes.Repeat([]byte{'c'}, size+100), fuse.OK)
	f.replace('d', size-100)
	f.read("the whole file, shorter than the kernel knows", 0, 12288, 0, bytes.Repeat([]byte{'c'}, size+100), fuse.OK)
}

// What is written here to a file made shorter is read back.
func TestReadOfAFileMadeShorterAndWrittenHere(t *testing.T) {
	const page, is = 4096, 5000
	f := newFormerTest(t, 'a', 300000)
	f.replace('b', is)
	mine := bytes.Repeat([]byte{'m'}, 100)
	if n, status := f.wfs.Write(make(chan struct{}), &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: f.inode}, Fh: f.fh, Offset: page, Size: uint32(len(mine))}, mine); status != fuse.OK || n != uint32(len(mine)) {
		t.Fatalf("Write: %d bytes, %v", n, status)
	}
	f.read("the page written", page, page, 0, append(mine, bytes.Repeat([]byte{'b'}, is-page-len(mine))...), fuse.OK)
}

// So is a file the filer copied over it, or one created in its place.
func TestReadOfAFileMadeShorterAndReplacedHere(t *testing.T) {
	const page, is = 4096, 5000
	for name, replace := range map[string]func(*formerTest, *FileHandle, *filer_pb.Entry){
		"copy": func(f *formerTest, fh *FileHandle, entry *filer_pb.Entry) {
			f.wfs.applyServerSideWholeFileCopyResult(fh, fh, "/dir/file", entry, entryVersion{}, is)
		},
		"create": func(f *formerTest, fh *FileHandle, entry *filer_pb.Entry) {
			if !f.wfs.installOverHandle(fh, "/dir/file", false, entry, false, &fuse.CreateIn{}) {
				f.t.Fatal("the handle was not taken over")
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFormerTest(t, 'a', 300000)
			f.replace('b', 0)
			replace(f, f.wfs.GetHandle(FileHandleId(f.fh)), formerTestEntry('m', is, f.mtime+1))
			f.read("the page of the end", page, page, 0, bytes.Repeat([]byte{'m'}, is-page), fuse.OK)
		})
	}
}

// A truncate that fails leaves the file as it is, for the kernel too.
func TestReadOfAFileMadeShorterAfterAFailedTruncate(t *testing.T) {
	f := newFormerTest(t, 'a', 300000)
	f.replace('b', 100000)
	resolver := truncateManifestResolver
	truncateManifestResolver = func(context.Context, *WFS, *filer_pb.FileChunk) ([]*filer_pb.FileChunk, error) {
		return nil, errors.New("no volume server answers")
	}
	t.Cleanup(func() { truncateManifestResolver = resolver })
	entry := kernelAttrTestEntry(100000, f.mtime, 0)
	entry.Chunks = []*filer_pb.FileChunk{{FileId: "1,01", Size: 100000, IsChunkManifest: true}}
	if _, status := f.wfs.resizeEntry(t.Context(), f.inode, "/dir/file", f.wfs.GetHandle(FileHandleId(f.fh)), entry, 50000); status != fuse.EIO {
		t.Fatalf("truncate: %v, want EIO", status)
	}
	f.read("past the end", 131072, 131072, 0, bytes.Repeat([]byte{'a'}, 131072), fuse.OK)
}

// An attribute reply that fails leaves it open whether the kernel knows the new
// size. If it does, bytes of the longer file would end up in this one, and if it
// does not, a short answer in zeros: only the reads which a kernel that knows it
// does not send have an answer.
func TestReadOfAFileMadeShorterAfterAFailedAttrReply(t *testing.T) {
	const page, was, is = 4096, 300000, 100000
	stale := fuse.Status(syscall.ESTALE)
	a, b := bytes.Repeat([]byte{'a'}, was), bytes.Repeat([]byte{'b'}, is)
	f := newFormerTest(t, 'a', was)
	f.replace('b', is)
	began := time.Now()
	f.getAttr()
	f.wfs.distrustKernelReply(f.inode, began)
	f.read("the page of the end", is/page*page, page, 0, nil, stale)
	f.read("up to the page of the end", 65536, 102400-65536, 0, nil, stale)
	f.read("before the end", 65536, page, 0, b[:page], fuse.OK)
	f.read("across the end", 65536, 131072, 0, a[:131072], fuse.OK)
	f.read("a page past the end", 131072, page, 0, a[:page], fuse.OK)
	f.former().giveUp()
	f.read("a page past the end, with the former file gone", 131072, page, 0, nil, stale)
	f.getAttr()
	f.read("the same once the kernel knows", 131072, page, 0, nil, fuse.OK)
	f.read("the page of the end once the kernel knows", is/page*page, page, 0, b[:is%page], fuse.OK)
}

// A request that fails without a reply of another size leaves the kernel with
// the one it had, be that the new size or the former one.
func TestReadOfAFileMadeShorterAfterAFailedChange(t *testing.T) {
	const page, was, is = 4096, 300000, 100000
	a, b := bytes.Repeat([]byte{'a'}, was), bytes.Repeat([]byte{'b'}, is)
	f := newFormerTest(t, 'a', was)
	fail := func() {
		t.Helper()
		in := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: f.inode}, Valid: fuse.FATTR_SIZE | fuse.FATTR_FH, Fh: f.fh, Size: was + 1}}
		if status := f.wfs.SetAttr(nil, in, &fuse.AttrOut{}); status == fuse.OK {
			t.Fatal("the file grew over the quota")
		}
	}
	f.wfs.option.Quota = 1
	f.wfs.IsOverQuota = true
	f.replace('b', is)
	fail()
	f.read("the page of the end while the kernel knows the former size", is/page*page, page, 0, a[:page], fuse.OK)
	f.getAttr()
	fail()
	f.read("the page of the end once the kernel knows", is/page*page, page, 0, b[:is%page], fuse.OK)

	// The kernel gets the new size while the change is on its way to fail.
	f.replace('c', is-1)
	in := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: f.inode}, Valid: fuse.FATTR_SIZE | fuse.FATTR_FH, Fh: f.fh, Size: was}}
	lock := f.wfs.fhLockTable.AcquireLock("test", FileHandleId(f.fh), util.ExclusiveLock)
	done := make(chan fuse.Status)
	go func() { done <- f.wfs.SetAttr(nil, in, &fuse.AttrOut{}) }()
	waitForHandleLockWaiter(t, "setAttr")
	f.wfs.noteKernelAttr(f.inode, &fuse.Attr{Mode: syscall.S_IFREG, Size: is - 1})
	f.wfs.fhLockTable.ReleaseLock(FileHandleId(f.fh), lock)
	if status := <-done; status == fuse.OK {
		t.Fatal("the file grew over the quota")
	}
	f.read("the page of the end the kernel heard of meanwhile", is/page*page, page, 0, bytes.Repeat([]byte{'c'}, is%page-1), fuse.OK)
}

// The kernel can be more than one change behind: a read for a file longer than
// the former one is not answered short either.
func TestFormerContentOfSeveralChanges(t *testing.T) {
	const page = 4096
	k := newKernelAttrTest(t)
	fh := &FileHandle{wfs: k.wfs, entry: &LockedEntry{}}
	fh.SetEntry(formerTestEntry('x', 300000, 1))
	for _, step := range []struct {
		size int
		told int64 // by an attribute reply before this change
		late bool  // the change comes long after the last one
		want int64
	}{
		{size: 200000, want: 300000},
		{size: 100000, want: 300000}, // has not heard of either
		{size: 50000, told: 100000, want: 100000},
		{size: 80000, want: 100000}, // has not heard of 50000
		{size: 70000, late: true, want: 80000},
		{size: 120000, want: 0},
		{size: 10, told: 120000, want: 120000},
	} {
		former := fh.former.Load()
		if step.told != 0 {
			fh.kernelSize.Store(step.told + 1)
		}
		if step.late {
			former.late.Store(true)
		}
		next := formerTestEntry('x', step.size, 1)
		fh.keepFormer(next)
		fh.SetEntry(next)
		if former = fh.former.Load(); former != nil {
			if former.size != step.want {
				t.Fatalf("after %d: former size %d, want %d", step.size, former.size, step.want)
			}
		} else if step.want != 0 {
			t.Fatalf("after %d: no former content, want %d bytes", step.size, step.want)
		}
	}
	former := fh.former.Load()
	for _, tc := range []struct {
		what         string
		offset, size int64
		want         int64
		err          error
	}{
		{"inside", 0, 65536, 65536, nil},
		{"up to the page of the end", 65536, 122880 - 65536, 120000 - 65536, nil},
		{"the page after the end", 122880, page, 0, nil},
		{"more than the former file had", 65536, 131072, 0, errFormerGone},
		{"past the former file", 131072, 131072, 0, errFormerGone},
		{"a page past the former file", 131072, page, 0, errFormerGone},
	} {
		if n, err := former.readAt(t.Context(), make([]byte, tc.size), tc.offset); n != tc.want || err != tc.err {
			t.Errorf("%s: %d bytes, %v, want %d, %v", tc.what, n, err, tc.want, tc.err)
		}
	}
}

// until waits for what a notify on another goroutine brings about.
func (f *formerTest) until(what string, done func() bool) {
	f.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !done(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			f.t.Fatalf("not within 10 s: %s", what)
		}
	}
}

// notified returns the notifies up to the one that has the kernel ask again.
func (f *formerTest) notified() (sent []kernelAttrNotify) {
	f.t.Helper()
	f.until("a notify for the attributes", func() bool {
		sent = append(sent, f.fileNotifies()...)
		return len(sent) > 0 && sent[len(sent)-1].off == -1
	})
	return sent
}

// duringPageDrop has run called once, while the kernel is asked to drop a page of
// the file.
func (f *formerTest) duringPageDrop(run func()) {
	var once sync.Once
	notify := kernelInodeNotify // newKernelAttrTest puts the original back
	kernelInodeNotify = func(server *fuse.Server, inode uint64, off, length int64) fuse.Status {
		status := notify(server, inode, off, length)
		if inode == f.inode && off >= 0 {
			once.Do(run)
		}
		return status
	}
}

// Behind its end, the page that a file ends in holds zeros. From an attribute
// reply the kernel takes the size first and drops the pages after that, so when
// another client made the file longer, that page has to go before it asks.
func TestAPeersLongerFileDropsThePageItEndedIn(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("on Linux only")
	}
	page := os.Getpagesize()
	for _, tc := range []struct {
		name    string
		was, is int
		dropped int // -1 for no page
	}{
		{name: "within its first page", was: 100, is: 300, dropped: 0},
		{name: "from a later page", was: 3*page + 1, is: 9 * page, dropped: 3 * page},
		{name: "from whole pages", was: 2 * page, is: 3 * page, dropped: -1},
		{name: "from nothing", was: 0, is: 300, dropped: -1},
		{name: "as long as before", was: 100, is: 100, dropped: -1},
		{name: "shorter", was: 300, is: 100, dropped: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFormerTest(t, 'a', tc.was)
			f.replace('b', tc.is)
			var want []kernelAttrNotify
			if tc.dropped >= 0 {
				want = append(want, kernelAttrNotify{inode: f.inode, off: int64(tc.dropped), length: int64(page)})
			}
			want = append(want, kernelAttrNotify{inode: f.inode, off: -1})
			if sent := f.notified(); !slices.Equal(sent, want) {
				t.Fatalf("notifies %+v, want %+v", sent, want)
			}
			if attr := f.getAttr(); attr.Size != uint64(tc.is) {
				t.Fatalf("attribute reply size %d, want %d", attr.Size, tc.is)
			}
		})
	}
}

// The same goes for a file with writes from here that are not stored yet, when what
// the other client added is merged under them.
func TestAPeersLongerFileUnderWritesFromHereDropsThePageItEndedIn(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("on Linux only")
	}
	chunked := func(size int, chunks ...*filer_pb.FileChunk) *filer_pb.Entry {
		entry := kernelAttrTestEntry(uint64(size), 1000, 0)
		entry.Chunks = chunks
		return entry
	}
	chunk := func(key uint64, offset int64, size int) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{FileId: fmt.Sprintf("1,%02x00000001", key), Offset: offset, Size: uint64(size), ModifiedTsNs: int64(key)}
	}
	f := newFormerTest(t, 'a', 0)
	f.wfs.attrValidSec = 60
	f.wfs.option.ConcurrentWriteMerge = true
	fh := f.wfs.GetHandle(FileHandleId(f.fh))
	fh.SetEntry(chunked(100, chunk(1, 0, 100)))
	fh.setAuthoritativeBase(chunked(100, chunk(1, 0, 100)))
	fh.UpdateEntry(func(e *filer_pb.Entry) { e.Chunks = append(e.Chunks, chunk(2, 0, 10)) })
	fh.dirtyMetadata.Store(true)
	fh.changedHere()
	f.getAttr()
	f.fileNotifies()

	f.duringPageDrop(func() {
		if attr := f.getAttr(); attr.Size != 100 {
			t.Errorf("attribute reply size %d while the page is dropped, want 100", attr.Size)
		}
	})
	f.apply(&filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: time.Now().UnixNano(), EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: "file"}, NewEntry: chunked(300, chunk(1, 0, 100), chunk(3, 100, 200)), NewParentPath: "/dir", Signatures: []int32{2}}})
	want := []kernelAttrNotify{{inode: f.inode, length: int64(os.Getpagesize())}, {inode: f.inode, off: -1}}
	if sent := f.notified(); !slices.Equal(sent, want) {
		t.Fatalf("notifies %+v, want %+v", sent, want)
	}
	if attr := f.getAttr(); attr.Size != 300 || len(fh.GetEntry().GetChunks()) != 3 {
		t.Fatalf("size %d, %d chunks, want the 300 bytes and the write from here", attr.Size, len(fh.GetEntry().GetChunks()))
	}
}

// Until the page is gone, the kernel is told the size before. A program that
// opens the file after the other client closed it finds all of it: the open
// waits.
func TestTheKernelHearsOfALongerFileOnceThePageIsGone(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("on Linux only")
	}
	f := newFormerTest(t, 'a', 100)
	f.wfs.attrValidSec = 60
	asks := map[string]func() uint64{
		"GETATTR": func() uint64 { return f.getAttr().Size },
		"LOOKUP": func() uint64 {
			out := &fuse.EntryOut{}
			if status := f.wfs.Lookup(nil, &fuse.InHeader{NodeId: f.dirInode}, "file", out); status != fuse.OK {
				t.Errorf("Lookup: %v", status)
			}
			return out.Size
		},
		"a reply made before": func() uint64 {
			out := &fuse.Attr{}
			f.wfs.setAttrByPbEntry(out, f.inode, formerTestEntry('b', 300, f.mtime), true)
			return out.Size
		},
	}
	var gone atomic.Bool
	opened := make(chan struct{})
	f.duringPageDrop(func() {
		for name, ask := range asks {
			if size := ask(); size != 100 {
				t.Errorf("%s: size %d while the page is dropped, want 100", name, size)
			}
		}
		go func() {
			defer close(opened)
			f.wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: f.inode}}, &fuse.OpenOut{})
			if !gone.Load() {
				t.Error("the open did not wait")
			}
		}()
		time.Sleep(20 * time.Millisecond)
		gone.Store(true)
	})
	f.replace('b', 300)
	// The open may ask for the attributes as well.
	if sent := f.notified(); len(sent) < 2 || sent[0].off != 0 || slices.ContainsFunc(sent[1:], func(n kernelAttrNotify) bool { return n.off != -1 }) {
		t.Fatalf("notifies %+v, want one for the page before the one for the attributes", sent)
	}
	<-opened
	for name, ask := range asks {
		if size := ask(); size != 300 {
			t.Errorf("%s: size %d, want 300", name, size)
		}
	}
	f.read("the file", 0, 4096, 0, bytes.Repeat([]byte{'b'}, 300), fuse.OK)
}

// The page can be back by the time the file changes once more, with what it held
// in between.
func TestEachLongerFileDropsThePageTheKernelEndsIn(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("on Linux only")
	}
	f := newFormerTest(t, 'a', 100)
	f.wfs.attrValidSec = 60
	page := kernelAttrNotify{inode: f.inode, length: int64(os.Getpagesize())}
	wantPages := func(when string, pages int) {
		t.Helper()
		sent, want := f.notified(), slices.Repeat([]kernelAttrNotify{page}, pages)
		if !slices.Equal(sent, append(want, kernelAttrNotify{inode: f.inode, off: -1})) {
			t.Fatalf("%s: notifies %+v, want %d for the page and one for the attributes", when, sent, pages)
		}
	}
	f.duringPageDrop(func() {
		f.replace('c', 300)
		if attr := f.getAttr(); attr.Size != 100 {
			t.Errorf("attribute reply size %d while the page is dropped, want 100", attr.Size)
		}
	})
	f.replace('b', 200)
	wantPages("a change while the page is dropped", 2)

	// Not asked yet, the kernel still ends the file at 100. It can be told of
	// the 300 bytes that the page has held since.
	f.duringPageDrop(func() {
		if attr := f.getAttr(); attr.Size != 300 {
			t.Errorf("attribute reply size %d, want 300", attr.Size)
		}
	})
	f.replace('d', 400)
	wantPages("a later change", 1)
}

// A notify for a page waits for a read of it, as long as a volume server takes to
// answer, and every other notify waits for that one. The read brings the longer
// file, so there is nothing to drop.
func TestAPageBeingReadIsNotDropped(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("on Linux only")
	}
	page := os.Getpagesize()
	for _, tc := range []struct {
		name         string
		offset, size int
		flags        uint32
		dropped      bool
	}{
		{name: "the page", offset: 2 * page, size: page},
		{name: "several pages", offset: 0, size: 32 * page},
		{name: "the pages before", offset: 0, size: 2 * page, dropped: true},
		{name: "the pages after", offset: 3 * page, size: page, dropped: true},
		{name: "a direct read", offset: 0, size: 32 * page, flags: fuse.READ_LOCKOWNER, dropped: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFormerTest(t, 'a', 2*page+100)
			// The read waits for the handle's lock, for the longer file.
			fh := f.wfs.GetHandle(FileHandleId(f.fh))
			lock := f.wfs.fhLockTable.AcquireLock("test", fh.fh, util.ExclusiveLock)
			answered := make(chan struct{})
			go func() {
				defer close(answered)
				f.wfs.Read(make(chan struct{}), &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: f.inode}, Fh: f.fh,
					Offset: uint64(tc.offset), Size: uint32(tc.size), ReadFlags: tc.flags}, make([]byte, tc.size))
			}()
			f.until("the read is there", func() bool {
				fh.formerEnd.mu.Lock()
				defer fh.formerEnd.mu.Unlock()
				return len(fh.formerEnd.reads) == 1 || tc.flags != 0
			})
			fh.takePeerEntry(formerTestEntry('b', 5*page, f.mtime+1))
			f.wfs.fhLockTable.ReleaseLock(fh.fh, lock)
			<-answered
			f.settle()
			sent := f.fileNotifies()
			if dropped := len(sent) > 0 && sent[0].off == int64(2*page); dropped != tc.dropped {
				t.Fatalf("notifies %+v, want one for the page: %t", sent, tc.dropped)
			}
			if len(fh.formerEnd.reads) != 0 {
				t.Fatalf("reads %+v after the last one", fh.formerEnd.reads)
			}
		})
	}
}

// The kernel asks for a page only if it does not have it. So a read of the page
// ends the wait, also when the notify for it waits for that read or for the one of
// another file.
func TestAReadOfThePageEndsTheWait(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("on Linux only")
	}
	page := os.Getpagesize()
	for _, sent := range []bool{true, false} {
		t.Run(fmt.Sprintf("notify sent %t", sent), func(t *testing.T) {
			f := newFormerTest(t, 'a', page+100)
			f.wfs.attrValidSec = 60
			dropping, answered := make(chan struct{}), make(chan struct{})
			if sent {
				f.duringPageDrop(func() { close(dropping); <-answered })
			} else {
				f.wfs.kernelNotifies.sending.Lock()
			}
			f.replace('b', page+300)
			if sent {
				<-dropping
			}
			b := bytes.Repeat([]byte{'b'}, page)
			f.read("the page before", 0, page, 0, b, fuse.OK)
			if attr := f.getAttr(); attr.Size != uint64(page+100) {
				t.Errorf("attribute reply size %d after a read of another page, want %d", attr.Size, page+100)
			}
			canceled := make(chan struct{})
			close(canceled)
			f.openWithin(10*time.Second, canceled)
			f.read("the page", page, page, 0, b[:300], fuse.OK)
			if attr := f.getAttr(); attr.Size != uint64(page+300) {
				t.Errorf("attribute reply size %d after a read of the page, want %d", attr.Size, page+300)
			}
			f.openWithin(10*time.Second, nil)
			if close(answered); !sent {
				f.wfs.kernelNotifies.sending.Unlock()
			}
			f.settle()
			pages := 0
			for _, n := range f.fileNotifies() {
				if n.off >= 0 {
					pages++
				}
			}
			if want := map[bool]int{true: 1}[sent]; pages != want {
				t.Errorf("%d notifies for the page, want %d", pages, want)
			}
		})
	}
}

// openWithin opens the file, which is not to take as long as limit.
func (f *formerTest) openWithin(limit time.Duration, cancel <-chan struct{}) {
	f.t.Helper()
	opened := make(chan struct{})
	go func() {
		defer close(opened)
		f.wfs.Open(cancel, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: f.inode}, Flags: syscall.O_RDWR}, &fuse.OpenOut{})
	}()
	select {
	case <-opened:
	case <-time.After(limit):
		f.t.Fatal("the open waits")
	}
}

// While a handover has the FUSE server stopped, the kernel could wait for a read of
// the page that no one answers. The handover waits for the opens, so they go on.
func TestAPageIsNotDroppedDuringAHandover(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("on Linux only")
	}
	f := newFormerTest(t, 'a', 100)
	f.wfs.attrValidSec = 60
	f.wfs.kernelNotifies.sending.Lock() // the kernel is taking another one
	f.replace('b', 300)
	opened := make(chan struct{})
	go func() {
		defer close(opened)
		f.wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: f.inode}, Flags: syscall.O_RDWR}, &fuse.OpenOut{})
	}()
	select {
	case <-opened:
		t.Error("the open did not wait")
	case <-time.After(20 * time.Millisecond):
	}
	held := make(chan error, 1)
	go func() { held <- f.wfs.holdKernelNotifies(t.Context()) }()
	f.until("the gate to close", func() bool {
		f.wfs.kernelNotifies.mu.Lock()
		defer f.wfs.kernelNotifies.mu.Unlock()
		return f.wfs.kernelNotifies.closed
	})
	f.wfs.kernelNotifies.sending.Unlock()
	if err := <-held; err != nil {
		t.Fatal(err)
	}
	select {
	case <-opened:
	case <-time.After(10 * time.Second):
		t.Fatal("the handover waits for the open")
	}
	f.openWithin(10*time.Second, nil)
	if sent := f.fileNotifies(); len(sent) != 0 {
		t.Fatalf("notifies %+v during the handover", sent)
	}
	if attr := f.getAttr(); attr.Size != 100 {
		t.Fatalf("attribute reply size %d with the page not dropped, want 100", attr.Size)
	}
	<-f.wfs.releaseKernelNotifies()
	want := []kernelAttrNotify{{inode: f.inode, length: int64(os.Getpagesize())}, {inode: f.inode, off: -1}}
	if sent := f.notified(); !slices.Equal(sent, want) {
		t.Fatalf("notifies %+v after it, want %+v", sent, want)
	}
	if attr := f.getAttr(); attr.Size != 300 {
		t.Fatalf("attribute reply size %d, want 300", attr.Size)
	}
}

// The kernel may not get to it, busy with the notify for another file. That holds
// back the new size no longer than an attribute reply counts.
func TestAPageNotDroppedHoldsBackTheSizeOnlyForAMoment(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("on Linux only")
	}
	f := newFormerTest(t, 'a', 100)
	f.wfs.attrValidSec = 1
	taken := make(chan struct{})
	f.duringPageDrop(func() { <-taken })
	f.replace('b', 200)
	f.openFile() // waits
	if attr := f.getAttr(); attr.Size != 200 {
		t.Fatalf("attribute reply size %d, want 200", attr.Size)
	}
	f.replace('c', 300)
	if attr := f.getAttr(); attr.Size != 300 {
		t.Fatalf("attribute reply size %d after another change, want 300", attr.Size)
	}
	close(taken)
	f.settle()
	pages := 0
	for _, sent := range f.fileNotifies() {
		if sent.off != -1 {
			pages++
		}
	}
	if pages != 1 {
		t.Fatalf("%d notifies for the page, want the one that waited", pages)
	}

	f.wfs.attrValidSec = 60
	f.duringPageDrop(func() {
		if attr := f.getAttr(); attr.Size != 300 {
			t.Errorf("attribute reply size %d while the page is dropped, want 300", attr.Size)
		}
	})
	f.replace('d', 400)
	if sent := f.notified(); len(sent) != 2 || sent[0].off != 0 {
		t.Fatalf("later: notifies %+v, want one for the page and one for the attributes", sent)
	}
}

// A change through this mount moves the kernel's size along with it.
func TestALongerFileWrittenHereIsNotHeldBack(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("on Linux only")
	}
	f := newFormerTest(t, 'a', 100)
	f.wfs.attrValidSec = 60
	fh := f.wfs.GetHandle(FileHandleId(f.fh))
	f.duringPageDrop(func() {
		fh.changedHere()
		if attr := f.getAttr(); attr.Size != 300 {
			t.Errorf("attribute reply size %d, want 300", attr.Size)
		}
		// Another client's change after it is, at the end that the kernel has now.
		f.replace('c', 500)
		if attr := f.getAttr(); attr.Size != 300 {
			t.Errorf("attribute reply size %d after another client's change, want 300", attr.Size)
		}
	})
	f.replace('b', 300)
	f.notified()
}

// What an open takes over from the record of the attribute replies does not undo
// a change through the handle it made, which another open can find already.
func TestAnOpenDoesNotBringBackTheSizeBeforeAWrite(t *testing.T) {
	k := newKernelAttrTest(t)
	k.store(100, 1000, 0)
	k.getAttr()
	k.wfs.openMtimeMu.Lock() // the record
	opened, written := make(chan struct{}), make(chan struct{})
	var fh *FileHandle
	go func() {
		defer close(opened)
		k.wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: k.inode}}, &fuse.OpenOut{})
	}()
	go func() {
		defer close(written)
		for found := false; !found; time.Sleep(time.Millisecond) {
			if fh, found = k.wfs.fhMap.FindFileHandle(k.inode); found {
				fh.changedHere()
			}
		}
	}()
	select {
	case <-written:
	case <-time.After(100 * time.Millisecond):
	}
	k.wfs.openMtimeMu.Unlock()
	<-opened
	<-written
	if size := fh.kernelSize.Load(); size != 0 {
		t.Fatalf("the kernel has %d bytes as of before the write", size-1)
	}
}
