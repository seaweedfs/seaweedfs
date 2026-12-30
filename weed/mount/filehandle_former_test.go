package mount

import (
	"bytes"
	"context"
	"errors"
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
