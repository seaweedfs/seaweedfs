package mount

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// formerLife is how long a handle can go on reading what it served before. The
// filer deletes the chunks of a replaced file within seconds.
const formerLife = 5 * time.Second

// attrReplyTime is how long the kernel may take to go by an attribute reply: the
// program that asked for it has to get to run first.
const attrReplyTime = 20 * time.Millisecond

// kernelSizeUnsure is the kernelSize of a handle after an attribute reply with
// another size that failed: the kernel goes by that size or by the one before.
// So it may when two replies differed shortly before the handle was made.
const kernelSizeUnsure = -1

var errFormerGone = errors.New("the file was replaced by a shorter one, and what it held is gone")

// formerContent is what a handle served until another client made its file
// shorter. The kernel hears of that with the next attribute reply, and until
// then it reads up to the end it knows. Answered short, such a read tells it
// where the file ends only if no attributes of the file came in since it was
// sent, and before Linux 5.16 those of no other file either. Else the kernel
// keeps the size and hands out zeros for what the answer lacks. So a read for
// the longer file is answered from the longer file, and fails once that is
// gone.
type formerContent struct {
	size int64
	// late is set after formerLife. The kernel has asked again by then, unless the
	// file is only mapped, and its last page holds zeros behind the end anyway.
	late atomic.Bool
	// refused is set once a read of several pages failed: the kernel asks again
	// for the ones it needs, one by one.
	refused atomic.Bool

	mu      sync.RWMutex // held for reading while group is read
	content []byte
	group   *filer.ChunkGroup // nil once given up
}

// takePeerEntry has the handle serve next, which another client stored. Under
// the handle's exclusive lock.
func (fh *FileHandle) takePeerEntry(next *filer_pb.Entry) {
	defer fh.beforeLonger(next)()
	fh.keepFormer(next)
	fh.SetEntry(next)
}

// beforeLonger is called before the handle serves next, which holds what another
// client stored, and what it returns after that. If the file gets longer, the page
// it ended in is dropped, see formerEnd. Under the handle's exclusive lock.
func (fh *FileHandle) beforeLonger(next *filer_pb.Entry) (after func()) {
	end := fh.kernelEnd(fh.servedSize())
	if end >= int64(filer.FileSize(next)) || !fh.holdBack(end) {
		return func() {}
	}
	return func() { go fh.dropFormerEnd(end) }
}

// keepFormer keeps what the handle serves if next, which another client stored
// and is about to replace it, is shorter. Under the handle's exclusive lock.
func (fh *FileHandle) keepFormer(next *filer_pb.Entry) {
	size, servedSize := int64(filer.FileSize(next)), fh.servedSize()
	former, refused := fh.former.Load(), false
	if former != nil && !former.late.Load() {
		if former.size > size && (servedSize <= size || fh.kernelEnd(former.size) > servedSize) {
			return // the kernel has not heard of the one served now either
		}
		refused = former.refused.Load()
	}
	fh.dropFormer()
	served := fh.GetEntry().GetEntry()
	if servedSize <= size || served.IsInRemoteOnly() || fh.entryChunkGroup == nil {
		return
	}
	if fh.GetEntry().sseType() != filer_pb.SSEType_NONE {
		return // its chunks do not hold what a read gets
	}
	// The group goes over with the chunks it has read already, instead of being
	// closed by the SetEntry that follows.
	former = &formerContent{size: servedSize, content: served.Content, group: fh.entryChunkGroup}
	former.refused.Store(refused)
	fh.entryChunkGroup = nil
	fh.former.Store(former)
	time.AfterFunc(formerLife, func() {
		former.late.Store(true)
		former.giveUp()
	})
}

// servedSize returns the size of the file the handle serves now.
func (fh *FileHandle) servedSize() int64 {
	fh.entry.RLock()
	defer fh.entry.RUnlock()
	return int64(filer.FileSize(fh.entry.Entry))
}

// kernelEnd returns the size the kernel goes by, or assumed when the attribute
// replies do not tell.
func (fh *FileHandle) kernelEnd(assumed int64) int64 {
	if told := fh.kernelSize.Load(); told > 0 {
		return told - 1
	}
	return assumed
}

// changedHere is for a write or a new size through this mount. The kernel moves
// the size it goes by along with those, and what the file holds is theirs from
// here on. Under the handle's exclusive lock.
func (fh *FileHandle) changedHere() {
	fh.kernelSize.Store(0)
	fh.formerEnd.forget()
	if fh.former.Load() != nil {
		fh.dropFormer()
	}
}

// dropFormer forgets the former content, under the handle's exclusive lock.
func (fh *FileHandle) dropFormer() {
	if former := fh.former.Swap(nil); former != nil {
		former.giveUp()
	}
}

// giveUp lets go of the chunks. Reads for the longer file fail from here on.
func (f *formerContent) giveUp() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.group != nil {
		_ = f.group.Close()
		f.group, f.content = nil, nil
	}
}

// readFormer is for a buffered read that n bytes of the file served now answer
// short. If the kernel sent it for the longer one, that answers it.
func (fh *FileHandle) readFormer(ctx context.Context, buff []byte, offset, n int64) (int64, error) {
	former := fh.former.Load()
	if former == nil {
		return n, nil
	}
	size, end, told := int64(len(buff)), fh.servedSize(), fh.kernelSize.Load()
	// A kernel that may know the end is not untold: it would take bytes of the
	// longer file for the end of this one.
	untold := told-1 > end || told == 0 && former.size > end
	if (!untold || former.late.Load()) && !former.pastEnd(offset, size, end) {
		if told == kernelSizeUnsure && former.size > end && !former.late.Load() {
			return 0, errFormerGone // short, it may end in zeros
		}
		fh.awaitKernelSize()
		return n, nil
	}
	got, err := former.readAt(ctx, buff, offset)
	if err == nil && got < size && (told == kernelSizeUnsure || got < told-1-offset) {
		got, err = 0, errFormerGone // the kernel may go by one that was longer still
	}
	if err == nil || ctx.Err() != nil {
		return got, err
	}
	if size > int64(os.Getpagesize()) {
		former.refused.Store(true)
	} else if !untold && told != kernelSizeUnsure && !former.refused.Load() {
		return 0, nil // a program trying what is past the end
	}
	return 0, err
}

// awaitKernelSize waits until the kernel has had time to go by the size it was
// told last. A short answer that it gets before hands out zeros as well.
func (fh *FileHandle) awaitKernelSize() {
	if told, ok := fh.kernelSizeSince.Load().(time.Time); ok {
		time.Sleep(attrReplyTime - time.Since(told))
	}
}

// pastEnd reports whether a buffered read is one the kernel does not send when
// it takes the file to have end bytes. It reads ahead no further than the page
// the file ends in. Of a page by itself it asks for any a program tries, and
// older kernels for the one that follows a file of whole pages, to find that
// nothing is there. So that one does not count, and the others only until the
// kernel has asked again.
func (f *formerContent) pastEnd(offset, size, end int64) bool {
	if size > int64(os.Getpagesize()) {
		return offset+size > pageEnd(end)
	}
	return offset > end && !f.late.Load()
}

// pageEnd returns where the page ends that a file of size bytes ends in.
func pageEnd(size int64) int64 {
	page := int64(os.Getpagesize())
	return (size + page - 1) / page * page
}

// readAt reads what the longer file held. A read that fails is the last one.
func (f *formerContent) readAt(ctx context.Context, buff []byte, offset int64) (n int64, err error) {
	if f.pastEnd(offset, int64(len(buff)), pageEnd(f.size)) {
		return 0, errFormerGone // sent for the one before, which was longer still
	}
	if offset >= f.size {
		return 0, nil
	}
	if n, err = f.read(ctx, buff, offset); err != nil && ctx.Err() == nil {
		f.giveUp()
	}
	return n, err
}

func (f *formerContent) read(ctx context.Context, buff []byte, offset int64) (int64, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.group == nil {
		return 0, errFormerGone
	}
	if offset < int64(len(f.content)) {
		return int64(copy(buff, f.content[offset:])), nil
	}
	n, _, err := f.group.ReadDataAt(ctx, f.size, buff, offset)
	if err == io.EOF {
		err = nil
	}
	return int64(n), err
}

// formerEndWait is how long the kernel waits at most to be told of a longer file.
// A variable so tests can change it.
var formerEndWait = 100 * time.Millisecond

// formerEnd is for a file that another client made longer. The page it ended in
// holds zeros behind that end. From an attribute reply the kernel takes the size
// first and drops the pages after that, and a program that reads the page in
// between, or that waited for another one's read of it, gets the zeros. So the
// page goes before the kernel hears of the new size.
type formerEnd struct {
	mu      sync.Mutex
	drops   int           // notifies under way for the kernel to drop a page
	since   time.Time     // when the first of them set out
	size    int64         // what the kernel is told until then, 0 for the truth
	settled chan struct{} // closed once they are through and the kernel asks again
	reads   []pageRange   // the buffered reads that are being answered
}

type pageRange struct{ offset, size int64 }

// holdBack has the kernel told of the size before for now, if the page at end
// has to go before it hears of a longer file. Under the handle's exclusive
// lock, with that not installed yet.
func (fh *FileHandle) holdBack(end int64) bool {
	wfs, f := fh.wfs, &fh.formerEnd
	// With writeback caching the kernel goes by its own size.
	if end%int64(os.Getpagesize()) == 0 || runtime.GOOS != "linux" || wfs.fuseServer == nil || wfs.option.WritebackCache {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.drops == 0 {
		f.since, f.size, f.settled = time.Now(), 0, make(chan struct{})
	} else if f.late() {
		return false
	}
	if f.size == 0 { // also after forget
		f.size = max(end, fh.servedSize())
	}
	f.drops++
	return true
}

// dropFormerEnd has the kernel drop the page at end, and then ask for the
// attributes. It holds no lock: the kernel waits for a read of the page.
func (fh *FileHandle) dropFormerEnd(end int64) {
	wfs, f, page := fh.wfs, &fh.formerEnd, int64(os.Getpagesize())
	start, dropped := end/page*page, make(chan struct{})
	wfs.sendKernelNotify(func() { // a handover can keep it back
		defer close(dropped)
		if !f.beingRead(start) {
			kernelInodeNotify(wfs.fuseServer, fh.inode, start, page)
		}
	})
	<-dropped
	f.mu.Lock()
	f.drops--
	settled, last := f.settled, f.drops == 0
	f.mu.Unlock()
	if last {
		wfs.refreshKernelAttr(fh.inode, wfs.handleKernelAttr(fh))
		close(settled)
	}
}

// readBegins is for a buffered read, before it takes the handle's lock.
func (f *formerEnd) readBegins(offset, size int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads = append(f.reads, pageRange{offset, size})
}

// readEnds is for when it has its answer, before it lets go of the lock.
func (f *formerEnd) readEnds(offset, size int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	i, last := slices.Index(f.reads, pageRange{offset, size}), len(f.reads)-1
	f.reads[i] = f.reads[last]
	f.reads = f.reads[:last]
}

// beingRead reports whether a read of the page at start is under way. That brings
// what the handle serves by now, so the page need not go. And a notify for it
// would wait as long as the read takes, and every other notify for that one.
func (f *formerEnd) beingRead(start int64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.ContainsFunc(f.reads, func(r pageRange) bool { return r.offset <= start && start < r.offset+r.size })
}

// await is for an open: the program is to find all of the file, and the kernel
// goes by the size it was told last. The caller holds no lock a read takes.
func (f *formerEnd) await() {
	f.mu.Lock()
	settled, left := f.settled, formerEndWait-time.Since(f.since)
	f.mu.Unlock()
	if settled == nil || left <= 0 {
		return
	}
	select {
	case <-settled:
	case <-time.After(left):
	}
}

// forget is for a change through this mount, which the kernel knows of.
func (f *formerEnd) forget() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.size = 0
}

// holdsBack reports whether the kernel is not to hear of a longer file yet.
func (f *formerEnd) holdsBack() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.told(math.MaxInt64) != math.MaxInt64
}

// told returns the size to give the kernel of a file of size bytes. Under mu.
func (f *formerEnd) told(size uint64) uint64 {
	if f.drops > 0 && f.size != 0 && !f.late() {
		return uint64(min(int64(size), f.size))
	}
	return size
}

// late reports whether the kernel has waited long enough. Under mu.
func (f *formerEnd) late() bool { return time.Since(f.since) >= formerEndWait }
