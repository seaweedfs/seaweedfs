package mount

import (
	"context"
	"errors"
	"io"
	"os"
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
