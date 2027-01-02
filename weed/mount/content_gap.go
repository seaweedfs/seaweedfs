package mount

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A publication owner carries provider refusal evidence through every retry.
// Helpers and the periodic flusher never retire content that is still owned.
type contentPublication struct {
	refused bool
	failure *atomic.Bool
	// writes is the handle's pageWrites before its pages were flushed. A
	// later write is not in the published chunks, so it keeps the handle dirty.
	writes uint64
	// grown is the size the file was grown to when its pages were flushed,
	// cut each time the file got shorter since: see fileGrowth.owe.
	grown atomic.Int64
	// deferred is a close's flush after it returned, which skips the name
	// of a handle a rename left marked.
	deferred bool
	// mayStore: a send whose answer was lost may have stored the entry.
	mayStore bool
	// overlaid: the handle's appends are laid over the same bytes of others, see
	// overlayAppends, or may be the same as those that others store. What they have
	// stored since has to be compared before anything goes over it.
	overlaid bool
	// appends: a periodic flush of a handle whose records the filer is to append.
	// It does not merge them over those of another client: see errFilerAppends.
	appends bool
}

// fileGrowth is the size a truncate or fallocate grew a handle's file to, cut
// each time the file got shorter since. The file is no shorter: past what its
// chunks hold, it reads zeros up to there.
type fileGrowth struct {
	sync.Mutex
	to    int64
	owing []*contentPublication
}

func (g *fileGrowth) grow(size int64) {
	g.Lock()
	defer g.Unlock()
	g.to = size
}

func (g *fileGrowth) cut(size int64) {
	g.Lock()
	defer g.Unlock()
	g.to = min(g.to, size)
	for _, p := range g.owing {
		p.grown.Store(min(p.grown.Load(), size))
	}
}

// owe has p owe the growth until done: it publishes the file no shorter,
// through retries and base changes, unless the file gets shorter since.
func (g *fileGrowth) owe(p *contentPublication) (done func()) {
	g.Lock()
	defer g.Unlock()
	p.grown.Store(g.to)
	g.owing = append(g.owing, p)
	return func() {
		g.Lock()
		defer g.Unlock()
		g.owing = slices.DeleteFunc(g.owing, func(o *contentPublication) bool { return o == p })
	}
}

func (p *contentPublication) retire(err error) {
	if err != nil && p.refused {
		p.abandon()
	}
}

// An abandoned writeback drain leaves the kernel EOF past the stored one,
// whatever the filer answered.
func (p *contentPublication) abandon() {
	if p.failure != nil {
		p.failure.Store(true)
	}
}

func (wfs *WFS) checkContentPublication(fh *FileHandle, base *filer_pb.Entry) error {
	if wfs.option.WritebackCache && (fh.writebackContentError == nil || fh.writebackContentError.Load()) {
		return fmt.Errorf("writeback inode awaits Forget after content refusal: %w", filer_pb.ErrPreconditionFailed)
	}
	if fh.nameTaken {
		return fmt.Errorf("another mount renamed a file onto this unpublished create: %w", filer_pb.ErrPreconditionFailed)
	}
	// This guard shares the CAS version with CreateEntry. A rewritten or
	// manifest bounding range cannot conceal the original kernel WRITE frontier.
	var eof uint64
	if base != nil {
		eof = filer.FileSize(base)
	}
	if !wfs.option.WritebackCache && fh.pendingAppend && fh.pendingAppendOffset > eof {
		return fmt.Errorf("append offset %d exceeds committed EOF %d: %w", fh.pendingAppendOffset, eof, filer_pb.ErrPreconditionFailed)
	}
	return nil
}

// unstoredRanges returns the ranges written through the handle that are in no
// chunk of its entry. An upload adds its chunk at any time: read the ranges
// before the chunks. The caller holds the handle's lock.
func (fh *FileHandle) unstoredRanges() (ranges [][2]int64) {
	fh.dirtyPages.EachUnstored(func(start, stop int64) { ranges = append(ranges, [2]int64{start, stop}) })
	return ranges
}

// storedEnd returns where an entry with chunks has to end when fh publishes it
// while unstored is on its way to storage: at the first byte of it that is in
// none of chunks. In an entry that goes further, everybody else reads zeros
// there, until a later flush. A byte that a chunk holds has been written again
// since, and is read as it was.
//
// The entry keeps what comes before from, and what the filer has of the file,
// also where a truncate has grown it: zeros are what that one asked for.
func (fh *FileHandle) storedEnd(unstored [][2]int64, chunks []*filer_pb.FileChunk, from int64) int64 {
	base := fh.baseEntry.Load()
	published := int64(filer.FileSize(base))
	if mark := fh.markSince(base); mark.truncatedTo >= 0 {
		published = min(published, mark.truncatedTo)
	}
	from = max(from, published)

	end := int64(math.MaxInt64)
	stored := slices.SortedFunc(slices.Values(chunks), func(a, b *filer_pb.FileChunk) int { return cmp.Compare(a.Offset, b.Offset) })
	for _, r := range unstored {
		if r[1] <= from || r[0] >= end {
			continue
		}
		if at := storedFrom(stored, max(r[0], from)); at < r[1] {
			end = min(end, at)
		}
	}
	return end
}

// storedFrom returns the first byte from at on that none of stored, sorted by
// offset, holds.
func storedFrom(stored []*filer_pb.FileChunk, at int64) int64 {
	for i := 0; i < len(stored) && stored[i].Offset <= at; i++ {
		at = max(at, stored[i].Offset+int64(stored[i].Size))
	}
	return at
}

// unstoredHole reports whether a byte of unstored is below the end of entry
// and in none of its chunks: the entry has a hole there that the byte fills
// where it was written. A manifest's bounding range is not proof of coverage.
func unstoredHole(entry *filer_pb.Entry, unstored [][2]int64) bool {
	size := int64(filer.FileSize(entry))
	stored := slices.DeleteFunc(slices.Clone(entry.Chunks), func(c *filer_pb.FileChunk) bool { return c.IsChunkManifest })
	slices.SortFunc(stored, func(a, b *filer_pb.FileChunk) int { return cmp.Compare(a.Offset, b.Offset) })
	return slices.ContainsFunc(unstored, func(r [2]int64) bool {
		return r[0] < size && storedFrom(stored, r[0]) < min(r[1], size)
	})
}

// endEntryAt cuts entry, which is to be published, at end (see storedEnd), and
// returns the chunks it left out.
func endEntryAt(entry *filer_pb.Entry, end int64) (cut []*filer_pb.FileChunk) {
	entry.Chunks = slices.DeleteFunc(entry.Chunks, func(c *filer_pb.FileChunk) bool {
		if c.Offset+int64(c.Size) > end {
			cut = append(cut, c)
			return true
		}
		return false
	})
	if entry.Attributes != nil {
		entry.Attributes.FileSize = uint64(min(int64(entry.Attributes.FileSize), end))
	}
	return cut
}

// Only used when a peer shrank the file: a merge must not acknowledge a gap
// between that stored EOF and local pending content. Ordinary sparse pwrite
// without a concurrent truncate is unaffected. Compare copies, never reorder
// a handle's chunks. A manifest's bounding range is not proof of coverage.
func contentGapAfter(entry *filer_pb.Entry, start uint64) bool {
	end := filer.FileSize(entry)
	if start >= end {
		return false
	}
	chunks := append([]*filer_pb.FileChunk(nil), entry.Chunks...)
	sort.SliceStable(chunks, func(i, j int) bool { return chunks[i].Offset < chunks[j].Offset })
	covered := start
	if uint64(len(entry.Content)) > covered {
		covered = uint64(len(entry.Content))
	}
	for _, c := range chunks {
		if covered >= end {
			return false
		}
		if c.Offset < 0 || c.Size > ^uint64(0)-uint64(c.Offset) {
			return true
		}
		left, right := uint64(c.Offset), uint64(c.Offset)+c.Size
		if right <= covered {
			continue
		}
		if left > covered || c.IsChunkManifest {
			return true
		}
		covered = right
	}
	return covered < end
}
