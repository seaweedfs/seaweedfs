package mount

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/protobuf/proto"
)

// Programs on several machines may fetch one file into a directory that they share, at the
// same time: a model that a job loads on each of them. Each opens the partial file with
// O_APPEND, asks for what comes after its end, and appends that. A file lock keeps two of
// them apart on one machine, but not on two, unless the mounts have -dlm. If the bytes of
// each went behind those of the others, the file would hold everything several times over,
// and none of the programs could tell: each counts the bytes that it has appended itself.
//
// So a flush that finds others' bytes where the program has its own compares them. If they
// are the same, as far as the file reaches, they are not added to it once more: only what
// comes after the file's end makes it longer. Once they are found to differ, the file is one
// that several programs log to, and nothing more is compared until a program opens it again.
//
// To find them, the append names the offset that its bytes belong at, and the filer refuses
// it if the file ends elsewhere. A program that is alone with its file has no request more.
//
// Several programs can log the same line at the same moment, and lines get counted. A line in
// the middle of a file is therefore never taken for a part of a file that is fetched twice,
// nor is a word at its beginning that says no more than that something is done.
const (
	// minSameFile is the least for a file that these are the first bytes of. Some that come
	// with a model hold a single short setting.
	minSameFile = 16
	// minSamePart is the least for one that had some before.
	minSamePart = 4096
)

// maxCompared bounds how much of the handle's bytes a flush reads again to compare them.
// So many that are the same leave no doubt about the rest.
var maxCompared int64 = 16 << 20

// appendStream tells where the program has what it appends. The first is where the kernel
// takes the file to end, which is what the program finds if it asks. Each of the others
// follows the one before, wherever the kernel or the mount puts them. The handle's lock
// guards it.
type appendStream struct {
	// to is where the program has the end of what it appended last, 0 if that is not known.
	to uint64
	// same is set while others are found to append the same bytes, apart once they are found
	// to append something else.
	same, apart bool
	// waiting is how much the program has appended since a close or an fsync has published
	// all. elsewhere is set if the handle's entry has some of it at another place.
	waiting   uint64
	elsewhere bool
}

// noteAppend notes an append of size bytes that the kernel has at from. The handle's entry,
// in which the file ended at end, has it at at.
func (fh *FileHandle) noteAppend(from, at, size, end uint64) {
	s := &fh.stream
	if !fh.dirtyContent {
		s.waiting, s.elsewhere = 0, false
	}
	if fh.openedToAppend.Swap(false) || s.to == 0 || s.to > end {
		// A program that has opened the file since has asked for its end. A file that ends
		// before s.to has been cut.
		s.to, s.same, s.apart = from, false, false
	}
	s.elsewhere = at != s.to
	s.to += size
	s.waiting += size
}

// begins returns where the program has the first of the last n bytes that it appended. tells
// is false if that is not known, or if the same bytes there would not tell anything.
func (s *appendStream) begins(n uint64) (at uint64, tells bool) {
	if n > s.to {
		return 0, false
	}
	return s.to - n, s.tells(n, s.to-n)
}

// tells reports whether n bytes that others have stored as well, where the program has its
// own from from on, tell that they append the same.
func (s *appendStream) tells(n, from uint64) bool {
	return s.same || !s.apart && (n >= minSamePart || from == 0 && n >= minSameFile)
}

// mayHaveSame reports whether others may store the same bytes as those that the handle has
// appended since all of it was published. Until a flush has compared them, nothing that the
// others have stored is laid under the handle's. The caller holds the handle's lock.
func (wfs *WFS) mayHaveSame(fh *FileHandle) bool {
	_, tells := fh.stream.begins(fh.stream.waiting)
	return tells && fh.dirtyContent && wfs.appendsTo(fh, fh.baseEntry.Load())
}

// published notes where the last of appends has gone. stored is the file after it: as the
// append left it if replied.
func (s *appendStream) published(appends []*filer_pb.FileChunk, stored *filer_pb.Entry, replied bool) {
	s.to = 0
	if replied {
		s.to = filer.FileSize(stored)
	}
	last := filer_pb.FileIdOf(appends[len(appends)-1])
	for _, c := range slices.Backward(stored.Chunks) {
		if filer_pb.FileIdOf(c) == last {
			s.to = uint64(c.Offset) + c.Size
			return
		}
	}
}

// appendUnlessThere sends request, the append of all that fh has not published, unless others
// have stored the same bytes where the program has these. there is true then: nothing is sent,
// and fh has its bytes at their places in the file, for the ordinary flush to publish. The
// other results are those of appendResending. raced says that others have changed the file
// since fh had its bytes there. The request may then be left with nothing to append.
func (wfs *WFS) appendUnlessThere(ctx context.Context, fh *FileHandle, path util.FullPath, base, entry *filer_pb.Entry, request *filer_pb.AppendToEntryRequest, raced bool, commit *commitBudget) (resp *filer_pb.AppendToEntryResponse, kept, there bool, err error) {
	at, tells := fh.stream.begins(filer.TotalSize(request.Chunks)) // they are laid end to end from 0
	stored, version := base, entryVersion{}
	for round := 0; ; round++ {
		if raced {
			lookupCtx, end := commit.begin(ctx)
			found, foundVersion, err := wfs.lookupAppendedEntry(lookupCtx, path, base)
			end()
			switch {
			case err == nil:
				stored, version = found, foundVersion
				filer_pb.AfterEntryDeserialization(stored.Chunks)
			case len(request.Chunks) > 0 && (errors.Is(err, filer_pb.ErrNotFound) || errors.Is(err, errAppendedFileReplaced)):
				tells = false // the filer refuses the append
			default:
				return nil, true, false, fmt.Errorf("read what others have appended: %w", err)
			}
		}
		if len(request.Chunks) == 0 {
			wfs.overlayAppends(fh, base, stored, version, entry, nil, nil)
			return nil, false, true, nil
		}
		request.ExpectedOffset = nil
		if tells && wfs.appendsTo(fh, stored) {
			end := filer.FileSize(stored)
			placed := chunksFrom(request.Chunks, int64(at))
			var theirs []*filer_pb.FileChunk
			same := at == end && len(fh.unusedChunks) > 0 // a create has the filer delete those
			if at < end {
				var unread error
				if theirs, same, unread = wfs.othersHaveSame(ctx, fh, path, stored, placed); unread != nil && !raced {
					raced = true // the handle's base can be an old one, whose chunks are deleted
					continue
				}
				if unread != nil {
					if same {
						// Neither that they are in the file is known, nor that they are not.
						return nil, true, false, unread
					}
					glog.Warningf("append %s fh %d, taking the bytes for others: %v", path, fh.fh, unread)
				}
			}
			if same {
				wfs.overlayAppends(fh, base, stored, version, entry, placed, theirs)
				return nil, false, true, nil
			}
			if at == end && round < maxFlushMoves {
				request.ExpectedOffset = &at
			}
		}
		resp, kept, err = wfs.appendResending(ctx, fh, path, base, request, commit)
		if !errors.Is(err, errOthersAppended) {
			return resp, kept, false, err
		}
		raced = true
	}
}

// chunksFrom returns copies of chunks, which are laid from 0, laid from offset.
func chunksFrom(chunks []*filer_pb.FileChunk, offset int64) []*filer_pb.FileChunk {
	moved := make([]*filer_pb.FileChunk, len(chunks))
	for i, c := range chunks {
		moved[i] = proto.Clone(c).(*filer_pb.FileChunk)
		moved[i].Offset += offset
	}
	return moved
}

// layWaitingAppends compares, for a flush that leaves the handle's appends where its entry has
// them, those that the program has elsewhere with what the file has there. If they are the
// same, fh then has them at their places. raced says that others have changed the file since
// fh had them there, or since fh has heard of it. The caller holds the handle's lock.
func (wfs *WFS) layWaitingAppends(ctx context.Context, fh *FileHandle, path util.FullPath, raced bool) error {
	s, base := &fh.stream, fh.baseEntry.Load()
	if !s.elsewhere && !raced || fh.appendKept != nil || !wfs.mayHaveSame(fh) {
		return nil
	}
	if err := fh.dirtyPages.FlushData(); err != nil {
		return err
	}
	var own *filer_pb.Entry
	fh.UpdateEntry(func(e *filer_pb.Entry) { own = proto.Clone(e).(*filer_pb.Entry) })
	tail, empty, err := appendedChunks(base, own)
	if err != nil || empty {
		return err
	}
	stored, version := base, entryVersion{}
	if raced {
		lookupCtx, end := (&commitBudget{left: metadataFlushTimeout}).begin(ctx)
		stored, version, err = wfs.lookupAppendedEntry(lookupCtx, path, base)
		if end(); err != nil || !wfs.appendsTo(fh, stored) {
			return err
		}
		filer_pb.AfterEntryDeserialization(stored.Chunks)
	}
	at, _ := s.begins(filer.TotalSize(tail))
	end := filer.FileSize(stored)
	if at > end {
		return nil
	}
	placed := chunksFrom(tail, int64(at))
	var theirs []*filer_pb.FileChunk
	if at < end {
		var same bool
		theirs, same, err = wfs.othersHaveSame(ctx, fh, path, stored, placed)
		if err != nil && !raced {
			return &flushAgainError{refused: err, raced: true} // as in appendUnlessThere
		}
		if err != nil || !same {
			return err
		}
	}
	wfs.overlayAppends(fh, base, stored, version, own, placed, theirs)
	return nil
}

// othersHaveSame compares appends, all that fh has not published and where the program has
// them, with what stored has there, and notes what comes out in fh.stream. theirs are the
// chunks of stored in that place. With an error, same is what it was before.
func (wfs *WFS) othersHaveSame(ctx context.Context, fh *FileHandle, path util.FullPath, stored *filer_pb.Entry, appends []*filer_pb.FileChunk) (theirs []*filer_pb.FileChunk, same bool, err error) {
	start := appends[0].Offset
	stop := min(int64(filer.TotalSize(appends)), int64(filer.FileSize(stored)))
	wfs.readAuth.Track(path, stored.Chunks)
	places := wfs.CacheInvalidator()
	compare := func(sent *sentChunks) (same bool, err error) {
		theirs, _, err = filer.ResolveChunkManifest(ctx, wfs.LookupFn(), stored.Chunks, start, stop, places, true)
		if err == nil {
			same, err = wfs.holdSame(ctx, theirs, appends, sent, start, stop)
		}
		return same, err
	}
	if same, err = compare(nil); err != nil {
		for _, c := range slices.Concat(theirs, appends) {
			if places != nil {
				places.InvalidateCache(c.GetFileIdString()) // the volume may be elsewhere by now
			}
		}
		same, err = compare(fh.markSince(fh.baseEntry.Load()).sent)
	}
	s, n := &fh.stream, uint64(stop-start)
	switch {
	case err != nil:
		return theirs, s.same, fmt.Errorf("compare %d bytes with what others have appended: %w", n, err)
	case !same:
		s.same, s.apart = false, true
	case !s.tells(n, uint64(start)):
		same = false
	case !s.same:
		s.same = true
		glog.V(0).Infof("append %s fh %d: others have appended the same %d bytes, not adding them once more", path, fh.fh, n)
	}
	return theirs, same, nil
}

// holdSame reports whether theirs have the same bytes in [start, stop) as appends, which are
// end to end. Where both have a whole chunk at one place, their digests tell: mounts cut what
// programs fetch into the same chunks, but for where a flush came in between. A chunk that was
// cut keeps the digest of all that it had, so the sizes have to be the same as well. One of
// appends that is not there any more, though failed flushes sent it, was stored by one of them,
// and others have written over it since: theirs is what counts in its place.
func (wfs *WFS) holdSame(ctx context.Context, theirs, appends []*filer_pb.FileChunk, sent *sentChunks, start, stop int64) (bool, error) {
	views, err := filer.ViewFromChunks(ctx, wfs.LookupFn(), theirs, start, stop-start)
	if err != nil {
		return false, err
	}
	digests := make(map[string]string, len(theirs))
	for _, c := range theirs {
		digests[c.GetFileIdString()] = c.ETag
	}
	type content struct {
		digest string
		size   uint64
	}
	whole, covered := make(map[int64]content), int64(0)
	for v := views.Front(); v != nil; v = v.Next {
		if v.Value.ViewSize == v.Value.ChunkSize {
			whole[v.Value.ViewOffset] = content{digests[v.Value.FileId], v.Value.ChunkSize}
		}
		covered += int64(v.Value.ViewSize)
	}
	if covered < stop-start {
		return false, nil // there is a hole
	}
	stored := filer.NewChunkStreamReaderFromLookup(ctx, wfs.LookupFn(), theirs)
	defer stored.Close()
	own := filer.NewChunkStreamReaderFromLookup(ctx, wfs.LookupFn(), appends)
	defer own.Close()
	a, b := make([]byte, 128<<10), make([]byte, 128<<10)
	left := maxCompared
	for _, c := range appends {
		if isMd5(c.ETag) && whole[c.Offset] == (content{c.ETag, c.Size}) {
			continue
		}
		for at, end := c.Offset, min(c.Offset+int64(c.Size), stop); at < end && left > 0; {
			n := min(end-at, int64(len(a)))
			if _, err := stored.ReadAt(a[:n], at); err != nil {
				return false, fmt.Errorf("read others' at %d: %w", at, err)
			}
			if _, err := own.ReadAt(b[:n], at); err != nil {
				if errors.Is(err, util_http.ErrNotFound) && sent.holdsAll([]*filer_pb.FileChunk{c}) {
					break
				}
				return false, fmt.Errorf("read chunk %s: %w", c.GetFileIdString(), err)
			}
			if !bytes.Equal(a[:n], b[:n]) {
				return false, nil
			}
			at, left = at+n, left-n
		}
	}
	return true, nil
}

// isMd5 reports whether etag is the digest of a chunk's bytes, which mounts and filers give
// it. A client that leaves the tag to the volume server gets another one.
func isMd5(etag string) bool {
	return len(etag) == base64.StdEncoding.EncodedLen(md5.Size)
}

// overlayAppends has fh go on from stored with appends, all that it has not published, where
// the program has them. Others may be reading what is stored: that stays in sight. Of the
// handle's chunks only those that reach behind it are needed, the others are for the filer to
// delete. base and own are the handle's base and entry, theirs the chunks of stored in the
// place of appends.
func (wfs *WFS) overlayAppends(fh *FileHandle, base, stored *filer_pb.Entry, version entryVersion, own *filer_pb.Entry, appends, theirs []*filer_pb.FileChunk) {
	pending, mark := fh.pendingAttrs, fh.markSince(base)
	joined := proto.Clone(stored).(*filer_pb.Entry)
	end, behind := int64(filer.FileSize(stored)), int64(math.MaxInt64)
	inFile := filer_pb.ListedFileIds(slices.Concat(stored.Chunks, theirs))
	for _, c := range slices.Concat(stored.Chunks, theirs) {
		behind = min(behind, c.ModifiedTsNs-1)
	}
	for _, c := range appends {
		if _, found := inFile[filer_pb.FileIdOf(c)]; found {
			continue // an earlier flush stored it, its answer lost
		}
		c.ModifiedTsNs = min(c.ModifiedTsNs, behind)
		if c.Offset+int64(c.Size) > end {
			joined.Chunks = append(joined.Chunks, c)
		} else if !mark.sent.holdsAll([]*filer_pb.FileChunk{c}) {
			fh.unusedChunks = append(fh.unusedChunks, c)
		}
	}
	if to := filer.TotalSize(appends); to > uint64(end) {
		joined.ClearContentDigest()
		a, w := joined.Attributes, own.Attributes
		a.FileSize = to
		if fuseTime(w.Mtime, w.MtimeNs).After(fuseTime(a.Mtime, a.MtimeNs)) {
			a.Mtime, a.MtimeNs = w.Mtime, w.MtimeNs
		}
		if fuseTime(w.Ctime, w.CtimeNs).After(fuseTime(a.Ctime, a.CtimeNs)) {
			a.Ctime, a.CtimeNs = w.Ctime, w.CtimeNs
		}
	}
	fh.rebaseEntry(joined, own)
	if stored != base {
		fh.setAuthoritativeBase(stored)
		fh.advanceEntryVersion(version.tsNs, version.signature)
	}
	fh.contentType = stored.Attributes.Mime
	fh.pendingAppend = false
	fh.appendKept = nil
	fh.stream.elsewhere = false
	if pending != 0 {
		reapplyPendingAttrs(fh, base, own, pending, mark)
	}
	wfs.dropKernelFileCache(fh.inode)
}

// hideUnused returns the handle's unused chunks for a create that has chunks. The filer deletes
// those that newer ones hide, but does not look into manifests, and may have folded those that
// hide them: each is put where enough of the plain ones are end to end.
func (fh *FileHandle) hideUnused(chunks []*filer_pb.FileChunk) (hidden []*filer_pb.FileChunk) {
	if len(fh.unusedChunks) == 0 {
		return nil
	}
	_, plain := filer.SeparateManifestChunks(chunks)
	visibles, err := filer.NonOverlappingVisibleIntervals(context.Background(), nil, plain, 0, math.MaxInt64)
	if err != nil {
		return nil
	}
	type run struct{ start, stop, tsNs int64 }
	var longest run
	now := run{tsNs: math.MaxInt64}
	for v := visibles.Front(); v != nil; v = v.Next {
		if v.StartOffset != now.stop {
			now = run{start: v.StartOffset, tsNs: math.MaxInt64}
		}
		now.stop, now.tsNs = v.StopOffset, min(now.tsNs, v.TsNs)
		if now.stop-now.start > longest.stop-longest.start {
			longest = now
		}
	}
	for _, c := range fh.unusedChunks {
		if int64(c.Size) <= longest.stop-longest.start {
			c = proto.Clone(c).(*filer_pb.FileChunk)
			c.Offset, c.ModifiedTsNs = longest.start, longest.tsNs-1
			hidden = append(hidden, c)
		}
	}
	return hidden
}
