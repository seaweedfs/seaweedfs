package filer

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

func TotalSize(chunks []*filer_pb.FileChunk) (size uint64) {
	for _, c := range chunks {
		t := uint64(c.Offset + int64(c.Size))
		if size < t {
			size = t
		}
	}
	return
}

// LatestModifiedTsNs is the newest ModifiedTsNs among chunks. A chunk
// rewritten from them carries it, so it still yields to newer writes.
func LatestModifiedTsNs(chunks []*filer_pb.FileChunk) (tsNs int64) {
	for _, c := range chunks {
		tsNs = max(tsNs, c.ModifiedTsNs)
	}
	return
}

func FileSize(entry *filer_pb.Entry) (size uint64) {
	if entry == nil || entry.Attributes == nil {
		return 0
	}
	fileSize := entry.Attributes.FileSize
	if entry.RemoteEntry != nil && entry.RemoteEntry.RemoteMtime > entry.Attributes.Mtime &&
		!filer_pb.IsRemoteCut(entry.Extended, entry.RemoteEntry) {
		fileSize = maxUint64(fileSize, uint64(entry.RemoteEntry.RemoteSize))
	}
	return maxUint64(TotalSize(entry.GetChunks()), fileSize)
}

func ETag(entry *filer_pb.Entry) (etag string) {
	if entry.Attributes == nil || entry.Attributes.Md5 == nil {
		if etag, ok := ETagOfInlineContent(entry); ok {
			return etag
		}
		return ETagChunks(entry.GetChunks())
	}
	return fmt.Sprintf("%x", entry.Attributes.Md5)
}

func ETagEntry(entry *Entry) (etag string) {
	if entry.IsInRemoteOnly() {
		return entry.Remote.RemoteETag
	}
	if entry.Attr.Md5 == nil {
		if len(entry.GetChunks()) == 0 && entry.FileSize <= uint64(len(entry.Content)) {
			return util.Md5String(entry.Content)
		}
		return ETagChunks(entry.GetChunks())
	}
	return fmt.Sprintf("%x", entry.Attr.Md5)
}

// ETagOfInlineContent is the ETag of an entry that stores no MD5 and whose
// bytes are its inline content, possibly none: their MD5, as for content the
// filer stored itself. A mount writes such an entry for an empty file, and for
// a small one it keeps inline. ok is false for an entry with chunks, or with a
// size past its content (a hole no chunk covers), which ETagChunks names.
func ETagOfInlineContent(entry *filer_pb.Entry) (etag string, ok bool) {
	if len(entry.GetChunks()) != 0 || FileSize(entry) > uint64(len(entry.Content)) {
		return "", false
	}
	return util.Md5String(entry.Content), true
}

func ETagChunks(chunks []*filer_pb.FileChunk) (etag string) {
	if len(chunks) == 1 {
		return fmt.Sprintf("%x", util.Base64Md5ToBytes(chunks[0].ETag))
	}
	var md5Digests [][]byte
	for _, c := range chunks {
		md5Digests = append(md5Digests, util.Base64Md5ToBytes(c.ETag))
	}
	finalETag := fmt.Sprintf("%x-%d", util.Md5(bytes.Join(md5Digests, nil)), len(chunks))
	return finalETag
}

// ChunksToETag leaves out the chunks of a listed file for a reader that takes
// only its size and ETag from them. The size goes to the attributes and, if the
// file stores no ETag or MD5, the ETag of the chunks to where S3 stores one.
// Chunks tell more of a directory, where they mark a prefix object, and of a
// file with a remote entry, so both keep them.
func ChunksToETag(entry *filer_pb.Entry) {
	if len(entry.Chunks) == 0 || entry.IsDirectory || entry.RemoteEntry != nil || entry.Attributes == nil {
		return
	}
	if len(entry.Extended[s3_constants.ExtETagKey]) == 0 && len(entry.Attributes.Md5) == 0 {
		etag := ETagChunks(entry.Chunks)
		if etag == "" {
			// an empty stored ETag reads as none, so only the chunks can tell it
			return
		}
		// the store's entry may share the map
		extended := make(map[string][]byte, len(entry.Extended)+1)
		maps.Copy(extended, entry.Extended)
		extended[s3_constants.ExtETagKey] = []byte(etag)
		entry.Extended = extended
	}
	entry.Attributes.FileSize = FileSize(entry)
	entry.Chunks = nil
}

// CompactFileChunks splits chunks into those still visible and those fully
// covered by newer writes. It fails if the chunk manifests cannot be resolved,
// including when ctx is cancelled.
func CompactFileChunks(ctx context.Context, lookupFileIdFn wdclient.LookupFileIdFunctionType, chunks []*filer_pb.FileChunk) (compacted, garbage []*filer_pb.FileChunk, err error) {

	visibles, err := NonOverlappingVisibleIntervals(ctx, lookupFileIdFn, chunks, 0, math.MaxInt64)
	if err != nil {
		return nil, nil, err
	}

	compacted, garbage = SeparateGarbageChunks(visibles, chunks)

	return
}

func SeparateGarbageChunks(visibles *IntervalList[*VisibleInterval], chunks []*filer_pb.FileChunk) (compacted []*filer_pb.FileChunk, garbage []*filer_pb.FileChunk) {
	if visibles == nil {
		return chunks, nil
	}
	fileIds := make(map[string]bool)
	for x := visibles.Front(); x != nil; x = x.Next {
		interval := x.Value
		fileIds[interval.fileId] = true
	}
	for _, chunk := range chunks {
		if _, found := fileIds[chunk.GetFileIdString()]; found {
			compacted = append(compacted, chunk)
		} else {
			garbage = append(garbage, chunk)
		}
	}
	if len(garbage) > 0 {
		garbage = DoMinusChunks(garbage, compacted)
	}
	return compacted, garbage
}

func FindGarbageChunks(visibles *IntervalList[*VisibleInterval], start int64, stop int64) (garbageFileIds map[string]struct{}) {
	garbageFileIds = make(map[string]struct{})
	for x := visibles.Front(); x != nil; x = x.Next {
		interval := x.Value
		offset := interval.start - interval.offsetInChunk
		if start <= offset && offset+int64(interval.chunkSize) <= stop {
			garbageFileIds[interval.fileId] = struct{}{}
		}
	}
	return
}

// MinusChunks returns the chunks as reads that bs does not: data chunks and
// manifests, with manifests on both sides resolved to what they hold.
//
// A manifest both lists hold is the same needle on both sides, so all it holds
// is held by both and none of it can be in the result. Such manifests are left
// out of both lists and read only if something else as holds might be held by
// bs through one of them. An update that keeps a file's manifests, such as an
// attribute change or an append to a file whose older chunks are folded, then
// reads none of them, where it used to read each one twice.
func MinusChunks(ctx context.Context, lookupFileIdFn wdclient.LookupFileIdFunctionType, as, bs []*filer_pb.FileChunk, invalidator CacheInvalidator) (delta []*filer_pb.FileChunk, err error) {

	as, bs, shared := splitSharedManifests(as, bs)
	if len(as) == 0 {
		return nil, nil // as for a new file: it does not matter what the manifests in bs hold
	}

	aData, aMeta, aErr := ResolveChunkManifest(ctx, lookupFileIdFn, as, 0, math.MaxInt64, invalidator, false)
	if aErr != nil {
		return nil, aErr
	}
	bData, bMeta, bErr := ResolveChunkManifest(ctx, lookupFileIdFn, bs, 0, math.MaxInt64, invalidator, false)
	if bErr != nil {
		return nil, bErr
	}

	dataDelta := DoMinusChunks(aData, bData)
	metaDelta := DoMinusChunks(aMeta, bMeta)
	if len(shared) > 0 && (len(dataDelta) > 0 || len(metaDelta) > 0) {
		// bs may still hold some of these through a manifest both sides keep
		sData, sMeta, sErr := ResolveChunkManifest(ctx, lookupFileIdFn, shared, 0, math.MaxInt64, invalidator, false)
		if sErr != nil {
			return nil, sErr
		}
		dataDelta = DoMinusChunks(dataDelta, sData)
		metaDelta = DoMinusChunks(metaDelta, sMeta)
	}

	delta = append(delta, dataDelta...)
	delta = append(delta, metaDelta...)
	return
}

// sharesChunks reports whether as and bs have a chunk in common. Either can have it
// in a manifest.
func sharesChunks(ctx context.Context, lookupFileIdFn wdclient.LookupFileIdFunctionType, as, bs []*filer_pb.FileChunk, invalidator CacheInvalidator) (bool, error) {
	if len(as) == 0 || len(bs) == 0 {
		return false, nil
	}
	inA := make(map[string]bool)
	for i, chunks := range [][]*filer_pb.FileChunk{as, bs} {
		data, manifests, err := ResolveChunkManifest(ctx, lookupFileIdFn, chunks, 0, math.MaxInt64, invalidator, false)
		if err != nil {
			return false, err
		}
		for _, chunk := range slices.Concat(data, manifests) {
			id := ChunkIdentity(chunk.GetFileIdString())
			if i == 0 {
				inA[id] = true
			} else if inA[id] {
				return true, nil
			}
		}
	}
	return false, nil
}

// splitSharedManifests takes the manifests that both as and bs resolve out of
// both lists and returns them apart, as bs lists them.
func splitSharedManifests(as, bs []*filer_pb.FileChunk) (aRest, bRest, shared []*filer_pb.FileChunk) {
	// what ResolveChunkManifest over a whole file visits: a chunk with an
	// empty span is skipped, along with all it holds
	resolved := func(chunk *filer_pb.FileChunk) bool {
		return chunk.IsChunkManifest && max(chunk.Offset, 0) < min(chunk.Offset+int64(chunk.Size), math.MaxInt64)
	}
	inA := make(map[string]bool)
	for _, chunk := range as {
		if resolved(chunk) {
			inA[ChunkIdentity(chunk.GetFileIdString())] = true
		}
	}
	both := make(map[string]bool)
	for _, chunk := range bs {
		if resolved(chunk) {
			if id := ChunkIdentity(chunk.GetFileIdString()); inA[id] {
				both[id] = true
			}
		}
	}
	if len(both) == 0 {
		return as, bs, nil
	}
	// a skipped listing of a shared manifest adds nothing on either side
	keep := func(chunks []*filer_pb.FileChunk, collect bool) (rest []*filer_pb.FileChunk) {
		for _, chunk := range chunks {
			if chunk.IsChunkManifest && both[ChunkIdentity(chunk.GetFileIdString())] {
				if collect && resolved(chunk) {
					shared = append(shared, chunk)
				}
				continue
			}
			rest = append(rest, chunk)
		}
		return rest
	}
	aRest = keep(as, false)
	bRest = keep(bs, true)
	return aRest, bRest, shared
}

func DoMinusChunks(as, bs []*filer_pb.FileChunk) (delta []*filer_pb.FileChunk) {

	fileIds := make(map[string]bool)
	for _, chunk := range bs {
		fileIds[ChunkIdentity(chunk.GetFileIdString())] = true
	}
	for _, chunk := range as {
		if _, found := fileIds[ChunkIdentity(chunk.GetFileIdString())]; !found {
			delta = append(delta, chunk)
		}
	}

	return
}

// ChunkIdentity names the needle a file ID reads, so equivalent spellings
// compare equal. Malformed IDs are returned unchanged.
func ChunkIdentity(fid string) string {
	volume, path, ok := strings.Cut(fid, ",")
	if !ok {
		return fid
	}
	vid, err := needle.NewVolumeId(volume)
	if err != nil {
		return fid
	}
	var n needle.Needle
	if err := n.ParsePath(path); err != nil {
		return fid
	}
	return (&needle.FileId{VolumeId: vid, Key: n.Id, Cookie: n.Cookie}).String()
}

func DoMinusChunksBySourceFileId(as, bs []*filer_pb.FileChunk) (delta []*filer_pb.FileChunk) {

	fileIds := make(map[string]bool)
	for _, interval := range bs {
		fileIds[ChunkIdentity(interval.GetFileIdString())] = true
		if sourceFileId := interval.GetSourceFileIdString(); sourceFileId != "" {
			fileIds[ChunkIdentity(sourceFileId)] = true
		}
	}
	for _, chunk := range as {
		_, sourceFileIdFound := fileIds[ChunkIdentity(chunk.GetSourceFileIdString())]
		_, fileIdFound := fileIds[ChunkIdentity(chunk.GetFileIdString())]
		if !sourceFileIdFound && !fileIdFound {
			delta = append(delta, chunk)
		}
	}

	return
}

type ChunkView struct {
	FileId        string
	OffsetInChunk int64 // offset within the chunk
	ViewSize      uint64
	ViewOffset    int64 // actual offset in the file, for the data specified via [offset, offset+size) in current chunk
	ChunkSize     uint64
	CipherKey     []byte
	IsGzipped     bool
	ModifiedTsNs  int64
}

// String omits CipherKey so %-format logging can never leak a chunk's key.
func (cv *ChunkView) String() string {
	return fmt.Sprintf("{FileId:%s OffsetInChunk:%d ViewSize:%d ViewOffset:%d ChunkSize:%d IsGzipped:%v ModifiedTsNs:%d}",
		cv.FileId, cv.OffsetInChunk, cv.ViewSize, cv.ViewOffset, cv.ChunkSize, cv.IsGzipped, cv.ModifiedTsNs)
}

func (cv *ChunkView) SetStartStop(start, stop int64) {
	cv.OffsetInChunk += start - cv.ViewOffset
	cv.ViewOffset = start
	cv.ViewSize = uint64(stop - start)
}
func (cv *ChunkView) Clone() IntervalValue {
	return &ChunkView{
		FileId:        cv.FileId,
		OffsetInChunk: cv.OffsetInChunk,
		ViewSize:      cv.ViewSize,
		ViewOffset:    cv.ViewOffset,
		ChunkSize:     cv.ChunkSize,
		CipherKey:     cv.CipherKey,
		IsGzipped:     cv.IsGzipped,
		ModifiedTsNs:  cv.ModifiedTsNs,
	}
}

func (cv *ChunkView) IsFullChunk() bool {
	// IsFullChunk returns true if the view covers the entire chunk from the beginning.
	// This prevents bandwidth amplification when range requests happen to align
	// with chunk boundaries but don't actually want the full chunk.
	return cv.OffsetInChunk == 0 && cv.ViewSize == cv.ChunkSize
}

// CanRangeFetch reports whether fetching just the view's byte range avoids
// reading more than the view needs. Ciphered and compressed chunks are
// stored and served whole — a range on either still costs a full read plus
// decrypt or decompress on the volume server — so partial views of them
// take the shared whole-chunk path instead.
func (cv *ChunkView) CanRangeFetch() bool {
	return cv.CipherKey == nil && !cv.IsGzipped
}

// ViewFromChunks returns the views of chunks that cover [offset, offset+size).
// It fails if the chunk manifests cannot be resolved, including when ctx is
// cancelled.
func ViewFromChunks(ctx context.Context, lookupFileIdFn wdclient.LookupFileIdFunctionType, chunks []*filer_pb.FileChunk, offset int64, size int64) (chunkViews *IntervalList[*ChunkView], err error) {

	visibles, err := NonOverlappingVisibleIntervals(ctx, lookupFileIdFn, chunks, offset, offset+size)
	if err != nil {
		return nil, err
	}

	return ViewFromVisibleIntervals(visibles, offset, size), nil

}

func ViewFromVisibleIntervals(visibles *IntervalList[*VisibleInterval], offset int64, size int64) (chunkViews *IntervalList[*ChunkView]) {

	stop := offset + size
	if size == math.MaxInt64 {
		stop = math.MaxInt64
	}
	if stop < offset {
		stop = math.MaxInt64
	}

	chunkViews = NewIntervalList[*ChunkView]()
	if visibles == nil {
		return chunkViews
	}
	for x := visibles.Front(); x != nil; x = x.Next {
		chunk := x.Value

		chunkStart, chunkStop := max(offset, chunk.start), min(stop, chunk.stop)

		if chunkStart < chunkStop {
			chunkView := &ChunkView{
				FileId:        chunk.fileId,
				OffsetInChunk: chunkStart - chunk.start + chunk.offsetInChunk,
				ViewSize:      uint64(chunkStop - chunkStart),
				ViewOffset:    chunkStart,
				ChunkSize:     chunk.chunkSize,
				CipherKey:     chunk.cipherKey,
				IsGzipped:     chunk.isGzipped,
				ModifiedTsNs:  chunk.modifiedTsNs,
			}
			chunkViews.AppendInterval(&Interval[*ChunkView]{
				StartOffset: chunkStart,
				StopOffset:  chunkStop,
				TsNs:        chunk.modifiedTsNs,
				Value:       chunkView,
				Prev:        nil,
				Next:        nil,
			})
		}
	}

	return chunkViews

}

func MergeIntoVisibles(visibles *IntervalList[*VisibleInterval], start int64, stop int64, chunk *filer_pb.FileChunk) {

	newV := &VisibleInterval{
		start:         start,
		stop:          stop,
		fileId:        chunk.GetFileIdString(),
		modifiedTsNs:  chunk.ModifiedTsNs,
		offsetInChunk: start - chunk.Offset, // the starting position in the chunk
		chunkSize:     chunk.Size,           // size of the chunk
		cipherKey:     chunk.CipherKey,
		isGzipped:     chunk.IsCompressed,
	}

	visibles.InsertInterval(start, stop, chunk.ModifiedTsNs, newV)
}

func MergeIntoChunkViews(chunkViews *IntervalList[*ChunkView], start int64, stop int64, chunk *filer_pb.FileChunk) {

	chunkView := &ChunkView{
		FileId:        chunk.GetFileIdString(),
		OffsetInChunk: start - chunk.Offset,
		ViewSize:      uint64(stop - start),
		ViewOffset:    start,
		ChunkSize:     chunk.Size,
		CipherKey:     chunk.CipherKey,
		IsGzipped:     chunk.IsCompressed,
		ModifiedTsNs:  chunk.ModifiedTsNs,
	}

	chunkViews.InsertInterval(start, stop, chunk.ModifiedTsNs, chunkView)
}

// NonOverlappingVisibleIntervals translates the file chunk into VisibleInterval in memory
// If the file chunk content is a chunk manifest
func NonOverlappingVisibleIntervals(ctx context.Context, lookupFileIdFn wdclient.LookupFileIdFunctionType, chunks []*filer_pb.FileChunk, startOffset int64, stopOffset int64) (visibles *IntervalList[*VisibleInterval], err error) {

	chunks, _, err = ResolveChunkManifest(ctx, lookupFileIdFn, chunks, startOffset, stopOffset, nil, true)
	if err != nil {
		return
	}

	visibles2 := readResolvedChunks(chunks, 0, math.MaxInt64)

	return visibles2, err
}

// find non-overlapping visible intervals
// visible interval map to one file chunk

type VisibleInterval struct {
	start         int64
	stop          int64
	modifiedTsNs  int64
	fileId        string
	offsetInChunk int64
	chunkSize     uint64
	cipherKey     []byte
	isGzipped     bool
}

func (v *VisibleInterval) SetStartStop(start, stop int64) {
	v.offsetInChunk += start - v.start
	v.start, v.stop = start, stop
}
func (v *VisibleInterval) Clone() IntervalValue {
	return &VisibleInterval{
		start:         v.start,
		stop:          v.stop,
		modifiedTsNs:  v.modifiedTsNs,
		fileId:        v.fileId,
		offsetInChunk: v.offsetInChunk,
		chunkSize:     v.chunkSize,
		cipherKey:     v.cipherKey,
		isGzipped:     v.isGzipped,
	}
}

func min(x, y int64) int64 {
	if x <= y {
		return x
	}
	return y
}
func max(x, y int64) int64 {
	if x <= y {
		return y
	}
	return x
}
