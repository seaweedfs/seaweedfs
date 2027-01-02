package filer

import (
	"bytes"
	"cmp"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
	"time"

	"slices"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

var getLookupFileIdBackoffSchedule = []time.Duration{
	150 * time.Millisecond,
	600 * time.Millisecond,
	1800 * time.Millisecond,
}

var (
	jwtSigningReadKey        security.SigningKey
	jwtSigningReadKeyExpires int
	loadJwtConfigOnce        sync.Once
)

func loadJwtConfig() {
	v := util.GetViper()
	jwtSigningReadKey = security.SigningKey(v.GetString("jwt.signing.read.key"))
	jwtSigningReadKeyExpires = v.GetInt("jwt.signing.read.expires_after_seconds")
	if jwtSigningReadKeyExpires == 0 {
		jwtSigningReadKeyExpires = 60
	}
}

// JwtForVolumeServer generates a JWT token for volume server read operations if jwt.signing.read is configured
func JwtForVolumeServer(fileId string) string {
	if token, ok := security.VolumeReadToken(context.Background(), fileId); ok {
		return token
	}
	loadJwtConfigOnce.Do(loadJwtConfig)
	if len(jwtSigningReadKey) == 0 {
		return ""
	}
	return string(security.GenJwtForVolumeServer(jwtSigningReadKey, jwtSigningReadKeyExpires, fileId))
}

// ChunkReadJwt returns the credential for reading fileId from urlStrings. A
// lookup answers with the volume servers holding the needle or with a filer
// proxying it, never a mix. A proxied chunk is a request to the filer, which
// authorizes it and attaches the volume credential itself, so the token there
// is a filer one.
func ChunkReadJwt(urlStrings []string, fileId string) string {
	if len(urlStrings) > 0 && util_http.IsProxyChunkUrl(urlStrings[0]) {
		return util_http.JwtForFilerServer(false)
	}
	return JwtForVolumeServer(fileId)
}

func HasData(entry *filer_pb.Entry) bool {

	if len(entry.Content) > 0 {
		return true
	}

	return len(entry.GetChunks()) > 0
}

// IsSameData reports whether two entries hold the same content. A size
// change over the same chunks is a cut or a sparse grow, so it is not.
func IsSameData(a, b *filer_pb.Entry) bool {

	if FileSize(a) != FileSize(b) {
		return false
	}
	if !bytes.Equal(a.Content, b.Content) {
		return false
	}

	return isSameChunks(a.Chunks, b.Chunks)
}

func isSameChunks(a, b []*filer_pb.FileChunk) bool {
	if len(a) != len(b) {
		return false
	}
	// With the original order and timestamps intact, overlapping chunks
	// have the same precedence, including ties.
	if slices.EqualFunc(a, b, func(x, y *filer_pb.FileChunk) bool {
		return x.ModifiedTsNs == y.ModifiedTsNs && sameChunkRangeAndData(x, y)
	}) {
		return true
	}

	// Disjoint chunks can be rewritten or listed in a different order.
	byOffset := func(x, y *filer_pb.FileChunk) int { return cmp.Compare(x.Offset, y.Offset) }
	a, b = slices.Clone(a), slices.Clone(b)
	slices.SortFunc(a, byOffset)
	slices.SortFunc(b, byOffset)
	for i, chunk := range a {
		if !sameChunkRangeAndData(chunk, b[i]) || (i > 0 && a[i-1].Offset+int64(a[i-1].Size) > chunk.Offset) {
			return false
		}
	}
	return true
}

func sameChunkRangeAndData(a, b *filer_pb.FileChunk) bool {
	if a.Offset != b.Offset || a.Size != b.Size || a.IsChunkManifest != b.IsChunkManifest {
		return false
	}
	if a.ETag != "" || b.ETag != "" {
		return a.ETag == b.ETag
	}
	// An absent digest cannot identify the bytes of two different needles.
	return (a.FileId != "" || a.Fid != nil) && sameChunk(a, b)
}

// WriteInlineContent writes bytes [offset, offset+size) of a file whose data
// is content, with zeros past its end.
func WriteInlineContent(w io.Writer, content []byte, offset, size int64) error {
	if offset < int64(len(content)) {
		n := min(int64(len(content))-offset, size)
		if _, err := w.Write(content[offset : offset+n]); err != nil {
			return err
		}
		size -= n
	}
	return writeZero(context.Background(), w, size)
}

// StreamFile writes a whole file, and caches it from its remote first if it has no
// local data yet.
func StreamFile(client filer_pb.SeaweedFilerClient, masterClient wdclient.HasLookupFileIdFunction, writer io.Writer, dir, name string) error {
	respLookupEntry, err := filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{
		Name:      name,
		Directory: dir,
	})
	if err != nil {
		return err
	}

	entry := respLookupEntry.Entry
	entry, size, err := CacheToRead(context.Background(), client, dir, entry, 0)
	if err != nil {
		return err
	}

	// inline content, with zeros past its end if the file was grown
	if size == int64(len(entry.Content)) || entry.IsInlineFile() {
		return WriteInlineContent(writer, entry.Content, 0, size)
	}

	return StreamContent(masterClient, writer, entry.GetChunks(), 0, size)
}

// CacheToRead returns the entry with its data in the cluster, and how much to
// read of it: a file of a mounted remote has no chunks until it is cached. A
// maxSize above zero refuses to cache a larger one.
func CacheToRead(ctx context.Context, client filer_pb.SeaweedFilerClient, dir string, entry *filer_pb.Entry, maxSize int64) (*filer_pb.Entry, int64, error) {
	size, uncached := streamSize(entry)
	if !uncached {
		return entry, size, nil
	}
	resp, err := client.CacheRemoteObjectToLocalCluster(ctx, &filer_pb.CacheRemoteObjectToLocalClusterRequest{
		Directory: dir,
		Name:      entry.Name,
		MaxSize:   maxSize,
	})
	if err != nil {
		return nil, 0, fmt.Errorf("cache from remote: %w", err)
	}
	// the filer answers with the file it has now, which may be another one
	if size, uncached = streamSize(resp.Entry); uncached {
		return nil, 0, errors.New("cache from remote: the file changed and is not cached")
	}
	return resp.Entry, size, nil
}

// streamSize returns how much to read of a file, and whether it has to be
// cached from its remote first.
func streamSize(entry *filer_pb.Entry) (size int64, uncached bool) {
	// some writers of inline content leave FileSize at zero
	size = max(int64(FileSize(entry)), int64(len(entry.Content)))
	return size, entry.IsInRemoteOnly() && size > int64(len(entry.Content))
}

// paddedContent reads as inline content followed by zeros.
type paddedContent []byte

func (c paddedContent) ReadAt(p []byte, off int64) (int, error) {
	n := 0
	if off < int64(len(c)) {
		n = copy(p, c[off:])
	}
	clear(p[n:])
	return len(p), nil
}

func NewFileReader(filerClient filer_pb.FilerClient, entry *filer_pb.Entry) io.Reader {
	if len(entry.Content) > 0 {
		if size := int64(entry.GetAttributes().GetFileSize()); size > int64(len(entry.Content)) {
			return io.NewSectionReader(paddedContent(entry.Content), 0, size)
		}
		return bytes.NewReader(entry.Content)
	}
	reader := NewChunkStreamReader(filerClient, entry.GetChunks())
	if !entry.IsInRemoteOnly() {
		reader.readHolesAsZeros(int64(maxUint64(TotalSize(entry.GetChunks()), entry.GetAttributes().GetFileSize())))
	}
	return reader
}

type DoStreamContent func(writer io.Writer) error

func PrepareStreamContent(masterClient wdclient.HasLookupFileIdFunction, jwtFunc VolumeServerJwtFunction, chunks []*filer_pb.FileChunk, offset int64, size int64) (DoStreamContent, error) {
	return PrepareStreamContentWithThrottler(context.Background(), masterClient, jwtFunc, chunks, offset, size, 0)
}

type VolumeServerJwtFunction func(fileId string) string

// refreshUrls lets a fetch loop relearn a chunk's locations inside a single
// read: drop the cached entry and look it up again, whether every location
// failed or one did while another answered. Nil when there is nothing to
// invalidate against. A cancelled read keeps the cached locations.
func refreshUrls(ctx context.Context, invalidator CacheInvalidator, lookupFn wdclient.LookupFileIdFunctionType, fileId string) util_http.RefreshUrlsFunc {
	if invalidator == nil || lookupFn == nil {
		return nil
	}
	return func() []string {
		if ctx.Err() != nil {
			return nil
		}
		invalidator.InvalidateCache(fileId)
		urls, err := lookupFn(ctx, fileId)
		if err != nil {
			glog.V(0).InfofCtx(ctx, "re-lookup chunk %s: %v", fileId, err)
			return nil
		}
		return urls
	}
}

// retryFetchWithFreshLocations is the shared self-heal for the read paths: when a chunk fetch
// fails, invalidate the cached volume locations, re-lookup, and call refetch only when the
// resolved locations actually changed (so we never retry against the same servers). originalErr
// is returned unchanged when no retry is attempted, so callers surface the real fetch failure.
func retryFetchWithFreshLocations(ctx context.Context, invalidator CacheInvalidator, lookupFn wdclient.LookupFileIdFunctionType, fileId string, oldUrls []string, originalErr error, refetch func(newUrls []string) error) error {
	// the caller may have gone away between its own check and this one; a
	// cancelled read is no evidence the locations are wrong, and callers such
	// as volume.fsck tell an abort from real corruption with errors.Is
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if invalidator == nil {
		return originalErr
	}

	glog.V(0).InfofCtx(ctx, "read chunk %s failed, invalidating cache and retrying: %v", fileId, originalErr)
	invalidator.InvalidateCache(fileId)

	newUrls, lookupErr := lookupFn(ctx, fileId)
	if lookupErr != nil {
		glog.WarningfCtx(ctx, "failed to re-lookup chunk %s after cache invalidation: %v", fileId, lookupErr)
		return fmt.Errorf("re-lookup chunk %s after cache invalidation: %w", fileId, lookupErr)
	}
	if len(newUrls) == 0 {
		glog.WarningfCtx(ctx, "re-lookup for chunk %s returned no locations, skipping retry", fileId)
		return fmt.Errorf("re-lookup chunk %s returned no locations", fileId)
	}
	if util_http.SameUrls(oldUrls, newUrls) {
		glog.V(0).InfofCtx(ctx, "re-lookup returned same locations for chunk %s, skipping retry", fileId)
		return originalErr
	}

	glog.V(0).InfofCtx(ctx, "retrying read chunk %s with %d new locations", fileId, len(newUrls))
	return refetch(newUrls)
}

func PrepareStreamContentWithThrottler(ctx context.Context, masterClient wdclient.HasLookupFileIdFunction, jwtFunc VolumeServerJwtFunction, chunks []*filer_pb.FileChunk, offset int64, size int64, downloadMaxBytesPs int64) (DoStreamContent, error) {
	glog.V(4).InfofCtx(ctx, "prepare to stream content for chunks: %d", len(chunks))
	visibles, err := NonOverlappingVisibleIntervals(ctx, masterClient.GetLookupFileIdFunction(), chunks, offset, offset+size)
	if err != nil {
		return nil, err
	}
	chunkViews := ViewFromVisibleIntervals(visibles, offset, size)

	fileId2Url := make(map[string][]string)

	for x := chunkViews.Front(); x != nil; x = x.Next {
		chunkView := x.Value
		var urlStrings []string
		var err error
		for _, backoff := range getLookupFileIdBackoffSchedule {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			urlStrings, err = masterClient.GetLookupFileIdFunction()(ctx, chunkView.FileId)
			if err == nil && len(urlStrings) > 0 {
				break
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			glog.V(4).InfofCtx(ctx, "waiting for chunk: %s", chunkView.FileId)
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				if !timer.Stop() {
					<-timer.C
				}
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
		if err != nil {
			glog.V(1).InfofCtx(ctx, "operation LookupFileId %s failed, err: %v", chunkView.FileId, err)
			return nil, err
		} else if len(urlStrings) == 0 {
			errUrlNotFound := fmt.Errorf("operation LookupFileId %s failed, err: urls not found", chunkView.FileId)
			glog.ErrorCtx(ctx, errUrlNotFound)
			return nil, errUrlNotFound
		}
		fileId2Url[chunkView.FileId] = urlStrings
	}

	return func(writer io.Writer) error {
		downloadThrottler := util.NewWriteThrottler(downloadMaxBytesPs)
		remaining := size
		for x := chunkViews.Front(); x != nil; x = x.Next {
			chunkView := x.Value
			if offset < chunkView.ViewOffset {
				gap := chunkView.ViewOffset - offset
				remaining -= gap
				glog.V(4).InfofCtx(ctx, "zero [%d,%d)", offset, chunkView.ViewOffset)
				err := writeZero(ctx, writer, gap)
				if err != nil {
					return fmt.Errorf("write zero [%d,%d): %w", offset, chunkView.ViewOffset, err)
				}
				offset = chunkView.ViewOffset
			}
			urlStrings := fileId2Url[chunkView.FileId]
			start := time.Now()
			selectJwt := func() string { return jwtFunc(chunkView.FileId) }
			invalidator, _ := masterClient.(CacheInvalidator)
			written, err := retriedStreamFetchChunkData(ctx, writer, urlStrings, selectJwt, chunkView.CipherKey, chunkView.IsGzipped, chunkView.IsFullChunk(), chunkView.OffsetInChunk, int(chunkView.ViewSize), refreshUrls(ctx, invalidator, masterClient.GetLookupFileIdFunction(), chunkView.FileId))

			if err != nil && ctx.Err() != nil {
				return ctx.Err()
			}

			// If read failed, try to invalidate cache and re-lookup
			if err != nil && written == 0 {
				err = retryFetchWithFreshLocations(ctx, invalidator, masterClient.GetLookupFileIdFunction(), chunkView.FileId, urlStrings, err, func(newUrls []string) error {
					_, refetchErr := retriedStreamFetchChunkData(ctx, writer, newUrls, selectJwt, chunkView.CipherKey, chunkView.IsGzipped, chunkView.IsFullChunk(), chunkView.OffsetInChunk, int(chunkView.ViewSize), nil)
					if refetchErr == nil {
						// Update the map so subsequent references use fresh URLs
						fileId2Url[chunkView.FileId] = newUrls
					}
					return refetchErr
				})
			}

			offset += int64(chunkView.ViewSize)
			remaining -= int64(chunkView.ViewSize)
			stats.FilerRequestHistogram.WithLabelValues("chunkDownload").Observe(time.Since(start).Seconds())
			if err != nil {
				stats.FilerHandlerCounter.WithLabelValues("chunkDownloadError").Inc()
				return fmt.Errorf("read chunk: %w", err)
			}
			stats.FilerHandlerCounter.WithLabelValues("chunkDownload").Inc()
			downloadThrottler.MaybeSlowdown(int64(chunkView.ViewSize))
		}
		if remaining > 0 {
			glog.V(4).InfofCtx(ctx, "zero [%d,%d)", offset, offset+remaining)
			err := writeZero(ctx, writer, remaining)
			if err != nil {
				return fmt.Errorf("write zero [%d,%d): %w", offset, offset+remaining, err)
			}
		}

		return nil
	}, nil
}

// PrepareStreamContentWithPrefetch is like PrepareStreamContentWithThrottler but uses
// concurrent chunk prefetching to overlap network I/O. When prefetchAhead > 1, fetch
// goroutines establish HTTP connections to volume servers ahead of time, streaming data
// through io.Pipe with minimal memory overhead.
//
// prefetchAhead controls the number of chunks fetched concurrently:
//   - 0 or 1: falls back to sequential fetching (same as PrepareStreamContentWithThrottler)
//   - 2+: uses pipe-based prefetch pipeline with that many concurrent fetches
func PrepareStreamContentWithPrefetch(ctx context.Context, masterClient wdclient.HasLookupFileIdFunction, jwtFunc VolumeServerJwtFunction, chunks []*filer_pb.FileChunk, offset int64, size int64, downloadMaxBytesPs int64, prefetchAhead int) (DoStreamContent, error) {
	if prefetchAhead <= 1 {
		return PrepareStreamContentWithThrottler(ctx, masterClient, jwtFunc, chunks, offset, size, downloadMaxBytesPs)
	}

	glog.V(4).InfofCtx(ctx, "prepare to stream content with prefetch=%d for chunks: %d", prefetchAhead, len(chunks))
	visibles, err := NonOverlappingVisibleIntervals(ctx, masterClient.GetLookupFileIdFunction(), chunks, offset, offset+size)
	if err != nil {
		return nil, err
	}
	chunkViews := ViewFromVisibleIntervals(visibles, offset, size)

	fileId2Url := make(map[string][]string)

	for x := chunkViews.Front(); x != nil; x = x.Next {
		chunkView := x.Value
		var urlStrings []string
		var err error
		for _, backoff := range getLookupFileIdBackoffSchedule {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			urlStrings, err = masterClient.GetLookupFileIdFunction()(ctx, chunkView.FileId)
			if err == nil && len(urlStrings) > 0 {
				break
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			glog.V(4).InfofCtx(ctx, "waiting for chunk: %s", chunkView.FileId)
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				if !timer.Stop() {
					<-timer.C
				}
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
		if err != nil {
			glog.V(1).InfofCtx(ctx, "operation LookupFileId %s failed, err: %v", chunkView.FileId, err)
			return nil, err
		} else if len(urlStrings) == 0 {
			errUrlNotFound := fmt.Errorf("operation LookupFileId %s failed, err: urls not found", chunkView.FileId)
			glog.ErrorCtx(ctx, errUrlNotFound)
			return nil, errUrlNotFound
		}
		fileId2Url[chunkView.FileId] = urlStrings
	}

	return func(writer io.Writer) error {
		return streamChunksPrefetched(ctx, writer, chunkViews, fileId2Url, jwtFunc, masterClient, offset, size, downloadMaxBytesPs, prefetchAhead)
	}, nil
}

func StreamContent(masterClient wdclient.HasLookupFileIdFunction, writer io.Writer, chunks []*filer_pb.FileChunk, offset int64, size int64) error {
	streamFn, err := PrepareStreamContent(masterClient, JwtForVolumeServer, chunks, offset, size)
	if err != nil {
		return err
	}
	return streamFn(writer)
}

// ----------------  ReadAllReader ----------------------------------

func writeZero(ctx context.Context, w io.Writer, size int64) (err error) {
	zeroPadding := make([]byte, 1024)
	var written int
	for size > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		if size > 1024 {
			written, err = w.Write(zeroPadding)
		} else {
			written, err = w.Write(zeroPadding[:size])
		}
		size -= int64(written)
		if err != nil {
			return
		}
	}
	return
}

// ----------------  ChunkStreamReader ----------------------------------

// A reader buffers recently fetched chunks, not just the last one: readers
// consumed through io.SectionReader (e.g. parallel multipart uploads) keep a
// handful of part-sized windows hot at once, and a single shared buffer would
// refetch a whole chunk on nearly every ReadAt. The bounds cap the memory of
// tiny chunks as well as the total buffered bytes.
const maxBufferedChunks = 16
const maxBufferedChunkBytes = 128 << 20

type bufferedChunk struct {
	offset int64
	data   []byte
}

type ChunkStreamReader struct {
	// bounds the chunk lookups and fetches, as it bounded resolving the chunks
	ctx               context.Context
	head              *Interval[*ChunkView]
	chunkView         *Interval[*ChunkView]
	totalSize         int64
	logicOffset       int64
	buffer            []byte
	bufferOffset      int64
	bufferLock        sync.Mutex
	chunk             string
	chunkBuffers      map[int64]*list.Element
	chunkBuffersLru   *list.List
	chunkBuffersBytes int64
	lookupFileId      wdclient.LookupFileIdFunctionType
	sourceErr         error
	fileSize          int64
}

var _ = io.ReadSeeker(&ChunkStreamReader{})
var _ = io.ReaderAt(&ChunkStreamReader{})
var _ = io.Closer(&ChunkStreamReader{})

// doNewChunkStreamReader builds a reader over chunks. If their manifests cannot
// be resolved, the reader fails every read with that error and reports it as its
// SourceError.
func doNewChunkStreamReader(ctx context.Context, lookupFileIdFn wdclient.LookupFileIdFunctionType, chunks []*filer_pb.FileChunk) *ChunkStreamReader {

	chunkViews, err := ViewFromChunks(ctx, lookupFileIdFn, chunks, 0, math.MaxInt64)
	if err != nil {
		return &ChunkStreamReader{
			ctx:          ctx,
			lookupFileId: lookupFileIdFn,
			sourceErr:    err,
		}
	}

	var totalSize int64
	for x := chunkViews.Front(); x != nil; x = x.Next {
		chunk := x.Value
		totalSize += int64(chunk.ViewSize)
	}

	return &ChunkStreamReader{
		ctx:          ctx,
		head:         chunkViews.Front(),
		chunkView:    chunkViews.Front(),
		lookupFileId: lookupFileIdFn,
		totalSize:    totalSize,
	}
}

func NewChunkStreamReaderFromFiler(ctx context.Context, masterClient *wdclient.MasterClient, chunks []*filer_pb.FileChunk) *ChunkStreamReader {

	return doNewChunkStreamReader(ctx, masterClient.GetLookupFileIdFunction(), chunks)
}

// NewChunkStreamReaderFromLookup creates a ChunkStreamReader from a lookup function.
// Used by clients that already have a LookupFileIdFunctionType (e.g., from FilerSource).
func NewChunkStreamReaderFromLookup(ctx context.Context, lookupFn wdclient.LookupFileIdFunctionType, chunks []*filer_pb.FileChunk) *ChunkStreamReader {
	return doNewChunkStreamReader(ctx, lookupFn, chunks)
}

func NewChunkStreamReader(filerClient filer_pb.FilerClient, chunks []*filer_pb.FileChunk) *ChunkStreamReader {

	lookupFileIdFn := LookupFn(filerClient)

	return doNewChunkStreamReader(context.Background(), lookupFileIdFn, chunks)
}

func (c *ChunkStreamReader) ReadAt(p []byte, off int64) (n int, err error) {
	c.bufferLock.Lock()
	defer c.bufferLock.Unlock()
	if err = c.prepareBufferFor(off); err != nil {
		return
	}
	c.logicOffset = off
	return c.doRead(p)
}

func (c *ChunkStreamReader) Read(p []byte) (n int, err error) {
	c.bufferLock.Lock()
	defer c.bufferLock.Unlock()
	return c.doRead(p)
}

func (c *ChunkStreamReader) doRead(p []byte) (n int, err error) {
	// fmt.Printf("do read [%d,%d) at %s[%d,%d)\n", c.logicOffset, c.logicOffset+int64(len(p)), c.chunk, c.bufferOffset, c.bufferOffset+int64(len(c.buffer)))
	for n < len(p) {
		// println("read", c.logicOffset)
		if err = c.prepareBufferFor(c.logicOffset); err != nil {
			return
		}
		t := copy(p[n:], c.buffer[c.logicOffset-c.bufferOffset:])
		n += t
		c.logicOffset += int64(t)
	}
	return
}

func (c *ChunkStreamReader) isBufferEmpty() bool {
	return len(c.buffer) <= int(c.logicOffset-c.bufferOffset)
}

func (c *ChunkStreamReader) Seek(offset int64, whence int) (int64, error) {
	c.bufferLock.Lock()
	defer c.bufferLock.Unlock()

	var err error
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		offset += c.logicOffset
	case io.SeekEnd:
		offset = c.totalSize + offset
	}
	if offset > c.totalSize {
		err = io.ErrUnexpectedEOF
	} else {
		c.logicOffset = offset
	}

	return offset, err

}

func insideChunk(offset int64, chunk *ChunkView) bool {
	return chunk.ViewOffset <= offset && offset < chunk.ViewOffset+int64(chunk.ViewSize)
}

func (c *ChunkStreamReader) prepareBufferFor(offset int64) (err error) {
	// a reader without chunk views has a source error only if ViewFromChunks failed
	if c.head == nil && c.sourceErr != nil {
		return c.sourceErr
	}
	// stay in the same chunk
	if c.bufferOffset <= offset && offset < c.bufferOffset+int64(len(c.buffer)) {
		return nil
	}
	if c.fileSize > 0 {
		return c.bufferSparse(offset)
	}
	// glog.V(2).Infof("c.chunkView: %v buffer:[%d,%d) offset:%d totalSize:%d", c.chunkView, c.bufferOffset, c.bufferOffset+int64(len(c.buffer)), offset, c.totalSize)

	// find a possible chunk view
	p := c.chunkView
	for p != nil {
		chunk := p.Value
		// glog.V(2).Infof("prepareBufferFor check chunk:[%d,%d)", chunk.ViewOffset, chunk.ViewOffset+int64(chunk.ViewSize))
		if insideChunk(offset, chunk) {
			if c.isBufferEmpty() || c.bufferOffset != chunk.ViewOffset {
				c.chunkView = p
				return c.fetchChunkToBuffer(chunk)
			}
		}
		if offset < c.bufferOffset {
			p = p.Prev
		} else {
			p = p.Next
		}
	}

	return io.EOF
}

var holeZeros = make([]byte, 256*1024)

func (c *ChunkStreamReader) readHolesAsZeros(size int64) {
	c.fileSize = size
	c.totalSize = max(c.totalSize, size)
}

// bufferSparse steps from the current view to the first view ending after
// offset, then buffers that view if it covers offset, or zeros up to its start
// or the file size.
func (c *ChunkStreamReader) bufferSparse(offset int64) error {
	if offset < 0 {
		return fmt.Errorf("read at negative offset %d", offset)
	}
	p := c.chunkView
	if p == nil {
		p = c.head
	}
	for p != nil && p.Prev != nil && p.Value.ViewOffset > offset {
		p = p.Prev
	}
	for p != nil && p.Next != nil && p.Value.ViewOffset+int64(p.Value.ViewSize) <= offset {
		p = p.Next
	}
	if p != nil && insideChunk(offset, p.Value) {
		c.chunkView = p
		if err := c.fetchChunkToBuffer(p.Value); err != nil {
			return err
		}
		if offset >= c.bufferOffset+int64(len(c.buffer)) {
			return c.rememberSourceError(io.ErrUnexpectedEOF)
		}
		return nil
	}
	if offset >= c.fileSize {
		return io.EOF
	}
	end := c.fileSize
	if p != nil {
		c.chunkView = p
		if p.Value.ViewOffset > offset {
			end = p.Value.ViewOffset
		}
	}
	c.buffer = holeZeros[:min(end-offset, int64(len(holeZeros)))]
	c.bufferOffset = offset
	return nil
}

func (c *ChunkStreamReader) fetchChunkToBuffer(chunkView *ChunkView) error {
	if elem, ok := c.chunkBuffers[chunkView.ViewOffset]; ok {
		buffered := elem.Value.(*bufferedChunk)
		c.chunkBuffersLru.MoveToFront(elem)
		c.buffer = buffered.data
		c.bufferOffset = buffered.offset
		c.chunk = chunkView.FileId
		return nil
	}
	ctx := c.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	urlStrings, err := c.lookupFileId(ctx, chunkView.FileId)
	if err != nil {
		glog.V(1).Infof("operation LookupFileId %s failed, err: %v", chunkView.FileId, err)
		return c.rememberSourceError(err)
	}
	if chunkView.ViewSize > util_http.MaxChunkBuffer {
		return c.rememberSourceError(fmt.Errorf("read chunk %s: invalid size %d", chunkView.FileId, chunkView.ViewSize))
	}
	size := int(chunkView.ViewSize)
	buffer, err := util_http.ReadChunkInSteps(make([]byte, min(int64(size), util_http.ChunkBufferAhead)), size, func(part []byte, at int) error {
		isFullChunk := chunkView.IsFullChunk() && len(part) == size
		return util_http.ReadChunk(ctx, part, urlStrings, ChunkReadJwt(urlStrings, chunkView.FileId), chunkView.CipherKey, chunkView.IsGzipped, isFullChunk, chunkView.OffsetInChunk+int64(at))
	})
	if err != nil {
		// Wrapped, as a bare io.ErrUnexpectedEOF ends a log file for its readers.
		return c.rememberSourceError(fmt.Errorf("read chunk %s: %w", chunkView.FileId, err))
	}
	c.buffer = buffer
	c.bufferOffset = chunkView.ViewOffset
	c.chunk = chunkView.FileId
	c.rememberBufferedChunk(chunkView.ViewOffset, c.buffer)

	// glog.V(0).Infof("fetched %s [%d,%d)", chunkView.FileId, chunkView.ViewOffset, chunkView.ViewOffset+int64(chunkView.ViewSize))

	return nil
}

// rememberBufferedChunk caches a fetched chunk by its view offset and evicts
// the least recently used ones past the bounds. The chunk just inserted always
// survives eviction so the read that fetched it can proceed.
func (c *ChunkStreamReader) rememberBufferedChunk(offset int64, data []byte) {
	if c.chunkBuffers == nil {
		c.chunkBuffers = make(map[int64]*list.Element)
		c.chunkBuffersLru = list.New()
	}
	c.chunkBuffers[offset] = c.chunkBuffersLru.PushFront(&bufferedChunk{offset: offset, data: data})
	c.chunkBuffersBytes += int64(len(data))
	for c.chunkBuffersLru.Len() > 1 &&
		(c.chunkBuffersLru.Len() > maxBufferedChunks || c.chunkBuffersBytes > maxBufferedChunkBytes) {
		back := c.chunkBuffersLru.Back()
		evicted := back.Value.(*bufferedChunk)
		c.chunkBuffersLru.Remove(back)
		delete(c.chunkBuffers, evicted.offset)
		c.chunkBuffersBytes -= int64(len(evicted.data))
	}
}

func (c *ChunkStreamReader) rememberSourceError(err error) error {
	if c.sourceErr == nil {
		c.sourceErr = err
	}
	return err
}

// SourceError returns the first lookup or chunk read failure, or nil.
func (c *ChunkStreamReader) SourceError() error {
	c.bufferLock.Lock()
	defer c.bufferLock.Unlock()
	return c.sourceErr
}

// ReaderSourceError returns the SourceError of a reader from NewFileReader, or nil.
func ReaderSourceError(r io.Reader) error {
	if csr, ok := r.(*ChunkStreamReader); ok {
		return csr.SourceError()
	}
	return nil
}

func (c *ChunkStreamReader) Close() error {
	c.bufferLock.Lock()
	defer c.bufferLock.Unlock()
	c.buffer = nil
	c.chunkBuffers = nil
	c.chunkBuffersLru = nil
	c.chunkBuffersBytes = 0
	c.head = nil
	c.chunkView = nil
	return nil
}

func VolumeId(fileId string) string {
	lastCommaIndex := strings.LastIndex(fileId, ",")
	if lastCommaIndex > 0 {
		return fileId[:lastCommaIndex]
	}
	return fileId
}
