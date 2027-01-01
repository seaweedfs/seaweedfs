package filer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/wdclient"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

var bytesBufferPool = sync.Pool{
	New: func() interface{} {
		return new(bytes.Buffer)
	},
}

// Keep Manifest reads bounded across all recursion levels of one resolution.
const maxChunkManifestResolveWorkers = 4

// Size of the job queue buffer. Large enough that submission does not block
// under normal chunk counts, so a promptly-failing manifest is always queued
// and can cancel stalled sibling reads once a worker picks it up.
const chunkManifestResolveJobBufferSize = 128

func HasChunkManifest(chunks []*filer_pb.FileChunk) bool {
	for _, chunk := range chunks {
		if chunk.IsChunkManifest {
			return true
		}
	}
	return false
}

// HasCipherKey reports whether any of the chunks is encrypted. A manifest carries
// the key of each chunk it lists, so one that lists such a chunk is stored
// encrypted, whatever the setting of the writer that folds it.
func HasCipherKey(chunks []*filer_pb.FileChunk) bool {
	return slices.ContainsFunc(chunks, func(chunk *filer_pb.FileChunk) bool { return len(chunk.CipherKey) > 0 })
}

func SeparateManifestChunks(chunks []*filer_pb.FileChunk) (manifestChunks, nonManifestChunks []*filer_pb.FileChunk) {
	for _, c := range chunks {
		if c.IsChunkManifest {
			manifestChunks = append(manifestChunks, c)
		} else {
			nonManifestChunks = append(nonManifestChunks, c)
		}
	}
	return
}

// ResolveChunkManifest expands manifests into the data chunks they hold. With
// cutToSpan, for reading a file's bytes, each manifest's chunks are cut to the
// manifest's span, since an older truncate could shorten a manifest and leave
// its chunks whole. Deletions and chunk-list comparisons need every referenced
// chunk, so they pass false.
func ResolveChunkManifest(ctx context.Context, lookupFileIdFn wdclient.LookupFileIdFunctionType, chunks []*filer_pb.FileChunk, startOffset, stopOffset int64, invalidator CacheInvalidator, cutToSpan bool) (dataChunks, manifestChunks []*filer_pb.FileChunk, manifestResolveErr error) {
	return ResolveChunkManifestWithFilerJwt(ctx, lookupFileIdFn, nil, chunks, startOffset, stopOffset, invalidator, cutToSpan)
}

// cutToManifestSpan returns the chunks a manifest holds, cut to the manifest's
// span: chunks that start at or past its end are dropped, and one that crosses
// it is shortened, in a copy. A manifest made by MaybeManifestize spans its
// chunks exactly, so this only changes one a truncate shortened.
func cutToManifestSpan(manifest *filer_pb.FileChunk, held []*filer_pb.FileChunk) []*filer_pb.FileChunk {
	end := manifest.Offset + int64(manifest.Size)
	var cut []*filer_pb.FileChunk
	for i, chunk := range held {
		chunkEnd := chunk.Offset + int64(chunk.Size)
		if chunkEnd <= end {
			if cut != nil {
				cut = append(cut, chunk)
			}
			continue
		}
		if cut == nil {
			cut = append(make([]*filer_pb.FileChunk, 0, len(held)), held[:i]...)
		}
		if chunk.Offset >= end {
			continue
		}
		shortened := proto.Clone(chunk).(*filer_pb.FileChunk)
		shortened.Size = uint64(end - chunk.Offset)
		cut = append(cut, shortened)
	}
	if cut == nil {
		return held
	}
	return cut
}

// ResolveChunkManifestWithFilerJwt is ResolveChunkManifest that signs proxied
// manifest downloads with filerJwtFn instead of the process-wide filer read
// key, for readers carrying per-source credentials.
func ResolveChunkManifestWithFilerJwt(ctx context.Context, lookupFileIdFn wdclient.LookupFileIdFunctionType, filerJwtFn security.FilerJwtProvider, chunks []*filer_pb.FileChunk, startOffset, stopOffset int64, invalidator CacheInvalidator, cutToSpan bool) (dataChunks, manifestChunks []*filer_pb.FileChunk, manifestResolveErr error) {
	if !HasChunkManifest(chunks) {
		// Most files, read and written often: no queue and workers for these.
		dataChunks, manifestResolveErr = chunksWithin(ctx, chunks, startOffset, stopOffset)
		return dataChunks, nil, manifestResolveErr
	}
	resolver := newChunkManifestResolver(ctx, lookupFileIdFn, invalidator, filerJwtFn)
	resolver.cutToSpan = cutToSpan
	defer resolver.close()
	return resolver.resolve(chunks, startOffset, stopOffset)
}

// chunksWithin returns the chunks that overlap the range, in a slice of their own.
func chunksWithin(ctx context.Context, chunks []*filer_pb.FileChunk, startOffset, stopOffset int64) (within []*filer_pb.FileChunk, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for _, chunk := range chunks {
		if max(chunk.Offset, startOffset) < min(chunk.Offset+int64(chunk.Size), stopOffset) {
			within = append(within, chunk)
		}
	}
	return within, nil
}

type chunkManifestResolveJob struct {
	chunk       *filer_pb.FileChunk
	result      *chunkManifestResolveResult
	done        *sync.WaitGroup
	batchCtx    context.Context
	batchCancel context.CancelFunc
	batchOnce   *sync.Once
}

type chunkManifestResolveResult struct {
	chunks         []*filer_pb.FileChunk
	err            error
	internalCancel bool
}

type chunkManifestResolver struct {
	ctx            context.Context
	parentCtx      context.Context
	cancel         context.CancelFunc
	lookupFileIdFn wdclient.LookupFileIdFunctionType
	invalidator    CacheInvalidator
	filerJwtFn     security.FilerJwtProvider
	jobs           chan chunkManifestResolveJob
	overflowSem    chan struct{}
	workers        sync.WaitGroup
	startOnce      sync.Once
	started        bool
	// cutToSpan cuts each manifest's chunks to its span (cutToManifestSpan).
	cutToSpan bool
}

// held returns a resolved manifest's chunks, cut to its span for reads.
func (r *chunkManifestResolver) held(manifest *filer_pb.FileChunk, chunks []*filer_pb.FileChunk) []*filer_pb.FileChunk {
	if r.cutToSpan {
		return cutToManifestSpan(manifest, chunks)
	}
	return chunks
}

func newChunkManifestResolver(ctx context.Context, lookupFileIdFn wdclient.LookupFileIdFunctionType, invalidator CacheInvalidator, filerJwtFn security.FilerJwtProvider) *chunkManifestResolver {
	workCtx, cancel := context.WithCancel(ctx)
	resolver := &chunkManifestResolver{
		ctx:            workCtx,
		parentCtx:      ctx,
		cancel:         cancel,
		lookupFileIdFn: lookupFileIdFn,
		invalidator:    invalidator,
		filerJwtFn:     filerJwtFn,
		jobs:           make(chan chunkManifestResolveJob, chunkManifestResolveJobBufferSize),
		overflowSem:    make(chan struct{}, maxChunkManifestResolveWorkers),
	}
	return resolver
}

func (r *chunkManifestResolver) executeJob(job chunkManifestResolveJob) {
	job.result.chunks, job.result.err = resolveOneChunkManifest(job.batchCtx, r.lookupFileIdFn, job.chunk, r.invalidator, nil, r.filerJwtFn)
	if job.result.err != nil && r.parentCtx.Err() == nil {
		if job.batchCtx.Err() != nil && errors.Is(job.result.err, context.Canceled) {
			job.result.internalCancel = true
		} else if job.batchCtx.Err() == nil {
			job.batchOnce.Do(job.batchCancel)
		}
	}
	job.done.Done()
}

func (r *chunkManifestResolver) executeOverflowJob(job chunkManifestResolveJob) {
	select {
	case r.overflowSem <- struct{}{}:
		defer func() { <-r.overflowSem }()
		r.executeJob(job)
	case <-job.batchCtx.Done():
		if job.result.err == nil {
			job.result.err = job.batchCtx.Err()
			job.result.internalCancel = r.parentCtx.Err() == nil && job.result.err != nil
		}
		job.done.Done()
	case <-r.ctx.Done():
		if job.result.err == nil {
			job.result.err = r.ctx.Err()
			job.result.internalCancel = r.parentCtx.Err() == nil && job.result.err != nil
		}
		job.done.Done()
	}
}

func (r *chunkManifestResolver) worker() {
	defer r.workers.Done()
	for job := range r.jobs {
		r.executeJob(job)
	}
}

func (r *chunkManifestResolver) close() {
	r.cancel()
	close(r.jobs)
	if r.started {
		r.workers.Wait()
	}
}

func (r *chunkManifestResolver) submit(job chunkManifestResolveJob) bool {
	r.startOnce.Do(func() {
		r.workers.Add(maxChunkManifestResolveWorkers)
		for i := 0; i < maxChunkManifestResolveWorkers; i++ {
			go r.worker()
		}
		r.started = true
	})
	select {
	case r.jobs <- job:
		return true
	case <-r.ctx.Done():
		return false
	case <-job.batchCtx.Done():
		// Batch was cancelled by a sibling failure; don't queue this job.
		// Set the result so the caller doesn't overwrite it; the caller
		// owns the WaitGroup decrement.
		job.result.err = job.batchCtx.Err()
		job.result.internalCancel = r.parentCtx.Err() == nil && job.result.err != nil
		return false
	default:
		// Buffer is full (exceedingly rare: more than chunkManifestResolveJobBufferSize
		// in-range manifests at one level). Run the job in a bounded overflow goroutine
		// so a promptly-failing manifest can still cancel the batch without waiting for
		// a worker slot, while keeping total concurrency bounded.
		go r.executeOverflowJob(job)
		return true
	}
}

func (r *chunkManifestResolver) resolve(chunks []*filer_pb.FileChunk, startOffset, stopOffset int64) (dataChunks, manifestChunks []*filer_pb.FileChunk, manifestResolveErr error) {
	type resolveSlot struct {
		chunk  *filer_pb.FileChunk
		result chunkManifestResolveResult
	}

	// Cancellation is scoped to this parallel read batch so a failure in a
	// later manifest does not cancel recursive work for an earlier manifest
	// that already completed. Recursion creates its own batch context derived
	// from the still-alive resolver context.
	batchCtx, batchCancel := context.WithCancel(r.ctx)
	defer batchCancel()
	var batchOnce sync.Once

	slots := make([]resolveSlot, len(chunks))
	var reads sync.WaitGroup
	for i, chunk := range chunks {
		if max(chunk.Offset, startOffset) >= min(chunk.Offset+int64(chunk.Size), stopOffset) {
			continue
		}

		slots[i].chunk = chunk
		if !chunk.IsChunkManifest {
			continue
		}

		reads.Add(1)
		if !r.submit(chunkManifestResolveJob{
			chunk:       chunk,
			result:      &slots[i].result,
			done:        &reads,
			batchCtx:    batchCtx,
			batchCancel: batchCancel,
			batchOnce:   &batchOnce,
		}) {
			// submit may have already set the result (batch cancellation).
			// Only set it here for the resolver-cancellation case.
			if slots[i].result.err == nil {
				slots[i].result.err = r.ctx.Err()
				slots[i].result.internalCancel = r.parentCtx.Err() == nil && slots[i].result.err != nil
			}
			reads.Done()
		}
	}
	reads.Wait()
	if err := r.parentCtx.Err(); err != nil {
		return dataChunks, nil, err
	}

	// Recurse only after this level's reads release their worker slots. A
	// worker must never wait for a child manifest while holding a slot.
	//
	// Pre-scan for the first real (non-internal-cancel) error before
	// recursing. If a later manifest already failed, return its error
	// promptly with data chunks that are already in hand, instead of
	// blocking on recursive reads of earlier manifests' children.
	for i, slot := range slots {
		if slot.chunk == nil {
			continue
		}
		if slot.result.err != nil {
			if slot.result.internalCancel {
				continue
			}
			for j := 0; j < i; j++ {
				if slots[j].chunk == nil {
					continue
				}
				if !slots[j].chunk.IsChunkManifest {
					dataChunks = append(dataChunks, slots[j].chunk)
					continue
				}
				for _, c := range r.held(slots[j].chunk, slots[j].result.chunks) {
					if !c.IsChunkManifest && max(c.Offset, startOffset) < min(c.Offset+int64(c.Size), stopOffset) {
						dataChunks = append(dataChunks, c)
					}
				}
			}
			return dataChunks, nil, slot.result.err
		}
	}

	for _, slot := range slots {
		if slot.chunk == nil {
			continue
		}
		if slot.result.err != nil {
			if slot.result.internalCancel {
				continue
			}
			return dataChunks, nil, slot.result.err
		}
		if !slot.chunk.IsChunkManifest {
			dataChunks = append(dataChunks, slot.chunk)
			continue
		}

		manifestChunks = append(manifestChunks, slot.chunk)
		subDataChunks, subManifestChunks, subErr := r.resolve(r.held(slot.chunk, slot.result.chunks), startOffset, stopOffset)
		if subErr != nil {
			return dataChunks, nil, subErr
		}
		dataChunks = append(dataChunks, subDataChunks...)
		manifestChunks = append(manifestChunks, subManifestChunks...)
	}
	return
}

// ResolveOneChunkManifest fetches and decodes a single manifest chunk. It is
// the uncached, exported path used by every non-Mount caller; the Mount path
// routes through resolveOneChunkManifest so it can share a per-mount cache.
// Keeping this signature stable preserves the existing four-argument contract
// for external callers.
func ResolveOneChunkManifest(ctx context.Context, lookupFileIdFn wdclient.LookupFileIdFunctionType, chunk *filer_pb.FileChunk, invalidator CacheInvalidator) (dataChunks []*filer_pb.FileChunk, manifestResolveErr error) {
	return resolveOneChunkManifest(ctx, lookupFileIdFn, chunk, invalidator, nil, nil)
}

// ResolveOneChunkManifestWithFilerJwt is ResolveOneChunkManifest that signs
// proxied manifest downloads with filerJwtFn instead of the process-wide
// filer read key, for readers carrying per-source credentials.
func ResolveOneChunkManifestWithFilerJwt(ctx context.Context, lookupFileIdFn wdclient.LookupFileIdFunctionType, filerJwtFn security.FilerJwtProvider, chunk *filer_pb.FileChunk, invalidator CacheInvalidator) (dataChunks []*filer_pb.FileChunk, manifestResolveErr error) {
	return resolveOneChunkManifest(ctx, lookupFileIdFn, chunk, invalidator, nil, filerJwtFn)
}

// resolveOneChunkManifest is the cache-aware implementation. cache may be nil,
// in which case the manifest is fetched and validated on every call, matching
// the historical uncached behavior. A non-nil cache is owned by a single mount
// (WFS) and coalesces concurrent cold misses via singleflight. filerJwtFn
// overrides the filer read credential for proxied downloads; nil means the
// process-wide key.
func resolveOneChunkManifest(ctx context.Context, lookupFileIdFn wdclient.LookupFileIdFunctionType, chunk *filer_pb.FileChunk, invalidator CacheInvalidator, cache *ChunkManifestCache, filerJwtFn security.FilerJwtProvider) (dataChunks []*filer_pb.FileChunk, manifestResolveErr error) {
	if !chunk.IsChunkManifest {
		return
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	key := chunkManifestCacheKey{
		fileID:       chunk.GetFileIdString(),
		cipherKey:    string(chunk.CipherKey),
		isCompressed: chunk.IsCompressed,
	}

	fetch := func() ([]byte, error) {
		bytesBuffer := bytesBufferPool.Get().(*bytes.Buffer)
		bytesBuffer.Reset()
		defer bytesBufferPool.Put(bytesBuffer)
		if err := fetchWholeChunk(ctx, bytesBuffer, lookupFileIdFn, key.fileID, chunk.CipherKey, chunk.IsCompressed, invalidator, filerJwtFn); err != nil {
			return nil, fmt.Errorf("fail to read manifest %s: %w", key.fileID, err)
		}
		// Copy before the buffer returns to the pool so concurrent callers
		// cannot overwrite the slice before it is cached.
		data := append([]byte(nil), bytesBuffer.Bytes()...)
		// Validate before returning so fetchOrLoad only caches well-formed
		// manifests. A malformed manifest must not poison the cache.
		if err := proto.Unmarshal(data, &filer_pb.FileChunkManifest{}); err != nil {
			return nil, fmt.Errorf("fail to unmarshal manifest %s: %w", key.fileID, err)
		}
		return data, nil
	}

	var manifestBytes []byte
	if cache != nil {
		data, err := cache.fetchOrLoad(ctx, key, fetch)
		if err != nil {
			return nil, err
		}
		manifestBytes = data
	} else {
		data, err := fetch()
		if err != nil {
			return nil, err
		}
		manifestBytes = data
	}

	m := &filer_pb.FileChunkManifest{}
	if err := proto.Unmarshal(manifestBytes, m); err != nil {
		return nil, fmt.Errorf("fail to unmarshal manifest %s: %w", key.fileID, err)
	}

	// recursive
	filer_pb.AfterEntryDeserialization(m.Chunks)
	return m.Chunks, nil
}

func fetchWholeChunk(ctx context.Context, bytesBuffer *bytes.Buffer, lookupFileIdFn wdclient.LookupFileIdFunctionType, fileId string, cipherKey []byte, isGzipped bool, invalidator CacheInvalidator, filerJwtFn security.FilerJwtProvider) error {
	urlStrings, err := lookupFileIdFn(ctx, fileId)
	if err != nil {
		glog.ErrorfCtx(ctx, "operation LookupFileId %s failed, err: %v", fileId, err)
		return err
	}
	selectJwt := func(urls []string) string {
		if filerJwtFn != nil && len(urls) > 0 && util_http.IsProxyChunkUrl(urls[0]) {
			return string(filerJwtFn(false))
		}
		return ChunkReadJwt(urls, fileId)
	}
	refresh := refreshUrls(ctx, invalidator, lookupFileIdFn, fileId)
	if lookup := refresh; lookup != nil {
		// the fallback below must not refetch from servers this read moved to
		refresh = func() []string {
			fresh := lookup()
			if len(fresh) > 0 {
				urlStrings = fresh
			}
			return fresh
		}
	}
	fetch := func(urls []string, refresh util_http.RefreshUrlsFunc) error {
		return retryChunkPasses(ctx, urls, refresh, func(urls []string) (failed, retryable bool, err error) {
			data, failed, retryable, err := util_http.ReadWholeChunk(ctx, urls, func() string { return selectJwt(urls) }, cipherKey, isGzipped)
			bytesBuffer.Write(data)
			return failed, retryable, err
		})
	}
	if err = fetch(urlStrings, refresh); err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		// a cancelled read says nothing about where the volume lives, and the
		// stream error it provoked is a symptom, not the cause
		return ctxErr
	}
	return retryFetchWithFreshLocations(ctx, invalidator, lookupFileIdFn, fileId, urlStrings, err, func(newUrls []string) error {
		return fetch(newUrls, nil)
	})
}

// retriedStreamFetchChunkData streams a chunk from the first location that
// answers. refreshUrls may be nil; when a location failed and a later one
// answered, it is called so the reads that follow start from a fresh list.
// selectJwt is called for every request, so a read that waits out an overload
// does not carry a token that expired meanwhile.
func retriedStreamFetchChunkData(ctx context.Context, writer io.Writer, urlStrings []string, selectJwt func() string, cipherKey []byte, isGzipped bool, isFullChunk bool, offset int64, size int, refreshUrls util_http.RefreshUrlsFunc) (written int64, err error) {

	var passed util_http.PassedOn
	err = retryChunkPasses(ctx, urlStrings, refreshUrls, func(urls []string) (failed, retryable bool, err error) {
		return util_http.StreamChunk(ctx, urls, selectJwt, cipherKey, isGzipped, isFullChunk, offset, size, &passed, writer.Write)
	})
	return int64(passed.Bytes), err
}

// retryChunkPasses runs pass, which asks each location once, until it succeeds
// or is not worth another try.
func retryChunkPasses(ctx context.Context, urlStrings []string, refreshUrls util_http.RefreshUrlsFunc, pass func(urls []string) (failed, retryable bool, err error)) (err error) {

	for backoff := util.NewRetryBackoff(); backoff.Retrying(); {
		// Check for context cancellation before starting retry loop
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		var failed, shouldRetry bool
		failed, shouldRetry, err = pass(util_http.ReachableFirst(urlStrings))
		if err == nil && failed && refreshUrls != nil {
			refreshUrls()
		}
		// all nodes have tried it; only a mount's retry time budget waits
		// for an overloaded one
		if util.RetryTotalTime <= 0 || errors.Is(err, util_http.ErrNotFound) {
			break
		}
		if err != nil && shouldRetry {
			if util.RetryTotalTime > 0 && refreshUrls != nil {
				// a stale list is not an overload to wait out
				fresh := refreshUrls()
				refreshUrls = nil
				if len(fresh) > 0 && !util_http.SameUrls(urlStrings, fresh) {
					urlStrings = fresh
					continue
				}
			}
			// after the lookup, so the time it took counts against the budget
			waitTime, ok := backoff.Next(err)
			if !ok {
				break
			}
			glog.V(0).InfofCtx(ctx, "retry reading in %v", waitTime)
			// Sleep with proper context cancellation and timer cleanup
			timer := time.NewTimer(waitTime)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
				// Continue with retry
			}
		} else {
			break
		}
	}

	return err

}

// SmallChunkManifestBatch is how many chunks under smallChunkSize fold into one
// manifest. Appends and partial flushes leave such chunks, and every metadata
// event for the file carries its whole chunk list, so without an earlier fold a
// file grown by small appends re-sends each of them on every append.
const (
	SmallChunkManifestBatch = 256
	smallChunkSize          = 1 << 20
)

// MaybeManifestize folds a flat chunk list into manifest chunks: runs of chunks
// under smallChunkSize that lie end to end, SmallChunkManifestBatch at a time
// (see foldSmallChunks), and the rest once they pass ManifestBatch, so an
// entry's chunk list stays within what the metadata store will hold. A fold
// that fails partway returns inputChunks
// unchanged -- never the half-folded list, which drops the manifests the caller
// came in with -- and hands the blobs it had already saved to deleteChunks,
// since the flat list it returns references none of them. deleteChunks may be
// nil where the caller has no deleter to offer; then the blobs are only named
// in the log.
func MaybeManifestize(saveFunc SaveDataAsChunkFunctionType, deleteChunks func([]*filer_pb.FileChunk), inputChunks []*filer_pb.FileChunk) (chunks []*filer_pb.FileChunk, err error) {
	var saved []*filer_pb.FileChunk
	record := func(reader io.Reader, name string, offset int64, tsNs int64, expectedDataSize uint64) (*filer_pb.FileChunk, error) {
		chunk, saveErr := saveFunc(reader, name, offset, tsNs, expectedDataSize)
		if saveErr == nil {
			saved = append(saved, chunk)
		}
		return chunk, saveErr
	}

	chunks, err = foldSmallChunks(record, inputChunks)
	if err == nil {
		chunks, err = doMaybeManifestize(record, chunks, ManifestBatch, mergeIntoManifest)
	}
	if err == nil {
		return chunks, nil
	}
	if len(saved) > 0 {
		if deleteChunks != nil {
			deleteChunks(saved)
		} else {
			glog.V(0).Infof("manifestize failed, %d manifest blobs left unreferenced: %v", len(saved), err)
		}
	}
	return inputChunks, err
}

// foldSmallChunks folds runs of small chunks that lie end to end, with no other
// chunk overlapping them, SmallChunkManifestBatch at a time; what is left of a
// run stays flat. Appends make such runs. Other small chunks stay flat, for two
// reasons:
//   - Chunks in a manifest are never compacted again. A small chunk that a later
//     write overlaps would stay stored, and referenced, after the write hid it.
//   - A manifest counts as its span wherever the bytes it holds are not read
//     (a mount's bloat check sums chunk sizes, manifests by span). A manifest
//     over scattered chunks would span bytes held by other chunks, and the file
//     would look bloated enough to be read back and stored again whole.
//
// A run's manifest spans exactly the bytes its chunks hold, so neither applies.
// The manifests come after the chunks left flat, in the order of their runs.
func foldSmallChunks(saveFunc SaveDataAsChunkFunctionType, inputChunks []*filer_pb.FileChunk) ([]*filer_pb.FileChunk, error) {
	var manifests []*filer_pb.FileChunk
	folded := make(map[*filer_pb.FileChunk]bool)
	for _, run := range smallChunkRuns(inputChunks) {
		for i := 0; i+SmallChunkManifestBatch <= len(run); i += SmallChunkManifestBatch {
			batch := run[i : i+SmallChunkManifestBatch]
			manifest, err := mergeIntoManifest(saveFunc, batch)
			if err != nil {
				return inputChunks, err
			}
			manifests = append(manifests, manifest)
			for _, chunk := range batch {
				folded[chunk] = true
			}
		}
	}
	if len(manifests) == 0 {
		return inputChunks, nil
	}
	// Each manifest takes the place of SmallChunkManifestBatch chunks.
	chunks := make([]*filer_pb.FileChunk, 0, len(inputChunks))
	for _, chunk := range inputChunks {
		if !folded[chunk] {
			chunks = append(chunks, chunk)
		}
	}
	return append(chunks, manifests...), nil
}

// smallChunkRuns returns the chunks foldSmallChunks may fold, grouped into runs
// in offset order: data chunks of 1 byte to smallChunkSize-1 bytes that no
// other chunk overlaps, a run ending where the next such chunk does not start
// at the end of the one before it.
func smallChunkRuns(chunks []*filer_pb.FileChunk) (runs [][]*filer_pb.FileChunk) {
	sorted := append([]*filer_pb.FileChunk(nil), chunks...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Offset < sorted[j].Offset })
	var run []*filer_pb.FileChunk
	var runEnd int64
	reach := int64(math.MinInt64) // furthest end of the chunks before sorted[i]
	for i, chunk := range sorted {
		end := chunkEnd(chunk)
		alone := chunk.Offset >= reach && (i+1 == len(sorted) || sorted[i+1].Offset >= end)
		small := !chunk.IsChunkManifest && chunk.Offset >= 0 && chunk.Size > 0 && chunk.Size < smallChunkSize
		if !alone || !small || len(run) > 0 && chunk.Offset != runEnd {
			if len(run) >= SmallChunkManifestBatch {
				runs = append(runs, run)
			}
			run = nil
		}
		if alone && small {
			run = append(run, chunk)
			runEnd = end
		}
		reach = max(reach, end)
	}
	if len(run) >= SmallChunkManifestBatch {
		runs = append(runs, run)
	}
	return runs
}

// chunkEnd is where a chunk's span ends, saturating instead of wrapping.
func chunkEnd(chunk *filer_pb.FileChunk) int64 {
	if chunk.Size > uint64(math.MaxInt64) || chunk.Offset > math.MaxInt64-int64(chunk.Size) {
		return math.MaxInt64
	}
	return chunk.Offset + int64(chunk.Size)
}

func doMaybeManifestize(saveFunc SaveDataAsChunkFunctionType, inputChunks []*filer_pb.FileChunk, mergeFactor int, mergefn func(saveFunc SaveDataAsChunkFunctionType, dataChunks []*filer_pb.FileChunk) (manifestChunk *filer_pb.FileChunk, err error)) (chunks []*filer_pb.FileChunk, err error) {

	var dataChunks []*filer_pb.FileChunk
	for _, chunk := range inputChunks {
		if !chunk.IsChunkManifest {
			dataChunks = append(dataChunks, chunk)
		} else {
			chunks = append(chunks, chunk)
		}
	}

	remaining := len(dataChunks)
	for i := 0; i+mergeFactor <= len(dataChunks); i += mergeFactor {
		chunk, err := mergefn(saveFunc, dataChunks[i:i+mergeFactor])
		if err != nil {
			// dataChunks is what is left after the manifests the caller
			// already had were separated out; returning it would drop them
			return inputChunks, err
		}
		chunks = append(chunks, chunk)
		remaining -= mergeFactor
	}
	// remaining
	for i := len(dataChunks) - remaining; i < len(dataChunks); i++ {
		chunks = append(chunks, dataChunks[i])
	}
	return
}

func mergeIntoManifest(saveFunc SaveDataAsChunkFunctionType, dataChunks []*filer_pb.FileChunk) (manifestChunk *filer_pb.FileChunk, err error) {

	// The manifest holds its chunks in compact form (a file id object, no id
	// string). Convert copies: the caller's chunks may be shared. A mount
	// folds the chunks of an open file while its uploads read them.
	serialized := make([]*filer_pb.FileChunk, len(dataChunks))
	for i, chunk := range dataChunks {
		serialized[i] = proto.Clone(chunk).(*filer_pb.FileChunk)
	}
	filer_pb.BeforeEntrySerialization(serialized)

	// create and serialize the manifest
	data, serErr := proto.Marshal(&filer_pb.FileChunkManifest{
		Chunks: serialized,
	})
	if serErr != nil {
		return nil, fmt.Errorf("serializing manifest: %w", serErr)
	}

	minOffset, maxOffset := int64(math.MaxInt64), int64(math.MinInt64)
	for _, chunk := range dataChunks {
		if minOffset > int64(chunk.Offset) {
			minOffset = chunk.Offset
		}
		if maxOffset < int64(chunk.Size)+chunk.Offset {
			maxOffset = int64(chunk.Size) + chunk.Offset
		}
	}

	manifestChunk, err = saveFunc(bytes.NewReader(data), "", 0, LatestModifiedTsNs(dataChunks), uint64(len(data)))
	if err != nil {
		return nil, err
	}
	manifestChunk.IsChunkManifest = true
	manifestChunk.Offset = minOffset
	manifestChunk.Size = uint64(maxOffset - minOffset)

	return
}

type SaveDataAsChunkFunctionType func(reader io.Reader, name string, offset int64, tsNs int64, expectedDataSize uint64) (chunk *filer_pb.FileChunk, err error)
