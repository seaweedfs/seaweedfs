package operation

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrTruncatedBody tags a source read that ended before the expected bytes
// arrived, so callers can tell a truncated input (client abort, reverse-proxy
// timeout) apart from a volume-server upload fault.
var ErrTruncatedBody = errors.New("truncated request body")

// ErrChunkTimedOut tags a chunk whose assigns and writes did not finish within
// ChunkedUploadOption.ChunkTimeout.
var ErrChunkTimedOut = errors.New("chunk upload timed out")

// ChunkedUploadResult contains the result of a chunked upload
type ChunkedUploadResult struct {
	FileChunks   []*filer_pb.FileChunk
	Md5Hash      hash.Hash // nil when ChunkedUploadOption.SkipMd5Hash is set
	TotalSize    int64
	SmallContent []byte // For files smaller than threshold
}

// ChunkedUploadOption contains options for chunked uploads
type ChunkedUploadOption struct {
	ChunkSize       int32
	SmallFileLimit  int64
	Collection      string
	Replication     string
	DataCenter      string
	SaveSmallInline bool
	Jwt             security.EncodedJwt
	MimeType        string
	Cipher          bool // encrypt data on volume servers
	// PairMap is sent with every chunk as request headers ("Seaweed-" prefixed
	// keys); the volume server stores them in the needle's Pairs.
	PairMap       map[string]string
	AssignFunc    func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error)
	UploadFunc    func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) // Optional: for testing
	LookupJwtFunc func(ctx context.Context, fileId string) security.EncodedJwt                        // Optional: renews the volume JWT for a cleanup delete

	// Digest names the target filer's digest, so the content and chunk
	// digests match what that filer holds; empty uses this process's mode.
	Digest string

	// SkipMd5Hash leaves the body out of the whole-content digest, for a
	// caller that hashes the body itself or does not read
	// ChunkedUploadResult.Md5Hash, which is then nil. Chunk digests are kept.
	SkipMd5Hash bool

	// BodyDeadline opts every chunk write (relay and fan-out) into the body
	// deadline; see UploadOption.BodyDeadline.
	BodyDeadline bool

	// ChunkTimeout, when set, bounds everything one chunk does after it is
	// read: its volume assigns, its writes and their retries share this one
	// deadline. A caller whose client waits for the answer sets it, so the
	// waits of one chunk (an assign, a refused write, a second assign) cannot
	// add up past what that client will wait. A chunk too large for its write
	// to fit at the slowest rate the body deadline allows is not bounded
	// (chunkBounded). Zero means no bound.
	ChunkTimeout time.Duration

	// BodyMd5 returns the caller's digest of the bytes read so far, in this
	// process's digest mode. A body that ends within its first chunk takes it
	// as the chunk's digest rather than hashing the same bytes again.
	BodyMd5 func() []byte
}

var chunkBufferPool = sync.Pool{
	New: func() interface{} {
		return new(bytes.Buffer)
	},
}

// UploadReaderInChunks reads from reader and uploads in chunks to volume servers
// This prevents OOM by processing the stream in fixed-size chunks
// Returns file chunks, MD5 hash, total size, and any small content stored inline
func UploadReaderInChunks(ctx context.Context, reader io.Reader, opt *ChunkedUploadOption) (*ChunkedUploadResult, error) {
	return uploadReaderInChunks(ctx, reader, opt, prepareUploadData)
}

func uploadReaderInChunks(ctx context.Context, reader io.Reader, opt *ChunkedUploadOption, prepare func([]byte, *UploadOption) (*preparedUpload, error)) (*ChunkedUploadResult, error) {

	var md5Hash hash.Hash
	var partReader = reader
	if !opt.SkipMd5Hash {
		md5Hash = util.NewMd5For(opt.Digest)
		partReader = io.TeeReader(reader, md5Hash)
	}

	var fileChunks []*filer_pb.FileChunk
	var fileChunksLock sync.Mutex
	var uploadErr error
	var uploadErrLock sync.Mutex
	var chunkOffset int64 = 0

	var wg sync.WaitGroup
	bytesBufferLimitChan := make(chan struct{}, util.ChunkBuffers(ctx, int64(opt.ChunkSize)))

	// objectFailed reports whether another chunk has already doomed the upload,
	// so an in-flight chunk stops spending its retry budget on bytes nobody
	// will reference.
	objectFailed := func() bool {
		uploadErrLock.Lock()
		defer uploadErrLock.Unlock()
		return uploadErr != nil
	}

uploadLoop:
	for {
		// Throttle buffer usage
		bytesBufferLimitChan <- struct{}{}

		// Check for errors from parallel uploads
		uploadErrLock.Lock()
		if uploadErr != nil {
			<-bytesBufferLimitChan
			uploadErrLock.Unlock()
			break
		}
		uploadErrLock.Unlock()

		// Check for context cancellation
		select {
		case <-ctx.Done():
			<-bytesBufferLimitChan
			uploadErrLock.Lock()
			if uploadErr == nil {
				uploadErr = ctx.Err()
			}
			uploadErrLock.Unlock()
			break uploadLoop
		default:
		}

		// Get buffer from pool
		bytesBuffer := chunkBufferPool.Get().(*bytes.Buffer)

		// Read one chunk
		dataSize, err := util.ReadChunk(bytesBuffer, partReader, int(opt.ChunkSize))
		if err != nil {
			// Attach offset + bytes-read to distinguish client disconnect
			// before any data (offset=0,got=0) from mid-stream truncation.
			// A bare io.ErrUnexpectedEOF is not actionable on its own (see #9149).
			wrapped := fmt.Errorf("read chunk at offset %d (got %d bytes): %w", chunkOffset, dataSize, err)
			if errors.Is(err, io.ErrUnexpectedEOF) {
				wrapped = fmt.Errorf("%w: %w", ErrTruncatedBody, wrapped)
			}
			glog.V(2).Infof("UploadReaderInChunks: %v", wrapped)
			chunkBufferPool.Put(bytesBuffer)
			<-bytesBufferLimitChan
			uploadErrLock.Lock()
			if uploadErr == nil {
				uploadErr = wrapped
			}
			uploadErrLock.Unlock()
			break
		}
		// If no data was read, we've reached EOF
		// Only break if we've already read some data (chunkOffset > 0) or if this is truly EOF
		if dataSize == 0 {
			if chunkOffset == 0 {
				// Empty objects are valid for S3/HTTP uploads (e.g. zero-byte files).
				// Keep this at verbose level to avoid warning noise in normal operation.
				glog.V(4).Infof("UploadReaderInChunks: received 0 bytes on first read - creating empty file")
			}
			chunkBufferPool.Put(bytesBuffer)
			<-bytesBufferLimitChan
			// If we've already read some chunks, this is normal EOF
			// If we haven't read anything yet (chunkOffset == 0), this could be an empty file
			// which is valid (e.g., touch command creates 0-byte files)
			break
		}

		// For small files at offset 0, store inline instead of uploading
		if chunkOffset == 0 && opt.SaveSmallInline && dataSize < opt.SmallFileLimit {
			smallContent := make([]byte, dataSize)
			n, readErr := io.ReadFull(bytesBuffer, smallContent)
			chunkBufferPool.Put(bytesBuffer)
			<-bytesBufferLimitChan

			if readErr != nil {
				return nil, fmt.Errorf("failed to read small content: read %d of %d bytes: %w", n, dataSize, readErr)
			}

			return &ChunkedUploadResult{
				FileChunks:   nil,
				Md5Hash:      md5Hash,
				TotalSize:    dataSize,
				SmallContent: smallContent,
			}, nil
		}

		// Upload chunk in parallel goroutine
		wg.Add(1)
		go func(offset int64, buf *bytes.Buffer, size int64) {
			defer func() {
				chunkBufferPool.Put(buf)
				<-bytesBufferLimitChan
				wg.Done()
			}()

			chunkCtx, cancelChunk := ctx, context.CancelFunc(func() {})
			if chunkBounded(opt.ChunkTimeout, size) {
				chunkCtx, cancelChunk = context.WithTimeout(ctx, opt.ChunkTimeout)
			}
			defer cancelChunk()

			// Hash and prepare only this bounded chunk before minting its volume JWT.
			var chunkMd5 []byte
			if offset == 0 && size < int64(opt.ChunkSize) && opt.BodyMd5 != nil && opt.Digest == "" {
				chunkMd5 = opt.BodyMd5()
			} else {
				chunkMd5 = util.Md5For(opt.Digest, buf.Bytes())
			}
			chunkMd5B64 := base64.StdEncoding.EncodeToString(chunkMd5[:])
			var prepared *preparedUpload
			if opt.UploadFunc == nil {
				var prepareErr error
				prepared, prepareErr = prepare(buf.Bytes(), chunkUploadOption(opt))
				if prepareErr != nil {
					uploadErrLock.Lock()
					if uploadErr == nil {
						uploadErr = fmt.Errorf("prepare chunk: %w", prepareErr)
					}
					uploadErrLock.Unlock()
					return
				}
			}

			// Assign volume for this chunk
			_, assignResult, assignErr := opt.AssignFunc(chunkCtx, 1, uint64(size))
			if assignErr != nil {
				assignErr = tagChunkTimeout(fmt.Errorf("assign volume: %w", assignErr), chunkTimedOut(ctx, chunkCtx, assignErr))
				uploadErrLock.Lock()
				if uploadErr == nil {
					uploadErr = assignErr
				}
				uploadErrLock.Unlock()
				return
			}

			// Use per-assignment JWT if present, otherwise fall back to the original JWT
			// This is critical for secured clusters where each volume assignment has its own JWT
			jwt := opt.Jwt
			if assignResult.Auth != "" {
				jwt = assignResult.Auth
			}

			var uploadResult *UploadResult
			var uploadResultErr error

			// A target that fills up, loses its replica peer, or goes away fails
			// every attempt against the same fid, so ask for a fresh assignment and
			// retry there rather than losing the whole object to one bad volume.
			// Back-pressure (an overload, or a body cut at the body deadline)
			// gets one fresh assignment only: a cluster short of upload budget
			// or link rate is not helped by being asked again while this chunk
			// holds its buffer, and the client is told to slow down instead.
			backpressureReassigned := false
			// timedOut is judged on the step that failed last, as soon as it
			// returns: set for a write or a reassign the chunk deadline cut,
			// never for a failure a volume server answered, however close to
			// the deadline it came back.
			timedOut := false
			for attempt := 1; ; attempt++ {
				uploadResult, uploadResultErr = uploadChunk(chunkCtx, assignResult, buf.Bytes(), prepared, jwt, chunkMd5B64, opt)
				if uploadResultErr == nil {
					break
				}
				timedOut = chunkTimedOut(ctx, chunkCtx, uploadResultErr)
				// The volume server commits the needle before replicating, so a
				// failed write can still leave a copy behind. No chunk will name
				// this fid whether we retry or give up here, and an unreferenced
				// needle is not garbage vacuum can find, so drop it either way.
				cleanUpChunk(chunkHolders(assignResult), assignResult.Fid, jwt, opt)
				if attempt == chunkAssignAttempts || !ShouldReassignUpload(uploadResultErr) || objectFailed() {
					break
				}
				// The chunk's time is up: a reassign could only fail with the
				// deadline and hide what the volume server answered.
				if ctx.Err() == nil && chunkCtx.Err() != nil {
					break
				}
				if IsUploadBackpressure(uploadResultErr) {
					if backpressureReassigned {
						break
					}
					backpressureReassigned = true
				}
				glog.V(2).Infof("re-assigning chunk at offset %d after attempt %d/%d: %v", offset, attempt, chunkAssignAttempts, uploadResultErr)
				_, assignResult, assignErr = opt.AssignFunc(chunkCtx, 1, uint64(size))
				if assignErr != nil {
					timedOut = chunkTimedOut(ctx, chunkCtx, assignErr)
					uploadResultErr = fmt.Errorf("reassign volume after %w: %w", uploadResultErr, assignErr)
					break
				}
				jwt = opt.Jwt
				if assignResult.Auth != "" {
					jwt = assignResult.Auth
				}
			}

			if uploadResultErr != nil {
				uploadResultErr = tagChunkTimeout(fmt.Errorf("upload chunk: %w", uploadResultErr), timedOut)
				uploadErrLock.Lock()
				if uploadErr == nil {
					uploadErr = uploadResultErr
				}
				uploadErrLock.Unlock()
				return
			}

			// Create chunk entry
			// Set ModifiedTsNs to current time (nanoseconds) to track when upload completed
			// This is critical for multipart uploads where the same part may be uploaded multiple times
			// The part with the latest ModifiedTsNs is selected as the authoritative version
			fid, _ := filer_pb.ToFileIdObject(assignResult.Fid)
			chunk := &filer_pb.FileChunk{
				FileId:       assignResult.Fid,
				Offset:       offset,
				Size:         uint64(uploadResult.Size),
				ModifiedTsNs: time.Now().UnixNano(),
				ETag:         uploadResult.ContentMd5,
				Fid:          fid,
				CipherKey:    uploadResult.CipherKey,
				IsCompressed: uploadResult.Gzip > 0,
			}
			fileChunksLock.Lock()
			fileChunks = append(fileChunks, chunk)
			fileChunksLock.Unlock()

		}(chunkOffset, bytesBuffer, dataSize)

		// Update offset for next chunk
		chunkOffset += dataSize

		// If this was a partial chunk, we're done
		if dataSize < int64(opt.ChunkSize) {
			break
		}
	}

	// Wait for all uploads to complete
	wg.Wait()

	// Sort chunks by offset (do this even if there's an error, for cleanup purposes)
	sort.Slice(fileChunks, func(i, j int) bool {
		return fileChunks[i].Offset < fileChunks[j].Offset
	})

	// Check for errors - return partial results for cleanup
	if uploadErr != nil {
		glog.Errorf("chunked upload failed: %v (returning %d partial chunks for cleanup)", uploadErr, len(fileChunks))
		// IMPORTANT: Return partial results even on error so caller can cleanup orphaned chunks
		return &ChunkedUploadResult{
			FileChunks:   fileChunks,
			Md5Hash:      md5Hash,
			TotalSize:    chunkOffset,
			SmallContent: nil,
		}, uploadErr
	}

	return &ChunkedUploadResult{
		FileChunks:   fileChunks,
		Md5Hash:      md5Hash,
		TotalSize:    chunkOffset,
		SmallContent: nil,
	}, nil
}

// chunkBounded reports whether a chunk of size bytes runs under a
// ChunkTimeout of timeout. A chunk whose write alone may take that long at the
// slowest rate the body deadline allows (uploadBodyDeadline) cannot be answered
// within it anyway, so it keeps only the bounds of its own steps, as without a
// ChunkTimeout: a chunk-wide bound would cut such a write after a slow assign
// even though its body deadline still allows it.
func chunkBounded(timeout time.Duration, size int64) bool {
	return timeout > 0 && uploadBodyDeadline(size) < timeout
}

// chunkTimedOut reports whether the chunk's own deadline ended the step that
// failed with err: that deadline has passed, the caller's context has not
// ended, and err is the deadline cutting the step (cutByDeadline) rather than
// an answer that came back before it.
func chunkTimedOut(ctx, chunkCtx context.Context, err error) bool {
	return ctx.Err() == nil && errors.Is(chunkCtx.Err(), context.DeadlineExceeded) && cutByDeadline(err)
}

// cutByDeadline reports whether a write or an assign failed because its
// context's deadline passed: the context's own error, or the DeadlineExceeded
// status the assign RPC returns for it. A failure status the volume server
// answered is that server's verdict, also when the deadline passed before it
// was read.
func cutByDeadline(err error) bool {
	if answeredFailure(err) {
		return false
	}
	return errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded
}

// tagChunkTimeout tags err with ErrChunkTimedOut when the chunk's deadline
// ended the step that failed last.
func tagChunkTimeout(err error, timedOut bool) error {
	if timedOut {
		return fmt.Errorf("%w: %w", ErrChunkTimedOut, err)
	}
	return err
}

// chunkAssignAttempts bounds how many volumes one chunk may be offered to
// before the upload gives up.
const chunkAssignAttempts = 3

// uploadChunk writes one chunk to its assigned volume. It fans out to every
// holder, except for cipher: per-call encryption would give each replica
// different bytes, so keep its relay path.
func uploadChunk(ctx context.Context, assignResult *AssignResult, data []byte, prepared *preparedUpload, jwt security.EncodedJwt, md5b64 string, opt *ChunkedUploadOption) (*UploadResult, error) {
	holders := chunkHolders(assignResult)
	if opt.UploadFunc == nil && !opt.Cipher && len(holders) > 1 {
		return uploadChunkToHolders(ctx, holders, assignResult.Fid, prepared, jwt, md5b64, assignResult.Fsync, opt)
	}
	uploadOption := chunkUploadOption(opt)
	uploadOption.UploadUrl = fmt.Sprintf("http://%s/%s", assignResult.Url, assignResult.Fid)
	uploadOption.Jwt = jwt
	uploadOption.Md5 = md5b64
	// One upload call per assignment: the caller retries everything a
	// same-URL retry would, and a different volume is the better second try.
	// This bounds retriedUploadData only — doUploadData still reissues once
	// on a connection reset, with a rewound body, which is a transport
	// stutter rather than a fresh attempt at the volume. The fan-out path
	// keeps its retries, where absorbing a blip locally beats cancelling
	// every holder and re-uploading the chunk.
	uploadOption.MaxAttempts = 1
	uploadOption.Reassigns = true
	if assignResult.Fsync {
		uploadOption.UploadUrl += "?fsync=true"
	}
	// Use mock upload function if provided (for testing), otherwise use real uploader
	if opt.UploadFunc != nil {
		return opt.UploadFunc(ctx, data, uploadOption)
	}
	uploader, err := NewUploader()
	if err != nil {
		return nil, fmt.Errorf("create uploader: %w", err)
	}
	return uploader.retriedUploadData(ctx, prepared, uploadOption)
}

// chunkUploadOption holds the settings that shape a chunk's bytes, shared by
// its preparation and every upload of it.
func chunkUploadOption(opt *ChunkedUploadOption) *UploadOption {
	return &UploadOption{Cipher: opt.Cipher, MimeType: opt.MimeType, PairMap: opt.PairMap, Digest: opt.Digest, BodyDeadline: opt.BodyDeadline}
}

// chunkHolders returns the assigned volume plus its replica holders.
func chunkHolders(assignResult *AssignResult) []string {
	hosts := []string{assignResult.Url}
	for _, replica := range assignResult.Replicas {
		if replica.Url != "" && replica.Url != assignResult.Url {
			hosts = append(hosts, replica.Url)
		}
	}
	return hosts
}

// uploadChunkToHolders writes the chunk to every holder concurrently (each with
// type=replicate). On the first failure it cancels the remaining uploads and
// deletes any copies that already landed, so a partial fan-out leaves no
// orphaned needle the caller cannot see.
func uploadChunkToHolders(ctx context.Context, hosts []string, fid string, prepared *preparedUpload, jwt security.EncodedJwt, md5b64 string, fsync bool, opt *ChunkedUploadOption) (*UploadResult, error) {
	uploader, err := NewUploader()
	if err != nil {
		return nil, fmt.Errorf("create uploader: %w", err)
	}
	glog.V(4).Infof("replica fan-out: writing chunk %s to %d holders %v", fid, len(hosts), hosts)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type outcome struct {
		host   string
		result *UploadResult
		err    error
	}
	outcomes := make(chan outcome, len(hosts))
	for _, host := range hosts {
		go func(host string) {
			uploadUrl := fmt.Sprintf("http://%s/%s?type=replicate&%s=%s", host, fid, ReplicateSourceParam, ReplicateSourceClient)
			if fsync {
				uploadUrl += "&fsync=true"
			}
			uploadOption := chunkUploadOption(opt)
			uploadOption.UploadUrl = uploadUrl
			uploadOption.Jwt = jwt
			uploadOption.Md5 = md5b64
			uploadOption.Reassigns = true
			r, e := uploader.retriedUploadData(ctx, prepared, uploadOption)
			outcomes <- outcome{host, r, e}
		}(host)
	}
	var first *UploadResult
	var firstErr error
	var succeeded []string
	for range hosts {
		o := <-outcomes
		if o.err != nil {
			// Once one holder fails the rest are cancelled, so errors arrive in
			// no fixed order. Prefer one the caller can act on, or the choice of
			// which host to report — and whether to retry elsewhere — turns on
			// goroutine scheduling.
			if firstErr == nil {
				firstErr = o.err
				cancel()
			} else if !ShouldReassignUpload(firstErr) && ShouldReassignUpload(o.err) {
				firstErr = o.err
			}
		} else {
			succeeded = append(succeeded, o.host)
			if first == nil {
				first = o.result
			}
		}
	}
	if firstErr != nil {
		// A failed fan-out records no chunk, so roll back the copies that landed
		// before the cancel rather than leaking them as orphans. A holder that
		// did not answer (cancelled, the caller gone) may still commit what it
		// already received; the chunk loop's cleanup in uploadReaderInChunks
		// deletes the fid from every holder after any failed attempt.
		cleanUpChunk(succeeded, fid, jwt, opt)
		return nil, firstErr
	}
	return first, nil
}

// cleanupJwtLookupTimeout bounds a cleanup-token renewal, covering the wait
// for a master plus the lookup RPC, so a master outage cannot stall the
// rollback of a failed fan-out.
const cleanupJwtLookupTimeout = 10 * time.Second

// cleanupDeleteTimeout bounds each delete of a cleanup, its answer included.
// The holder asked is often the one that just failed the write, and one that
// stalls must not hold the upload, or the cleanup of the other holders.
var cleanupDeleteTimeout = 10 * time.Second

// Cleanups counts deletes that outlive the request that started them. A
// sync.WaitGroup panics when one starts while a stopping process waits, as an
// upload the shutdown cut off does.
type Cleanups struct {
	running atomic.Int64
}

// Go runs cleanup in the background.
func (c *Cleanups) Go(cleanup func()) {
	c.running.Add(1)
	go func() {
		defer c.running.Add(-1)
		cleanup()
	}()
}

// Wait waits up to limit for the running cleanups and reports whether they
// finished.
func (c *Cleanups) Wait(limit time.Duration) bool {
	for deadline := time.Now().Add(limit); c.running.Load() > 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			return false
		}
	}
	return true
}

// pendingChunkCleanups are the cleanups cleanUpChunk started.
var pendingChunkCleanups Cleanups

// WaitForChunkCleanups waits up to limit for the failed attempts of finished
// uploads to be deleted, for a process about to stop. It reports whether every
// cleanup finished.
func WaitForChunkCleanups(limit time.Duration) bool {
	return pendingChunkCleanups.Wait(limit)
}

// cleanUpChunk deletes a failed attempt's fid from its holders without making
// the upload wait for it. The holder asked is often the one that just failed
// the write, and a delete waits behind that holder's queued writes: up to
// cleanupDeleteTimeout per holder that the caller's client would otherwise
// spend waiting for an answer the cleanup cannot change.
func cleanUpChunk(hosts []string, fid string, jwt security.EncodedJwt, opt *ChunkedUploadOption) {
	pendingChunkCleanups.Go(func() {
		deleteChunkFromHolders(hosts, fid, jwt, opt)
	})
}

// deleteChunkFromHolders best-effort removes a needle from each holder it landed
// on, using type=replicate so the volume drops only its local copy. A failed
// delete falls back to vacuum reclaiming the orphan.
func deleteChunkFromHolders(hosts []string, fid string, jwt security.EncodedJwt, opt *ChunkedUploadOption) {
	// An unresponsive holder can stall the upload past the write JWT's expiry,
	// so renew the token whenever a holder rejects the delete as unauthorized.
	// Each holder's delete is retried at most once, and a slow holder that
	// outlives the renewed token can still trigger another renewal.
	deleteJwt := jwt
	deleteFrom := func(url string, jwt security.EncodedJwt) ([]byte, int, error) {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupDeleteTimeout)
		defer cancel()
		return util_http.DeleteProxied(ctx, url, string(jwt))
	}
	for _, host := range hosts {
		deleteUrl := fmt.Sprintf("http://%s/%s?type=replicate&%s=%s", host, fid, ReplicateSourceParam, ReplicateSourceClient)
		body, status, err := deleteFrom(deleteUrl, deleteJwt)
		if status == http.StatusUnauthorized && opt.LookupJwtFunc != nil {
			lookupCtx, cancel := context.WithTimeout(context.Background(), cleanupJwtLookupTimeout)
			token := opt.LookupJwtFunc(lookupCtx, fid)
			cancel()
			if token != "" {
				deleteJwt = token
				body, status, err = deleteFrom(deleteUrl, deleteJwt)
			}
		}
		if err != nil {
			glog.Warningf("replica fan-out cleanup: delete %s from %s: %v", fid, host, err)
			continue
		}
		switch status {
		case http.StatusNotFound, http.StatusNoContent, http.StatusAccepted, http.StatusOK:
		default:
			glog.Warningf("replica fan-out cleanup: delete %s from %s: status %d: %s", fid, host, status, body)
		}
	}
}
