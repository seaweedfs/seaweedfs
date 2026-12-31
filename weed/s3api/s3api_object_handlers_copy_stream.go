package s3api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// canStreamCopyChunk reports whether the chunk-copy fast path can use the
// io.Pipe streaming variant. The streaming path bypasses both the s3-side
// download buffer and the s3-side multipart-encode buffer, holding only the
// io.Pipe internal buffer (~32 KiB) per copy in flight. It does not work
// when bytes need to be transformed in transit:
//
//   - SSE-C / SSE-KMS / SSE-S3: bytes need to be re-encrypted with a
//     different key on the destination, so they have to land in memory.
//   - Per-chunk CipherKey (per-chunk encryption from the source): the
//     source bytes need to be decrypted before being re-uploaded.
//
// In both cases the caller falls back to the buffered copySingleChunk path,
// which already handles those transformations correctly. The streaming
// path is still safe for IsCompressed chunks — gzip is end-to-end and we
// just forward the wire bytes (with the destination Content-Encoding
// header set to whatever the source actually returned).
func canStreamCopyChunk(chunk *filer_pb.FileChunk) bool {
	if len(chunk.CipherKey) > 0 {
		return false
	}
	if chunk.GetSseType() != filer_pb.SSEType_NONE {
		return false
	}
	return true
}

// streamCopyChunkRange copies size bytes starting at offset from the first of
// srcUrls (one per source replica) that serves the chunk to
// the destination volume identified by assignResult, using io.Pipe to avoid
// buffering the chunk in memory. The destination volume server expects the
// same multipart wire format that operation.upload_content writes — see
// upload_content.go for the canonical version; we mirror its part headers
// here so the volume's needle.parseUpload accepts the request.
//
// isFullChunk is the load-bearing distinction:
//
//   - false (partial range): a Range header is sent to the source volume,
//     which serves the requested byte range. For compressed chunks the
//     volume internally decompresses to satisfy the range, then returns
//     raw bytes (no Content-Encoding); we forward those raw bytes.
//   - true (full chunk): we ask the source volume to send compressed
//     bytes via Accept-Encoding: gzip, bypass Go's auto-decompression on
//     resp.Body, and forward whatever wire bytes arrived to the
//     destination. When the chunk is stored gzipped that means we never
//     decompress on either the source-volume or s3-server side; the
//     destination receives gzipped bytes and stores them as-is.
//
// For the Harbor-style assemble repro (where each UploadPartCopy range
// matches a source chunk boundary), the full-chunk path eliminates the
// "bytes.growSlice from util.DecompressData" cost that dominates the
// volume-side heap profile after the s3-side fixes.
//
// The destination's Content-Encoding header is set from the source's
// response Content-Encoding only — never from a caller-supplied hint.
// Trusting a hint that disagrees with the wire bytes (e.g. caller says
// "compressed" but the volume returned raw bytes for a partial range)
// would label raw bytes as gzip and corrupt reads on the destination.
//
// digestWriter, when non-nil, receives the plaintext bytes as they are
// forwarded so the caller can derive the destination chunk's ETag. It is
// not fed when the wire bytes are gzip — only possible on the full-chunk
// pass-through, whose logical content still matches the source chunk's
// own ETag and needs no recomputation.
func (s3a *S3ApiServer) streamCopyChunkRange(
	ctx context.Context,
	srcUrls []string, srcFileId string,
	offset, size int64,
	isFullChunk bool,
	assignResult *filer_pb.AssignVolumeResponse,
	digestWriter io.Writer,
	objectPath string,
) error {
	// Range header takes int64, but mirror the int32 bound from
	// downloadChunkData so the two paths reject the same inputs.
	if size > int64(math.MaxInt32) {
		return fmt.Errorf("chunk size %d exceeds maximum int32 size", size)
	}
	// Child context so a terminal error here unblocks both legs
	// immediately. Without this, a failed POST closes pipeReader
	// (which only fails the producer's writes), but the source GET's  //codespell:ignore
	// read loop would keep draining srcResp.Body in the background
	// until EOF — wasting source-volume bandwidth and CPU on a copy
	// that's already failed. Cancelling streamCtx tears down both the
	// source GET and the destination POST when this function returns.
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	dstUrl := fmt.Sprintf("http://%s/%s", assignResult.Location.Url, assignResult.FileId)
	if assignResult.Fsync {
		dstUrl += "?fsync=true"
	}
	dstJwt := security.EncodedJwt(assignResult.Auth)
	srcJwt := filer.JwtForVolumeServer(srcFileId)

	srcHeader := copySourceRange(offset, size)
	if isFullChunk {
		// Manually setting Accept-Encoding tells Go's http.Transport that
		// the user wants raw bytes back — Go's automatic decompression is
		// only applied when it adds the header itself. The server may or
		// may not actually gzip; the response Content-Encoding header is
		// authoritative.
		srcHeader = http.Header{"Accept-Encoding": {"gzip"}}
	}
	srcResp, srcUrl, err := openCopySource(streamCtx, srcUrls, srcJwt, srcHeader, size)
	if err != nil {
		return err
	}
	// CloseResponse drains and closes resp.Body for keepalive.
	defer util_http.CloseResponse(srcResp)

	// What's actually on the wire — trust this over caller hints. For range
	// fetches the volume always returns raw bytes (no Content-Encoding); for
	// full-chunk fetches it depends on whether the chunk is stored gzipped.
	bodyIsGzipped := srcResp.Header.Get("Content-Encoding") == "gzip"

	// The multipart framing around the chunk is rendered up front, so the
	// POST can announce its whole length when the source announced the
	// chunk's. The part's bytes never go through mw: they are copied from
	// the source between the part header and the closing boundary.
	var framing bytes.Buffer
	mw := multipart.NewWriter(&framing)
	contentType := mw.FormDataContentType()
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", mime.FormatMediaType("form-data",
		map[string]string{"name": "file", "filename": ""}))
	h.Set("Idempotency-Key", dstUrl)
	if bodyIsGzipped {
		h.Set("Content-Encoding", "gzip")
	}
	if _, err := mw.CreatePart(h); err != nil {
		return fmt.Errorf("multipart create part: %w", err)
	}
	headLen := framing.Len()
	if err := mw.Close(); err != nil {
		return fmt.Errorf("multipart close: %w", err)
	}
	head, tail := framing.Bytes()[:headLen], framing.Bytes()[headLen:]

	// io.Pipe gives us a synchronous handoff: the producer goroutine writes
	// the multipart body, the consumer (HTTP transport) reads it. Writes
	// block until reads consume them, so the in-flight footprint is the
	// pipe's hand-off buffer — not the chunk size.
	pipeReader, pipeWriter := io.Pipe()

	// A failed POST says nothing of which leg broke; the source's own read
	// error does. Only a destination failure is worth another volume.
	srcBody := &copySourceReader{ctx: streamCtx, r: srcResp.Body}
	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		// CloseWithError on the writer end propagates the failure to the
		// HTTP transport reading from pipeReader, which then aborts the
		// POST. Plain Close (with err==nil) sends EOF normally.
		var producerErr error
		defer func() {
			pipeWriter.CloseWithError(producerErr)
		}()

		src := io.Reader(srcBody)
		if digestWriter != nil && !bodyIsGzipped {
			src = io.TeeReader(srcBody, digestWriter)
		}
		body := io.MultiReader(bytes.NewReader(head), src, bytes.NewReader(tail))
		if _, err := io.Copy(pipeWriter, body); err != nil {
			if shouldLogStreamError(err) {
				glog.V(2).Infof("stream copy %s offset=%d size=%d: %v",
					srcUrl, offset, size, err)
			}
			producerErr = fmt.Errorf("stream copy: %w", err)
			return
		}
	}()

	req, err := http.NewRequestWithContext(streamCtx, http.MethodPost, dstUrl, pipeReader)
	if err != nil {
		pipeReader.CloseWithError(err)
		return fmt.Errorf("create POST request: %w", err)
	}
	// A body of unknown length goes out chunked, and a volume server then
	// has to charge its upload limit for the largest file it accepts, which
	// is many times a chunk: a few copies would fill it. srcResp.ContentLength
	// counts the bytes on the wire, which are the bytes forwarded, gzipped or
	// not; it is -1 when the source sent no length. A source that ends short
	// of its length fails its read, and the POST with it.
	if srcResp.ContentLength >= 0 {
		req.ContentLength = int64(len(head)) + srcResp.ContentLength + int64(len(tail))
	}
	req.Header.Set("Content-Type", contentType)
	for k, v := range contentLocationPairMap(objectPath) {
		req.Header.Set(k, v)
	}
	if dstJwt != "" {
		req.Header.Set("Authorization", security.BearerPrefix+string(dstJwt))
	}

	resp, err := util_http.GetGlobalHttpClient().Do(req)
	if err != nil {
		// Closing the reader unblocks the producer if it was still mid-write;
		// cancelling stops any in-flight source read.
		pipeReader.CloseWithError(err)
		cancel()
		<-producerDone
		if srcBody.err != nil {
			return fmt.Errorf("read %s: %w", srcUrl, srcBody.err)
		}
		return &copyUploadError{err: fmt.Errorf("POST: %w", err)}
	}
	defer util_http.CloseResponse(resp)

	if resp.StatusCode >= 400 {
		return &copyUploadError{status: resp.StatusCode, outcome: resp.Header.Get(util_http.WriteOutcomeHeader), err: fmt.Errorf("POST %s: %s", dstUrl, resp.Status)}
	}
	return nil
}

// openCopySource opens a source chunk of at least size bytes, or the part of it that
// header asks for, on the first replica that serves it and returns the response with
// the URL it came from. Replicas can differ: one may be down or hang, or may be
// missing a needle the others hold, and the copy must not fail or wait while a
// readable copy exists. Trying the next replica is only safe here, before any byte
// has been forwarded to the destination.
//
// The GET is built directly (not through ReadUrlAsStream) because that helper
// auto-decompresses gzipped responses, which would defeat the whole-chunk
// pass-through optimization. We want the wire bytes.
func openCopySource(ctx context.Context, srcUrls []string, srcJwt string, header http.Header, size int64) (*http.Response, string, error) {
	if len(srcUrls) == 0 {
		return nil, "", fmt.Errorf("source GET: no source location")
	}
	return util_http.OpenChunk(ctx, srcUrls, func(ctx context.Context, srcUrl string) (*http.Response, error) {
		srcReq, err := http.NewRequestWithContext(ctx, http.MethodGet, srcUrl, nil)
		if err != nil {
			return nil, fmt.Errorf("create source GET: %w", err)
		}
		maps.Copy(srcReq.Header, header)
		if srcJwt != "" {
			srcReq.Header.Set("Authorization", security.BearerPrefix+srcJwt)
		}
		srcResp, err := util_http.DoRecordingReachability(srcReq)
		if err != nil {
			return nil, fmt.Errorf("source GET: %w", err)
		}
		switch {
		case srcResp.StatusCode == http.StatusTooManyRequests || srcResp.StatusCode == http.StatusServiceUnavailable:
			// the holder is short of download budget or memory, not faulty
			err = fmt.Errorf("source GET %s: %s: %w", srcUrl, srcResp.Status, errCopySourceOverloaded)
		case srcResp.StatusCode >= 400:
			err = fmt.Errorf("source GET %s: %s", srcUrl, srcResp.Status)
		case srcResp.Header.Get("Content-Encoding") == "" && srcResp.ContentLength >= 0 && srcResp.ContentLength < size:
			err = fmt.Errorf("source GET %s: %d of %d bytes", srcUrl, srcResp.ContentLength, size)
		default:
			return srcResp, nil
		}
		util_http.CloseResponse(srcResp)
		return nil, err
	})
}

// copySourceRange asks for size bytes of a chunk from offset on, uncompressed.
func copySourceRange(offset, size int64) http.Header {
	return http.Header{"Range": {fmt.Sprintf("bytes=%d-%d", offset, offset+size-1)}}
}

// errCopySourceOverloaded marks a source chunk no holder served when at least
// one of them refused the read for load (429 or 503). That holder may serve
// it on a retry, so the client is told to slow down.
var errCopySourceOverloaded = errors.New("copy source overloaded")

func shouldLogStreamError(err error) bool {
	// io.ErrClosedPipe shows up when the HTTP transport closed pipeReader
	// after the POST failed; the underlying error is reported via the POST
	// path, no need to log twice.
	return err != nil && err != io.ErrClosedPipe
}

// copySourceReader records why a streamed copy could not read its source, so
// that failure is told apart from one of the destination. A read cut by the
// copy's own cancellation is not recorded. The producer writes err; the caller
// reads it after the producer has finished.
type copySourceReader struct {
	ctx context.Context
	r   io.Reader
	err error
}

func (s *copySourceReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if err != nil && err != io.EOF && s.err == nil && s.ctx.Err() == nil {
		s.err = err
	}
	return n, err
}
