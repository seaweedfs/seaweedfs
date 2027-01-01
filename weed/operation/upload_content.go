package operation

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/textproto"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util/request_id"
	"golang.org/x/net/http2"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/server/constants"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	util_http_client "github.com/seaweedfs/seaweedfs/weed/util/http/client"
	"google.golang.org/grpc/codes"
)

// GenUploadUrlProxy returns a function that builds a chunk upload URL via the
// filer proxy.  Identical to the inline logic used by weed mount -filerProxy
// and weed filer gateway:
//
//   - without filerProxy: "http://{host}/{fileId}"
//   - with filerProxy:     "http://{filerAddress}/?proxyChunkId={fileId}"
func GenUploadUrlProxy(filerAddress string) func(host, fileId string) string {
	return func(host, fileId string) string {
		if filerAddress == "" {
			return fmt.Sprintf("http://%s/%s", host, fileId)
		}
		return util_http.ProxyChunkUrl(filerAddress, fileId)
	}
}

type UploadOption struct {
	UploadUrl         string
	Filename          string
	Cipher            bool
	IsInputCompressed bool
	IsReplication     bool // preserve the source needle's compression state
	MimeType          string
	PairMap           map[string]string
	Jwt               security.EncodedJwt
	RetryForever      bool
	Md5               string
	WantMd5           bool   // compute Content-MD5 from the data when Md5 is unset and the upload is not ciphered
	Digest            string // the target filer's digest, which Md5 is in; empty means this process's mode
	ContentCrc32c     string // needle.ContentCrc32cHeader a replica forward carries; other uploads compute their own
	BytesBuffer       *bytes.Buffer
	SourceUrl         string                           // optional: for logging when reading from a remote source
	MaxAttempts       int                              // <=0 uses the default
	GenUploadUrl      func(host, fileId string) string // if nil → fallback "http://{host}/{fileId}"
	FilerJwt          security.FilerJwtProvider        // credential for proxy chunk URLs; nil → process-wide jwt.filer_signing

	// BodyDeadline opts this upload into the body deadline (uploadBodyDeadline):
	// a body still unsent past it is cut as back-pressure. Gateways that hold a
	// client's chunk buffers set it (S3 chunk uploads, the filer's chunk loop);
	// other callers (mount, filer.sync, filer.copy, UploadWithRetry) keep the
	// stall watchdog, and the no-progress bound (uploadNoProgressTimeout) when
	// their ctx has no deadline.
	BodyDeadline bool

	// Reassigns says that the caller sends a failed upload to another volume, so
	// a server that does not answer is not asked a second time, and one that
	// answers nobody is not waited for (uploadHungTimeout).
	Reassigns bool

	// stallWatchdogDisarmed turns the watchdog off for this upload's later
	// attempts once it fired: a re-arm could burn every retry. The body
	// deadline (uploadBodyDeadline), when opted into, still bounds them.
	stallWatchdogDisarmed bool
}

type UploadResult struct {
	Name       string `json:"name,omitempty"`
	Size       uint32 `json:"size,omitempty"`
	Error      string `json:"error,omitempty"`
	ETag       string `json:"eTag,omitempty"`
	CipherKey  []byte `json:"cipherKey,omitempty"`
	Mime       string `json:"mime,omitempty"`
	Gzip       uint32 `json:"gzip,omitempty"`
	ContentMd5 string `json:"contentMd5,omitempty"`
	RetryCount int    `json:"-"`
	// AssignAuth is the assignment proof a filer returned with the volume
	// assignment UploadWithRetry stored the data under, empty when it sent
	// none. A filer serving a scoped token stores the chunk in an entry only
	// when the request presents this proof in chunk_auth.
	AssignAuth string `json:"-"`
	// ReplicaBehind is how long the answering volume server said it is behind
	// on writes (util_http.ReplicaStateHeader), 0 when it said nothing.
	ReplicaBehind time.Duration `json:"-"`
}

func (uploadResult *UploadResult) ToPbFileChunk(fileId string, offset int64, tsNs int64) *filer_pb.FileChunk {
	fid, _ := filer_pb.ToFileIdObject(fileId)
	return &filer_pb.FileChunk{
		FileId:       fileId,
		Offset:       offset,
		Size:         uint64(uploadResult.Size),
		ModifiedTsNs: tsNs,
		ETag:         uploadResult.ContentMd5,
		CipherKey:    uploadResult.CipherKey,
		IsCompressed: uploadResult.Gzip > 0,
		Fid:          fid,
	}
}

// ToPbFileChunkWithSSE creates a FileChunk with SSE metadata
func (uploadResult *UploadResult) ToPbFileChunkWithSSE(fileId string, offset int64, tsNs int64, sseType filer_pb.SSEType, sseMetadata []byte) *filer_pb.FileChunk {
	fid, _ := filer_pb.ToFileIdObject(fileId)
	chunk := &filer_pb.FileChunk{
		FileId:       fileId,
		Offset:       offset,
		Size:         uint64(uploadResult.Size),
		ModifiedTsNs: tsNs,
		ETag:         uploadResult.ContentMd5,
		CipherKey:    uploadResult.CipherKey,
		IsCompressed: uploadResult.Gzip > 0,
		Fid:          fid,
	}

	// Add SSE metadata if provided
	chunk.SseType = sseType
	if len(sseMetadata) > 0 {
		chunk.SseMetadata = sseMetadata
	}

	return chunk
}

var (
	uploader    *Uploader
	uploaderErr error
	once        sync.Once
)

// uploadStatusError carries the volume-server HTTP status of a failed upload so
// the retry gate can decide on the status code instead of the message text.
// StatusCode 0 means the request never got a response — a transport failure.
type uploadStatusError struct {
	StatusCode          int
	refusedBeforeAppend bool
	expiredBeforeAppend bool
	stalled             bool          // the stall watchdog or the body deadline cancelled this attempt's request
	deadlineCut         bool          // the body deadline, not the watchdog, made that cut
	noProgress          bool          // the no-progress bound cancelled this attempt's request: the holder stopped taking the body
	unanswered          bool          // the request was sent, and no answer came within the transport's response header timeout
	unreachable         bool          // the server took no connection within the dialer's timeout
	hung                bool          // this attempt's request was cancelled as the server answers nobody (uploadHungTimeout)
	responseInterrupted bool          // response headers arrived, but reading the response body failed
	retryAfter          time.Duration // the delay the response's Retry-After asked for
	replicaBehind       time.Duration // how long the response said the server is behind on writes
	fileIdTaken         bool          // the response said another needle has the file id
	overSizeLimit       bool          // the response said the data is over the server's size limit, and it is
	bodyInterrupted     bool          // the response said the request body could not be read whole
	err                 error
}

func (e *uploadStatusError) Error() string { return e.err.Error() }
func (e *uploadStatusError) Unwrap() error { return e.err }

// RetryAfter lets the retry loop wait as long as a refusing volume server
// asked (util.RetryAfterError).
func (e *uploadStatusError) RetryAfter() time.Duration { return e.retryAfter }

// Is matches ErrUploadStalled for a request the stall watchdog or the body
// deadline cancelled before any response came back.
func (e *uploadStatusError) Is(target error) bool {
	return target == ErrUploadStalled && e.StatusCode == 0 && e.stalled
}

// ErrUploadStalled matches (with errors.Is) an upload the stall watchdog or the
// body deadline cancelled before the volume server answered. Once its retries
// are spent it is load, not a fault: the caller should back off and try again.
var ErrUploadStalled = errors.New("upload stalled")

// isBodyDeadlineCut reports whether the body deadline cancelled the upload
// before any response came back. Unlike a watchdog cut, which blames one
// wedged conn and is worth a retry on a fresh one, it says the link to that
// holder crawls: asking it again only holds the buffer longer.
func isBodyDeadlineCut(err error) bool {
	var se *uploadStatusError
	return errors.As(err, &se) && se.StatusCode == 0 && se.deadlineCut
}

// IsUploadBackpressure reports whether an upload failed because the cluster
// is short of capacity rather than faulty: a volume server refused it for
// lack of upload budget (IsUploadOverloaded), or its body crawled past the
// body deadline. Such an error gets no same-holder retry and at most one
// fresh assignment per chunk; then the client is told to slow down.
func IsUploadBackpressure(err error) bool {
	return IsUploadOverloaded(err) || isBodyDeadlineCut(err)
}

// IsUploadRejected reports whether the volume server refused the upload for its
// size, which repeating the same chunk cannot clear. Other answers, a 4xx
// included, can come from a bad connection or a passing state of the server.
func IsUploadRejected(err error) bool {
	var se *uploadStatusError
	return errors.As(err, &se) && (se.StatusCode == http.StatusRequestEntityTooLarge || se.overSizeLimit)
}

// IsUploadBodyInterrupted reports whether the volume server answered that it
// could not read the request body whole, as after a stalled or cut connection.
func IsUploadBodyInterrupted(err error) bool {
	var se *uploadStatusError
	return errors.As(err, &se) && se.bodyInterrupted
}

// readBadRequest reads a 400 answer to an upload of size bytes. A Rust volume
// server also reports a body it could not read as one over its size limit, so
// that answer counts only for a body that is.
func readBadRequest(answer string, size int) (overSizeLimit, bodyInterrupted bool) {
	var limit int64
	if n, _ := fmt.Sscanf(answer, "file over the limited %d bytes", &limit); n == 1 {
		overSizeLimit = int64(size) > limit
		return overSizeLimit, !overSizeLimit
	}
	return false, strings.HasPrefix(answer, "read body:") || util.IsTransientErrorMessage(answer)
}

// IsUploadOverloaded reports whether a volume server refused the upload for
// lack of capacity (429 or 503). Retrying the same holder right away only adds
// to its load, so callers give it at most one fresh assignment.
func IsUploadOverloaded(err error) bool {
	var se *uploadStatusError
	if errors.As(err, &se) {
		return se.StatusCode == http.StatusTooManyRequests || se.StatusCode == http.StatusServiceUnavailable
	}
	return false
}

// answeredFailure reports whether err carries a failure status (4xx or 5xx)
// the volume server answered, as opposed to a request that got no answer.
func answeredFailure(err error) bool {
	var se *uploadStatusError
	return errors.As(err, &se) && se.StatusCode >= http.StatusBadRequest
}

// IsUploadAnswered reports whether a failed upload got an answer from the
// volume server, whatever it said.
func IsUploadAnswered(err error) bool {
	var se *uploadStatusError
	return errors.As(err, &se) && se.StatusCode != 0
}

// IsUploadAnsweredFailure reports whether a failed upload carries a failure
// status (4xx or 5xx) the volume server answered, as opposed to a request that
// got no answer or a success status whose response body was interrupted.
func IsUploadAnsweredFailure(err error) bool {
	return answeredFailure(err)
}

// IsUploadResponseInterrupted reports whether the volume server answered with
// headers, but reading its response body failed. A complete reply with a
// malformed payload is not interrupted.
func IsUploadResponseInterrupted(err error) bool {
	var se *uploadStatusError
	return errors.As(err, &se) && se.responseInterrupted
}

// responseBodyInterrupted reports whether a response body read failed because
// the transport was interrupted or truncated, as opposed to a deterministic
// decoding error such as an invalid gzip stream.
func responseBodyInterrupted(err error) bool {
	if err == nil {
		return false
	}
	var netErr net.Error
	return errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) ||
		errors.As(err, &netErr) || errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) || isHTTP2StreamReset(err) ||
		util.IsTransientError(err)
}

// isHTTP2StreamReset reports whether err is an HTTP/2 stream reset. A reset
// after the response headers is a transport interruption, but neither
// *http2.StreamError nor the bundled net/http error type implements net.Error.
// The bundled client reports resets with an unexported type whose message
// starts with "stream error:"; inspect wrapped layers so the uploader's URL
// wrapper does not hide it.
func isHTTP2StreamReset(err error) bool {
	var streamErr *http2.StreamError
	if errors.As(err, &streamErr) {
		return true
	}
	for e := err; e != nil; e = errors.Unwrap(e) {
		if strings.HasPrefix(e.Error(), "stream error:") {
			return true
		}
	}
	return false
}

// IsUploadUnanswered reports whether a failed upload was sent whole and the
// volume server did not answer within the transport's response header timeout.
func IsUploadUnanswered(err error) bool {
	var se *uploadStatusError
	return errors.As(err, &se) && se.unanswered
}

// IsFileIdTaken reports whether a volume server refused an upload because
// another needle has its file id: a master that takes over can hand out ids
// again that the one before it had handed out in advance. The other needle is
// somebody else's data, so whoever cleans up after the upload must leave it.
// Volume servers say so in words only, the Rust one in its own. An upload's
// error is read by the volume server's answer alone, not by the file name or
// address around it.
func IsFileIdTaken(err error) bool {
	if se := (*uploadStatusError)(nil); errors.As(err, &se) {
		return se.fileIdTaken
	}
	return err != nil && saysFileIdTaken(err.Error())
}

func saysFileIdTaken(answer string) bool {
	return strings.Contains(answer, "mismatching cookie") || strings.Contains(answer, "cookie mismatch")
}

// ReplicaBehind is how long the volume server that failed an upload said it is
// behind on writes (util_http.ReplicaStateHeader), 0 when it said nothing.
func ReplicaBehind(err error) time.Duration {
	var se *uploadStatusError
	if errors.As(err, &se) {
		return se.replicaBehind
	}
	return 0
}

// ShouldReassignUpload reports whether an upload error means the client should
// ask for a fresh volume assignment and retry on another volume.
//
// Transport and 5xx failures retain their existing retry policy. A 429 is a
// volume server's upload-limit refusal (volume servers before 503 used it), so
// it gets a fresh assignment like the 503 that replaced it. A conflict
// requires explicit proof that the upload was refused before append.
func ShouldReassignUpload(err error) bool {
	if err == nil {
		return false
	}
	// Another assign gets the same verdict. The text below names the path, so
	// a path with "transport" in it must not turn the verdict into a retry.
	if errors.Is(err, filer_pb.ErrReadOnly) {
		return false
	}
	var se *uploadStatusError
	if errors.As(err, &se) {
		return se.StatusCode == 0 || se.StatusCode >= 500 || se.StatusCode == http.StatusTooManyRequests || (se.StatusCode == http.StatusConflict && se.refusedBeforeAppend) || (se.StatusCode == http.StatusUnauthorized && se.expiredBeforeAppend)
	}
	// An assign that got no answer. Not every such error names the transport:
	// not that of a filer that went away with the request, nor that of a
	// connection another caller closed. Any other status is a refusal, whatever
	// words its message has.
	if st, ok := util.ServerStatus(err); ok && (st.Code() == codes.Unavailable || st.Code() == codes.Canceled) && util.IsTransientError(err) {
		return true
	}
	return strings.Contains(err.Error(), "transport")
}

// assignVolumeTimeout bounds a single AssignVolume RPC so an overwhelmed filer
// can't block the caller forever. Overridable in tests.
var assignVolumeTimeout = 30 * time.Second

// HTTPClient interface for testing
type HTTPClient interface {
	Do(req *http.Request) (*http.Response, error)
}

// Uploader
type Uploader struct {
	httpClient HTTPClient
	// prepareData permits deterministic CPU-work timing at the preparation boundary.
	prepareData func([]byte, *UploadOption) (*preparedUpload, error)
	// fastUploadHosts records the wire rate of the last sizeable upload to
	// each host, so a later upload stalling far below it can be blamed on
	// that one connection rather than the link and get cancelled for a retry
	// on a fresh conn.
	fastUploadHosts sync.Map // host:port → fastHostMark
	// answeredAt records when each host last answered an upload.
	answeredAt sync.Map // host:port → *atomic.Int64 on uploadClock
}

func NewUploader() (*Uploader, error) {
	once.Do(func() {
		// With Dial context
		var httpClient *util_http_client.HTTPClient
		httpClient, uploaderErr = util_http.NewGlobalHttpClient(util_http_client.AddDialContext)
		if uploaderErr != nil {
			uploaderErr = fmt.Errorf("error initializing the loader: %s", uploaderErr)
		}
		if httpClient != nil {
			uploader = newUploader(httpClient)
		}
	})
	return uploader, uploaderErr
}

func newUploader(httpClient HTTPClient) *Uploader {
	return &Uploader{
		httpClient: httpClient,
	}
}

// NewUploaderWithHttpClient creates an Uploader that uses the provided HTTP
// client instead of the global one. This is used by filer.sync to upload to
// remote clusters that use different TLS certificates.
func NewUploaderWithHttpClient(httpClient HTTPClient) *Uploader {
	return &Uploader{
		httpClient: httpClient,
	}
}

func (uploader *Uploader) uploadWithRetryData(assignFn func() (fileId string, host string, auth security.EncodedJwt, fsync bool, err error), uploadOption *UploadOption, data []byte) (fileId string, uploadResult *UploadResult, err error) {
	prepared, err := uploader.prepareUploadData(data, uploadOption)
	if err != nil {
		return "", nil, err
	}
	// Reassigns holds for this call, not for what the caller does with its
	// option afterwards.
	option := *uploadOption
	option.Reassigns = true
	uploadOption = &option
	doUploadFunc := func() error {
		var host string
		var auth security.EncodedJwt
		var fsync bool
		fileId, host, auth, fsync, err = assignFn()
		if err != nil {
			return err
		}

		genUrl := uploadOption.GenUploadUrl
		if genUrl == nil {
			genUrl = func(host, fileId string) string { return fmt.Sprintf("http://%s/%s", host, fileId) }
		}
		chunkUrl := genUrl(host, fileId)
		uploadOption.UploadUrl = chunkUrl
		if fsync {
			uploadOption.UploadUrl = util_http.AppendQueryParameter(uploadOption.UploadUrl, "fsync", "true")
		}
		uploadOption.Jwt = auth
		if util_http.IsProxyChunkUrl(uploadOption.UploadUrl) {
			// The request addresses the filer, which authorizes it and mints the
			// volume credential itself. The AssignVolume token is not a filer
			// credential and gets the caller nowhere here.
			uploadOption.Jwt = filerWriteJwt(uploadOption)
		}

		uploadResult, err = uploader.retriedUploadData(context.Background(), prepared, uploadOption)
		var statusErr *uploadStatusError
		if err != nil && !(errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusUnauthorized) {
			// The primary writes its own copy while it forwards the write, so a
			// failed upload can still leave one, whatever its last attempt says.
			// The next attempt gets another file id and a failed upload returns
			// none, so no entry will name this one, and an unreferenced needle
			// is not garbage vacuum can find. After a 401 the token would not
			// get the delete through either.
			jwt := auth
			if util_http.IsProxyChunkUrl(chunkUrl) {
				jwt = filerWriteJwt(uploadOption)
			}
			pendingChunkCleanups.Go(func() {
				uploader.deleteAbandonedChunk(context.Background(), chunkUrl, jwt)
			})
		}
		return err
	}

	// A credential can expire while the first HTTP request is queued. Bound
	// expiry-specific reassignment even when unrelated transient retries are
	// intentionally unbounded. The third marked refusal is final.
	expiryRefusals := 0
	shouldRetry := func(err error) bool {
		var statusErr *uploadStatusError
		if errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusUnauthorized && statusErr.expiredBeforeAppend {
			// A proxy upload already exhausted its bounded same-FID retries in
			// retriedUploadData (with a fresh filer credential each time); the
			// filer owns the FID, so a reassignment here is wrong, and counting
			// exhausted groups would also inflate the refusal budget. Make it
			// terminal; only direct uploads reassign.
			if util_http.IsProxyChunkUrl(uploadOption.UploadUrl) {
				return false
			}
			expiryRefusals++
			return expiryRefusals < 3
		}
		return ShouldReassignUpload(err)
	}
	if uploadOption.RetryForever {
		util.RetryUntil("uploadWithRetryForever", doUploadFunc, func(err error) (shouldContinue bool) {
			glog.V(0).Infof("upload content: %v", err)
			var statusErr *uploadStatusError
			if errors.As(err, &statusErr) && (statusErr.StatusCode == http.StatusConflict || (statusErr.StatusCode == http.StatusUnauthorized && statusErr.expiredBeforeAppend)) {
				return shouldRetry(err)
			}
			// Forever is for failures that clear. A read-only path does not.
			if errors.Is(err, filer_pb.ErrReadOnly) {
				return false
			}
			return true
		})
	} else {
		err = util.RetryOnError("uploadWithRetry", shouldRetry, doUploadFunc)
	}

	return
}

// deleteAbandonedChunk best-effort deletes the needle a failed upload may have
// left under a file id nobody will use. The volume server passes the delete on
// to the other replicas.
func (uploader *Uploader) deleteAbandonedChunk(ctx context.Context, chunkUrl string, jwt security.EncodedJwt) {
	ctx, cancel := context.WithTimeout(ctx, cleanupDeleteTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, chunkUrl, nil)
	if err != nil {
		glog.Warningf("delete abandoned chunk %s: %v", chunkUrl, err)
		return
	}
	if jwt != "" {
		req.Header.Set("Authorization", security.AuthorizationValue(jwt))
	}
	resp, err := uploader.httpClient.Do(req)
	if err != nil {
		glog.Warningf("delete abandoned chunk %s: %v", chunkUrl, err)
		return
	}
	defer util_http.CloseResponse(resp)
	switch resp.StatusCode {
	case http.StatusOK, http.StatusAccepted, http.StatusNoContent, http.StatusNotFound:
	default:
		glog.Warningf("delete abandoned chunk %s: status %d", chunkUrl, resp.StatusCode)
	}
}

// UploadWithRetry will retry both assigning volume request and uploading content
// The option parameter does not need to specify UploadUrl and Jwt, which will come from assigning volume.
func (uploader *Uploader) UploadWithRetry(filerClient filer_pb.FilerClient, assignRequest *filer_pb.AssignVolumeRequest, uploadOption *UploadOption, reader io.Reader) (fileId string, uploadResult *UploadResult, err error, data []byte) {
	bytesReader, ok := reader.(*util.BytesReader)
	if ok {
		data = bytesReader.Bytes
	} else {
		data, err = io.ReadAll(reader)
		if err != nil {
			glog.V(0).Infof("upload read input %s: %v", uploadOption.SourceUrl, err)
			err = fmt.Errorf("read input: %w", err)
			return
		}
		glog.V(4).Infof("upload read %d bytes from %s", len(data), uploadOption.SourceUrl)
	}

	// Tell the master the real chunk size so its effectiveSize accounting
	// doesn't fall back to the 1 MB DefaultNeedleSizeEstimate per fid.
	if assignRequest.ExpectedDataSize == 0 {
		assignRequest.ExpectedDataSize = uint64(len(data))
	}

	// Hash the buffer we already hold so the server echoes Content-MD5 back as
	// the chunk ETag (std-base64 of the raw digest, the form ParseUpload
	// verifies). Under cipher the server never sees the header, but the digest
	// still becomes the chunk ETag.
	if uploadOption.WantMd5 && uploadOption.Md5 == "" {
		uploadOption.Md5 = base64.StdEncoding.EncodeToString(util.Md5For(uploadOption.Digest, data))
	}

	// Each attempt may assign a new file id; only the proof of the one the
	// data was finally stored under is returned.
	var assignAuth string
	fileId, uploadResult, err = uploader.uploadWithRetryData(func() (fileId string, host string, auth security.EncodedJwt, fsync bool, err error) {
		assignAuth = ""
		// grpc assign volume
		if grpcAssignErr := filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			assignCtx, assignCancel := context.WithTimeout(context.Background(), assignVolumeTimeout)
			defer assignCancel()
			resp, assignErr := client.AssignVolume(assignCtx, assignRequest)
			if assignErr != nil {
				glog.V(0).Infof("assign volume failure %v: %v", assignRequest, assignErr)
				return assignErr
			}
			if resp.Error != "" {
				return fmt.Errorf("assign volume failure %v: %w", assignRequest, filer_pb.AssignVolumeResponseError(resp))
			}

			fileId, auth = resp.FileId, security.EncodedJwt(resp.Auth)
			assignAuth = resp.AssignAuth
			fsync = resp.Fsync
			loc := resp.Location
			host = filerClient.AdjustedUrl(loc)

			return nil
		}); grpcAssignErr != nil {
			err = fmt.Errorf("filerGrpcAddress assign volume: %w", grpcAssignErr)
		}
		return
	}, uploadOption, data)
	if err == nil && uploadResult != nil {
		uploadResult.AssignAuth = assignAuth
	}
	return
}

// Upload sends a POST request to a volume server to upload the content with adjustable compression level
func (uploader *Uploader) UploadData(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
	prepared, err := uploader.prepareUploadData(data, option)
	if err != nil {
		return nil, err
	}
	return uploader.retriedUploadData(ctx, prepared, option)
}

// Upload sends a POST request to a volume server to upload the content with fast compression
func (uploader *Uploader) Upload(ctx context.Context, reader io.Reader, option *UploadOption) (uploadResult *UploadResult, err error, data []byte) {
	uploadResult, err, data = uploader.doUpload(ctx, reader, option)
	return
}

func (uploader *Uploader) doUpload(ctx context.Context, reader io.Reader, option *UploadOption) (uploadResult *UploadResult, err error, data []byte) {
	bytesReader, ok := reader.(*util.BytesReader)
	if ok {
		data = bytesReader.Bytes
	} else {
		data, err = io.ReadAll(reader)
		if err != nil {
			err = fmt.Errorf("read input: %w", err)
			return
		}
	}
	prepared, err := uploader.prepareUploadData(data, option)
	if err != nil {
		return nil, err, data
	}
	uploadResult, uploadErr := uploader.retriedUploadData(ctx, prepared, option)
	return uploadResult, uploadErr, data
}

func (uploader *Uploader) retriedUploadData(ctx context.Context, prepared *preparedUpload, option *UploadOption) (uploadResult *UploadResult, err error) {
	// A stall disarms the watchdog for this upload's remaining attempts only;
	// keep that on a per-call option so a caller reusing UploadOption starts
	// the next upload armed.
	localOption := *option
	option = &localOption
	maxAttempts := option.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 3
	}
	for i := 0; i < maxAttempts; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Millisecond * time.Duration(237*(i+1))):
			}
			// A filer credential minted for an earlier attempt can expire while
			// that attempt streams its body or a replica forward fails, so
			// every same-FID replay through the filer gets a fresh one.
			if util_http.IsProxyChunkUrl(option.UploadUrl) {
				option.Jwt = filerWriteJwt(option)
			}
		}
		uploadResult, err = uploader.doUploadData(ctx, prepared, option)
		if err == nil {
			uploadResult.RetryCount = i
			return
		}
		if ctx.Err() != nil {
			// A failure status the volume server answered is its verdict on
			// this attempt, also when ctx ended before it was read here; only
			// a request ctx may have cut is reported as ctx's.
			if answeredFailure(err) {
				return nil, err
			}
			// So is a success it answered whose body ctx cut, but what the
			// answer's headers said is kept.
			if IsUploadAnswered(err) {
				return nil, fmt.Errorf("%w: %w", ctx.Err(), err)
			}
			return nil, ctx.Err()
		}
		// An overloaded holder, or one whose body crawled past the body
		// deadline, is not asked again from here: the caller's reassign loop
		// decides whether one fresh assignment is worth it, so retries stay in
		// one place and do not multiply while buffers are held. A watchdog cut
		// keeps its retry: it blames one wedged conn, and the retry dials anew.
		if IsUploadBackpressure(err) {
			return nil, err
		}
		// Every attempt with an id that another needle has is refused alike.
		if IsFileIdTaken(err) {
			return nil, err
		}
		var statusErr *uploadStatusError
		if errors.As(err, &statusErr) {
			// A marked-expiry 401 is terminal here only for a direct volume
			// upload: its assignment JWT is spent, so recovery needs a fresh
			// assignment (uploadWithRetryData). A filer-proxy upload instead
			// mints a fresh volume JWT on each forwarded request, so a bounded
			// same-FID retry is enough and reassignment is both unnecessary and
			// wrong (the proxy owns the FID). Keep that same-FID retry for it.
			if statusErr.StatusCode == http.StatusConflict || (statusErr.StatusCode == http.StatusUnauthorized && statusErr.expiredBeforeAppend && !util_http.IsProxyChunkUrl(option.UploadUrl)) {
				return nil, err
			}
			// A holder that stopped taking the body, or took it and does not
			// answer, or takes no connection, is not asked again: a fresh conn
			// reaches the same stopped process. The caller's reassign loop moves
			// the chunk to another volume instead.
			if statusErr.noProgress || (statusErr.unanswered || statusErr.unreachable || statusErr.hung) && option.Reassigns {
				return nil, err
			}
			if statusErr.stalled {
				option.stallWatchdogDisarmed = true
			}
		}
		glog.WarningfCtx(ctx, "uploading %d to %s: %v", i, option.UploadUrl, err)
	}
	return
}

// filerWriteJwt mints the filer write credential for a proxy chunk upload.
func filerWriteJwt(option *UploadOption) security.EncodedJwt {
	if option.FilerJwt != nil {
		return option.FilerJwt(true)
	}
	return security.EncodedJwt(util_http.JwtForFilerServer(true))
}

// isGenericBinaryMimeType reports a content type that says nothing about the bytes,
// such as the application/octet-stream most S3 clients send for unknown files.
func isGenericBinaryMimeType(mimeType string) bool {
	mediaType, _, _ := strings.Cut(mimeType, ";")
	switch strings.ToLower(strings.TrimSpace(mediaType)) {
	case "", "application/octet-stream", "binary/octet-stream":
		return true
	}
	return false
}

// preparedUpload owns the transformed bytes for one buffered chunk. Reusing it
// across attempts keeps compression and encryption outside assigned JWT lifetimes.
type preparedUpload struct {
	mimeType      string
	data          []byte
	clearSize     int
	gzip          bool
	cipherKey     []byte
	contentCrc32c string
}

func prepareUploadData(data []byte, option *UploadOption) (prepared *preparedUpload, err error) {
	localOption := *option
	option = &localOption
	contentIsGzipped := option.IsInputCompressed
	shouldGzipNow := false
	if !option.IsInputCompressed && !option.IsReplication {
		if option.MimeType == "" {
			option.MimeType = http.DetectContentType(data)
			// println("detect1 mimetype to", MimeType)
			if option.MimeType == "application/octet-stream" {
				option.MimeType = ""
			}
		}
		if shouldBeCompressed, iAmSure := util.IsCompressableFileType(filepath.Ext(option.Filename), option.MimeType); iAmSure && shouldBeCompressed {
			shouldGzipNow = true
		} else if !iAmSure && isGenericBinaryMimeType(option.MimeType) && len(data) > 16*1024 {
			var compressed []byte
			compressed, err = util.GzipData(data[0:128])
			if err != nil {
				return nil, err
			}
			shouldGzipNow = len(compressed)*10 < 128*9 // can not compress to less than 90%
		}
	}

	var clearDataLen int

	// gzip if possible
	// this could be double copying
	clearDataLen = len(data)
	original := data
	clearCrc := func() needle.CRC { return needle.NewCRC(original) }
	if shouldGzipNow {
		compressed, compressErr := util.GzipData(data)
		// fmt.Printf("data is compressed from %d ==> %d\n", len(data), len(compressed))
		if compressErr == nil {
			if len(compressed)*10 < len(data)*9 {
				data = compressed
				contentIsGzipped = true
			}
		}
	} else if option.IsInputCompressed && !option.IsReplication {
		// decompress only for the length and checksum of the clear data; replication has no use for them
		digest, err := digestGzipped(data)
		if errors.Is(err, util.ErrOverSizeLimit) {
			return nil, fmt.Errorf("decompress input: %w", err)
		}
		// Of data that is not gzip, the volume server takes the raw bytes as well.
		if err == nil {
			clearDataLen = digest.size
			clearCrc = func() needle.CRC { return digest.crc }
		}
	}

	prepared = &preparedUpload{data: data, clearSize: clearDataLen, gzip: contentIsGzipped, mimeType: option.MimeType}
	if option.Cipher {
		prepared.cipherKey = util.GenCipherKey()
		prepared.data, err = util.Encrypt(data, prepared.cipherKey)
		if err != nil {
			return nil, fmt.Errorf("encrypt input: %w", err)
		}
	}
	prepared.contentCrc32c = uploadContentCrc32c(option, prepared, clearCrc)
	return prepared, nil
}

// contentDigest takes the length and checksum of what is written to it.
type contentDigest struct {
	size int
	crc  needle.CRC
}

func (d *contentDigest) Write(p []byte) (int, error) {
	d.size += len(p)
	d.crc = d.crc.Update(p)
	return len(p), nil
}

// digestGzipped digests what data expands to, up to the uint32 that holds a
// chunk's size.
func digestGzipped(data []byte) (digest contentDigest, err error) {
	gz, err := util.NewGzipReader(bytes.NewReader(data), math.MaxUint32)
	if err != nil {
		return digest, err
	}
	defer gz.Close()
	_, err = io.Copy(&digest, gz)
	return digest, err
}

// uploadContentCrc32c is the needle.ContentCrc32cHeader for a prepared upload:
// the checksum of the bytes the volume server checks, which are the clear data
// it gunzips the body to, or the ciphertext, which it never sees as gzip. A
// replica forward has no clear data and carries the primary's checked value.
func uploadContentCrc32c(option *UploadOption, prepared *preparedUpload, clearCrc func() needle.CRC) string {
	switch {
	case option.IsReplication:
		return option.ContentCrc32c
	case prepared.cipherKey != nil:
		return needle.ContentCrc32c(prepared.data)
	default:
		return needle.EncodeContentCrc32c(clearCrc())
	}
}

func (uploader *Uploader) prepareUploadData(data []byte, option *UploadOption) (*preparedUpload, error) {
	if uploader.prepareData != nil {
		return uploader.prepareData(data, option)
	}
	return prepareUploadData(data, option)
}

func (uploader *Uploader) doUploadData(ctx context.Context, prepared *preparedUpload, option *UploadOption) (uploadResult *UploadResult, err error) {
	localOption := *option
	option = &localOption
	option.MimeType = prepared.mimeType

	if prepared.cipherKey != nil {
		// upload data
		uploadResult, err = uploader.upload_content(ctx, prepared.data, &UploadOption{
			UploadUrl:             option.UploadUrl,
			Filename:              "",
			Cipher:                false,
			IsInputCompressed:     false,
			MimeType:              "",
			PairMap:               nil,
			Jwt:                   option.Jwt,
			Digest:                option.Digest,
			ContentCrc32c:         prepared.contentCrc32c,
			BytesBuffer:           option.BytesBuffer,
			BodyDeadline:          option.BodyDeadline,
			Reassigns:             option.Reassigns,
			stallWatchdogDisarmed: option.stallWatchdogDisarmed,
		})
		if uploadResult == nil {
			return
		}
		uploadResult.Name = option.Filename
		uploadResult.Mime = option.MimeType
		uploadResult.CipherKey = prepared.cipherKey
		// The volume server only ever hashes the ciphertext it stored, so the
		// chunk ETag has to come from the caller's plaintext digest.
		uploadResult.ContentMd5 = option.Md5
		uploadResult.Size = uint32(prepared.clearSize)
		if prepared.gzip {
			uploadResult.Gzip = 1
		}
	} else {
		// upload data
		uploadResult, err = uploader.upload_content(ctx, prepared.data, &UploadOption{
			UploadUrl:             option.UploadUrl,
			Filename:              option.Filename,
			Cipher:                false,
			IsInputCompressed:     prepared.gzip,
			IsReplication:         option.IsReplication,
			MimeType:              option.MimeType,
			PairMap:               option.PairMap,
			Jwt:                   option.Jwt,
			Md5:                   option.Md5,
			Digest:                option.Digest,
			ContentCrc32c:         prepared.contentCrc32c,
			BytesBuffer:           option.BytesBuffer,
			BodyDeadline:          option.BodyDeadline,
			Reassigns:             option.Reassigns,
			stallWatchdogDisarmed: option.stallWatchdogDisarmed,
		})
		if uploadResult == nil {
			return
		}
		uploadResult.Size = uint32(prepared.clearSize)
		if prepared.gzip {
			uploadResult.Gzip = 1
		}
	}

	return uploadResult, err
}

// upload_content POSTs data to option.UploadUrl as the one file of a
// multipart/form-data body. Only the framing is built in a buffer; data is sent
// from the caller's slice, so an upload in flight holds no second copy of it.
func (uploader *Uploader) upload_content(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
	originalDataSize := len(data)
	var framing *bytes.Buffer
	if option.BytesBuffer == nil {
		framing = new(bytes.Buffer)
	} else {
		option.BytesBuffer.Reset()
		framing = option.BytesBuffer
	}
	body_writer := multipart.NewWriter(framing)
	h := make(textproto.MIMEHeader)
	// Use mime.FormatMediaType for RFC 6266 compliant Content-Disposition,
	// properly handling non-ASCII characters and special characters
	h.Set("Content-Disposition", mime.FormatMediaType("form-data", map[string]string{"name": "file", "filename": option.Filename}))
	h.Set("Idempotency-Key", option.UploadUrl)
	if option.MimeType == "" && !option.IsReplication {
		option.MimeType = mime.TypeByExtension(strings.ToLower(filepath.Ext(option.Filename)))
	}
	if option.MimeType != "" {
		h.Set("Content-Type", option.MimeType)
	}
	if option.IsInputCompressed {
		h.Set("Content-Encoding", "gzip")
	}
	if option.Md5 != "" && !util.DigestIsSha256For(option.Digest) {
		h.Set("Content-MD5", option.Md5)
	}

	if _, cp_err := body_writer.CreatePart(h); cp_err != nil {
		glog.V(0).InfolnCtx(ctx, "error creating form file", cp_err.Error())
		return nil, cp_err
	}
	headLen := framing.Len()
	content_type := body_writer.FormDataContentType()
	if err := body_writer.Close(); err != nil {
		glog.V(0).InfolnCtx(ctx, "error closing body", err)
		return nil, err
	}
	// framing now holds the part's headers, then the closing boundary that
	// follows the data.
	head, tail := framing.Bytes()[:headLen], framing.Bytes()[headLen:]
	gate := &bodyGate{}
	defer gate.close()
	newBody := func() io.Reader {
		return &gatedBody{Reader: io.MultiReader(bytes.NewReader(head), bytes.NewReader(data), bytes.NewReader(tail)), gate: gate}
	}

	// bodySize is what the conn must move: originalDataSize counts bytes
	// before compression, which would inflate both the recorded rate and the
	// stall budget for a pre-compressed body.
	bodySize := int64(len(head) + len(data) + len(tail))
	reqCtx, cancelUpload := context.WithCancel(ctx)
	defer cancelUpload()

	req, postErr := http.NewRequestWithContext(reqCtx, http.MethodPost, option.UploadUrl, newBody())
	if postErr != nil {
		glog.V(1).InfofCtx(ctx, "create upload request %s: %v", option.UploadUrl, postErr)
		return nil, fmt.Errorf("create upload request %s: %v", option.UploadUrl, postErr)
	}
	// As NewRequest does for a bytes.Reader body: the length is known, and the
	// transport can send the body again on a fresh connection.
	req.ContentLength = bodySize
	req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(newBody()), nil }
	req.Header.Set("Content-Type", content_type)
	if bodySize >= uploadExpectContinueMinBytes {
		req.Header.Set("Expect", "100-continue")
	}
	for k, v := range option.PairMap {
		req.Header.Set(k, v)
	}
	if option.ContentCrc32c != "" {
		req.Header.Set(needle.ContentCrc32cHeader, option.ContentCrc32c)
	}
	if option.Jwt != "" {
		req.Header.Set("Authorization", security.AuthorizationValue(option.Jwt))
	}

	request_id.InjectToRequest(ctx, req)

	var uploadDone atomic.Bool
	defer uploadDone.Store(true)
	// requestSent is whether the whole request went out on the connection. The
	// body alone does not show it, as a failed connection closes that too.
	var requestSent atomic.Bool
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
		GetConn:      func(string) { requestSent.Store(false) },
		WroteRequest: func(info httptrace.WroteRequestInfo) { requestSent.Store(info.Err == nil) },
	}))
	// bodySentAt marks when the transport finished draining the request body;
	// past it the wait is server-side commit, which the transport's response
	// header timeout already bounds — the stall watchdog only blames a conn
	// that is still trickling the body.
	var curBodySentAt atomic.Pointer[atomic.Int64]
	bodySentAt := &atomic.Int64{}
	curBodySentAt.Store(bodySentAt)
	// progressAt is when, on uploadClock, the transport last took a piece of
	// the body, 0 until it starts on it.
	var curProgressAt atomic.Pointer[atomic.Int64]
	progressAt := &atomic.Int64{}
	curProgressAt.Store(progressAt)
	// takenAt is the same over all sends of the body.
	var takenAt atomic.Int64
	req.Body = &watchdogBody{ReadCloser: req.Body, sentAt: bodySentAt, progressAt: progressAt, takenAt: &takenAt}
	// The transport sends a fresh copy of the body by itself when a pooled
	// conn fails before it wrote anything, and so does a redirect: the copy is
	// a new send of the body, which the watches follow from here.
	getBody := req.GetBody
	if getBody != nil {
		req.GetBody = func() (io.ReadCloser, error) {
			rc, err := getBody()
			if err != nil {
				return nil, err
			}
			sentAt, progressAt := &atomic.Int64{}, &atomic.Int64{}
			curProgressAt.Store(progressAt)
			curBodySentAt.Store(sentAt)
			return &watchdogBody{ReadCloser: rc, sentAt: sentAt, progressAt: progressAt, takenAt: &takenAt}, nil
		}
	}
	mark, hostWasFast := uploader.fastUploadHosts.Load(req.URL.Host)
	hostWasFast = hostWasFast && !option.stallWatchdogDisarmed && time.Since(time.Unix(0, mark.(fastHostMark).at)) < fastUploadHostMemory
	stallFired := func() {
		if !uploadDone.CompareAndSwap(false, true) {
			return
		}
		// The host was moving bodies at full rate a moment ago, so an
		// upload still trickling far below that rate rides a wedged pooled
		// conn; cancel drops the conn so the retry dials a fresh one.
		// CompareAndDelete leaves a newer mark a concurrent success stored.
		uploader.fastUploadHosts.CompareAndDelete(req.URL.Host, mark)
		glog.WarningfCtx(ctx, "upload %d bytes to %s stalled on a pooled connection, retrying on a fresh one", originalDataSize, option.UploadUrl)
		cancelUpload()
	}
	var stallTimer *time.Timer
	if hostWasFast {
		defer func() {
			if stallTimer != nil {
				stallTimer.Stop()
			}
		}()
		stallTimer = time.AfterFunc(uploadStallTimeout(bodySize, mark.(fastHostMark).bps), func() {
			if curBodySentAt.Load().Load() == 0 {
				stallFired()
			}
		})
	}
	// The body deadline, when the caller opted into it (BodyDeadline), bounds
	// the send alongside the watchdog when that is armed: whichever fires
	// first cancels. It catches what the watchdog cannot — an unproven host, a
	// host whose slow mark stretches the watchdog budget, an attempt after the
	// watchdog disarmed — and, since a slow link is not one bad conn, it
	// leaves fastUploadHosts alone.
	// Each arming checks the body it was armed for, so a timer that fires
	// across the inner retry's body swap cannot misjudge the fresh body.
	var cutByBodyDeadline atomic.Bool
	bodyDeadlineFired := func() {
		if !uploadDone.CompareAndSwap(false, true) {
			return
		}
		cutByBodyDeadline.Store(true)
		glog.WarningfCtx(ctx, "upload %d bytes to %s still sending its body after %v, cancelling", originalDataSize, option.UploadUrl, uploadBodyDeadline(bodySize))
		cancelUpload()
	}
	// The deadline runs from before httpClient.Do, so it also counts the dial
	// and TLS handshake, not only the body's time on the wire.
	armBodyDeadline := func(sentAt *atomic.Int64) *time.Timer {
		if !option.BodyDeadline {
			return nil
		}
		return time.AfterFunc(uploadBodyDeadline(bodySize), func() {
			if sentAt.Load() == 0 {
				bodyDeadlineFired()
			}
		})
	}
	stopBodyDeadline := func(t *time.Timer) {
		if t != nil {
			t.Stop()
		}
	}
	bodyTimer := armBodyDeadline(bodySentAt)
	defer func() { stopBodyDeadline(bodyTimer) }()

	// The no-progress bound ends a send that nothing else would: once the
	// transport has started on the body, a holder that takes no more of it
	// for uploadNoProgressTimeout is not reading it, typically a stopped
	// process whose kernel still accepts and acknowledges. The conn has no
	// write deadline, and the response header timeout only starts once the
	// body is sent, so without an armed watchdog (an unproven host, or a retry
	// after it fired), a body deadline or a ctx deadline the send blocks for
	// good. A link that keeps taking the body, one transport read at a time,
	// is not cut by it, and connecting stays the dialer's to bound. A caller
	// that put a deadline on ctx keeps its own.
	noProgressTimeout := uploadNoProgressTimeout
	_, ctxBounded := ctx.Deadline()
	var cutForNoProgress atomic.Bool
	// watchProgress applies the bound to the sends of the body during one Do;
	// they end, and the returned stop is due, when Do returns. Once stop
	// returns, the watch either cut the attempt or never will.
	watchProgress := func() (stop func()) {
		if ctxBounded {
			return func() {}
		}
		done, exited := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(exited)
			wait := time.NewTimer(noProgressTimeout)
			defer wait.Stop()
			for {
				select {
				case <-done:
					return
				case <-wait.C:
				}
				if curBodySentAt.Load().Load() != 0 {
					// Sent; the response header timeout bounds the wait now,
					// unless a fresh copy of the body goes out.
					wait.Reset(noProgressTimeout)
					continue
				}
				last := curProgressAt.Load().Load()
				if last == 0 {
					wait.Reset(noProgressTimeout)
					continue
				}
				if idle := time.Duration(uploadClockNow() - last); idle < noProgressTimeout {
					wait.Reset(noProgressTimeout - idle)
					continue
				}
				if uploadDone.CompareAndSwap(false, true) {
					cutForNoProgress.Store(true)
					glog.WarningfCtx(ctx, "upload %d bytes to %s: no more of the body taken for %v, cancelling", originalDataSize, option.UploadUrl, noProgressTimeout)
					cancelUpload()
				}
				return
			}
		}()
		var once sync.Once
		return func() {
			once.Do(func() {
				close(done)
				<-exited
			})
		}
	}

	answered, _ := uploader.answeredAt.LoadOrStore(req.URL.Host, new(atomic.Int64))
	hostAnsweredAt := answered.(*atomic.Int64)
	var cutAsHung atomic.Bool
	stopHungWatch := func() {}
	if option.Reassigns {
		lastSign := func() int64 { return max(takenAt.Load(), hostAnsweredAt.Load()) }
		stopHungWatch = watchHungHost(max(uploadHungTimeout, uploadBodyDeadline(bodySize)+time.Second), lastSign, func(quiet time.Duration) {
			if !uploadDone.CompareAndSwap(false, true) {
				return
			}
			cutAsHung.Store(true)
			glog.WarningfCtx(ctx, "upload %d bytes to %s: the server has answered no upload for %v, cancelling", originalDataSize, option.UploadUrl, quiet.Round(time.Millisecond))
			cancelUpload()
		})
	}
	defer stopHungWatch()

	// print("+")
	started := time.Now()
	stopProgress := watchProgress()
	defer func() { stopProgress() }()
	resp, post_err := uploader.httpClient.Do(req)
	// A response, or a failure, ends the send: from here the wait is the
	// server's, bounded by the transport's response header timeout.
	stopProgress()
	stopBodyDeadline(bodyTimer)
	defer util_http.CloseResponse(resp)
	if post_err != nil {
		// The ways a pooled conn the server has closed can fail: which one
		// depends on when its close reached this side.
		if errors.Is(post_err, io.EOF) ||
			strings.Contains(post_err.Error(), "server closed idle connection") ||
			strings.Contains(post_err.Error(), "connection reset by peer") ||
			strings.Contains(post_err.Error(), "broken pipe") ||
			strings.Contains(post_err.Error(), "use of closed network connection") {
			glog.V(1).InfofCtx(ctx, "repeat error upload request %s: %v", option.UploadUrl, post_err)
			stats.FilerHandlerCounter.WithLabelValues(stats.RepeatErrorUploadContent).Inc()
			// The first attempt already consumed (or partially consumed) the
			// body, so retrying with the same *http.Request would send 0 bytes
			// and Go's transport would surface "ContentLength=N with Body
			// length 0". GetBody attaches a fresh body for the retry.
			// If we can't rewind, skip the inner retry and let the outer
			// retriedUploadData loop reissue the request with a fresh body —
			// retrying here with a consumed body would mask the original
			// "connection reset" error with a misleading "Body length 0".
			if getBody != nil {
				if newBody, gbErr := getBody(); gbErr == nil {
					progressAt = &atomic.Int64{}
					curProgressAt.Store(progressAt)
					bodySentAt = &atomic.Int64{}
					curBodySentAt.Store(bodySentAt)
					started = time.Now()
					if stallTimer != nil && !uploadDone.Load() {
						stallTimer.Reset(uploadStallTimeout(bodySize, mark.(fastHostMark).bps))
					}
					if !uploadDone.Load() {
						bodyTimer = armBodyDeadline(bodySentAt)
					}
					if !uploadDone.Load() {
						stopProgress = watchProgress()
					}
					req.Body = &watchdogBody{ReadCloser: newBody, sentAt: bodySentAt, progressAt: progressAt, takenAt: &takenAt}
					resp, post_err = uploader.httpClient.Do(req)
					stopProgress()
					stopBodyDeadline(bodyTimer)
					defer util_http.CloseResponse(resp)
				} else {
					glog.V(1).InfofCtx(ctx, "skip inner retry for %s: GetBody returned %v", option.UploadUrl, gbErr)
				}
			} else {
				glog.V(1).InfofCtx(ctx, "skip inner retry for %s: req.GetBody is nil", option.UploadUrl)
			}
		}
	}
	if post_err != nil {
		stats.UploadErrorCounter.WithLabelValues("0").Inc()
		cut := reqCtx.Err() != nil && ctx.Err() == nil
		noProgress := cut && cutForNoProgress.Load()
		var netErr net.Error
		timedOut := reqCtx.Err() == nil && errors.As(post_err, &netErr) && netErr.Timeout()
		return nil, &uploadStatusError{StatusCode: 0, stalled: cut && !noProgress, deadlineCut: cut && cutByBodyDeadline.Load(), noProgress: noProgress, unanswered: timedOut && requestSent.Load(), unreachable: timedOut && !requestSent.Load(), hung: cut && cutAsHung.Load(), err: fmt.Errorf("upload %s %d bytes to %v: %v", option.Filename, originalDataSize, option.UploadUrl, post_err)}
	}
	stopHungWatch()
	hostAnsweredAt.Store(uploadClockNow())
	// Rate is bounded by elapsed-to-response: the server cannot answer before
	// the body lands, so this can only understate link speed — a drain-time
	// reading mistakes kernel-buffer absorption for wire speed and would mark
	// a slow link fast. The mark still only lands on a verified upload: a
	// fast rejection says nothing about how the conn drains.
	movedIn := time.Since(started)

	// print("-")

	var ret UploadResult
	etag := getEtag(resp)
	answeredAt := time.Now()
	replicaBehind := util_http.ParseReplicaBehind(resp.Header.Get(util_http.ReplicaStateHeader))
	if resp.StatusCode == http.StatusNoContent {
		if bps := uploadObservedBps(bodySize, movedIn); bps > 0 {
			uploader.fastUploadHosts.Store(req.URL.Host, fastHostMark{at: time.Now().UnixNano(), bps: bps})
		}
		ret.ETag = etag
		ret.ContentMd5 = uploadedContentMd5(resp, option)
		ret.ReplicaBehind = replicaBehind
		return &ret, nil
	}

	if stallTimer != nil {
		// The header timeout does not cover the response body: keep the
		// watchdog armed for the read so a conn that wedges mid-reply gets
		// cancelled for a fresh retry.
		respStallTimer := time.AfterFunc(uploadStallMinWait, stallFired)
		defer respStallTimer.Stop()
	}
	refusedBeforeAppend := resp.StatusCode == http.StatusConflict && resp.Header.Get(util_http.WriteOutcomeHeader) == util_http.WriteOutcomeRefusedBeforeAppend
	expiredBeforeAppend := resp.StatusCode == http.StatusUnauthorized && resp.Header.Get(util_http.WriteOutcomeHeader) == util_http.WriteOutcomeExpiredJwtBeforeAppend
	retryAfter := util.ParseRetryAfter(resp.Header.Get("Retry-After"))
	resp_body, ra_err := io.ReadAll(resp.Body)
	uploadDone.Store(true)
	// The report counts from the answer, however long its body took.
	replicaBehind = max(replicaBehind-time.Since(answeredAt), 0)
	if ra_err != nil {
		stats.UploadErrorCounter.WithLabelValues(strconv.Itoa(resp.StatusCode)).Inc()
		return nil, &uploadStatusError{StatusCode: resp.StatusCode, refusedBeforeAppend: refusedBeforeAppend, expiredBeforeAppend: expiredBeforeAppend, responseInterrupted: responseBodyInterrupted(ra_err), retryAfter: retryAfter, replicaBehind: replicaBehind, stalled: reqCtx.Err() != nil && ctx.Err() == nil, err: fmt.Errorf("read response body %v: %w", option.UploadUrl, ra_err)}
	}

	unmarshal_err := json.Unmarshal(resp_body, &ret)
	if unmarshal_err != nil {
		stats.UploadErrorCounter.WithLabelValues(strconv.Itoa(resp.StatusCode)).Inc()
		glog.ErrorfCtx(ctx, "unmarshal %s: %v", option.UploadUrl, string(resp_body))
		return nil, &uploadStatusError{StatusCode: resp.StatusCode, refusedBeforeAppend: refusedBeforeAppend, expiredBeforeAppend: expiredBeforeAppend, retryAfter: retryAfter, replicaBehind: replicaBehind, err: fmt.Errorf("unmarshal %v: %w", option.UploadUrl, unmarshal_err)}
	}
	if (resp.StatusCode == http.StatusConflict || expiredBeforeAppend) && ret.Error == "" {
		ret.Error = http.StatusText(resp.StatusCode)
	}
	if ret.Error != "" {
		stats.UploadErrorCounter.WithLabelValues(strconv.Itoa(resp.StatusCode)).Inc()
		var overSizeLimit, bodyInterrupted bool
		if resp.StatusCode == http.StatusBadRequest {
			overSizeLimit, bodyInterrupted = readBadRequest(ret.Error, len(data))
		}
		return nil, &uploadStatusError{StatusCode: resp.StatusCode, refusedBeforeAppend: refusedBeforeAppend, expiredBeforeAppend: expiredBeforeAppend, retryAfter: retryAfter, replicaBehind: replicaBehind, fileIdTaken: saysFileIdTaken(ret.Error), overSizeLimit: overSizeLimit, bodyInterrupted: bodyInterrupted, err: fmt.Errorf("unmarshalled error %v: %v", option.UploadUrl, ret.Error)}
	}
	if bps := uploadObservedBps(bodySize, movedIn); bps > 0 {
		uploader.fastUploadHosts.Store(req.URL.Host, fastHostMark{at: time.Now().UnixNano(), bps: bps})
	}
	ret.ETag = etag
	ret.ContentMd5 = uploadedContentMd5(resp, option)
	ret.ReplicaBehind = replicaBehind
	return &ret, nil
}

func getEtag(r *http.Response) (etag string) {
	etag = r.Header.Get("ETag")
	if strings.HasPrefix(etag, "\"") && strings.HasSuffix(etag, "\"") {
		etag = etag[1 : len(etag)-1]
	}
	return
}

// uploadRateMinBytes is the smallest body whose measured rate can mark a
// host: smaller uploads are dominated by round-trip and commit overhead, not
// wire speed.
const uploadRateMinBytes = int64(256 << 10)

var (
	// uploadStallSlowFactor is how far below the host's last observed rate an
	// upload may run before its conn is presumed wedged: at 8, a host that
	// just moved a body at 8MiB/s tolerates down to 1MiB/s.
	uploadStallSlowFactor = int64(8)
	uploadStallMinWait    = 10 * time.Second
	fastUploadHostMemory  = time.Minute
)

// fastHostMark remembers the wire rate of a host's last sizeable upload, so a
// later upload running far below it blames the pooled conn rather than the
// link — no fixed rate fits every deployment's links.
type fastHostMark struct {
	at  int64 // UnixNano
	bps int64 // wire bytes/sec measured elapsed-to-response
}

// uploadStallTimeout is the most an upload may take on a conn whose host last
// proved bps: the time the body needs at an uploadStallSlowFactor of that
// rate, with a floor so a fast conn is not raced on small bodies.
func uploadStallTimeout(size, bps int64) time.Duration {
	if bps > 0 {
		if d := time.Duration(size/bps) * time.Duration(uploadStallSlowFactor) * time.Second; d > uploadStallMinWait {
			return d
		}
	}
	return uploadStallMinWait
}

var (
	// uploadBodyMinWait is the floor of the body deadline, which only uploads
	// that set UploadOption.BodyDeadline get: S3 chunk uploads (relay and
	// gateway fan-out) and the filer's chunk loop.
	//
	// Invariant: it stays above the volume server's volumeClientUploadWaitCap
	// (5s), so a holder that parks an opted-in body while it waits for upload
	// budget answers 503 before the deadline cuts the request off as a stall.
	uploadBodyMinWait = 10 * time.Second
	// uploadBodyMinBytesPerSec is the slowest rate a body may cross the link
	// at, the same floor a volume server's replica forward allows
	// (replicaMinBytesPerSec in weed/topology/store_replicate.go).
	uploadBodyMinBytesPerSec int64 = 1 << 20
)

// uploadNoProgressTimeout is how long an upload whose ctx has no deadline may
// go without the transport taking any more of its body, once it has started
// on it. It equals the transport's response header timeout, which bounds the
// wait for the answer once the body is sent, and it stays far above the
// longest a volume server parks a body before it answers 503
// (volumeClientUploadWaitCap, 5s), also through a filer chunk proxy, which
// streams the body on without parking it.
var uploadNoProgressTimeout = 30 * time.Second

// uploadHungTimeout is how long a volume server may leave an upload that can go to
// another volume without an answer, and without taking any more of its body, while it
// answers no other upload either. A server that hangs does so, while one that is slow
// with a needle answers others: such an upload is waited for as long as before. It is a
// second longer than the master waits for a heartbeat (volumeHeartbeatTimeout), so that
// the volume assigned next is not on the same server, and above the longest a volume
// server parks a body before it answers 503 (volumeClientUploadWaitCap, 5s).
// A large body gets a second more than its uploadBodyDeadline instead: its server
// answers once the replicas have the data, and allows as long as that deadline for
// it (replicaRequestBound).
var uploadHungTimeout = 3*constants.VolumePulsePeriod + time.Second

// watchHungHost calls cut once there was no sign of the server of an upload for
// timeout. lastSign is the time of the last one on uploadClock. Once stop
// returns, cut has been called or never will be.
func watchHungHost(timeout time.Duration, lastSign func() int64, cut func(quiet time.Duration)) (stop func()) {
	started := uploadClockNow()
	var mu sync.Mutex
	var stopped bool
	var timer *time.Timer
	mu.Lock()
	defer mu.Unlock()
	timer = time.AfterFunc(timeout, func() {
		mu.Lock()
		defer mu.Unlock()
		if stopped {
			return
		}
		quiet := time.Duration(uploadClockNow() - max(started, lastSign()))
		if quiet < timeout {
			timer.Reset(timeout - quiet)
			return
		}
		cut(quiet)
	})
	return func() {
		mu.Lock()
		defer mu.Unlock()
		stopped = true
		timer.Stop()
	}
}

// uploadExpectContinueMinBytes is the smallest body sent only once the server
// answers 100 Continue, so a volume server that cannot take it yet keeps it
// out of its memory. A smaller body costs less than the extra round trip.
const uploadExpectContinueMinBytes = 1 << 20

// uploadBodyDeadline is the most an opted-in upload's body of size bytes may
// take to send, proven host or not: the floor plus the time the body needs at
// uploadBodyMinBytesPerSec. A body still unsent past it holds the caller's
// buffer on a link too slow to be worth waiting on.
func uploadBodyDeadline(size int64) time.Duration {
	return uploadBodyMinWait + time.Duration(size*1000/uploadBodyMinBytesPerSec)*time.Millisecond
}

// uploadObservedBps returns the wire rate a completed upload proved on its
// host, or 0 when the body was too small to measure. Elapsed-to-response can
// only understate the link's speed, which keeps the mark — and the stall
// budget derived from it — conservative.
func uploadObservedBps(size int64, elapsed time.Duration) int64 {
	if size < uploadRateMinBytes || elapsed <= 0 {
		return 0
	}
	return int64(float64(size) / elapsed.Seconds())
}

// uploadClock is the origin body progress is timed from: a duration since it
// carries Go's monotonic reading, which a wall clock step cannot move.
var uploadClock = time.Now()

// uploadClockNow is the time since uploadClock in nanoseconds, never 0, which
// stands for no progress yet.
func uploadClockNow() int64 {
	return int64(time.Since(uploadClock)) + 1
}

// bodyGate stops the transport's reads of the caller's data once the upload
// returns: Do can return while the body is still being sent, as when the
// server answers early, and the caller may reuse its slice by then.
type bodyGate struct {
	sync.Mutex
	closed bool
}

func (g *bodyGate) close() {
	g.Lock()
	g.closed = true
	g.Unlock()
}

type gatedBody struct {
	io.Reader
	gate *bodyGate
}

func (b *gatedBody) Read(p []byte) (int, error) {
	b.gate.Lock()
	defer b.gate.Unlock()
	if b.gate.closed {
		return 0, io.ErrClosedPipe
	}
	return b.Reader.Read(p)
}

// watchdogBody records when the transport drains the request body: before that
// a stuck send blames the conn; after it the wait is the server's. It also
// records when the transport last took a piece of it.
type watchdogBody struct {
	io.ReadCloser
	sentAt     *atomic.Int64
	progressAt *atomic.Int64
	takenAt    *atomic.Int64
}

func (b *watchdogBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		now := uploadClockNow()
		b.progressAt.Store(now)
		b.takenAt.Store(now)
	}
	if err == io.EOF {
		b.sentAt.Store(time.Now().UnixNano())
	}
	return n, err
}

func (b *watchdogBody) Close() error {
	b.sentAt.Store(time.Now().UnixNano())
	return b.ReadCloser.Close()
}

// uploadedContentMd5 is the Content-MD5 the volume server checked and echoed.
// Under digest sha256 the digest is not an MD5 and is never sent, so the
// caller's own digest stands.
func uploadedContentMd5(resp *http.Response, option *UploadOption) string {
	if util.DigestIsSha256For(option.Digest) {
		return option.Md5
	}
	return resp.Header.Get("Content-MD5")
}
