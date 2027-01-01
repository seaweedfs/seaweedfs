package http

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"

	"github.com/klauspost/compress/gzip"

	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/mem"
	"github.com/seaweedfs/seaweedfs/weed/util/request_id"

	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/seaweedfs/seaweedfs/weed/glog"

	"github.com/seaweedfs/seaweedfs/weed/security"
	util_http_client "github.com/seaweedfs/seaweedfs/weed/util/http/client"
)

var ErrNotFound = fmt.Errorf("not found")
var ErrTooManyRequests = fmt.Errorf("too many requests")

type jwtSigningReadConfig struct {
	key     security.SigningKey
	expires int
}

var (
	jwtSigningReadConfigPtr atomic.Pointer[jwtSigningReadConfig]
	loadJwtConfigOnce       sync.Once
)

const (
	// A chunk's logical size is a uint32.
	maxChunkSize = math.MaxUint32
	// Chunks that are read without a known size are held in memory: manifests and
	// pieces of the metadata log, which are a few megabytes.
	maxUnsizedChunkSize = 256 << 20
	// What util.Encrypt adds: the nonce and the GCM tag.
	cipherOverhead = 12 + 16
)

func AppendQueryParameter(rawURL, key, value string) string {
	encoded := url.Values{key: []string{value}}.Encode()
	fragment := ""
	if fragmentIndex := strings.Index(rawURL, "#"); fragmentIndex >= 0 {
		fragment = rawURL[fragmentIndex:]
		rawURL = rawURL[:fragmentIndex]
	}

	var result string
	switch {
	case strings.Contains(rawURL, "?"):
		if strings.HasSuffix(rawURL, "?") || strings.HasSuffix(rawURL, "&") {
			result = rawURL + encoded
		} else {
			result = rawURL + "&" + encoded
		}
	default:
		result = rawURL + "?" + encoded
	}
	return result + fragment
}

// loadJwtConfig installs the volume read-signing key. Under
// GODEBUG=fips140=only it keeps the key in effect when jwt.signing.key or
// jwt.signing.read.key is too short, the same keys a volume server's reload
// refuses, so this process signs reads with the key the volume servers check.
func loadJwtConfig() {
	v := util.GetViper()
	key := v.GetString("jwt.signing.read.key")
	if err := util.CheckFips140HmacKeys([]string{"jwt.signing.key", "jwt.signing.read.key"}, []string{v.GetString("jwt.signing.key"), key}); err != nil {
		glog.Errorf("JWT reload: keeping the volume read signing key in effect, because %v", err)
		return
	}
	jwtSigningReadConfigPtr.Store(&jwtSigningReadConfig{
		key:     security.SigningKey(key),
		expires: v.GetInt("jwt.signing.read.expires_after_seconds"),
	})
}

// ReloadJwtSigningReadConfig re-reads the volume read-signing key from the
// already-reloaded security config, so operators can rotate it via SIGHUP
// without restarting the process.
func ReloadJwtSigningReadConfig() {
	loadJwtConfig()
}

func Post(url string, values url.Values) ([]byte, error) {
	r, err := GetGlobalHttpClient().PostForm(url, values)
	if err != nil {
		return nil, err
	}
	defer r.Body.Close()
	b, err := io.ReadAll(r.Body)
	if r.StatusCode >= 400 {
		if err != nil {
			return nil, fmt.Errorf("%s: %d - %s", url, r.StatusCode, string(b))
		} else {
			return nil, fmt.Errorf("%s: %s", url, r.Status)
		}
	}
	if err != nil {
		return nil, err
	}
	return b, nil
}

// github.com/seaweedfs/seaweedfs/unmaintained/repeated_vacuum/repeated_vacuum.go
// may need increasing http.Client.Timeout
func Get(url string) ([]byte, bool, error) {
	return GetAuthenticated(context.Background(), url, "")
}

func GetAuthenticated(ctx context.Context, url, jwt string) ([]byte, bool, error) {
	return getAuthenticated(ctx, url, jwt, 0, nil)
}

// getAuthenticated reads an encrypted chunk if ciphertextLimit, the most bytes it
// can have, is not 0.
func getAuthenticated(ctx context.Context, url, jwt string, ciphertextLimit int64, progress *chunkProgress) ([]byte, bool, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, true, err
	}
	maybeAddAuth(request, jwt)
	request.Header.Add("Accept-Encoding", "gzip")

	response, err := DoRecordingReachability(request)
	if err != nil {
		return nil, true, err
	}
	defer CloseResponse(response)
	progress.answer()

	if response.StatusCode >= http.StatusMultipleChoices {
		retryable := response.StatusCode >= 500 || response.StatusCode < 400
		if response.StatusCode == http.StatusNotFound {
			// same text as before; errors.Is(err, ErrNotFound) now holds, as
			// it does on the unencrypted read paths
			return nil, retryable, notFoundError{StatusError(url, response)}
		}
		return nil, retryable, statusErrorOf(url, response)
	}

	var body io.Reader = response.Body
	if progress != nil {
		body = progressReader{reader: response.Body, progress: progress}
	}
	if ciphertextLimit > 0 {
		body = util.LimitSize(body, ciphertextLimit)
	}
	isGzipped := response.Header.Get("Content-Encoding") == "gzip"
	var b []byte
	if ciphertextLimit > 0 && isGzipped {
		if b, err = io.ReadAll(body); err == nil {
			b, err = GunzipCiphertext(b)
		}
	} else {
		if isGzipped {
			gz, gzErr := util.NewGzipReader(body, maxChunkSize)
			if gzErr != nil {
				return nil, true, gzErr
			}
			defer gz.Close()
			body = gz
		}
		b, err = io.ReadAll(body)
	}
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, false, ctxErr
		}
		return nil, !errors.Is(err, util.ErrOverSizeLimit), err
	}
	return b, false, nil
}

// GunzipCiphertext undoes the Content-Encoding of an encrypted chunk. Encrypted
// data does not get smaller, so it holds no more than what was received.
func GunzipCiphertext(data []byte) ([]byte, error) {
	gz, err := util.NewGzipReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	return io.ReadAll(gz)
}

func Head(url string) (http.Header, error) {
	r, err := GetGlobalHttpClient().Head(url)
	if err != nil {
		return nil, err
	}
	defer CloseResponse(r)
	if r.StatusCode >= 400 {
		return nil, fmt.Errorf("%s: %s", url, r.Status)
	}
	return r.Header, nil
}

func maybeAddAuth(req *http.Request, jwt string) {
	if jwt != "" {
		req.Header.Set("Authorization", security.AuthorizationValue(security.EncodedJwt(jwt)))
	}
}

// Delete sends a DELETE to url. The request, its answer included, ends when
// ctx does.
func Delete(ctx context.Context, url string, jwt string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
	if err != nil {
		return err
	}
	maybeAddAuth(req, jwt)
	resp, e := GetGlobalHttpClient().Do(req)
	if e != nil {
		return e
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	switch resp.StatusCode {
	case http.StatusNotFound, http.StatusNoContent, http.StatusAccepted, http.StatusOK:
		return nil
	}
	m := make(map[string]interface{})
	if e := json.Unmarshal(body, &m); e == nil {
		if s, ok := m["error"].(string); ok {
			return errors.New(s)
		}
	}
	if len(body) == 0 {
		return errors.New(resp.Status)
	}
	return errors.New(string(body))
}

// DeleteProxied sends a DELETE to url and returns the answer's body and
// status. The request, its answer included, ends when ctx does.
func DeleteProxied(ctx context.Context, url string, jwt string) (body []byte, httpStatus int, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
	if err != nil {
		return
	}
	maybeAddAuth(req, jwt)
	resp, err := GetGlobalHttpClient().Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	body, err = io.ReadAll(resp.Body)
	if err != nil {
		return
	}
	httpStatus = resp.StatusCode
	return
}

func GetBufferStream(url string, values url.Values, allocatedBytes []byte, eachBuffer func([]byte)) error {
	r, err := GetGlobalHttpClient().PostForm(url, values)
	if err != nil {
		return err
	}
	defer CloseResponse(r)
	if r.StatusCode != 200 {
		return fmt.Errorf("%s: %s", url, r.Status)
	}
	for {
		n, err := r.Body.Read(allocatedBytes)
		if n > 0 {
			eachBuffer(allocatedBytes[:n])
		}
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
}

func GetUrlStream(url string, values url.Values, readFn func(io.Reader) error) error {
	r, err := GetGlobalHttpClient().PostForm(url, values)
	if err != nil {
		return err
	}
	defer CloseResponse(r)
	if r.StatusCode != 200 {
		return fmt.Errorf("%s: %s", url, r.Status)
	}
	return readFn(r.Body)
}

func DownloadFile(fileUrl string, jwt string, offset ...int64) (filename string, header http.Header, resp *http.Response, e error) {
	return DownloadFileWithClient(GetGlobalHttpClient(), fileUrl, jwt, offset...)
}

// HTTPStatusError is a read the server answered with a non-file status (or a
// partial answer that did not honor the requested range). It keeps the status
// code separate from its text so callers can classify the answer without
// matching words in the URL or the status line, such as a host name that
// happens to contain a transient keyword.
type HTTPStatusError struct {
	StatusCode int
	Err        error
}

func (e *HTTPStatusError) Error() string { return e.Err.Error() }

func (e *HTTPStatusError) Unwrap() error { return e.Err }

// DownloadFileWithClient is like DownloadFile but uses the provided HTTP client
// instead of the global one. This is used by filer.sync to download from
// remote clusters that use different TLS certificates. On a 404 the response
// headers are returned as header, so a caller can tell a volume server that
// does not hold the volume (VolumeNotLocalHeader) from a missing needle.
func DownloadFileWithClient(client *util_http_client.HTTPClient, fileUrl string, jwt string, offset ...int64) (filename string, header http.Header, resp *http.Response, e error) {
	if client == nil {
		return "", nil, nil, fmt.Errorf("nil HTTP client in DownloadFileWithClient")
	}
	req, err := http.NewRequest(http.MethodGet, fileUrl, nil)
	if err != nil {
		return "", nil, nil, err
	}

	maybeAddAuth(req, jwt)

	var rangeOffset int64
	if len(offset) > 0 {
		rangeOffset = offset[0]
	}
	if rangeOffset > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", rangeOffset))
	}

	response, err := client.Do(req)
	if err != nil {
		return "", nil, nil, err
	}

	// the body of an error status, or of a redirect the client did not follow, is not the file
	if response.StatusCode >= http.StatusMultipleChoices {
		responseHeader := response.Header
		CloseResponse(response)
		if response.StatusCode == http.StatusNotFound {
			return "", responseHeader, nil, &HTTPStatusError{StatusCode: response.StatusCode, Err: fmt.Errorf("%s: %s: %w", fileUrl, response.Status, ErrNotFound)}
		}
		return "", nil, nil, &HTTPStatusError{StatusCode: response.StatusCode, Err: fmt.Errorf("%s: %s", fileUrl, response.Status)}
	}

	if rangeOffset > 0 {
		expected := fmt.Sprintf("bytes %d-", rangeOffset)
		if response.StatusCode != http.StatusPartialContent ||
			!strings.HasPrefix(response.Header.Get("Content-Range"), expected) {
			CloseResponse(response)
			return "", nil, nil, &HTTPStatusError{StatusCode: response.StatusCode, Err: fmt.Errorf("range request %q to %s returned %s with Content-Range %q",
				req.Header.Get("Range"), fileUrl, response.Status, response.Header.Get("Content-Range"))}
		}
	}

	header = response.Header
	if _, params, err := mime.ParseMediaType(header.Get("Content-Disposition")); err == nil {
		name := params["filename"]
		if name != "." && name != ".." && utf8.ValidString(name) && !strings.ContainsAny(name, "/\\\x00\r\n") {
			filename = name
		}
	}
	resp = response
	return
}

func Do(req *http.Request) (resp *http.Response, err error) {
	return GetGlobalHttpClient().Do(req)
}

func NormalizeUrl(url string) (string, error) {
	return GetGlobalHttpClient().NormalizeHttpScheme(url)
}

func ReadUrl(ctx context.Context, fileUrl string, cipherKey []byte, isContentCompressed bool, isFullChunk bool, offset int64, size int, buf []byte) (int64, error) {

	if cipherKey != nil {
		var n int
		_, err := readEncryptedUrl(ctx, fileUrl, "", cipherKey, isContentCompressed, isFullChunk, offset, size, func(data []byte) {
			n += copy(buf[n:], data)
		}, nil)
		return int64(n), err
	}

	req, err := http.NewRequest(http.MethodGet, fileUrl, nil)
	if err != nil {
		return 0, err
	}
	if !isFullChunk {
		req.Header.Add("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+int64(size)-1))
	} else {
		req.Header.Set("Accept-Encoding", "gzip")
	}

	r, err := GetGlobalHttpClient().Do(req)
	if err != nil {
		return 0, err
	}
	defer CloseResponse(r)

	if r.StatusCode >= 400 {
		return 0, StatusError(fileUrl, r)
	}

	var reader io.ReadCloser
	contentEncoding := r.Header.Get("Content-Encoding")
	switch contentEncoding {
	case "gzip":
		reader, err = gzip.NewReader(r.Body)
		if err != nil {
			return 0, err
		}
		defer reader.Close()
	default:
		reader = r.Body
	}

	var (
		i, m int
		n    int64
	)

	// refers to https://github.com/golang/go/blob/master/src/bytes/buffer.go#L199
	// commit id c170b14c2c1cfb2fd853a37add92a82fd6eb4318
	for {
		m, err = reader.Read(buf[i:])
		i += m
		n += int64(m)
		if err == io.EOF {
			return n, nil
		}
		if err != nil {
			return n, err
		}
		if n == int64(len(buf)) {
			break
		}
	}
	// drains the response body to avoid memory leak
	if remaining, _ := io.Copy(io.Discard, reader); remaining != 0 {
		glog.V(1).InfofCtx(ctx, "%s reader has remaining %d bytes", contentEncoding, remaining)
	}
	return n, err
}

func ReadUrlAsStream(ctx context.Context, fileUrl, jwt string, cipherKey []byte, isContentGzipped bool, isFullChunk bool, offset int64, size int, fn func(data []byte)) (retryable bool, err error) {
	return readUrlAsStream(ctx, fileUrl, jwt, cipherKey, isContentGzipped, isFullChunk, offset, size, fn, nil)
}

// readUrlAsStream is ReadUrlAsStream reporting to progress what arrives.
func readUrlAsStream(ctx context.Context, fileUrl, jwt string, cipherKey []byte, isContentGzipped bool, isFullChunk bool, offset int64, size int, fn func(data []byte), progress *chunkProgress) (retryable bool, err error) {
	if cipherKey != nil {
		return readEncryptedUrl(ctx, fileUrl, jwt, cipherKey, isContentGzipped, isFullChunk, offset, size, fn, progress)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fileUrl, nil)
	if err != nil {
		return false, err
	}
	maybeAddAuth(req, jwt)

	if isFullChunk {
		req.Header.Add("Accept-Encoding", "gzip")
	} else {
		req.Header.Add("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+int64(size)-1))
	}
	request_id.InjectToRequest(ctx, req)

	r, err := DoRecordingReachability(req)
	if err != nil {
		return true, err
	}
	defer CloseResponse(r)
	progress.answer()
	if r.StatusCode >= 400 {
		if r.StatusCode == http.StatusNotFound {
			return true, &HTTPStatusError{StatusCode: r.StatusCode, Err: fmt.Errorf("%s: %s: %w", fileUrl, r.Status, ErrNotFound)}
		}
		if r.StatusCode == http.StatusTooManyRequests {
			return tooManyRequestsRetryable(), tooManyRequestsError(fileUrl, r)
		}
		retryable = r.StatusCode >= 499
		return retryable, statusErrorOf(fileUrl, r)
	}

	contentEncoding := r.Header.Get("Content-Encoding")
	if isFullChunk && size > 0 && r.ContentLength > int64(size) && contentEncoding == "" {
		r.Body.Close()
		return readTruncatedChunk(ctx, fileUrl, jwt, offset, size, fn, progress)
	}

	var raw io.Reader = r.Body
	if progress != nil {
		raw = progressReader{reader: r.Body, progress: progress}
	}
	var reader io.Reader
	switch contentEncoding {
	case "gzip":
		gz, gzErr := util.NewGzipReader(raw, maxChunkSize)
		if gzErr != nil {
			return true, gzErr
		}
		defer gz.Close()
		reader = gz
	default:
		reader = raw
	}
	var body io.Reader = reader
	if size > 0 {
		// a truncated chunk's needle can hold more than the chunk's recorded size
		body = io.LimitReader(reader, int64(size))
	} else {
		body = util.LimitSize(reader, maxUnsizedChunkSize)
	}

	var (
		m int
	)
	buf := mem.Allocate(256 * 1024)
	defer mem.Free(buf)

	for left := size; ; {
		// Check for context cancellation before each read
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		default:
		}

		m, err = body.Read(buf)
		left -= m
		ended := err == io.EOF || (err == nil && size > 0 && left == 0)
		if ended {
			// A needle that fails its checksum aborts the response at its end, and
			// a truncated chunk ends before that. So the last bytes wait for it.
			_, err = io.Copy(io.Discard, reader)
		}
		if err != nil {
			return true, err // and what came with it does not count
		}
		if m > 0 {
			fn(buf[:m])
		}
		if ended {
			return false, nil
		}
	}

}

// readTruncatedChunk asks for a chunk as a range, once the answer to a request
// for all of its needle turned out to be longer. Whether a needle is damaged is
// known only at its end, but a range is checked before it is sent.
func readTruncatedChunk(ctx context.Context, fileUrl, jwt string, offset int64, size int, fn func(data []byte), progress *chunkProgress) (retryable bool, err error) {
	retryable, err = readUrlAsStream(ctx, fileUrl, jwt, nil, false, false, offset, size, fn, progress)
	var statusErr *HTTPStatusError
	if errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusUnauthorized {
		// the first request was let in, so the token has expired since
		retryable = true
	}
	return retryable, err
}

func readEncryptedUrl(ctx context.Context, fileUrl, jwt string, cipherKey []byte, isContentCompressed bool, isFullChunk bool, offset int64, size int, fn func(data []byte), progress *chunkProgress) (bool, error) {
	ciphertextLimit := int64(maxChunkSize + cipherOverhead)
	if size == 0 {
		ciphertextLimit = maxUnsizedChunkSize + cipherOverhead
	}
	// cm=false: an encrypted chunk is one needle, never a list of others
	encryptedData, retryable, err := getAuthenticated(ctx, AppendQueryParameter(fileUrl, "cm", "false"), jwt, ciphertextLimit, progress)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			// as on the plain read: another location may hold the needle
			retryable = true
		}
		if errors.Is(err, ErrTooManyRequests) {
			// as on the plain read: waited out only under a retry budget
			retryable = tooManyRequestsRetryable()
		}
		return retryable, fmt.Errorf("fetch %s: %w", fileUrl, err)
	}
	decryptedData, err := util.Decrypt(encryptedData, util.CipherKey(cipherKey))
	if err != nil {
		return false, fmt.Errorf("decrypt %s: %v", fileUrl, err)
	}
	if isContentCompressed {
		if util.IsGzippedContent(decryptedData) {
			err = gunzipChunk(ctx, decryptedData, isFullChunk, offset, size, fn)
			if err != nil && ctx.Err() == nil {
				err = fmt.Errorf("unzip decrypted %s [%d, %d): %v", fileUrl, offset, int(offset)+size, err)
			}
			return false, err
		}
		glog.V(0).InfofCtx(ctx, "unzip decrypt %s: %v", fileUrl, util.UnsupportedCompression)
	}
	if len(decryptedData) < int(offset)+size {
		return false, fmt.Errorf("read decrypted %s size %d [%d, %d)", fileUrl, len(decryptedData), offset, int(offset)+size)
	}
	if isFullChunk && size == 0 {
		fn(decryptedData)
	} else {
		sliceEnd := int(offset) + size
		fn(decryptedData[int(offset):sliceEnd])
	}
	return false, nil
}

// gunzipChunk passes on size bytes from offset of what data expands to, or all
// of it for a full chunk of unknown size, without holding them.
func gunzipChunk(ctx context.Context, data []byte, isFullChunk bool, offset int64, size int, fn func(data []byte)) error {
	isWhole := isFullChunk && size == 0
	sizeLimit := int64(maxChunkSize)
	if isWhole {
		sizeLimit = maxUnsizedChunkSize
	}
	gz, err := util.NewGzipReader(bytes.NewReader(data), sizeLimit)
	if err != nil {
		return err
	}
	defer gz.Close()
	var content io.Reader = gz
	if !isWhole {
		if _, err = io.CopyN(io.Discard, gz, offset); err != nil {
			return err
		}
		content = io.LimitReader(gz, int64(size))
	}

	buf := mem.Allocate(256 * 1024)
	defer mem.Free(buf)
	passed := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := content.Read(buf)
		if n > 0 {
			fn(buf[:n])
			passed += n
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
	}
	if !isWhole && passed < size {
		return fmt.Errorf("only %d bytes", passed)
	}
	return nil
}

func ReadUrlAsReaderCloser(fileUrl string, jwt string, rangeHeader string) (*http.Response, io.ReadCloser, error) {

	req, err := http.NewRequest(http.MethodGet, fileUrl, nil)
	if err != nil {
		return nil, nil, err
	}
	if rangeHeader != "" {
		req.Header.Add("Range", rangeHeader)
	} else {
		req.Header.Add("Accept-Encoding", "gzip")
	}

	maybeAddAuth(req, jwt)

	r, err := GetGlobalHttpClient().Do(req)
	if err != nil {
		return nil, nil, err
	}
	if r.StatusCode >= 400 {
		err = StatusError(fileUrl, r)
		CloseResponse(r)
		return nil, nil, err
	}

	var reader io.ReadCloser
	contentEncoding := r.Header.Get("Content-Encoding")
	switch contentEncoding {
	case "gzip":
		reader, err = gzip.NewReader(r.Body)
		if err != nil {
			return nil, nil, err
		}
	default:
		reader = r.Body
	}

	return r, reader, nil
}

// NotFoundEverywhere keeps a chunk read's last error as ErrNotFound only when
// no other location of the same pass failed differently: a 404 from one
// replica while another is down or answering 5xx does not mean the chunk is
// gone. It returns last unchanged otherwise.
func NotFoundEverywhere(last, other error) error {
	if last == nil || other == nil || !errors.Is(last, ErrNotFound) {
		return last
	}
	// Without the text of ErrNotFound: behind an SDK that keeps only the text of an
	// error, filer.backup knows a chunk that is gone by it.
	text := strings.ReplaceAll(last.Error(), ": "+ErrNotFound.Error(), "")
	return fmt.Errorf("%s; another location: %w", text, other)
}

// notFoundError is a 404's StatusError that also matches ErrNotFound, keeping
// the status line and the server's message as its text.
type notFoundError struct{ error }

func (e notFoundError) Unwrap() []error { return []error{e.error, ErrNotFound} }

// ErrServiceUnavailable marks a 503: the server is up and refused the request
// for now, as a volume server near its memory limit does.
var ErrServiceUnavailable = fmt.Errorf("service unavailable")

// refusedError is the StatusError of a 429 or 503 that also matches
// ErrTooManyRequests or ErrServiceUnavailable, keeping the status line and the
// server's message as its text.
type refusedError struct {
	error
	refusal error
}

func (e refusedError) Unwrap() []error { return []error{e.error, e.refusal} }

// statusErrorOf is StatusError carrying the Retry-After of a 429 or 503
// refusal for the retry loop.
func statusErrorOf(fileUrl string, r *http.Response) error {
	err := StatusError(fileUrl, r)
	if r.StatusCode == http.StatusServiceUnavailable || r.StatusCode == http.StatusTooManyRequests {
		return withRetryAfter(err, r)
	}
	return err
}

// tooManyRequestsError is a 429 read refusal, matching ErrTooManyRequests.
func tooManyRequestsError(fileUrl string, r *http.Response) error {
	return withRetryAfter(&HTTPStatusError{StatusCode: r.StatusCode, Err: fmt.Errorf("%s: %s: %w", fileUrl, r.Status, ErrTooManyRequests)}, r)
}

// tooManyRequestsRetryable reports whether a read refused with 429 is retried.
// Only under a retry time budget (a mount, see util.RetryTotalTime): there it
// is waited out like a 503. Otherwise it fails at once, so that a gateway
// reading on a client's behalf answers that client SlowDown instead of
// retrying for it.
func tooManyRequestsRetryable() bool {
	return util.RetryTotalTime > 0
}

// retryAfterError keeps the delay a refusing server's Retry-After asked for
// (util.RetryAfterError); errors.Is still sees through it.
type retryAfterError struct {
	error
	delay time.Duration
}

func (e retryAfterError) Unwrap() error             { return e.error }
func (e retryAfterError) RetryAfter() time.Duration { return e.delay }

func withRetryAfter(err error, r *http.Response) error {
	if delay := util.ParseRetryAfter(r.Header.Get("Retry-After")); delay > 0 {
		return retryAfterError{err, delay}
	}
	return err
}

// StatusError adds the message a server writes into the body of a failed
// request, such as a volume server CRC mismatch, to the status line. It waits
// at most unwantedBodyTimeout for that message and otherwise returns the
// status alone. A 429 or 503 is marked as a refusal.
func StatusError(fileUrl string, r *http.Response) error {
	err := &HTTPStatusError{StatusCode: r.StatusCode, Err: statusText(fileUrl, r)}
	switch r.StatusCode {
	case http.StatusTooManyRequests:
		return refusedError{err, ErrTooManyRequests}
	case http.StatusServiceUnavailable:
		return refusedError{err, ErrServiceUnavailable}
	}
	return err
}

func statusText(fileUrl string, r *http.Response) error {
	var body []byte
	read := func() {
		var reader io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			if gz, err := gzip.NewReader(r.Body); err == nil {
				reader = gz
			}
		}
		body, _ = io.ReadAll(io.LimitReader(reader, 1024))
	}
	if !readUnwantedBody(r, read) {
		return fmt.Errorf("%s: %s", fileUrl, r.Status)
	}
	msg := strings.TrimSpace(string(body))
	var m struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(body, &m) == nil && m.Error != "" {
		msg = m.Error
	}
	if msg == "" {
		return fmt.Errorf("%s: %s", fileUrl, r.Status)
	}
	return fmt.Errorf("%s: %s: %s", fileUrl, r.Status, msg)
}

// unwantedBodyTimeout is how long CloseResponse and StatusError wait for a
// response body. A server can send its headers and then stop sending the body.
// The client has no deadline of its own for that, so a read on such a body
// blocks until the request's context ends, and many callers never end it.
var unwantedBodyTimeout = 5 * time.Second

// readUnwantedBody runs read, which reads from the response body, and reports
// whether it finished within unwantedBodyTimeout. When it did not, the body is
// closed, which drops the connection, and what read collected must not be used.
func readUnwantedBody(resp *http.Response, read func()) bool {
	if !resp.Uncompressed {
		// closing the body fails a read blocked on it
		timer := time.AfterFunc(unwantedBodyTimeout, func() { resp.Body.Close() })
		read()
		return timer.Stop()
	}
	// The transport is decoding gzip, and closing that body does not always
	// fail a read: up to Go 1.26 the decoder reads the gzip header under a
	// lock that Close also takes, so a response stalled there keeps both
	// waiting until the connection dies. Leave them behind in that case.
	done := make(chan struct{})
	go func() {
		defer close(done)
		read()
	}()
	timer := time.NewTimer(unwantedBodyTimeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		go resp.Body.Close()
		return false
	}
}

// ReadErrorBody returns up to limit bytes of a failed answer's body, or nothing
// when it does not end within unwantedBodyTimeout.
func ReadErrorBody(resp *http.Response, limit int64) []byte {
	var body []byte
	if !readUnwantedBody(resp, func() { body, _ = io.ReadAll(io.LimitReader(resp.Body, limit)) }) {
		return nil
	}
	return body
}

// CloseResponse reads what is left of the body, so that the connection can be
// reused, and closes it. It gives up on a body that does not end within
// unwantedBodyTimeout: the connection is then closed instead of reused.
func CloseResponse(resp *http.Response) {
	if resp == nil || resp.Body == nil {
		return
	}
	reader := &CountingReader{reader: resp.Body}
	if !readUnwantedBody(resp, func() { io.Copy(io.Discard, reader) }) {
		return
	}
	resp.Body.Close()
	if reader.BytesRead > 0 {
		glog.V(1).Infof("response leftover %d bytes", reader.BytesRead)
	}
}

func CloseRequest(req *http.Request) {
	reader := &CountingReader{reader: req.Body}
	io.Copy(io.Discard, reader)
	req.Body.Close()
	if reader.BytesRead > 0 {
		glog.V(1).Infof("request leftover %d bytes", reader.BytesRead)
	}
}

type CountingReader struct {
	reader    io.Reader
	BytesRead int
}

func (r *CountingReader) Read(p []byte) (n int, err error) {
	n, err = r.reader.Read(p)
	r.BytesRead += n
	return n, err
}

// refreshedUrls asks for a fresh location list and reports whether it is worth
// retrying on: a list that comes back empty, or identical to the one that just
// failed everywhere, says the locations were never the problem.
func refreshedUrls(ctx context.Context, refreshUrls RefreshUrlsFunc, current []string, fileId string) ([]string, bool) {
	if refreshUrls == nil {
		return nil, false
	}
	fresh := refreshUrls()
	if len(fresh) == 0 || SameUrls(current, fresh) {
		return nil, false
	}
	glog.V(0).InfofCtx(ctx, "chunk %s failed on every known location, retrying on %d fresh ones", fileId, len(fresh))
	return fresh, true
}

// SameUrls reports whether two location lists hold the same URLs, regardless of
// order: lookups shuffle the locations they return, so comparing positionally
// would read a reshuffle of the very same replicas as a fresh set.
func SameUrls(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	counts := make(map[string]int, len(a))
	for _, url := range a {
		counts[url]++
	}
	for _, url := range b {
		if counts[url] == 0 {
			return false
		}
		counts[url]--
	}
	return true
}

// RefreshUrlsFunc supplies a fresh location list for a chunk. The retry loops
// call it at most once: after every location in the list failed, to retry on
// the fresh list at once, or after a later location answered for one that
// failed, so the next read starts from what the cluster knows now instead of
// trying the same dead replica again. Returning nil or the same list leaves
// the caller on the original locations.
type RefreshUrlsFunc func() []string

// RetriedFetchChunkData reads a chunk, trying every location before backing off
// and trying them again. refreshUrls may be nil; when it is not, a pass in which
// every location failed is treated as a stale list rather than a slow cluster,
// and the fresh list is tried immediately instead of after the next backoff.
// A pass that failed on one location and succeeded on another refreshes the
// list for the reads that follow.
func RetriedFetchChunkData(ctx context.Context, buffer []byte, urlStrings []string, cipherKey []byte, isGzipped bool, isFullChunk bool, offset int64, fileId string, refreshUrls RefreshUrlsFunc) (n int, err error) {

	// A filer-issued read token (VolumeReadToken) can have only seconds of life
	// when it is minted, and a retry backoff can outlast it. Select the token
	// per attempt so each volume request carries a current credential instead
	// of an expired one, which the volume server rejects as non-retryable. The
	// same goes for the filer token a proxied read carries.
	proxy := len(urlStrings) > 0 && IsProxyChunkUrl(urlStrings[0])
	selectJwt := func() security.EncodedJwt {
		if proxy {
			return security.EncodedJwt(JwtForFilerServer(false))
		}
		if token, ok := security.VolumeReadToken(ctx, fileId); ok {
			return security.EncodedJwt(token)
		}
		loadJwtConfigOnce.Do(loadJwtConfig)
		if cfg := jwtSigningReadConfigPtr.Load(); cfg != nil && len(cfg.key) > 0 {
			return security.GenJwtForVolumeServer(cfg.key, cfg.expires, fileId)
		}
		return ""
	}

	// For unencrypted, non-gzipped full chunks, use direct buffer read
	// This avoids the 64KB intermediate buffer and callback overhead
	if cipherKey == nil && !isGzipped && isFullChunk {
		return retriedFetchChunkDataDirect(ctx, buffer, urlStrings, selectJwt, fileId, refreshUrls)
	}

	var shouldRetry bool
	hedging := &readHedges{}

	for backoff := util.NewRetryBackoff(); backoff.Retrying(); {
		// Check for context cancellation before starting retry loop
		select {
		case <-ctx.Done():
			return n, ctx.Err()
		default:
		}

		var failed bool
		n, failed, shouldRetry, err = hedgedChunkPass(ctx, ReachableFirst(urlStrings), buffer, hedging,
			func(attemptCtx context.Context, urlString string, dst []byte, progress *chunkProgress) (int, bool, error) {
				if strings.Contains(urlString, "%") {
					urlString = url.PathEscape(urlString)
				}
				m := 0
				retryable, readErr := readUrlAsStream(attemptCtx, AppendQueryParameter(urlString, "readDeleted", "true"), string(selectJwt()), cipherKey, isGzipped, isFullChunk, offset, len(dst), func(data []byte) {
					if m < len(dst) {
						m += copy(dst[m:], data)
					}
				}, progress)
				if readErr == nil && m < len(dst) {
					return m, true, io.ErrUnexpectedEOF
				}
				return m, retryable, readErr
			})
		if err == nil && failed && refreshUrls != nil {
			refreshUrls()
		}
		if err != nil && shouldRetry {
			// a fresh list is tried at once, but still takes a backoff step
			waitTime, waitOk := backoff.Next(err)
			// A chunk no location has is not an overload to wait out: a
			// time budget does not stretch its retries past the attempt count.
			if errors.Is(err, ErrNotFound) && backoff.PastAttemptCount() {
				waitOk = false
			}
			if fresh, ok := refreshedUrls(ctx, refreshUrls, urlStrings, fileId); ok {
				urlStrings, refreshUrls = fresh, nil
				continue
			}
			refreshUrls = nil
			if !waitOk {
				break
			}
			glog.V(0).InfofCtx(ctx, "retry reading in %v", waitTime)
			// Sleep with proper context cancellation and timer cleanup
			timer := time.NewTimer(waitTime)
			select {
			case <-ctx.Done():
				timer.Stop()
				return n, ctx.Err()
			case <-timer.C:
				// Continue with retry
			}
		} else {
			break
		}
	}

	return n, err

}

// retriedFetchChunkDataDirect reads chunk data directly into the buffer without
// intermediate buffering. This reduces memory copies and improves throughput
// for large chunk reads.
func retriedFetchChunkDataDirect(ctx context.Context, buffer []byte, urlStrings []string, selectJwt func() security.EncodedJwt, fileId string, refreshUrls RefreshUrlsFunc) (n int, err error) {
	var shouldRetry bool
	hedging := &readHedges{}

	for backoff := util.NewRetryBackoff(); backoff.Retrying(); {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		default:
		}

		var failed bool
		n, failed, shouldRetry, err = hedgedChunkPass(ctx, ReachableFirst(urlStrings), buffer, hedging,
			func(attemptCtx context.Context, urlString string, dst []byte, progress *chunkProgress) (int, bool, error) {
				return readUrlDirectToBuffer(attemptCtx, AppendQueryParameter(urlString, "readDeleted", "true"), string(selectJwt()), dst, progress)
			})
		if err == nil {
			if failed && refreshUrls != nil {
				refreshUrls()
			}
			return n, nil
		}

		if err != nil && shouldRetry {
			// a fresh list is tried at once, but still takes a backoff step
			waitTime, waitOk := backoff.Next(err)
			// A chunk no location has is not an overload to wait out: a
			// time budget does not stretch its retries past the attempt count.
			if errors.Is(err, ErrNotFound) && backoff.PastAttemptCount() {
				waitOk = false
			}
			if fresh, ok := refreshedUrls(ctx, refreshUrls, urlStrings, fileId); ok {
				urlStrings, refreshUrls = fresh, nil
				continue
			}
			refreshUrls = nil
			if !waitOk {
				break
			}
			glog.V(0).InfofCtx(ctx, "retry reading in %v", waitTime)
			timer := time.NewTimer(waitTime)
			select {
			case <-ctx.Done():
				timer.Stop()
				return 0, ctx.Err()
			case <-timer.C:
			}
		} else {
			break
		}
	}

	return n, err
}

// readUrlDirectToBuffer reads HTTP response directly into the provided buffer,
// avoiding intermediate buffer allocations and copies.
func readUrlDirectToBuffer(ctx context.Context, fileUrl, jwt string, buffer []byte, progress *chunkProgress) (n int, retryable bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fileUrl, nil)
	if err != nil {
		return 0, false, err
	}
	maybeAddAuth(req, jwt)
	request_id.InjectToRequest(ctx, req)

	r, err := DoRecordingReachability(req)
	if err != nil {
		return 0, true, err
	}
	defer CloseResponse(r)
	progress.answer()

	if r.StatusCode >= 400 {
		if r.StatusCode == http.StatusNotFound {
			return 0, true, fmt.Errorf("%s: %s: %w", fileUrl, r.Status, ErrNotFound)
		}
		if r.StatusCode == http.StatusTooManyRequests {
			return 0, tooManyRequestsRetryable(), tooManyRequestsError(fileUrl, r)
		}
		retryable = r.StatusCode >= 499
		return 0, retryable, statusErrorOf(fileUrl, r)
	}

	readRange := func() (n int, retryable bool, err error) {
		r.Body.Close()
		retryable, err = readTruncatedChunk(ctx, fileUrl, jwt, 0, len(buffer), func(data []byte) {
			n += copy(buffer[n:], data)
		}, progress)
		if err == nil && n < len(buffer) {
			return n, true, io.ErrUnexpectedEOF
		}
		return n, retryable, err
	}
	if r.ContentLength > int64(len(buffer)) {
		return readRange()
	}

	// Read directly into the buffer without intermediate copying
	// This is significantly faster for large chunks (16MB+)
	var totalRead int
	for totalRead < len(buffer) {
		select {
		case <-ctx.Done():
			return totalRead, false, ctx.Err()
		default:
		}

		m, readErr := r.Body.Read(buffer[totalRead:])
		totalRead += m
		if m > 0 {
			progress.arrived()
		}
		if readErr != nil {
			if readErr == io.EOF {
				// Return io.ErrUnexpectedEOF if we haven't filled the buffer
				// This prevents silent data corruption from truncated responses
				if totalRead < len(buffer) {
					return totalRead, true, io.ErrUnexpectedEOF
				}
				return totalRead, false, nil
			}
			return totalRead, true, readErr
		}
	}

	if r.ContentLength < 0 {
		// Only the end of the body tells whether the needle goes on.
		var endErr error
		if !readUnwantedBody(r, func() { _, endErr = io.ReadFull(r.Body, make([]byte, 1)) }) {
			return totalRead, true, fmt.Errorf("%s: response did not end within %v", fileUrl, unwantedBodyTimeout)
		}
		if endErr == nil {
			return readRange()
		}
		if endErr != io.EOF {
			return totalRead, true, endErr
		}
	}

	return totalRead, false, nil
}
