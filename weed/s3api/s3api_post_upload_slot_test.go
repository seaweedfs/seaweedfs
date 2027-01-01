package s3api

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// slotWatcher is a form that notes how many upload slots are taken whenever a
// piece of it is read: the fields first, then the file.
type slotWatcher struct {
	s3a    *S3ApiServer
	pieces [][]byte
	slots  []int64
}

func (b *slotWatcher) Read(p []byte) (int, error) {
	if len(b.pieces) == 0 {
		return 0, io.EOF
	}
	b.slots = append(b.slots, b.s3a.inFlightUploads.Load())
	n := copy(p, b.pieces[0])
	if b.pieces[0] = b.pieces[0][n:]; len(b.pieces[0]) == 0 {
		b.pieces = b.pieces[1:]
	}
	return n, nil
}

func (b *slotWatcher) Close() error { return nil }

func TestPostUploadTakesItsSlotForTheFile(t *testing.T) {
	const key = "allowed/report.txt"
	file := []byte("payload")
	for _, tc := range []struct {
		name      string
		secretKey string
		wantCode  int
		wantSlots int64
	}{
		{"signed", postAclSecretKey, http.StatusNoContent, 1},
		{"not signed by the key", "another-secret", http.StatusForbidden, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, _ := newPostAclWriterServer(t)
			s3a.option.ConcurrentUploadLimit, s3a.option.ConcurrentFileUploadLimit = 64<<20, 4
			s3a.inFlightDataLimitCond = sync.NewCond(new(sync.Mutex))
			s3a.cb = &CircuitBreaker{counters: map[string]*int64{}, limitations: map[string]int64{}, s3a: s3a}

			req := signedPostRequest(t, key, postAclAccessKey, tc.secretKey, file, nil)
			form, err := io.ReadAll(req.Body)
			require.NoError(t, err)
			at := bytes.LastIndex(form, file)
			body := &slotWatcher{s3a: s3a, pieces: [][]byte{form[:at], form[at:]}}
			req.Body = body
			rec := httptest.NewRecorder()
			s3a.PostPolicyBucketHandler(rec, req)

			assert.Equal(t, tc.wantCode, rec.Code, "body: %s", rec.Body.String())
			require.GreaterOrEqual(t, len(body.slots), 2)
			assert.Zero(t, body.slots[0], "slots while the fields are read")
			assert.Equal(t, tc.wantSlots, body.slots[len(body.slots)-1], "slots while the file is read")
			assert.Zero(t, s3a.inFlightUploads.Load())
			assert.Zero(t, s3a.inFlightDataSize.Load())
		})
	}
}

// A form holds its file, or the head of it, besides the chunk buffers.
func TestLimitUploadSlotChargesForm(t *testing.T) {
	const chunk, kept = 4 << 20, 5 << 20
	for _, tc := range []struct {
		name                     string
		limit, declared, charged int64
	}{
		{"small", 1 << 30, 1000, 2000},
		{"large", 1 << 30, 1 << 30, kept + util.MaxChunkBuffers*chunk},
		{"unknown length", 1 << 30, -1, kept + chunk},
		{"capped", 16 << 20, 1 << 30, 8 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cb := newUploadLimitedCircuitBreaker(&S3ApiServerOption{ConcurrentUploadLimit: tc.limit, MaxMB: 4})
			req := httptest.NewRequest(http.MethodPost, "/bucket", nil)
			req.Header.Set("Content-Type", "multipart/form-data; boundary=x")
			req.ContentLength = tc.declared
			var charged int64
			h, _ := cb.Limit(func(http.ResponseWriter, *http.Request) {
				charged = cb.s3a.inFlightDataSize.Load()
			}, s3_constants.ACTION_WRITE)
			h(httptest.NewRecorder(), req)
			assert.Equal(t, tc.charged, charged)
		})
	}
}

// The file is the last field of a form, as in S3.
func TestReadPostPolicyFormStopsAtTheFile(t *testing.T) {
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	require.NoError(t, writer.WriteField("key", "a.txt"))
	part, err := writer.CreateFormFile("file", "a.txt")
	require.NoError(t, err)
	// More than the fields may have.
	content := strings.Repeat("x", int(maxPostFieldsSize)+1)
	_, err = io.WriteString(part, content)
	require.NoError(t, err)
	require.NoError(t, writer.WriteField("acl", "public-read"))
	require.NoError(t, writer.Close())

	req := httptest.NewRequest(http.MethodPost, "/b", &buf)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	filePart, formValues, err := readPostPolicyForm(req)
	require.NoError(t, err)
	require.NotNil(t, filePart)
	assert.Equal(t, http.Header{"Key": {"a.txt"}}, formValues)
	got, err := io.ReadAll(filePart)
	require.NoError(t, err)
	assert.Equal(t, content, string(got))
}

func TestPostPolicyBucketHandlerChecksTheLengthRange(t *testing.T) {
	post := func(t *testing.T, size, minSize, maxSize int) int {
		s3a, _ := newPostAclWriterServer(t)
		s3a.iam = &IdentityAccessManagement{}
		var buf bytes.Buffer
		writer := multipart.NewWriter(&buf)
		require.NoError(t, writer.WriteField("key", "a.txt"))
		require.NoError(t, writer.WriteField("policy", lengthRangePolicy(minSize, maxSize)))
		part, err := writer.CreateFormFile("file", "a.txt")
		require.NoError(t, err)
		_, err = part.Write(make([]byte, size))
		require.NoError(t, err)
		require.NoError(t, writer.Close())
		req := newPostFormRequest(&buf, writer.FormDataContentType())
		rec := httptest.NewRecorder()
		s3a.PostPolicyBucketHandler(rec, req)
		return rec.Code
	}
	assert.Equal(t, http.StatusNoContent, post(t, 10, 1, 10))
	assert.Equal(t, http.StatusBadRequest, post(t, 11, 1, 10))
	assert.Equal(t, http.StatusBadRequest, post(t, 0, 1, 10))
	assert.Equal(t, http.StatusNoContent, post(t, 0, 0, 0))
	// The file goes through a temp file.
	assert.Equal(t, http.StatusNoContent, post(t, int(postFileMemory)+1, 1, 1<<30))
}

// A file over the limit of the policy is refused without the rest of it.
func TestPostPolicyBucketHandlerStopsAtTheLimit(t *testing.T) {
	s3a, _ := newPostAclWriterServer(t)
	s3a.iam = &IdentityAccessManagement{}
	var form bytes.Buffer
	writer := multipart.NewWriter(&form)
	require.NoError(t, writer.WriteField("key", "a.txt"))
	require.NoError(t, writer.WriteField("policy", lengthRangePolicy(0, 10)))
	_, err := writer.CreateFormFile("file", "a.txt")
	require.NoError(t, err)
	const size = 1 << 20
	rest := &io.LimitedReader{R: strings.NewReader(strings.Repeat("x", size)), N: size}

	rec := httptest.NewRecorder()
	s3a.PostPolicyBucketHandler(rec, newPostFormRequest(io.MultiReader(&form, rest), writer.FormDataContentType()))
	assert.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Contains(t, rec.Body.String(), "EntityTooLarge")
	assert.Equal(t, "close", rec.Header().Get("Connection"))
	assert.Greater(t, rest.N, int64(size/2))
}

func lengthRangePolicy(minSize, maxSize int) string {
	return base64.StdEncoding.EncodeToString(fmt.Appendf(nil,
		`{"expiration":"2099-01-01T00:00:00.000Z","conditions":[["eq","$bucket",%q],["eq","$key","a.txt"],["content-length-range",%d,%d]]}`, postAuthzBucket, minSize, maxSize))
}

func newPostFormRequest(body io.Reader, contentType string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/"+postAuthzBucket, body)
	req.Header.Set("Content-Type", contentType)
	return mux.SetURLVars(req, map[string]string{"bucket": postAuthzBucket})
}
