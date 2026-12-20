package s3api

import (
	"bytes"
	"crypto/md5"
	"crypto/subtle"
	"encoding/xml"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/require"
)

// sseS3MultipartTest drives SSE-S3 multipart uploads through the real
// handlers against a fake filer and a fake volume server, so a test can read
// back the exact bytes each part left on the volume.
type sseS3MultipartTest struct {
	t      *testing.T
	s3a    *S3ApiServer
	filer  *ambiguousPutFiler
	volume *fakeVolumeServer
	// settled holds the fids whose upload bodies settleUploads has unwrapped.
	settled map[string]bool
}

func newSSES3MultipartTest(t *testing.T) *sseS3MultipartTest {
	t.Helper()
	util_http.InitGlobalHttpClient()
	initSSES3KeyManagerForTest(t)
	volume := startFakeVolumeServer(t)
	filer := &ambiguousPutFiler{volume: volume, apply: true, entries: map[string]*filer_pb.Entry{}}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b"})
	return &sseS3MultipartTest{t: t, s3a: s3a, filer: filer, volume: volume}
}

func (m *sseS3MultipartTest) initiate(key string) string {
	m.t.Helper()
	r := httptest.NewRequest(http.MethodPost, "/b/"+key+"?uploads", nil)
	r.Header.Set(s3_constants.AmzServerSideEncryption, s3_constants.SSEAlgorithmAES256)
	out, code := m.s3a.createMultipartUpload(r, &s3.CreateMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String(key)})
	require.Equal(m.t, s3err.ErrNone, code)
	return *out.UploadId
}

// uploadPart sends one UploadPart attempt and returns its ETag and the raw
// bytes the attempt stored on the volume server.
func (m *sseS3MultipartTest) uploadPart(key, uploadID string, partNumber int, body []byte) (string, []byte) {
	m.t.Helper()
	r := httptest.NewRequest(http.MethodPut, fmt.Sprintf("/b/%s?partNumber=%d&uploadId=%s", key, partNumber, uploadID), bytes.NewReader(body))
	r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": key})
	w := httptest.NewRecorder()
	m.s3a.PutObjectPartHandler(w, r)
	require.Equal(m.t, http.StatusOK, w.Code, w.Body.String())
	require.Len(m.t, w.Header()["ETag"], 1)
	added := m.settleUploads()
	require.Len(m.t, added, 1, "a small part must be stored as one chunk")
	return w.Header()["ETag"][0], added[0]
}

// copyPart sends one UploadPartCopy and returns the copied part's ETag.
func (m *sseS3MultipartTest) copyPart(key, uploadID string, partNumber int, source, sourceRange string) string {
	m.t.Helper()
	r := httptest.NewRequest(http.MethodPut, fmt.Sprintf("/b/%s?partNumber=%d&uploadId=%s", key, partNumber, uploadID), nil)
	r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": key})
	r.Header.Set("X-Amz-Copy-Source", "/b/"+source)
	if sourceRange != "" {
		r.Header.Set("X-Amz-Copy-Source-Range", sourceRange)
	}
	w := httptest.NewRecorder()
	m.s3a.CopyObjectPartHandler(w, r)
	require.Equal(m.t, http.StatusOK, w.Code, w.Body.String())
	m.settleUploads()
	var result CopyPartResult
	require.NoError(m.t, xml.Unmarshal(w.Body.Bytes(), &result), w.Body.String())
	return result.ETag
}

// copyObject sends a CopyObject that keeps SSE-S3 on the destination.
func (m *sseS3MultipartTest) copyObject(source, key string) {
	m.t.Helper()
	r := httptest.NewRequest(http.MethodPut, "/b/"+key, nil)
	r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": key})
	r.Header.Set("X-Amz-Copy-Source", "/b/"+source)
	r.Header.Set(s3_constants.AmzServerSideEncryption, s3_constants.SSEAlgorithmAES256)
	w := httptest.NewRecorder()
	m.s3a.CopyObjectHandler(w, r)
	require.Equal(m.t, http.StatusOK, w.Code, w.Body.String())
	m.settleUploads()
}

// settleUploads turns the multipart/form-data bodies the fake volume server
// kept for new uploads into the needle data a real volume server stores,
// under the canonical fid that reads ask for. Returns the new needles.
func (m *sseS3MultipartTest) settleUploads() [][]byte {
	m.t.Helper()
	m.volume.mu.Lock()
	defer m.volume.mu.Unlock()
	if m.settled == nil {
		m.settled = map[string]bool{}
	}
	var added [][]byte
	for raw, body := range m.volume.stored {
		if m.settled[raw] {
			continue
		}
		data := volumeNeedleData(m.t, body)
		fid, err := needle.ParseFileIdFromString(raw)
		require.NoError(m.t, err)
		m.volume.stored[raw] = data
		m.volume.stored[fid.String()] = data
		m.settled[raw], m.settled[fid.String()] = true, true
		added = append(added, data)
	}
	return added
}

// volumeNeedleData extracts the file from a volume upload body.
func volumeNeedleData(t *testing.T, body []byte) []byte {
	t.Helper()
	firstLine, _, ok := bytes.Cut(body, []byte("\r\n"))
	require.True(t, ok && bytes.HasPrefix(firstLine, []byte("--")), "upload body is not multipart/form-data")
	part, err := multipart.NewReader(bytes.NewReader(body), string(firstLine[2:])).NextPart()
	require.NoError(t, err)
	data, err := io.ReadAll(part)
	require.NoError(t, err)
	return data
}

// legacyPart stores a part the way versions before the fix wrote it: the
// upload's DEK at counter baseIV, with per-chunk metadata carrying baseIV.
func (m *sseS3MultipartTest) legacyPart(uploadID string, partNumber int, plaintext []byte) string {
	m.t.Helper()
	info, err := extractMultipartSSES3Info(m.entry("/buckets/b/.uploads/" + uploadID))
	require.NoError(m.t, err)
	enc, iv, err := CreateSSES3EncryptedReaderWithBaseIV(bytes.NewReader(plaintext), info.key, info.baseIV, 0)
	require.NoError(m.t, err)
	require.Equal(m.t, info.baseIV, iv)
	ciphertext, err := io.ReadAll(enc)
	require.NoError(m.t, err)
	meta, err := SerializeSSES3Metadata(&SSES3Key{Key: info.key.Key, KeyID: info.key.KeyID, Algorithm: info.key.Algorithm, IV: iv})
	require.NoError(m.t, err)

	fid := needle.NewFileId(3, uint64(0xf00+partNumber), 0xff).String()
	m.settleUploads()
	m.volume.mu.Lock()
	m.volume.stored[fid] = ciphertext
	m.settled[fid] = true
	m.volume.mu.Unlock()
	sum := md5.Sum(plaintext)
	etag := fmt.Sprintf("%x", sum)
	partPath := m.s3a.genPartUploadPath("b", uploadID, partNumber)
	m.filer.mu.Lock()
	defer m.filer.mu.Unlock()
	m.filer.entries[partPath] = &filer_pb.Entry{
		Name:       partPath[strings.LastIndex(partPath, "/")+1:],
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(plaintext)), Mtime: time.Now().Unix(), Md5: sum[:]},
		Chunks: []*filer_pb.FileChunk{{
			FileId: fid, Size: uint64(len(plaintext)), ModifiedTsNs: time.Now().UnixNano(),
			ETag: etag, SseType: filer_pb.SSEType_SSE_S3, SseMetadata: meta,
		}},
		Extended: map[string][]byte{
			s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmAES256),
			s3_constants.SeaweedFSSSES3Key:       meta,
		},
	}
	return `"` + etag + `"`
}

// multipartObject completes a two-part SSE-S3 object whose parts are
// written by this version (new) or by an older one (legacy), and returns its
// plaintext.
func (m *sseS3MultipartTest) multipartObject(key string, legacy1, legacy2 bool) []byte {
	m.t.Helper()
	uploadID := m.initiate(key)
	pt1 := makeRandomPlaintext(m.t, 5*1024*1024)
	pt2 := makeRandomPlaintext(m.t, 4096+7)
	part := func(n int, legacy bool, pt []byte) string {
		if legacy {
			return m.legacyPart(uploadID, n, pt)
		}
		etag, _ := m.uploadPart(key, uploadID, n, pt)
		return etag
	}
	etag1, etag2 := part(1, legacy1, pt1), part(2, legacy2, pt2)
	m.complete(key, uploadID, CompletedPart{ETag: etag1, PartNumber: 1}, CompletedPart{ETag: etag2, PartNumber: 2})
	return append(pt1, pt2...)
}

// requireReadsBack checks a full GET and a Range GET across boundary.
func (m *sseS3MultipartTest) requireReadsBack(key string, want []byte, boundary int) {
	m.t.Helper()
	w := m.get(key, "")
	require.Equal(m.t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(m.t, s3_constants.SSEAlgorithmAES256, w.Header().Get(s3_constants.AmzServerSideEncryption))
	require.True(m.t, bytes.Equal(want, w.Body.Bytes()), "%s: full GET differs at byte %d", key, firstMismatch(want, w.Body.Bytes()))

	start, end := max(boundary-10, 0), min(boundary+20, len(want)-1)
	w = m.get(key, fmt.Sprintf("bytes=%d-%d", start, end))
	require.Equal(m.t, http.StatusPartialContent, w.Code, w.Body.String())
	require.True(m.t, bytes.Equal(want[start:end+1], w.Body.Bytes()), "%s: range GET across byte %d differs", key, boundary)
}

func (m *sseS3MultipartTest) complete(key, uploadID string, parts ...CompletedPart) {
	m.t.Helper()
	r := httptest.NewRequest(http.MethodPost, "/b/"+key+"?uploadId="+uploadID, nil)
	_, code := m.s3a.completeMultipartUpload(r, &s3.CompleteMultipartUploadInput{
		Bucket: aws.String("b"), Key: aws.String(key), UploadId: aws.String(uploadID),
	}, &CompleteMultipartUpload{Parts: parts})
	require.Equal(m.t, s3err.ErrNone, code)
}

// get reads the object through GetObjectHandler, with an optional Range.
func (m *sseS3MultipartTest) get(key, rangeHeader string) *httptest.ResponseRecorder {
	m.t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/b/"+key, nil)
	r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": key})
	if rangeHeader != "" {
		r.Header.Set("Range", rangeHeader)
	}
	w := httptest.NewRecorder()
	m.s3a.GetObjectHandler(w, r)
	return w
}

func (m *sseS3MultipartTest) entry(path string) *filer_pb.Entry {
	m.t.Helper()
	m.filer.mu.Lock()
	defer m.filer.mu.Unlock()
	entry := m.filer.entries[path]
	require.NotNil(m.t, entry, "no entry at %s", path)
	return entry
}

func xorPrefix(a, b []byte, n int) []byte {
	out := make([]byte, n)
	subtle.XORBytes(out, a[:n], b[:n])
	return out
}

// requireDistinctKeystreams fails when two ciphertexts were produced with the
// same AES-CTR keystream: then ct1 XOR ct2 equals pt1 XOR pt2.
func requireDistinctKeystreams(t *testing.T, what string, ct1, pt1, ct2, pt2 []byte) {
	t.Helper()
	require.Len(t, ct1, len(pt1), "CTR keeps the length")
	require.Len(t, ct2, len(pt2), "CTR keeps the length")
	require.False(t, bytes.Equal(ct1[:16], pt1[:16]), "%s: part 1 is stored in plaintext", what)
	require.False(t, bytes.Equal(ct2[:16], pt2[:16]), "%s: part 2 is stored in plaintext", what)
	require.NotEqual(t, xorPrefix(pt1, pt2, 16), xorPrefix(ct1, ct2, 16),
		"%s: ct1 XOR ct2 == pt1 XOR pt2, both were encrypted with the same (DEK, IV) keystream", what)
}

// Issue denMaier/seaweedfs#92: every part of an SSE-S3 multipart upload, and
// every retry of a part, must be encrypted with its own keystream. Reusing
// the upload's (DEK, base IV) for each part lets anyone who can read the
// volume recover pt1 XOR pt2 from the stored ciphertexts.
func TestSSES3MultipartPartsUseDistinctKeystreams(t *testing.T) {
	m := newSSES3MultipartTest(t)
	uploadID := m.initiate("obj")

	pt1 := makeRandomPlaintext(t, 5*1024*1024)
	pt2 := makeRandomPlaintext(t, 4096)
	_, ct1 := m.uploadPart("obj", uploadID, 1, pt1)
	_, ct2 := m.uploadPart("obj", uploadID, 2, pt2)
	requireDistinctKeystreams(t, "parts 1 and 2", ct1, pt1, ct2, pt2)

	retry := makeRandomPlaintext(t, len(pt1))
	_, ctRetry := m.uploadPart("obj", uploadID, 1, retry)
	requireDistinctKeystreams(t, "part 1 and its retry", ct1, pt1, ctRetry, retry)
}

// The parts share the upload's DEK and each chunk records its own IV, so a
// completed object reads back whole and by range across the part boundary,
// and the object-level key describes its first chunk.
func TestSSES3MultipartReadsBackAfterCompletion(t *testing.T) {
	m := newSSES3MultipartTest(t)
	uploadID := m.initiate("obj")

	pt1 := makeRandomPlaintext(t, 5*1024*1024)
	pt2 := makeRandomPlaintext(t, 4096+7)
	m.uploadPart("obj", uploadID, 1, makeRandomPlaintext(t, len(pt1)))
	etag1, _ := m.uploadPart("obj", uploadID, 1, pt1) // the retry is completed
	etag2, _ := m.uploadPart("obj", uploadID, 2, pt2)
	m.complete("obj", uploadID, CompletedPart{ETag: etag1, PartNumber: 1}, CompletedPart{ETag: etag2, PartNumber: 2})
	m.requireReadsBack("obj", append(pt1, pt2...), len(pt1))

	entry := m.entry("/buckets/b/obj")
	chunks := append([]*filer_pb.FileChunk(nil), entry.GetChunks()...)
	sort.Slice(chunks, func(i, j int) bool { return chunks[i].Offset < chunks[j].Offset })
	require.Len(t, chunks, 2)
	keyManager := GetSSES3KeyManager()
	objectKey, err := DeserializeSSES3Metadata(entry.Extended[s3_constants.SeaweedFSSSES3Key], keyManager)
	require.NoError(t, err)
	var ivs [][]byte
	for _, c := range chunks {
		chunkKey, err := DeserializeSSES3Metadata(c.GetSseMetadata(), keyManager)
		require.NoError(t, err)
		require.Equal(t, objectKey.Key, chunkKey.Key, "all parts share the upload's DEK")
		ivs = append(ivs, chunkKey.IV)
	}
	require.NotEqual(t, ivs[0], ivs[1], "parts must not share an IV")
	require.Equal(t, ivs[0], objectKey.IV, "the object-level IV is the first chunk's IV")
}

// A one-chunk object is read with the object-level IV, which completion
// copies from the part attempt it keeps. With a fresh IV per attempt, two
// attempts of the same content differ in IV, so that must be the attempt
// whose chunks the object uses.
func TestSSES3MultipartSinglePartRetryReadsBack(t *testing.T) {
	m := newSSES3MultipartTest(t)
	uploadID := m.initiate("obj")
	pt := makeRandomPlaintext(t, 4096+3)
	m.uploadPart("obj", uploadID, 1, pt)
	etag, _ := m.uploadPart("obj", uploadID, 1, pt)
	m.complete("obj", uploadID, CompletedPart{ETag: etag, PartNumber: 1})
	m.requireReadsBack("obj", pt, len(pt)/2)
}

// Objects written before the fix (all parts at the upload's base IV), after
// it, and uploads that span the upgrade read back, and copy through
// CopyObject and UploadPartCopy into objects that read back.
func TestSSES3MultipartLayoutsReadAndCopy(t *testing.T) {
	for _, layout := range []struct {
		name             string
		legacy1, legacy2 bool
	}{
		{"new", false, false},
		{"legacy", true, true},
		{"legacy part 1, new part 2", true, false},
	} {
		t.Run(layout.name, func(t *testing.T) {
			m := newSSES3MultipartTest(t)
			want := m.multipartObject("src", layout.legacy1, layout.legacy2)
			boundary := 5 * 1024 * 1024
			m.requireReadsBack("src", want, boundary)

			m.copyObject("src", "copy")
			m.requireReadsBack("copy", want, boundary)

			uploadID := m.initiate("partcopy")
			etag1 := m.copyPart("partcopy", uploadID, 1, "src", "")
			lo, hi := boundary-100, boundary+200
			etag2 := m.copyPart("partcopy", uploadID, 2, "src", fmt.Sprintf("bytes=%d-%d", lo, hi))
			m.complete("partcopy", uploadID, CompletedPart{ETag: etag1, PartNumber: 1}, CompletedPart{ETag: etag2, PartNumber: 2})
			m.requireReadsBack("partcopy", append(append([]byte(nil), want...), want[lo:hi+1]...), len(want))
		})
	}
}

// dropKeyAtEOF takes the SSE-S3 master key away once the body has been read,
// so encryption succeeds and recording the chunk's IV does not.
type dropKeyAtEOF struct {
	io.Reader
	keyManager *SSES3KeyManager
}

func (d *dropKeyAtEOF) Read(p []byte) (int, error) {
	n, err := d.Reader.Read(p)
	if err == io.EOF {
		d.keyManager.mu.Lock()
		d.keyManager.superKey = nil
		d.keyManager.mu.Unlock()
	}
	return n, err
}

// A part whose IV cannot be recorded must fail. Stored without it, completion
// would take the part for a legacy one at the upload's base IV, and the object
// would read back as garbage.
func TestSSES3MultipartPartFailsWithoutChunkMetadata(t *testing.T) {
	m := newSSES3MultipartTest(t)
	uploadID := m.initiate("obj")

	body := &dropKeyAtEOF{Reader: bytes.NewReader(makeRandomPlaintext(t, 4096)), keyManager: GetSSES3KeyManager()}
	r := httptest.NewRequest(http.MethodPut, "/b/obj?partNumber=1&uploadId="+uploadID, body)
	r.ContentLength = 4096
	r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "obj"})
	w := httptest.NewRecorder()
	m.s3a.PutObjectPartHandler(w, r)
	require.Equal(t, http.StatusInternalServerError, w.Code, w.Body.String())

	m.volume.mu.Lock()
	uploads, deleted := m.volume.uploads, len(m.volume.deletedFids)
	m.volume.mu.Unlock()
	require.Equal(t, 1, uploads, "the body must have reached the volume server")
	require.Equal(t, 1, deleted, "the stored chunk must be cleaned up")

	m.filer.mu.Lock()
	defer m.filer.mu.Unlock()
	for path := range m.filer.entries {
		require.False(t, strings.HasSuffix(path, ".part"), "a failed part was stored at %s", path)
	}
}
