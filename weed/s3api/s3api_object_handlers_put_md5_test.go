package s3api

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// putToFiler skips the chunked upload's own content digest. The ETag is still
// the MD5 of the whole plaintext body, whatever the chunking and with SSE-S3,
// and Content-Md5 and the checksum headers are still checked against the body.
func TestPutToFilerETagAndContentMd5(t *testing.T) {
	if util.DigestIsSha256() {
		t.Skip("the ETag is not an MD5 under digest sha256")
	}
	setSSES3SuperKeyForTest(t, bytes.Repeat([]byte{7}, 32))

	// Three chunks at the 1 MB chunk size set below.
	body := make([]byte, 2*1024*1024+4321)
	rand.New(rand.NewSource(1)).Read(body)
	bodyMd5 := md5.Sum(body)
	otherMd5 := md5.Sum(body[1:])
	bodySha256 := sha256.Sum256(body)
	otherSha256 := sha256.Sum256(body[1:])
	b64 := base64.StdEncoding.EncodeToString

	for _, c := range []struct {
		name       string
		headers    map[string]string
		part       bool
		bucketSSE  bool
		want       s3err.ErrorCode
		wantSHA256 bool
	}{
		{name: "no Content-Md5", want: s3err.ErrNone},
		{name: "matching Content-Md5", headers: map[string]string{"Content-Md5": b64(bodyMd5[:])}, want: s3err.ErrNone},
		{name: "mismatched Content-Md5", headers: map[string]string{"Content-Md5": b64(otherMd5[:])}, want: s3err.ErrBadDigest},
		{name: "malformed Content-Md5", headers: map[string]string{"Content-Md5": "not base64"}, want: s3err.ErrInvalidDigest},
		{name: "matching checksum", headers: map[string]string{s3_constants.AmzChecksumSHA256: b64(bodySha256[:])}, want: s3err.ErrNone, wantSHA256: true},
		{name: "mismatched checksum", headers: map[string]string{s3_constants.AmzChecksumSHA256: b64(otherSha256[:])}, want: s3err.ErrBadDigest},
		{name: "multipart part", headers: map[string]string{"Content-Md5": b64(bodyMd5[:])}, part: true, want: s3err.ErrNone},
		{name: "multipart part mismatched Content-Md5", headers: map[string]string{"Content-Md5": b64(otherMd5[:])}, part: true, want: s3err.ErrBadDigest},
		{name: "SSE-S3", headers: map[string]string{"Content-Md5": b64(bodyMd5[:])}, bucketSSE: true, want: s3err.ErrNone},
		{name: "SSE-S3 mismatched Content-Md5", headers: map[string]string{"Content-Md5": b64(otherMd5[:])}, bucketSSE: true, want: s3err.ErrBadDigest},
	} {
		t.Run(c.name, func(t *testing.T) {
			volume := startFakeVolumeServer(t)
			filerImpl := &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{}, apply: true}
			s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))
			s3a.option.MaxMB = 1
			if c.bucketSSE {
				s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Encryption: &s3_pb.EncryptionConfiguration{SseAlgorithm: "AES256"}})
			}

			r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
			filePath, object := "/buckets/b/o", "o"
			if c.part {
				r = withMultipartPart(httptest.NewRequest(http.MethodPut, "/b/o?partNumber=1&uploadId=up1", nil), s3a.uploadFiler("b", "o"))
				filePath, object = "/buckets/b/.uploads/up1/0001_x.part", ""
			}
			for k, v := range c.headers {
				r.Header.Set(k, v)
			}
			opt := s3a.newPutChunkedUploadOption(withPutChunkTimeout(r), "b", object, "", nil)
			if !opt.SkipMd5Hash {
				t.Fatal("putToFiler's chunked upload still computes its own content digest")
			}
			// After the client's last byte the gateway can wait for two chunks
			// in a row; both must fit in the minute S3 clients wait for headers.
			if opt.ChunkTimeout <= 0 || 2*opt.ChunkTimeout >= time.Minute {
				t.Fatalf("chunk timeout %v: two chunks must end within a minute", opt.ChunkTimeout)
			}

			etag, code, sseMeta := s3a.putToFiler(r, filePath, bytes.NewReader(body), "b", object, 1, 0, nil, false, "")
			if code != c.want {
				t.Fatalf("putToFiler returned %v, want %v", code, c.want)
			}
			filerImpl.mu.Lock()
			entry := filerImpl.entries[filePath]
			filerImpl.mu.Unlock()

			if c.want != s3err.ErrNone {
				if etag != "" || entry != nil {
					t.Errorf("a rejected body left etag %q, entry %v", etag, entry != nil)
				}
				s3a.orphanCleanups.Wait(time.Minute)
				if deleted := volume.deleted(); len(deleted) != 3 {
					t.Errorf("a rejected body left chunks behind: %d of 3 deleted", len(deleted))
				}
				return
			}

			if want := hex.EncodeToString(bodyMd5[:]); etag != want {
				t.Errorf("ETag %s, want the body's MD5 %s", etag, want)
			}
			if entry == nil {
				t.Fatal("no entry was created")
			}
			if !bytes.Equal(entry.Attributes.Md5, bodyMd5[:]) || string(entry.Extended[s3_constants.ExtETagKey]) != etag {
				t.Errorf("entry Md5 %x and stored ETag %s, want %x", entry.Attributes.Md5, entry.Extended[s3_constants.ExtETagKey], bodyMd5)
			}
			if entry.Attributes.FileSize != uint64(len(body)) || len(entry.Chunks) != 3 {
				t.Errorf("entry has size %d in %d chunks, want %d in 3", entry.Attributes.FileSize, len(entry.Chunks), len(body))
			}
			if c.wantSHA256 {
				if got := string(entry.Extended[s3_constants.ExtChecksumValue]); got != b64(bodySha256[:]) {
					t.Errorf("stored checksum %s, want %s", got, b64(bodySha256[:]))
				}
			}
			if c.bucketSSE != (sseMeta.SSEType == s3_constants.SSETypeS3) {
				t.Errorf("SSE type %q, bucket encryption %v", sseMeta.SSEType, c.bucketSSE)
			}
			s3a.orphanCleanups.Wait(time.Minute)
			if deleted := volume.deleted(); len(deleted) != 0 {
				t.Errorf("chunks of a stored object were deleted: %v", deleted)
			}
		})
	}
}
