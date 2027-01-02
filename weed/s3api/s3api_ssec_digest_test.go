package s3api

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const ssecDigestBody = "a body that is short enough to try others against its digest"

// withKey sends a request with the SSE-C key, or with none if key is nil.
func withKey(handler http.HandlerFunc, r *http.Request, key *TestKeyPair, headers map[string]string) *httptest.ResponseRecorder {
	if key != nil {
		SetupTestSSECHeaders(r, key)
	}
	for name, value := range headers {
		r.Header.Set(name, value)
	}
	w := httptest.NewRecorder()
	handler(w, r)
	return w
}

func answerText(w *httptest.ResponseRecorder) string {
	var text strings.Builder
	w.Header().Write(&text)
	return text.String() + w.Body.String()
}

// The checksum of an SSE-C object is one of its plaintext: an answer about the
// object has it only for who sends the key, and the ETag, which listings show to
// everyone, is not about the plaintext.
func TestSSECObjectDigestsNeedTheKey(t *testing.T) {
	key, otherKey := GenerateTestSSECKey(1), GenerateTestSSECKey(2)
	bodyMd5 := util.Md5([]byte(ssecDigestBody))
	for _, versioning := range []string{"", s3_constants.VersioningEnabled} {
		for _, object := range []string{"o", "marker/"} {
			t.Run(object+" "+versioning, func(t *testing.T) {
				s3a, _, _ := routedNotificationServer(t, versioning)
				put := withKey(s3a.PutObjectHandler, objectRequest(http.MethodPut, object, "", ssecDigestBody), key,
					map[string]string{"Content-Md5": base64.StdEncoding.EncodeToString(bodyMd5)})
				require.Equal(t, http.StatusOK, put.Code, put.Body.String())
				checksum := put.Header().Get(s3_constants.AmzChecksumCRC64NVME)
				require.NotEmpty(t, checksum)
				etag := put.Header()["ETag"][0]
				require.NotContains(t, etag, hex.EncodeToString(bodyMd5))

				wrong := withKey(s3a.PutObjectHandler, objectRequest(http.MethodPut, object, "", ssecDigestBody+"."), key,
					map[string]string{"Content-Md5": base64.StdEncoding.EncodeToString(bodyMd5)})
				require.Equal(t, http.StatusBadRequest, wrong.Code, "Content-MD5 is about the plaintext")

				for _, read := range []struct {
					name          string
					handler       http.HandlerFunc
					method, query string
					headers       map[string]string
					want          int
				}{
					{"HeadObject", s3a.HeadObjectHandler, http.MethodHead, "", map[string]string{s3_constants.AmzChecksumMode: "ENABLED"}, http.StatusOK},
					{"GetObjectAttributes", s3a.GetObjectAttributesHandler, http.MethodGet, "attributes", map[string]string{s3_constants.AmzObjectAttributes: "ETag,Checksum"}, http.StatusOK},
					{"GetObjectAttributes, not modified", s3a.GetObjectAttributesHandler, http.MethodGet, "attributes", map[string]string{s3_constants.AmzObjectAttributes: "ETag", s3_constants.IfNoneMatch: "*"}, http.StatusNotModified},
					{"HeadObject, not modified", s3a.HeadObjectHandler, http.MethodHead, "", map[string]string{s3_constants.IfNoneMatch: "*"}, http.StatusNotModified},
					{"GetObject, precondition failed", s3a.GetObjectHandler, http.MethodGet, "", map[string]string{s3_constants.IfMatch: `"0"`}, http.StatusPreconditionFailed},
				} {
					if object == "marker/" && read.want != http.StatusOK {
						continue // a marker is answered without conditions
					}
					for sent, want := range map[*TestKeyPair]int{nil: http.StatusBadRequest, otherKey: http.StatusForbidden} {
						w := withKey(read.handler, objectRequest(read.method, object, read.query, ""), sent, read.headers)
						assert.Equal(t, want, w.Code, "%s: %s", read.name, w.Body.String())
						assert.NotContains(t, answerText(w), checksum, read.name)
						assert.NotContains(t, answerText(w), strings.Trim(etag, `"`), read.name)
					}
					w := withKey(read.handler, objectRequest(read.method, object, read.query, ""), key, read.headers)
					assert.Equal(t, read.want, w.Code, "%s: %s", read.name, w.Body.String())
					if read.want == http.StatusOK {
						assert.Contains(t, answerText(w), checksum, read.name)
					}
				}
			})
		}
	}
}

// ListParts and CompleteMultipartUpload succeed without the key, as before, but
// leave out the checksum.
func TestSSECUploadChecksumsNeedTheKey(t *testing.T) {
	key, otherKey := GenerateTestSSECKey(1), GenerateTestSSECKey(2)
	for _, versioning := range []string{"", s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		for name, sent := range map[string]*TestKeyPair{"no key": nil, "another key": otherKey, "the key": key} {
			t.Run(name+" "+versioning, func(t *testing.T) {
				s3a, _, _ := routedNotificationServer(t, versioning)
				create := withKey(s3a.NewMultipartUploadHandler, objectRequest(http.MethodPost, "mp", "uploads", ""), key, nil)
				require.Equal(t, http.StatusOK, create.Code, create.Body.String())
				_, uploadID, _ := strings.Cut(create.Body.String(), "<UploadId>")
				uploadID, _, _ = strings.Cut(uploadID, "</UploadId>")
				upload := "uploadId=" + uploadID

				part := withKey(s3a.PutObjectPartHandler, objectRequest(http.MethodPut, "mp", "partNumber=1&"+upload, ssecDigestBody), key, nil)
				require.Equal(t, http.StatusOK, part.Code, part.Body.String())
				etag := part.Header()["ETag"][0]
				require.NotContains(t, etag, util.Md5String([]byte(ssecDigestBody)))

				complete := `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + etag + `</ETag></Part></CompleteMultipartUpload>`
				for _, answer := range []*httptest.ResponseRecorder{
					withKey(s3a.ListObjectPartsHandler, objectRequest(http.MethodGet, "mp", upload, ""), sent, nil),
					withKey(s3a.CompleteMultipartUploadHandler, objectRequest(http.MethodPost, "mp", upload, complete), sent, nil),
					withKey(s3a.CompleteMultipartUploadHandler, objectRequest(http.MethodPost, "mp", upload, complete), sent, nil),
				} {
					require.Equal(t, http.StatusOK, answer.Code, answer.Body.String())
					assert.Contains(t, answer.Body.String(), "ETag>")
					assert.Equal(t, sent == key, strings.Contains(answer.Body.String(), "<ChecksumCRC64NVME>"), answer.Body.String())
				}
			})
		}
	}
}

// A copy to SSE-C does not take over the ETag of its source, which is about the
// plaintext, and a copy from SSE-C has one about its data.
func TestCopyWithSSECHasItsOwnETag(t *testing.T) {
	key, newKey := GenerateTestSSECKey(1), GenerateTestSSECKey(2)
	to := map[string]string{
		s3_constants.AmzServerSideEncryptionCustomerAlgorithm: "AES256",
		s3_constants.AmzServerSideEncryptionCustomerKey:       newKey.KeyB64,
		s3_constants.AmzServerSideEncryptionCustomerKeyMD5:    newKey.KeyMD5,
	}
	from := map[string]string{
		s3_constants.AmzCopySourceServerSideEncryptionCustomerAlgorithm: "AES256",
		s3_constants.AmzCopySourceServerSideEncryptionCustomerKey:       key.KeyB64,
		s3_constants.AmzCopySourceServerSideEncryptionCustomerKeyMD5:    key.KeyMD5,
	}
	// The test server stores these bytes for every chunk of the source.
	stored := []byte("data")
	iv := make([]byte, s3_constants.AESBlockSize)
	decrypted, err := CreateSSECDecryptedReader(bytes.NewReader(stored), &SSECustomerKey{Algorithm: "AES256", Key: key.Key, KeyMD5: key.KeyMD5}, iv)
	require.NoError(t, err)
	plaintext, err := io.ReadAll(decrypted)
	require.NoError(t, err)
	chunkMetadata, err := SerializeSSECMetadata(iv, key.KeyMD5, 0)
	require.NoError(t, err)

	for name, tc := range map[string]struct {
		encrypted, multipart, reencrypt bool
	}{
		"plain to SSE-C":                   {reencrypt: true},
		"SSE-C to plain":                   {encrypted: true},
		"SSE-C to another key":             {encrypted: true, reencrypt: true},
		"SSE-C to another key, two chunks": {encrypted: true, reencrypt: true, multipart: true},
	} {
		t.Run(name, func(t *testing.T) {
			data := stored
			headers := map[string]string{}
			if tc.encrypted {
				data = plaintext
				maps.Copy(headers, from)
			}
			if tc.reencrypt {
				maps.Copy(headers, to)
			}
			dataMd5 := util.Md5(data)
			// As stored before: each digest is one of the plaintext.
			source := &filer_pb.Entry{
				Name:       "source",
				Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4, Md5: dataMd5},
				Chunks:     []*filer_pb.FileChunk{{FileId: "3,64000000c8", Size: 4, ETag: util.Base64Encode(dataMd5)}},
				Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte(hex.EncodeToString(dataMd5))},
			}
			if tc.multipart {
				source.Chunks = append(source.Chunks, &filer_pb.FileChunk{FileId: "3,65000000c8", Offset: 4, Size: 4, ETag: util.Base64Encode(dataMd5)})
				source.Attributes.FileSize = 8
			}
			if tc.encrypted {
				StoreSSECIVInMetadata(source.Extended, iv)
				source.Extended[s3_constants.AmzServerSideEncryptionCustomerAlgorithm] = []byte("AES256")
				source.Extended[s3_constants.AmzServerSideEncryptionCustomerKeyMD5] = []byte(key.KeyMD5)
				for _, chunk := range source.Chunks {
					chunk.SseType, chunk.SseMetadata = filer_pb.SSEType_SSE_C, chunkMetadata
				}
			}
			s3a, filerImpl := newCopyKMSContextTestServer(t, source, nil)
			s3a.iam = &IdentityAccessManagement{}

			w := copyToDestination(s3a, "destination", headers)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			copied := storedEntry(filerImpl.ambiguousPutFiler, "/buckets/b/destination")
			require.NotNil(t, copied)
			if !tc.reencrypt {
				assert.Equal(t, `"`+hex.EncodeToString(dataMd5)+`"`, objectETag(copied))
				return
			}
			assert.NotContains(t, w.Body.String(), hex.EncodeToString(dataMd5))
			assert.NotContains(t, objectETag(copied), hex.EncodeToString(dataMd5))
			assert.NotContains(t, filer.ETag(copied), hex.EncodeToString(dataMd5))
			for _, chunk := range copied.Chunks {
				assert.NotEqual(t, util.Base64Encode(dataMd5), chunk.ETag)
			}
		})
	}
}
