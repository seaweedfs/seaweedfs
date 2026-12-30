package s3api

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// PUT names the type of the checksum that it answers with, and a copy answers
// with the checksum that it has from its source, as in AWS.
func TestChecksumOfPutsAndCopies(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		s3a, filer, _ := routedNotificationServer(t, versioning)
		send := func(handler http.HandlerFunc, object, query, body string, headers map[string]string) *httptest.ResponseRecorder {
			r := objectRequest(http.MethodPut, object, query, body)
			for name, value := range headers {
				r.Header.Set(name, value)
			}
			w := httptest.NewRecorder()
			handler(w, r)
			require.Equal(t, http.StatusOK, w.Code, "%s %s %s: %s", versioning, object, query, w.Body)
			return w
		}

		// nothing in "k", as its data would be read from the volume server to copy it
		for key, object := range map[string]struct{ body, crc32 string }{"k": {"", "AAAAAA=="}, "dir/": {"data", "rfPzYw=="}} {
			put := send(s3a.PutObjectHandler, key, "", object.body, map[string]string{s3_constants.AmzSdkChecksumAlgorithm: "CRC32"})
			require.Equal(t, object.crc32, put.Header().Get(s3_constants.AmzChecksumCRC32), key)
			require.Equal(t, s3_constants.ChecksumTypeFullObject, put.Header().Get(s3_constants.AmzChecksumType), key)

			for name, headers := range map[string]map[string]string{
				"to another key": {"X-Amz-Copy-Source": "/b/" + key},
				"onto itself":    {"X-Amz-Copy-Source": "/b/" + key, "X-Amz-Metadata-Directive": "REPLACE", "X-Amz-Meta-New": "1"},
			} {
				destination := key
				if name == "to another key" {
					destination = "copy-of-" + key
				} else if key == "dir/" && versioning != "" {
					continue // refused in a versioned bucket
				}
				var result CopyObjectResult
				require.NoError(t, xml.Unmarshal(send(s3a.CopyObjectHandler, destination, "", "", headers).Body.Bytes(), &result))
				require.Equal(t, object.crc32, result.ChecksumCRC32, "%s %s %s", versioning, key, name)
				require.Equal(t, s3_constants.ChecksumTypeFullObject, result.ChecksumType, "%s %s %s", versioning, key, name)
				require.NotEmpty(t, result.ETag)
			}
		}

		// What a part holds is not the object, and the checksum of an object
		// that was completed from parts can be one of their checksums.
		upload, code := s3a.createMultipartUpload(objectRequest(http.MethodPost, "parts", "uploads", ""), &s3.CreateMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("parts")})
		require.Equal(t, s3err.ErrNone, code)
		part := send(s3a.PutObjectPartHandler, "parts", "partNumber=1&uploadId="+*upload.UploadId, "data", map[string]string{s3_constants.AmzSdkChecksumAlgorithm: "CRC32"})
		require.Equal(t, "rfPzYw==", part.Header().Get(s3_constants.AmzChecksumCRC32))
		require.Empty(t, part.Header().Get(s3_constants.AmzChecksumType))

		filer.mu.Lock()
		filer.entries["/buckets/b/completed"] = &filer_pb.Entry{Name: "completed", Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
			s3_constants.ExtChecksumAlgorithm: []byte(s3_constants.AmzChecksumCRC32),
			s3_constants.ExtChecksumValue:     []byte("rfPzYw==-2"),
			s3_constants.ExtChecksumType:      []byte(s3_constants.ChecksumTypeComposite),
		}}
		filer.mu.Unlock()
		var result CopyObjectResult
		require.NoError(t, xml.Unmarshal(send(s3a.CopyObjectHandler, "copy-of-completed", "", "", map[string]string{"X-Amz-Copy-Source": "/b/completed"}).Body.Bytes(), &result))
		require.Equal(t, "rfPzYw==-2", result.ChecksumCRC32)
		require.Equal(t, s3_constants.ChecksumTypeComposite, result.ChecksumType)
	}
}

// fips140=only refuses SHA-1, so a copy to a "dir/" key does not take it from
// its source.
func TestDirectoryMarkerCopyOfSHA1SourceUnderFIPS(t *testing.T) {
	s3a, _, _ := routedNotificationServer(t, "")
	put := objectRequest(http.MethodPut, "dir/", "", "data")
	put.Header.Set(s3_constants.AmzSdkChecksumAlgorithm, "SHA1")
	w := httptest.NewRecorder()
	s3a.PutObjectHandler(w, put)
	require.Equal(t, http.StatusOK, w.Code, w.Body)
	require.NotEmpty(t, w.Header().Get(s3_constants.AmzChecksumSHA1))

	setFIPS140Enforced(t, true)
	r := objectRequest(http.MethodPut, "copy/", "", "")
	r.Header.Set("X-Amz-Copy-Source", "/b/dir/")
	w = httptest.NewRecorder()
	s3a.CopyObjectHandler(w, r)
	require.Equal(t, http.StatusOK, w.Code, w.Body)
	var result CopyObjectResult
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &result))
	require.Empty(t, result.ChecksumSHA1)
	require.NotEmpty(t, result.ChecksumCRC64NVME)
}
