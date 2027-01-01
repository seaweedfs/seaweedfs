package s3api

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
)

// uploadInOnePart uploads body as the only part of an upload of object and returns
// the query and the body of the request that completes it.
func uploadInOnePart(t *testing.T, s3a *S3ApiServer, object, uploadId, body string) (query, completion string) {
	t.Helper()
	query = "uploadId=" + uploadId
	part := dirKeyRequest(t, s3a.PutObjectPartHandler, http.MethodPut, object, "partNumber=1&"+query, body)
	require.Equal(t, http.StatusOK, part.Code, part.Body.String())
	return query, `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + part.Header()["ETag"][0] + `</ETag></Part></CompleteMultipartUpload>`
}

// A multipart upload of "dir/" in a versioning-enabled bucket becomes a version of that
// key, as a PUT past what a marker holds does, and "dir/dir" keeps what it has.
func TestMultipartUploadOfADirectoryKeyIsAVersionOfIt(t *testing.T) {
	s3a, f := newVersionedDirKeyServer(t)
	child, large := "the object dir/dir", largeBody(2200)
	childVersion := putDirKeyBody(t, s3a, "dir/dir", child)

	started := dirKeyRequest(t, s3a.NewMultipartUploadHandler, http.MethodPost, "dir/", "uploads", "")
	require.Equal(t, http.StatusOK, started.Code, started.Body.String())
	var upload struct{ UploadId string }
	require.NoError(t, xml.Unmarshal(started.Body.Bytes(), &upload))
	query, completion := uploadInOnePart(t, s3a, "dir/", upload.UploadId, large)
	complete := func() string {
		rr := dirKeyRequest(t, s3a.CompleteMultipartUploadHandler, http.MethodPost, "dir/", query, completion)
		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
		return rr.Header().Get("x-amz-version-id")
	}
	versionId := complete()
	require.NotEmpty(t, versionId)

	requireDirKeyReads(t, s3a, "dir/", "", large, versionId)
	requireDirKeyReads(t, s3a, "dir/dir", "", child, childVersion)
	require.Equal(t, map[string]int64{"dir/": int64(len(large)), "dir/dir": int64(len(child))}, listedSizes(t, s3a, ""))

	require.Equal(t, versionId, complete(), "a completion that is sent again")
	completed, err := s3a.uploadCompleted("b", upload.UploadId, "dir/")
	require.NoError(t, err)
	require.NotNil(t, completed, "the version that the upload became")

	// An upload that an older gateway completed is a version of "dir/dir".
	f.mu.Lock()
	older := versionEntry("v_1", "older")
	f.entries["/buckets/b/dir/dir"+s3_constants.VersionsFolder+"/v_1"] = older
	f.mu.Unlock()
	completed, err = s3a.uploadCompleted("b", "older", "dir/")
	require.NoError(t, err)
	require.NotNil(t, completed, "the version that an older gateway wrote")
}

// Only a versioning-enabled bucket keeps the data of an upload under "dir/". The others
// refuse the upload when it is started, and when it is completed if it was started before.
func TestMultipartUploadOfADirectoryKeyIsRefusedWithoutVersions(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningSuspended} {
		for _, existing := range []string{"", "the object dir/dir"} {
			t.Run("versioning="+versioning+"/existing="+existing, func(t *testing.T) {
				s3a, f := newVersionedDirKeyServer(t)
				s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
				if existing != "" {
					putDirKeyBody(t, s3a, "dir/dir", existing)
				}
				requireRefused := func(rr *httptest.ResponseRecorder) {
					t.Helper()
					require.Equal(t, http.StatusBadRequest, rr.Code, rr.Body.String())
					require.Contains(t, rr.Body.String(), "EntityTooLarge")
				}
				requireRefused(dirKeyRequest(t, s3a.NewMultipartUploadHandler, http.MethodPost, "dir/", "uploads", ""))

				upload, code := s3a.createMultipartUpload(httptest.NewRequest(http.MethodPost, "/b/dir/?uploads", nil),
					&s3.CreateMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("dir/")})
				require.Equal(t, s3err.ErrNone, code)
				query, completion := uploadInOnePart(t, s3a, "dir/", *upload.UploadId, "the upload")
				requireRefused(dirKeyRequest(t, s3a.CompleteMultipartUploadHandler, http.MethodPost, "dir/", query, completion))

				f.mu.Lock()
				require.Nil(t, f.entries["/buckets/b/dir"].GetExtended()[s3_constants.SeaweedFSUploadId])
				if existing == "" {
					require.Nil(t, f.entries["/buckets/b/dir/dir"])
				}
				f.mu.Unlock()
				if existing != "" {
					get := dirKeyRequest(t, s3a.GetObjectHandler, http.MethodGet, "dir/dir", "", "")
					require.Equal(t, existing, get.Body.String())
				}

				aborted := dirKeyRequest(t, s3a.AbortMultipartUploadHandler, http.MethodDelete, "dir/", query, "")
				require.Equal(t, http.StatusNoContent, aborted.Code, aborted.Body.String())
			})
		}
	}
}
