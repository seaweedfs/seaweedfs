package s3api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
)

func TestPostObjectKey(t *testing.T) {
	long := strings.Repeat("k", s3_constants.MaxS3ObjectKeyLength)
	for _, tc := range []struct {
		name, key, fileName, want string
		fits                      bool
	}{
		{"plain", "a/b", "f.txt", "a/b", true},
		{"variable", "a/${filename}", "f.txt", "a/f.txt", true},
		{"twice", "${filename}/${filename}", "f", "f/f", true},
		{"no file name", "a/${filename}", "", "a/${filename}", true},
		{"longest", long, "f.txt", long, true},
		{"longest with the name", "${filename}", long, long, true},
		{"too long", long + "k", "f.txt", "", false},
		{"too long with the name", "k${filename}", long, "", false},
		{"shorter with the name", strings.Repeat("${filename}", 1000), "f", strings.Repeat("f", 1000), true},
		{"far too long with the names", strings.Repeat("${filename}", 1<<15), strings.Repeat("f", 1<<20), "", false},
	} {
		got, fits := postObjectKey(tc.key, tc.fileName)
		require.Equal(t, tc.fits, fits, tc.name)
		require.Equal(t, tc.want, got, tc.name)
	}
}

func TestPostPolicyBucketHandlerLimitsTheKey(t *testing.T) {
	s3a := newPostAuthzServer(t)
	rec := httptest.NewRecorder()
	s3a.PostPolicyBucketHandler(rec, newSignedPostRequest(t, "allowed/"+strings.Repeat("d/", 508)+"z"))
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Contains(t, rec.Body.String(), "<Code>KeyTooLongError</Code>")
}

func TestDeleteMarkerLimitsTheKey(t *testing.T) {
	s3a := &S3ApiServer{option: &S3ApiServerOption{BucketsPath: "/buckets"}}
	r := httptest.NewRequest(http.MethodDelete, "/bucket/key", nil)
	key := strings.Repeat("a/", 512) + "z"
	for _, state := range []string{s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		_, code := s3a.deleteVersionedObject(r, "bucket", key, "", state, nil)
		require.Equal(t, s3err.ErrKeyTooLongError, code, state)
	}
}

func TestExtractZipLimitsTheMemberKeys(t *testing.T) {
	s3a, filerImpl := newExtractTestServer(t)
	// only the directory of the archive in front makes them too long
	deep := strings.Repeat("a/", 510) + "z"
	body := makeZipArchive(t, map[string]string{deep: "x", deep + "d/": "", "a.txt": "hello"})
	r := httptest.NewRequest(http.MethodPut, "/b/dir/archive.zip", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	s3a.extractZipObject(rec, r, "b", "dir/archive.zip", r.Body)

	var result extractZipResult
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
	require.Len(t, result.Extracted, 1)
	require.Len(t, result.Errors, 2)
	for _, memberError := range result.Errors {
		require.True(t, strings.HasSuffix(memberError, ": KeyTooLongError"), memberError)
	}
	for stored := range filerImpl.entries {
		require.False(t, strings.HasPrefix(stored, "/buckets/b/dir/a/"), stored)
	}
}
