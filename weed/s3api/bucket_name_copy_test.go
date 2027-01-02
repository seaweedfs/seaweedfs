package s3api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// assertCopied checks that kept is equal to part, but does not share its memory.
func assertCopied(t *testing.T, part, kept string) {
	t.Helper()
	assert.Equal(t, part, kept)
	assert.NotSame(t, unsafe.StringData(part), unsafe.StringData(kept))
}

func TestValidateRequestPathCopiesBucketName(t *testing.T) {
	handled := 0
	router := mux.NewRouter().SkipClean(true)
	sub := router.PathPrefix("/{bucket}").Subrouter()
	sub.Use(validateRequestPath)
	sub.Path("/{object:(?s).+}").HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handled++
		bucket, _ := s3_constants.GetBucketAndObject(r)
		assertCopied(t, r.URL.Path[1:1+len(bucket)], bucket)
	})

	longest := strings.Repeat("a", s3_constants.MaxBucketNameLength)
	for bucket, status := range map[string]int{"missing": http.StatusOK, longest: http.StatusOK, longest + "a": http.StatusBadRequest} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/"+bucket+"/key", nil))
		assert.Equal(t, status, rec.Code)
	}
	assert.Equal(t, 2, handled)
}

func TestMissingBucketsKeepCopiesOfShortNames(t *testing.T) {
	// No filer is asked for a name that starts with a dot.
	long := "." + strings.Repeat("a", s3_constants.MaxBucketNameLength)
	short := long[:8]
	s3a := &S3ApiServer{bucketConfigCache: NewBucketConfigCache(time.Minute)}
	registry := NewBucketRegistry(s3a)

	for _, bucket := range []string{long, short} {
		s3a.getBucketConfig(bucket)
		registry.GetBucketMetadata(bucket)
	}

	require.Equal(t, 1, s3a.bucketConfigCache.negativeCache.Len())
	assertCopied(t, short, s3a.bucketConfigCache.negativeCache.Keys()[0])
	require.Equal(t, 1, registry.notFound.Len())
	assertCopied(t, short, registry.notFound.Keys()[0])
}
