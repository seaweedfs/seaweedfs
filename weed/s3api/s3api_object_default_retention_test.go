package s3api

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// setDefaultRetention gives the bucket Object Lock, with a COMPLIANCE default
// of so many days, or without a default for 0.
func setDefaultRetention(s3a *S3ApiServer, bucket string, days int) {
	config := &BucketConfig{
		Name:             bucket,
		Ownership:        s3_constants.OwnershipObjectWriter,
		Versioning:       s3_constants.VersioningEnabled,
		ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled},
	}
	if days > 0 {
		config.ObjectLockConfig.Rule = &ObjectLockRule{DefaultRetention: &DefaultRetention{Mode: s3_constants.RetentionModeCompliance, Days: days, DaysSet: true}}
	}
	s3a.bucketConfigCache.Set(bucket, config)
}

func requireDefaultRetention(t *testing.T, entry *filer_pb.Entry, since time.Time, days int) {
	t.Helper()
	require.NotNil(t, entry)
	if days == 0 {
		require.Empty(t, entry.Extended[s3_constants.ExtObjectLockModeKey])
		require.Empty(t, entry.Extended[s3_constants.ExtRetentionUntilDateKey])
		return
	}
	require.Equal(t, s3_constants.RetentionModeCompliance, string(entry.Extended[s3_constants.ExtObjectLockModeKey]))
	until, err := strconv.ParseInt(string(entry.Extended[s3_constants.ExtRetentionUntilDateKey]), 10, 64)
	require.NoError(t, err)
	require.GreaterOrEqual(t, until, since.AddDate(0, 0, days).Unix())
	require.LessOrEqual(t, until, time.Now().AddDate(0, 0, days).Unix())
}

// An upload tells the retention that it names from the bucket's default, which its
// completion decides again and only an older gateway takes as it is.
func TestCreateMultipartUploadMarksDefaultRetention(t *testing.T) {
	for _, mode := range []string{"", s3_constants.RetentionModeGovernance} {
		f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
		s3a := newCompleteTestServer(t, f)
		setDefaultRetention(s3a, "b", 30)

		start := time.Now()
		r := httptest.NewRequest(http.MethodPost, "/b/a.bin?uploads", nil)
		if mode != "" {
			r.Header.Set(s3_constants.AmzObjectLockMode, mode)
			r.Header.Set(s3_constants.AmzObjectLockRetainUntilDate, time.Now().Add(time.Hour).Format(time.RFC3339))
		}
		r.Header.Set(s3_constants.AmzObjectLockLegalHold, s3_constants.LegalHoldOn)
		r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "a.bin"})
		out, code := s3a.createMultipartUpload(r, &s3.CreateMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin")})
		require.Equal(t, s3err.ErrNone, code)

		upload := f.entries[s3a.genUploadsFolder("b")][*out.UploadId]
		require.NotNil(t, upload)
		if mode == "" {
			requireDefaultRetention(t, upload, start, 30)
		} else {
			require.Equal(t, mode, string(upload.Extended[s3_constants.ExtObjectLockModeKey]))
		}
		require.Equal(t, mode == "", len(upload.Extended[s3_constants.ExtMultipartDefaultRetention]) > 0)
		require.Equal(t, s3_constants.LegalHoldOn, string(upload.Extended[s3_constants.ExtLegalHoldKey]))
	}
}

func TestCompleteMultipartUploadAppliesDefaultRetention(t *testing.T) {
	for _, tt := range []struct {
		name  string
		named map[string]string
		began int // days of the default when the upload was created
		days  int
	}{
		{name: "default set after the upload was created", days: 30},
		{name: "no default"},
		{name: "default changed since", began: 10, days: 30},
		{name: "default removed since", began: 10},
		{name: "legal hold only", days: 30, named: map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn}},
		{name: "named retention", days: 30, named: map[string]string{
			s3_constants.ExtObjectLockModeKey:     s3_constants.RetentionModeGovernance,
			s3_constants.ExtRetentionUntilDateKey: strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10),
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
			s3a := newCompleteTestServer(t, f)
			for key, value := range tt.named {
				f.entries[s3a.genUploadsFolder("b")]["u1"].Extended[key] = []byte(value)
			}
			if tt.began > 0 {
				upload := f.entries[s3a.genUploadsFolder("b")]["u1"].Extended
				upload[s3_constants.ExtObjectLockModeKey] = []byte(s3_constants.RetentionModeCompliance)
				upload[s3_constants.ExtRetentionUntilDateKey] = []byte(strconv.FormatInt(time.Now().AddDate(0, 0, tt.began).Unix(), 10))
				upload[s3_constants.ExtMultipartDefaultRetention] = []byte("true")
			}
			setDefaultRetention(s3a, "b", tt.days)

			start := time.Now()
			output, code := completeU1(s3a)
			require.Equal(t, s3err.ErrNone, code)
			require.NotNil(t, output.VersionId)

			version := f.entries[s3a.bucketDir("b")+"/a.bin"+s3_constants.VersionsFolder][s3a.getVersionFileName(*output.VersionId)]
			require.NotNil(t, version)
			for key, value := range tt.named {
				require.Equal(t, value, string(version.Extended[key]))
			}
			if tt.named[s3_constants.ExtObjectLockModeKey] == "" {
				requireDefaultRetention(t, version, start, tt.days)
				require.NotContains(t, version.Extended, s3_constants.ExtMultipartDefaultRetention)
			}
		})
	}
}

// The bucket's default changes after the handler started and before the body
// or the copied data is stored.
func TestPutObjectAppliesDefaultRetentionOfWhenTheBodyIsStored(t *testing.T) {
	for _, days := range []int{0, 30} {
		filerImpl, s3a := newVersionedPutFiler(t)
		setDefaultRetention(s3a, "b", 10)
		filerImpl.beforeAssign = func() { setDefaultRetention(s3a, "b", days) }

		start := time.Now()
		r := httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("new"))
		versionId, _, code, _ := s3a.putVersionedObject(r, "b", "k", r.Body, "")
		require.Equal(t, s3err.ErrNone, code)

		filerImpl.mu.Lock()
		version := filerImpl.entries["/buckets/b/k.versions/"+s3a.getVersionFileName(versionId)]
		filerImpl.mu.Unlock()
		requireDefaultRetention(t, version, start, days)
	}
}

func TestCopyObjectAppliesDefaultRetentionOfWhenTheDataIsStored(t *testing.T) {
	for _, days := range []int{0, 30} {
		s3a, filer, _ := copyLeakServer(t, &ambiguousPutFiler{volume: startFakeVolumeServer(t), entries: map[string]*filer_pb.Entry{}, apply: true})
		setDefaultRetention(s3a, keepAliveDst, 10)
		versions := keepAliveObject + s3_constants.VersionsFolder
		filer.entries["/buckets/"+keepAliveDst+"/"+versions] = &filer_pb.Entry{Name: versions, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
		copyData := copyObjectData
		copyObjectData = func(s *S3ApiServer, e *filer_pb.Entry, r *http.Request, srcBucket, dstBucket, srcObject, dstObject string) ([]*filer_pb.FileChunk, map[string][]byte, error) {
			setDefaultRetention(s, dstBucket, days)
			return copyData(s, e, r, srcBucket, dstBucket, srcObject, dstObject)
		}

		start := time.Now()
		rr := httptest.NewRecorder()
		s3a.CopyObjectHandler(rr, copyObjectRequest("/"+keepAliveSrc+"/"+keepAliveObject))
		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

		filer.mu.Lock()
		version := filer.entries["/buckets/"+keepAliveDst+"/"+versions+"/"+s3a.getVersionFileName(rr.Header().Get("x-amz-version-id"))]
		filer.mu.Unlock()
		requireDefaultRetention(t, version, start, days)
	}
}
