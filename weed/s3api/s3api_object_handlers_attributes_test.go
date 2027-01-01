package s3api

import (
	"context"
	"encoding/xml"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestObjectAttributesChecksum verifies that GetObjectAttributes reports the
// checksum that PutObject or CompleteMultipartUpload stored with the object
func TestObjectAttributesChecksum(t *testing.T) {
	testCases := []struct {
		name     string
		extended map[string][]byte
		want     *ObjectAttributesChecksum
	}{
		{
			name: "PutObject with SHA256",
			extended: map[string][]byte{
				s3_constants.ExtChecksumAlgorithm: []byte(s3_constants.AmzChecksumSHA256),
				s3_constants.ExtChecksumValue:     []byte("arcu6553sHVAiX4MjW0j7I7vD4w6R+Gz9Ok0Q9lTa+0="),
			},
			want: &ObjectAttributesChecksum{
				ChecksumResult: ChecksumResult{ChecksumSHA256: "arcu6553sHVAiX4MjW0j7I7vD4w6R+Gz9Ok0Q9lTa+0="},
			},
		},
		{
			name: "multipart upload with a composite CRC32C",
			extended: map[string][]byte{
				s3_constants.ExtChecksumAlgorithm: []byte(s3_constants.AmzChecksumCRC32C),
				s3_constants.ExtChecksumValue:     []byte("x3Y2bw==-3"),
				s3_constants.ExtChecksumType:      []byte("COMPOSITE"),
			},
			want: &ObjectAttributesChecksum{
				ChecksumResult: ChecksumResult{ChecksumCRC32C: "x3Y2bw==-3"},
				ChecksumType:   "COMPOSITE",
			},
		},
		{
			name: "multipart upload with a full object CRC64NVME",
			extended: map[string][]byte{
				s3_constants.ExtChecksumAlgorithm: []byte(s3_constants.AmzChecksumCRC64NVME),
				s3_constants.ExtChecksumValue:     []byte("AAAAAAAAAAA="),
				s3_constants.ExtChecksumType:      []byte("FULL_OBJECT"),
			},
			want: &ObjectAttributesChecksum{
				ChecksumResult: ChecksumResult{ChecksumCRC64NVME: "AAAAAAAAAAA="},
				ChecksumType:   "FULL_OBJECT",
			},
		},
		{
			name:     "no checksum",
			extended: map[string][]byte{s3_constants.ExtETagKey: []byte("d41d8cd98f00b204e9800998ecf8427e")},
		},
		{
			name: "unknown algorithm",
			extended: map[string][]byte{
				s3_constants.ExtChecksumAlgorithm: []byte("X-Amz-Checksum-Crc16"),
				s3_constants.ExtChecksumValue:     []byte("1B2M2Y8AsgTpgAmY7PhCfg=="),
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, objectAttributesChecksum(&filer_pb.Entry{Extended: tc.extended}))
		})
	}
	assert.Nil(t, objectAttributesChecksum(&filer_pb.Entry{}))
}

// TestGetObjectAttributesChecksumXML verifies the Checksum element's layout
func TestGetObjectAttributesChecksumXML(t *testing.T) {
	resp := GetObjectAttributesResponse{
		Checksum: &ObjectAttributesChecksum{
			ChecksumResult: ChecksumResult{ChecksumCRC32: "NhCmhg=="},
			ChecksumType:   "FULL_OBJECT",
		},
	}
	out, err := xml.Marshal(resp)
	require.NoError(t, err)
	assert.Equal(t, "<GetObjectAttributesResponse><Checksum><ChecksumCRC32>NhCmhg==</ChecksumCRC32>"+
		"<ChecksumType>FULL_OBJECT</ChecksumType></Checksum></GetObjectAttributesResponse>", string(out))
}

// The number of parts that a composite checksum ends with elsewhere is left out.
func TestGetObjectAttributesOfACompositeChecksum(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	object := prefixObjectEntry()
	object.Extended[s3_constants.ExtChecksumAlgorithm] = []byte(s3_constants.AmzChecksumCRC32C)
	object.Extended[s3_constants.ExtChecksumValue] = []byte("x3Y2bw==-3")
	object.Extended[s3_constants.ExtChecksumType] = []byte("COMPOSITE")
	filer.mu.Lock()
	filer.entries["/buckets/b/o"] = object
	filer.mu.Unlock()

	rr := sendInBucketB(s3a, nil, http.MethodGet, "/b/o?attributes", "", map[string]string{s3_constants.AmzObjectAttributes: "Checksum"}, (*S3ApiServer).GetObjectAttributesHandler)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body)
	assert.Contains(t, rr.Body.String(), "<Checksum><ChecksumCRC32C>x3Y2bw==</ChecksumCRC32C><ChecksumType>COMPOSITE</ChecksumType></Checksum>")

	head := sendInBucketB(s3a, nil, http.MethodHead, "/b/o", "", map[string]string{"X-Amz-Checksum-Mode": "ENABLED"}, (*S3ApiServer).HeadObjectHandler)
	assert.Equal(t, "x3Y2bw==-3", head.Header().Get(s3_constants.AmzChecksumCRC32C))
}

// GetObjectAttributes answers for a delete marker as GET and HEAD do: 405 if its version is
// named, 404 if it is the current one.
func TestGetObjectAttributesOfADeleteMarker(t *testing.T) {
	marker := func(versionId string) *S3ApiServer {
		name := "v_" + versionId
		s3a := newPutTestServer(t, startFakeFiler(t, &anonymousReadFiler{entries: map[string]*filer_pb.Entry{
			"/buckets/b/o.versions": {
				Name: "o.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 784111700},
				Extended: map[string][]byte{s3_constants.ExtLatestVersionIdKey: []byte(versionId), s3_constants.ExtLatestVersionFileNameKey: []byte(name)},
			},
			"/buckets/b/o.versions/" + name: {
				Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: 784111777},
				Extended: map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true"), s3_constants.ExtVersionIdKey: []byte(versionId)},
			},
		}}))
		s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})
		return s3a
	}
	for _, versionId := range []string{"marker", "null"} {
		for query, want := range map[string]struct {
			status              int
			lastModified, allow string
		}{
			"?attributes":                        {http.StatusNotFound, "", ""},
			"?attributes&versionId=" + versionId: {http.StatusMethodNotAllowed, "Sun, 06 Nov 1994 08:49:37 GMT", "DELETE"},
		} {
			rr := sendInBucketB(marker(versionId), nil, http.MethodGet, "/b/o"+query, "", map[string]string{s3_constants.AmzObjectAttributes: "ObjectSize"}, (*S3ApiServer).GetObjectAttributesHandler)
			assert.Equal(t, want.status, rr.Code, "%s %s", query, rr.Body)
			assert.Equal(t, "true", rr.Header().Get(s3_constants.AmzDeleteMarker), query)
			assert.Equal(t, versionId, rr.Header().Get("x-amz-version-id"), query)
			assert.Equal(t, want.lastModified, rr.Header().Get("Last-Modified"), query)
			assert.Equal(t, want.allow, rr.Header().Get("Allow"), query)
		}
	}
}

// A named delete marker needs the version read grant as a named version does.
func TestGetObjectAttributesOfADeleteMarkerNeedsTheVersionReadGrant(t *testing.T) {
	for action, want := range map[string]int{
		`"s3:GetObjectVersionAttributes"`:                         http.StatusForbidden,
		`["s3:GetObjectVersionAttributes","s3:GetObjectVersion"]`: http.StatusMethodNotAllowed,
	} {
		s3a := newPutTestServer(t, startFakeFiler(t, &anonymousReadFiler{entries: map[string]*filer_pb.Entry{
			"/buckets/b/o.versions": {Name: "o.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 784111700}},
			"/buckets/b/o.versions/v_null": {
				Name: "v_null", Attributes: &filer_pb.FuseAttributes{Mtime: 784111777},
				Extended: map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true"), s3_constants.ExtVersionIdKey: []byte("null")},
			},
		}}))
		s3a.iam = &IdentityAccessManagement{}
		s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})
		s3a.policyEngine = NewBucketPolicyEngine()
		require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b",
			`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":`+action+`,"Resource":"arn:aws:s3:::b/*"}]}`))
		bob := &Identity{Name: "bob", Account: &AccountAdmin, PrincipalArn: "arn:aws:iam::000000000000:user/bob"}

		rr := sendInBucketB(s3a, bob, http.MethodGet, "/b/o?attributes&versionId=null", "", map[string]string{s3_constants.AmzObjectAttributes: "ObjectSize"}, (*S3ApiServer).GetObjectAttributesHandler)
		assert.Equal(t, want, rr.Code, "%s %s", action, rr.Body)
		if want == http.StatusForbidden {
			assert.Empty(t, rr.Header().Get(s3_constants.AmzDeleteMarker), action)
			assert.Empty(t, rr.Header().Get("Last-Modified"), action)
		}
	}
}

// failOnceFiler fails the first lookup of one name.
type failOnceFiler struct {
	anonymousReadFiler
	name   string
	failed atomic.Bool
}

func (f *failOnceFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if req.Name == f.name && f.failed.CompareAndSwap(false, true) {
		return nil, status.Error(codes.Internal, "the store does not answer")
	}
	return f.anonymousReadFiler.LookupDirectoryEntry(ctx, req)
}

// A failed lookup of a null delete marker is a server error, also if the next one finds it.
func TestGetObjectAttributesWhenTheNullMarkerLookupFails(t *testing.T) {
	filer := &failOnceFiler{name: "v_null", anonymousReadFiler: anonymousReadFiler{entries: map[string]*filer_pb.Entry{
		"/buckets/b/o.versions": {Name: "o.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 784111700}},
		"/buckets/b/o.versions/v_null": {
			Name: "v_null", Attributes: &filer_pb.FuseAttributes{Mtime: 784111777},
			Extended: map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true"), s3_constants.ExtVersionIdKey: []byte("null")},
		},
	}}}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})

	rr := sendInBucketB(s3a, nil, http.MethodGet, "/b/o?attributes&versionId=null", "", map[string]string{s3_constants.AmzObjectAttributes: "ObjectSize"}, (*S3ApiServer).GetObjectAttributesHandler)
	require.True(t, filer.failed.Load())
	assert.GreaterOrEqual(t, rr.Code, http.StatusInternalServerError, rr.Body)
}
