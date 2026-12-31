package s3api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// A completed object keeps each part's checksum, for partNumber requests with
// checksum mode and for GetObjectAttributes. A part without one, or an object
// completed without them, reports none.
func TestCompletedObjectReportsPartChecksums(t *testing.T) {
	const partCRC = "yZRlqg=="
	for _, tt := range []struct {
		name, checksumType string
	}{
		{"composite", s3_constants.ChecksumTypeComposite},
		{"full object", s3_constants.ChecksumTypeFullObject},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
			s3a := newCompleteTestServer(t, f)
			uploads := s3a.genUploadsFolder("b")
			upload := f.entries[uploads]["u1"]
			upload.Extended[s3_constants.ExtChecksumAlgorithm] = []byte(s3_constants.AmzChecksumCRC32C)
			upload.Extended[s3_constants.ExtChecksumType] = []byte(tt.checksumType)
			part := f.entries[uploads+"/u1"]["0001.part"]
			part.Extended[s3_constants.ExtChecksumAlgorithm] = []byte(s3_constants.AmzChecksumCRC32C)
			part.Extended[s3_constants.ExtChecksumValue] = []byte(partCRC)

			input, parts := completionOfU1()
			parts.Parts[0].ChecksumCRC32C = partCRC
			_, code := s3a.completeMultipartUpload(httptest.NewRequest("POST", "/b/a.bin?uploadId=u1", nil), input, parts)
			require.Equal(t, s3err.ErrNone, code)
			entry := f.entries[s3a.bucketDir("b")]["a.bin"]

			// the type goes with the checksum
			checksumOf := func(w *httptest.ResponseRecorder) string {
				checksum, wantType := w.Header().Get(s3_constants.AmzChecksumCRC32C), ""
				if checksum != "" {
					wantType = tt.checksumType
				}
				require.Equal(t, wantType, w.Header().Get(s3_constants.AmzChecksumType))
				return checksum
			}
			read := func(target string) string {
				r := httptest.NewRequest(http.MethodHead, target, nil)
				r.Header.Set(s3_constants.AmzChecksumMode, "ENABLED")
				w := httptest.NewRecorder()
				s3a.setResponseHeaders(w, r, entry, 11)
				return checksumOf(w)
			}
			require.Equal(t, partCRC, read("/b/a.bin?partNumber=1"))
			// GetPart of a completed upload answers a range of the part without it
			for ranged, want := range map[bool]string{false: partCRC, true: ""} {
				r := httptest.NewRequest(http.MethodGet, "/b/a.bin?part&uploadId=u1&partNumber=1", nil)
				r.Header.Set(s3_constants.AmzChecksumMode, "ENABLED")
				w := httptest.NewRecorder()
				pw := &partRangeWriter{ResponseWriter: w, ranged: ranged, checksum: s3_constants.AmzChecksumCRC32C}
				s3a.setResponseHeaders(pw, r, entry, 11)
				pw.WriteHeader(http.StatusPartialContent)
				require.Equal(t, want, checksumOf(w), "ranged %v", ranged)
			}
			require.Empty(t, read("/b/a.bin?partNumber=2"))
			attributes := s3a.buildObjectAttributesParts(entry, 1000, 0)
			require.Equal(t, partCRC, attributes.Parts[0].ChecksumCRC32C)

			// a record written without part checksums
			entry.Extended[s3_constants.SeaweedFSMultipartPartBoundaries] = []byte(`[{"part":1,"start":0,"end":1,"etag":"x","endOffset":11}]`)
			require.Empty(t, read("/b/a.bin?partNumber=1"))
			require.Empty(t, s3a.buildObjectAttributesParts(entry, 1000, 0).Parts[0].ChecksumCRC32C)
		})
	}
}

// The last part of an upload can be empty, and has a checksum too.
func TestGetPartOfAnEmptyCompletedPart(t *testing.T) {
	const emptyCRC = "AAAAAA=="
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.entries["/buckets/b/o"] = &filer_pb.Entry{Name: "o", Attributes: &filer_pb.FuseAttributes{FileSize: 11}, Extended: map[string][]byte{
		s3_constants.SeaweedFSUploadId:                []byte("u1"),
		s3_constants.ExtChecksumAlgorithm:             []byte(s3_constants.AmzChecksumCRC32C),
		s3_constants.ExtChecksumType:                  []byte(s3_constants.ChecksumTypeComposite),
		s3_constants.SeaweedFSMultipartPartBoundaries: []byte(`[{"part":1,"start":0,"end":1,"etag":"x","endOffset":11},{"part":2,"start":1,"end":1,"etag":"y","startOffset":11,"endOffset":11,"checksum":"` + emptyCRC + `"}]`),
	}}
	for mode, want := range map[string][2]string{"ENABLED": {emptyCRC, s3_constants.ChecksumTypeComposite}, "": {}} {
		r := objectRequest(http.MethodGet, "o", "part&uploadId=u1&partNumber=2", "")
		r.Header.Set(s3_constants.AmzChecksumMode, mode)
		w := httptest.NewRecorder()
		s3a.getCompletedUploadPart(w, r, "b", "o", "u1", 2)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, want, [2]string{w.Header().Get(s3_constants.AmzChecksumCRC32C), w.Header().Get(s3_constants.AmzChecksumType)}, "checksum mode %q", mode)
	}
}

// Without the customer key of an object, HEAD and GetObjectAttributes say
// nothing about its content.
func TestNoChecksumWithoutTheCustomerKey(t *testing.T) {
	key := GenerateTestSSECKey(1)
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.entries["/buckets/b/o"] = &filer_pb.Entry{Name: "o", Attributes: &filer_pb.FuseAttributes{FileSize: 11}, Extended: map[string][]byte{
		s3_constants.AmzServerSideEncryptionCustomerAlgorithm: []byte("AES256"),
		s3_constants.AmzServerSideEncryptionCustomerKeyMD5:    []byte(key.KeyMD5),
		s3_constants.ExtChecksumAlgorithm:                     []byte(s3_constants.AmzChecksumCRC32C),
		s3_constants.ExtChecksumValue:                         []byte("yZRlqg=="),
		s3_constants.SeaweedFSMultipartPartBoundaries:         []byte(`[{"part":1,"start":0,"end":1,"etag":"x","endOffset":11,"checksum":"yZRlqg=="}]`),
	}}
	for _, tc := range []struct {
		name, method, query, header, value string
		handler                            http.HandlerFunc
		status                             int
	}{
		{"HEAD", http.MethodHead, "", s3_constants.AmzChecksumMode, "ENABLED", s3a.HeadObjectHandler, http.StatusOK},
		{"HEAD of a part", http.MethodHead, "partNumber=1", s3_constants.AmzChecksumMode, "ENABLED", s3a.HeadObjectHandler, http.StatusPartialContent},
		{"checksum attribute", http.MethodGet, "attributes", s3_constants.AmzObjectAttributes, "Checksum", s3a.GetObjectAttributesHandler, http.StatusOK},
		{"parts attribute", http.MethodGet, "attributes", s3_constants.AmzObjectAttributes, "ObjectParts", s3a.GetObjectAttributesHandler, http.StatusOK},
	} {
		for _, withKey := range []bool{false, true} {
			r := objectRequest(tc.method, "o", tc.query, "")
			r.Header.Set(tc.header, tc.value)
			if withKey {
				SetupTestSSECHeaders(r, key)
			}
			w := httptest.NewRecorder()
			tc.handler(w, r)
			told := w.Header().Get(s3_constants.AmzChecksumCRC32C) + w.Body.String()
			require.Equal(t, withKey, strings.Contains(told, "yZRlqg=="), "%s, key %v: %d %s", tc.name, withKey, w.Code, told)
			want := http.StatusBadRequest
			if withKey {
				want = tc.status
			}
			require.Equal(t, want, w.Code, "%s, key %v", tc.name, withKey)
		}
	}
}
