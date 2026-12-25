package s3api

import (
	"net/http"
	"net/http/httptest"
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

			read := func(target string) string {
				r := httptest.NewRequest(http.MethodHead, target, nil)
				r.Header.Set(s3_constants.AmzChecksumMode, "ENABLED")
				w := httptest.NewRecorder()
				s3a.setResponseHeaders(w, r, entry, 11)
				return w.Header().Get(s3_constants.AmzChecksumCRC32C)
			}
			require.Equal(t, partCRC, read("/b/a.bin?partNumber=1"))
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

// A HEAD without the customer key of an object says nothing about its content.
func TestHeadWithoutCustomerKeyHasNoChecksum(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.entries["/buckets/b/o"] = &filer_pb.Entry{Name: "o", Attributes: &filer_pb.FuseAttributes{FileSize: 11}, Extended: map[string][]byte{
		s3_constants.AmzServerSideEncryptionCustomerAlgorithm: []byte("AES256"),
		s3_constants.AmzServerSideEncryptionCustomerKeyMD5:    []byte("bWQ1"),
		s3_constants.ExtChecksumAlgorithm:                     []byte(s3_constants.AmzChecksumCRC32C),
		s3_constants.ExtChecksumValue:                         []byte("yZRlqg=="),
		s3_constants.SeaweedFSMultipartPartBoundaries:         []byte(`[{"part":1,"start":0,"end":1,"etag":"x","endOffset":11,"checksum":"yZRlqg=="}]`),
	}}
	for _, query := range []string{"", "partNumber=1"} {
		r := objectRequest(http.MethodHead, "o", query, "")
		r.Header.Set(s3_constants.AmzChecksumMode, "ENABLED")
		w := httptest.NewRecorder()
		s3a.HeadObjectHandler(w, r)
		require.Equal(t, http.StatusBadRequest, w.Code, query)
		require.Empty(t, w.Header().Get(s3_constants.AmzChecksumCRC32C), query)
	}
}
