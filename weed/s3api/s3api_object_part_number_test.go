package s3api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	part1Size = 5 * 1024 * 1024
	part2Size = 3 * 1024 * 1024
)

func TestRequestedPartNumber(t *testing.T) {
	for query, want := range map[string]int{
		"":                 0,
		"partNumber=1":     1,
		"PartNumber=2":     2,
		"partNumber=0":     0,
		"partNumber=-1":    0,
		"partNumber=abc":   0,
		"versionId=v1":     0,
		"partNumber=2&x=1": 2,
	} {
		r := httptest.NewRequest(http.MethodHead, "/bucket/object?"+query, nil)
		assert.Equal(t, want, requestedPartNumber(r), "query %q", query)
	}
}

func TestRangeWithPartNumber(t *testing.T) {
	for _, tc := range []struct {
		query, rangeHeader string
		want               bool
	}{
		{"partNumber=1", "bytes=0-9", true},
		{"PartNumber=2", "bytes=5-", true},
		{"partNumber=1", "", false},
		{"", "bytes=0-9", false},
		{"partNumber=0", "bytes=0-9", false},
	} {
		r := httptest.NewRequest(http.MethodGet, "/bucket/object?"+tc.query, nil)
		if tc.rangeHeader != "" {
			r.Header.Set("Range", tc.rangeHeader)
		}
		assert.Equal(t, tc.want, rangeWithPartNumber(r), "query %q range %q", tc.query, tc.rangeHeader)
	}
}

// S3 refuses a Range together with partNumber before looking up the object.
func TestGetAndHeadRefuseRangeWithPartNumber(t *testing.T) {
	s3a := newMissingBucketConditionalTestServer(t, &fakeLookupFiler{})
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		req := httptest.NewRequest(method, "/bucket/object?partNumber=1", nil)
		req = mux.SetURLVars(req, map[string]string{"bucket": "bucket", "object": "object"})
		req.Header.Set("Range", "bytes=0-9")
		rr := httptest.NewRecorder()
		if method == http.MethodGet {
			s3a.GetObjectHandler(rr, req)
			assert.Contains(t, rr.Body.String(), "<Code>InvalidRequest</Code>")
		} else {
			s3a.HeadObjectHandler(rr, req)
		}
		assert.Equal(t, http.StatusBadRequest, rr.Code, method)
	}
}

// twoPartEntry models a 2-part multipart object of part1Size + part2Size bytes.
func twoPartEntry(t *testing.T, withBoundaries bool) *filer_pb.Entry {
	t.Helper()
	entry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{FileSize: part1Size + part2Size},
		Chunks: []*filer_pb.FileChunk{
			{FileId: "1,a", Offset: 0, Size: part1Size},
			{FileId: "1,b", Offset: part1Size, Size: part2Size},
		},
		Extended: map[string][]byte{
			s3_constants.SeaweedFSMultipartPartsCount: []byte("2"),
		},
	}
	if withBoundaries {
		boundaries, err := json.Marshal([]PartBoundaryInfo{
			{PartNumber: 1, StartChunk: 0, EndChunk: 1, StartOffset: 0, EndOffset: part1Size},
			{PartNumber: 2, StartChunk: 1, EndChunk: 2, StartOffset: part1Size, EndOffset: part1Size + part2Size},
		})
		require.NoError(t, err)
		entry.Extended[s3_constants.SeaweedFSMultipartPartBoundaries] = boundaries
	}
	return entry
}

// partRequest is a HEAD of partNumber, optionally narrowed by a client Range.
func partRequest(rangeHeader string) *http.Request {
	r := httptest.NewRequest(http.MethodHead, "/bucket/object", nil)
	if rangeHeader != "" {
		r.Header.Set("Range", rangeHeader)
	}
	return r
}

func TestPartByteRange(t *testing.T) {
	s3a := &S3ApiServer{}

	for _, withBoundaries := range []bool{true, false} {
		entry := twoPartEntry(t, withBoundaries)

		w := httptest.NewRecorder()
		start, end, errCode := s3a.partByteRange(w, partRequest(""), entry, 1)
		assert.Equal(t, s3err.ErrNone, errCode)
		assert.Equal(t, int64(0), start)
		assert.Equal(t, int64(part1Size-1), end)
		assert.Equal(t, "2", w.Header().Get(s3_constants.AmzMpPartsCount))

		w = httptest.NewRecorder()
		start, end, errCode = s3a.partByteRange(w, partRequest(""), entry, 2)
		assert.Equal(t, s3err.ErrNone, errCode)
		assert.Equal(t, int64(part1Size), start)
		assert.Equal(t, int64(part1Size+part2Size-1), end)

		// A client Range applies within the selected part
		w = httptest.NewRecorder()
		start, end, errCode = s3a.partByteRange(w, partRequest("bytes=0-1023"), entry, 2)
		assert.Equal(t, s3err.ErrNone, errCode)
		assert.Equal(t, int64(part1Size), start)
		assert.Equal(t, int64(part1Size+1023), end)

		w = httptest.NewRecorder()
		_, _, errCode = s3a.partByteRange(w, partRequest(""), entry, 3)
		assert.Equal(t, s3err.ErrInvalidPartNumber, errCode, "part beyond the object must not resolve")
	}

	// AWS answers an unsatisfiable partNumber with 416, not 400.
	assert.Equal(t, http.StatusRequestedRangeNotSatisfiable, s3err.GetAPIError(s3err.ErrInvalidPartNumber).HTTPStatusCode)
}

// Completion accepts ascending, not consecutive, part numbers.
func TestPartByteRangeSparsePartNumbers(t *testing.T) {
	s3a := &S3ApiServer{}
	entry := twoPartEntry(t, true)
	boundaries, err := json.Marshal([]PartBoundaryInfo{
		{PartNumber: 1, StartChunk: 0, EndChunk: 1, StartOffset: 0, EndOffset: part1Size},
		{PartNumber: 3, StartChunk: 1, EndChunk: 2, StartOffset: part1Size, EndOffset: part1Size + part2Size},
	})
	require.NoError(t, err)
	entry.Extended[s3_constants.SeaweedFSMultipartPartBoundaries] = boundaries

	start, end, errCode := s3a.partByteRange(httptest.NewRecorder(), partRequest(""), entry, 3)
	assert.Equal(t, s3err.ErrNone, errCode, "the uploaded part 3 must resolve")
	assert.Equal(t, int64(part1Size), start)
	assert.Equal(t, int64(part1Size+part2Size-1), end)

	_, _, errCode = s3a.partByteRange(httptest.NewRecorder(), partRequest(""), entry, 2)
	assert.Equal(t, s3err.ErrInvalidPartNumber, errCode, "part 2 was never uploaded")
}

// The stored checksum covers the whole object, so a part response must not carry it.
func TestSetResponseHeadersSkipsChecksumForPart(t *testing.T) {
	s3a := &S3ApiServer{}
	entry := twoPartEntry(t, true)
	entry.Extended[s3_constants.ExtChecksumAlgorithm] = []byte("x-amz-checksum-crc32")
	entry.Extended[s3_constants.ExtChecksumValue] = []byte("AAAAAA==")

	for query, want := range map[string]string{
		"":             "AAAAAA==",
		"partNumber=1": "",
	} {
		r := httptest.NewRequest(http.MethodHead, "/bucket/object?"+query, nil)
		r.Header.Set("X-Amz-Checksum-Mode", "ENABLED")
		w := httptest.NewRecorder()
		s3a.setResponseHeaders(w, r, entry, part1Size)
		assert.Equal(t, want, w.Header().Get("x-amz-checksum-crc32"), "query %q", query)
	}
}

// An object that was not uploaded in parts is a single part, whatever its chunks
// look like, and has no parts count.
func TestPartNumberOfAnObjectWithoutParts(t *testing.T) {
	s3a := &S3ApiServer{}
	for name, entry := range map[string]*filer_pb.Entry{
		"chunked": {
			Attributes: &filer_pb.FuseAttributes{FileSize: 20},
			Chunks:     []*filer_pb.FileChunk{{FileId: "1,a", Size: 8}, {FileId: "1,b", Offset: 8, Size: 8}, {FileId: "1,c", Offset: 16, Size: 4}},
		},
		"edited in place": {
			Attributes: &filer_pb.FuseAttributes{FileSize: 20},
			Chunks:     []*filer_pb.FileChunk{{FileId: "1,b", Offset: 8, Size: 12}, {FileId: "1,a", Size: 8}, {FileId: "1,c", Offset: 3, Size: 2}},
			Extended:   map[string][]byte{"x-amz-meta-k": []byte("v")},
		},
		"inline": {
			Attributes: &filer_pb.FuseAttributes{FileSize: 20},
			Content:    make([]byte, 20),
		},
		"remote only": {
			Attributes:  &filer_pb.FuseAttributes{FileSize: 20},
			RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 20},
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := httptest.NewRecorder()
			start, end, errCode := s3a.partByteRange(w, partRequest(""), entry, 1)
			assert.Equal(t, s3err.ErrNone, errCode)
			assert.Equal(t, int64(0), start)
			assert.Equal(t, int64(19), end)
			assert.Empty(t, w.Header().Get(s3_constants.AmzMpPartsCount))

			start, end, errCode = s3a.partByteRange(httptest.NewRecorder(), partRequest("bytes=5-9"), entry, 1)
			assert.Equal(t, s3err.ErrNone, errCode)
			assert.Equal(t, int64(5), start)
			assert.Equal(t, int64(9), end)

			_, _, errCode = s3a.partByteRange(httptest.NewRecorder(), partRequest(""), entry, 2)
			assert.Equal(t, s3err.ErrInvalidPartNumber, errCode)
		})
	}
}

func TestReadPartOneOfAnObjectWithoutParts(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	s3a := newPutTestServer(t, startFakeFiler(t, f))
	s3a.iam = &IdentityAccessManagement{}
	for body, want := range map[string]struct {
		code         int
		contentRange string
	}{
		"hello world": {http.StatusPartialContent, "bytes 0-10/11"},
		"":            {http.StatusOK, ""},
	} {
		f.put("/buckets/b", &filer_pb.Entry{Name: "o", Content: []byte(body), Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(body)), Mtime: 1700000000, Mime: "text/plain"}})
		for method, handler := range map[string]http.HandlerFunc{http.MethodGet: s3a.GetObjectHandler, http.MethodHead: s3a.HeadObjectHandler} {
			r := mux.SetURLVars(httptest.NewRequest(method, "/b/o?partNumber=1", nil), map[string]string{"bucket": "b", "object": "o"})
			w := httptest.NewRecorder()
			handler(w, r)
			require.Equal(t, want.code, w.Code, "%s of %q: %s", method, body, w.Body.String())
			assert.Equal(t, want.contentRange, w.Header().Get("Content-Range"), "%s of %q", method, body)
			assert.Equal(t, strconv.Itoa(len(body)), w.Header().Get("Content-Length"), "%s of %q", method, body)
			if method == http.MethodGet {
				assert.Equal(t, body, w.Body.String())
			}
		}
	}
}

// An empty part of an object that is not empty is not answered with the whole object.
func TestReadEmptyPartOfAnObject(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	s3a := newPutTestServer(t, startFakeFiler(t, f))
	s3a.iam = &IdentityAccessManagement{}
	f.put("/buckets/b", &filer_pb.Entry{
		Name:       "o",
		Attributes: &filer_pb.FuseAttributes{FileSize: 11, Mtime: 1700000000, Mime: "text/plain"},
		Chunks:     []*filer_pb.FileChunk{{FileId: "1,a", Size: 11}, {FileId: "1,b", Offset: 11}},
		Extended:   map[string][]byte{s3_constants.SeaweedFSMultipartPartsCount: []byte("2")},
	})
	r := mux.SetURLVars(httptest.NewRequest(http.MethodGet, "/b/o?partNumber=2", nil), map[string]string{"bucket": "b", "object": "o"})
	w := httptest.NewRecorder()
	s3a.GetObjectHandler(w, r)
	assert.Equal(t, http.StatusRequestedRangeNotSatisfiable, w.Code, w.Body.String())
}
