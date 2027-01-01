package s3api

import (
	"bytes"
	"encoding/base64"
	"hash/crc32"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/minio/crc64nvme"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

func makeCRC64NVMEPartEntry(data []byte) *filer_pb.Entry {
	sum := crc64nvme.New()
	sum.Write(data)
	return &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(data))},
		Extended: map[string][]byte{
			s3_constants.ExtChecksumAlgorithm: []byte(s3_constants.AmzChecksumCRC64NVME),
			s3_constants.ExtChecksumValue:     []byte(base64.StdEncoding.EncodeToString(sum.Sum(nil))),
		},
	}
}

func makeCRC32PartEntry(data []byte) *filer_pb.Entry {
	sum := crc32.NewIEEE()
	sum.Write(data)
	return &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(data))},
		Extended: map[string][]byte{
			s3_constants.ExtChecksumAlgorithm: []byte(s3_constants.AmzChecksumCRC32),
			s3_constants.ExtChecksumValue:     []byte(base64.StdEncoding.EncodeToString(sum.Sum(nil))),
		},
	}
}

// Tests the FULL_OBJECT checksum of a multipart upload equals the CRC64NVME of the concatenated
// part data, with no composite "-N" suffix.
func TestComputeFullObjectChecksumCRC64NVME(t *testing.T) {
	parts := [][]byte{
		bytes.Repeat([]byte("a"), 5*1024*1024),
		bytes.Repeat([]byte("b"), 5*1024*1024),
		[]byte("tail part, smaller than the rest"),
	}

	partEntries := map[int][]*filer_pb.Entry{}
	var whole []byte
	completed := []int{}
	for i, data := range parts {
		partNumber := i + 1
		partEntries[partNumber] = []*filer_pb.Entry{makeCRC64NVMEPartEntry(data)}
		completed = append(completed, partNumber)
		whole = append(whole, data...)
	}

	got, err := computeFullObjectChecksum(s3_constants.AmzChecksumCRC64NVME, partEntries, completed)
	if err != nil {
		t.Fatalf("computeFullObjectChecksum: %v", err)
	}

	wholeSum := crc64nvme.New()
	wholeSum.Write(whole)
	expected := base64.StdEncoding.EncodeToString(wholeSum.Sum(nil))

	if got != expected {
		t.Fatalf("full object checksum = %q, want %q", got, expected)
	}
	if bytes.ContainsRune([]byte(got), '-') {
		t.Fatalf("full object checksum must not carry a -N suffix: %q", got)
	}
}

// Tests the FULL_OBJECT checksum of a multipart upload equals the CRC32 of the concatenated
// part data, with no composite "-N" suffix.
func TestComputeFullObjectChecksumCRC32(t *testing.T) {
	parts := [][]byte{
		bytes.Repeat([]byte("a"), 5*1024*1024),
		bytes.Repeat([]byte("b"), 5*1024*1024),
		[]byte("tail part, smaller than the rest"),
	}

	partEntries := map[int][]*filer_pb.Entry{}
	var whole []byte
	completed := []int{}
	for i, data := range parts {
		partNumber := i + 1
		partEntries[partNumber] = []*filer_pb.Entry{makeCRC32PartEntry(data)}
		completed = append(completed, partNumber)
		whole = append(whole, data...)
	}

	got, err := computeFullObjectChecksum(s3_constants.AmzChecksumCRC32, partEntries, completed)
	if err != nil {
		t.Fatalf("computeFullObjectChecksum: %v", err)
	}

	wholeSum := crc32.NewIEEE()
	wholeSum.Write(whole)
	expected := base64.StdEncoding.EncodeToString(wholeSum.Sum(nil))

	if got != expected {
		t.Fatalf("full object checksum = %q, want %q", got, expected)
	}
	if bytes.ContainsRune([]byte(got), '-') {
		t.Fatalf("full object checksum must not carry a -N suffix: %q", got)
	}
}

func TestResolveMultipartChecksumType(t *testing.T) {
	cases := []struct {
		name      string
		algo      ChecksumAlgorithm
		requested string
		want      string
		wantErr   bool
	}{
		{"crc64 default full", ChecksumAlgorithmCRC64NVMe, "", s3_constants.ChecksumTypeFullObject, false},
		{"crc64 explicit full", ChecksumAlgorithmCRC64NVMe, s3_constants.ChecksumTypeFullObject, s3_constants.ChecksumTypeFullObject, false},
		{"crc64 composite rejected", ChecksumAlgorithmCRC64NVMe, s3_constants.ChecksumTypeComposite, "", true},
		{"crc32 default composite", ChecksumAlgorithmCRC32, "", s3_constants.ChecksumTypeComposite, false},
		{"crc32 explicit composite", ChecksumAlgorithmCRC32, s3_constants.ChecksumTypeComposite, s3_constants.ChecksumTypeComposite, false},
		{"crc32 explicit full", ChecksumAlgorithmCRC32, s3_constants.ChecksumTypeFullObject, s3_constants.ChecksumTypeFullObject, false},
		{"crc32c explicit full", ChecksumAlgorithmCRC32C, s3_constants.ChecksumTypeFullObject, s3_constants.ChecksumTypeFullObject, false},
		{"sha256 default composite", ChecksumAlgorithmSHA256, "", s3_constants.ChecksumTypeComposite, false},
		{"sha256 full rejected", ChecksumAlgorithmSHA256, s3_constants.ChecksumTypeFullObject, "", true},
		{"invalid checksum type", ChecksumAlgorithmCRC64NVMe, "bogus", "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveMultipartChecksumType(tc.algo, tc.requested)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

// CompleteMultipartUpload returns the object checksum in the XML body, where the
// AWS SDKs read it from — not as an HTTP response header.
func TestCompleteMultipartUploadResultChecksumXML(t *testing.T) {
	result := &CompleteMultipartUploadResult{
		ETag:         aws.String("\"etag-1\""),
		ChecksumType: s3_constants.ChecksumTypeComposite,
	}
	result.SetChecksum(s3_constants.AmzChecksumCRC32C, "fx4FQw==-1")

	encoded := string(s3err.EncodeXMLResponse(result))
	for _, want := range []string{
		"<ChecksumCRC32C>fx4FQw==-1</ChecksumCRC32C>",
		"<ChecksumType>COMPOSITE</ChecksumType>",
	} {
		if !strings.Contains(encoded, want) {
			t.Fatalf("response %q does not contain %q", encoded, want)
		}
	}
	if strings.Contains(encoded, "<ChecksumCRC32>") {
		t.Fatalf("response %q carries an unrequested algorithm", encoded)
	}
}

// A retried CompleteMultipartUpload rebuilds the response from the committed
// entry, so it must repeat the checksum the first attempt returned.
func TestCompleteMultipartResultChecksumFromEntry(t *testing.T) {
	input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("bucket"), Key: aws.String("key")}
	entry := &filer_pb.Entry{Extended: map[string][]byte{
		s3_constants.ExtChecksumAlgorithm: []byte(s3_constants.AmzChecksumCRC32C),
		s3_constants.ExtChecksumValue:     []byte("fx4FQw==-1"),
		s3_constants.ExtChecksumType:      []byte(s3_constants.ChecksumTypeComposite),
	}}

	result := (&S3ApiServer{}).completeMultipartResult(httptest.NewRequest(http.MethodPost, "/bucket/key", nil), input, "\"etag-1\"", entry)
	if result.ChecksumCRC32C != "fx4FQw==-1" {
		t.Fatalf("ChecksumCRC32C = %q, want %q", result.ChecksumCRC32C, "fx4FQw==-1")
	}
	if result.ChecksumType != s3_constants.ChecksumTypeComposite {
		t.Fatalf("ChecksumType = %q, want %q", result.ChecksumType, s3_constants.ChecksumTypeComposite)
	}
}

// CreateMultipartUpload echoes the algorithm and type it recorded, so a client
// can tell which checksum the upload will be completed with.
func TestCreateMultipartUploadResultChecksumHeaders(t *testing.T) {
	result := &InitiateMultipartUploadResult{
		ChecksumAlgorithm: "CRC32C",
		ChecksumType:      s3_constants.ChecksumTypeComposite,
	}
	if encoded := string(s3err.EncodeXMLResponse(result)); strings.Contains(encoded, "Checksum") {
		t.Fatalf("response %q carries checksum members in the XML body", encoded)
	}
}

// A client may send the composite object checksum with or without the "-N"
// part-count suffix (minio-go sends the bare form); both must match.
func TestMatchesObjectChecksum(t *testing.T) {
	for _, tc := range []struct {
		provided string
		computed string
		want     bool
	}{
		{"hSEgHA==-1", "hSEgHA==-1", true},
		{"hSEgHA==", "hSEgHA==-1", true},
		{"hSEgHA==-2", "hSEgHA==-1", false},
		{"AAAAAA==", "hSEgHA==-1", false},
		{"fx4FQw==", "fx4FQw==", true},
		{"fx4FQw==-1", "fx4FQw==", false},
		{"", "hSEgHA==-1", false},
	} {
		if got := matchesObjectChecksum(tc.provided, tc.computed); got != tc.want {
			t.Errorf("matchesObjectChecksum(%q, %q) = %v, want %v", tc.provided, tc.computed, got, tc.want)
		}
	}
}

// Parts of an upload created without an algorithm each hold a CRC64NVME, so
// the object gets their combination and an object checksum sent with the
// completion is checked against it.
func TestCompleteMultipartUploadWithoutAlgorithmCombinesPartCRC64NVME(t *testing.T) {
	part := makeCRC64NVMEPartEntry([]byte("hello world"))
	want := string(part.Extended[s3_constants.ExtChecksumValue])
	for _, tc := range []struct {
		name   string
		header string
		code   s3err.ErrorCode
	}{
		{"no object checksum", "", s3err.ErrNone},
		{"matching object checksum", want, s3err.ErrNone},
		{"mismatched object checksum", "AAAAAAAAAAA=", s3err.ErrBadDigest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
			s3a := newCompleteTestServer(t, f)
			stored := f.entries[s3a.genUploadsFolder("b")+"/u1"]["0001.part"]
			stored.Extended[s3_constants.ExtChecksumAlgorithm] = part.Extended[s3_constants.ExtChecksumAlgorithm]
			stored.Extended[s3_constants.ExtChecksumValue] = part.Extended[s3_constants.ExtChecksumValue]

			r := httptest.NewRequest(http.MethodPost, "/b/a.bin?uploadId=u1", nil)
			if tc.header != "" {
				r.Header.Set(s3_constants.AmzChecksumCRC64NVME, tc.header)
			}
			input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin"), UploadId: aws.String("u1")}
			parts := &CompleteMultipartUpload{Parts: []CompletedPart{{PartNumber: 1, ETag: `"5eb63bbbe01eeed093cb22bb8f5acdc3"`}}}
			output, code := s3a.completeMultipartUpload(r, input, parts)
			if code != tc.code {
				t.Fatalf("code = %v, want %v", s3err.GetAPIError(code).Code, s3err.GetAPIError(tc.code).Code)
			}
			if code != s3err.ErrNone {
				return
			}
			if output.ChecksumCRC64NVME != want || output.ChecksumType != s3_constants.ChecksumTypeFullObject {
				t.Errorf("result checksum = %q %q, want %q %s", output.ChecksumCRC64NVME, output.ChecksumType, want, s3_constants.ChecksumTypeFullObject)
			}
			entry := f.entries[s3a.bucketDir("b")]["a.bin"]
			if entry == nil || string(entry.Extended[s3_constants.ExtChecksumValue]) != want ||
				string(entry.Extended[s3_constants.ExtChecksumType]) != s3_constants.ChecksumTypeFullObject {
				t.Errorf("object entry = %v, want a FULL_OBJECT CRC64NVME %q", entry, want)
			}
		})
	}
}

// S3 refuses the completion checksum of a newer algorithm that the upload was
// not created with, and ignores that of an older one.
func TestCompleteMultipartUploadWithUndeclaredChecksum(t *testing.T) {
	for _, entry := range checksumHeaders {
		want := s3err.ErrInvalidRequest
		switch entry.alg {
		case ChecksumAlgorithmCRC32, ChecksumAlgorithmCRC32C, ChecksumAlgorithmCRC64NVMe, ChecksumAlgorithmSHA1, ChecksumAlgorithmSHA256:
			want = s3err.ErrNone
		}
		for _, inQuery := range []bool{false, true} {
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
			s3a := newCompleteTestServer(t, f)
			r := httptest.NewRequest(http.MethodPost, "/b/a.bin?uploadId=u1", nil)
			if inQuery {
				r.URL.RawQuery += "&" + entry.header + "=AAAA"
			} else {
				r.Header.Set(entry.header, "AAAA")
			}
			input, parts := completionOfU1()
			if _, code := s3a.completeMultipartUpload(r, input, parts); code != want {
				t.Errorf("%s, in query %v: code = %v, want %v", entry.header, inQuery, s3err.GetAPIError(code).Code, s3err.GetAPIError(want).Code)
			}
			if stored := f.entries[s3a.bucketDir("b")]["a.bin"] != nil; stored != (want == s3err.ErrNone) {
				t.Errorf("%s, in query %v: object stored %v", entry.header, inQuery, stored)
			}
		}
	}
}

// An object checksum is compared with that of the upload, so one of another
// algorithm cannot match, whether or not the right one comes with it. The same
// goes for the part checksums that a COMPOSITE upload needs.
func TestCompleteMultipartUploadWithChecksumOfAnotherAlgorithm(t *testing.T) {
	stored := makeCRC32PartEntry([]byte("hello world"))
	crc32Value := string(stored.Extended[s3_constants.ExtChecksumValue])
	header := func(values ...string) func(*http.Request, *CompleteMultipartUpload) {
		return func(r *http.Request, _ *CompleteMultipartUpload) {
			for i := 0; i < len(values); i += 2 {
				r.Header.Set(values[i], values[i+1])
			}
		}
	}
	for _, tc := range []struct {
		name         string
		checksumType string
		edit         func(*http.Request, *CompleteMultipartUpload)
		code         s3err.ErrorCode
	}{
		{"none", s3_constants.ChecksumTypeFullObject, header(), s3err.ErrNone},
		{"own", s3_constants.ChecksumTypeFullObject, header(s3_constants.AmzChecksumCRC32, crc32Value), s3err.ErrNone},
		{"other", s3_constants.ChecksumTypeFullObject, header(s3_constants.AmzChecksumSHA256, "AAAA"), s3err.ErrBadDigest},
		{"other in the query", s3_constants.ChecksumTypeFullObject, func(r *http.Request, _ *CompleteMultipartUpload) {
			r.URL.RawQuery += "&x-amz-checksum-crc64nvme=AAAA"
		}, s3err.ErrBadDigest},
		{"own and other", s3_constants.ChecksumTypeFullObject, header(s3_constants.AmzChecksumCRC32, crc32Value, s3_constants.AmzChecksumCRC32C, "AAAA"), s3err.ErrBadDigest},
		{"composite, own", s3_constants.ChecksumTypeComposite, func(_ *http.Request, parts *CompleteMultipartUpload) {
			parts.Parts[0].ChecksumCRC32 = crc32Value
		}, s3err.ErrNone},
		{"composite, other", s3_constants.ChecksumTypeComposite, func(r *http.Request, parts *CompleteMultipartUpload) {
			parts.Parts[0].ChecksumCRC32 = crc32Value
			r.Header.Set(s3_constants.AmzChecksumSHA256, "AAAA")
		}, s3err.ErrBadDigest},
		{"composite, part without any", s3_constants.ChecksumTypeComposite, header(), s3err.ErrInvalidRequest},
		{"composite, part with other", s3_constants.ChecksumTypeComposite, func(_ *http.Request, parts *CompleteMultipartUpload) {
			parts.Parts[0].ChecksumSHA256 = "AAAA"
		}, s3err.ErrBadDigest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
			s3a := newCompleteTestServer(t, f)
			uploads := s3a.genUploadsFolder("b")
			upload := f.entries[uploads]["u1"]
			upload.Extended[s3_constants.ExtChecksumAlgorithm] = []byte(s3_constants.AmzChecksumCRC32)
			upload.Extended[s3_constants.ExtChecksumType] = []byte(tc.checksumType)
			part := f.entries[uploads+"/u1"]["0001.part"]
			part.Extended[s3_constants.ExtChecksumAlgorithm] = stored.Extended[s3_constants.ExtChecksumAlgorithm]
			part.Extended[s3_constants.ExtChecksumValue] = stored.Extended[s3_constants.ExtChecksumValue]

			r := httptest.NewRequest(http.MethodPost, "/b/a.bin?uploadId=u1", nil)
			input, parts := completionOfU1()
			tc.edit(r, parts)
			if _, code := s3a.completeMultipartUpload(r, input, parts); code != tc.code {
				t.Errorf("code = %v, want %v", s3err.GetAPIError(code).Code, s3err.GetAPIError(tc.code).Code)
			}
			if object := f.entries[s3a.bucketDir("b")]["a.bin"]; (object != nil) != (tc.code == s3err.ErrNone) {
				t.Errorf("object = %v after %v", object, s3err.GetAPIError(tc.code).Code)
			}
		})
	}
}
