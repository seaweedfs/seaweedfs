package s3api

import (
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// Every UploadPart and UploadPartCopy attempt is an entry of the upload
// directory, so it can hold more entries than one listing of
// MaxS3MultipartParts+1 returns. Completion must still find the parts that
// sort after the first page: here 10,001 attempts the completion does not use
// (parts 1 to 9997, part 1 five times) sort before parts 9998 and 9999.
func TestCompleteMultipartUploadReadsEveryAttempt(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	s3a := newFailoverTestServer(t, startFakeFiler(t, f))
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b"})
	uploadsDir := s3a.genUploadsFolder("b")
	f.put(uploadsDir, &filer_pb.Entry{
		Name:        "u1",
		IsDirectory: true,
		Extended:    map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte("a.bin")},
	})
	attempt := func(name string, fileKey int) string {
		etag := fmt.Sprintf("%032x", fileKey)
		f.put(uploadsDir+"/u1", &filer_pb.Entry{
			Name:       name,
			Attributes: &filer_pb.FuseAttributes{FileSize: multiPartMinSize},
			Chunks:     []*filer_pb.FileChunk{{FileId: fmt.Sprintf("3,%x637037d6", fileKey), Size: multiPartMinSize}},
			Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte(etag)},
		})
		return etag
	}
	for part := 1; part <= 9997; part++ {
		attempt(fmt.Sprintf("%04d_a.part", part), part)
	}
	for i := 1; i <= 4; i++ {
		attempt(fmt.Sprintf("0001_retry%d.part", i), 20000+i)
	}
	completed := &CompleteMultipartUpload{Parts: []CompletedPart{
		{PartNumber: 9998, ETag: `"` + attempt("9998_a.part", 9998) + `"`},
		{PartNumber: 9999, ETag: `"` + attempt("9999_a.part", 9999) + `"`},
	}}
	// One listing returns MaxS3MultipartParts+1 entries.
	if got, want := len(f.entries[uploadsDir+"/u1"]), s3_constants.MaxS3MultipartParts+1+2; got != want {
		t.Fatalf("upload directory holds %d entries, want %d: one full listing before the completed parts", got, want)
	}

	input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin"), UploadId: aws.String("u1")}
	if _, code := s3a.completeMultipartUpload(httptest.NewRequest("POST", "/b/a.bin?uploadId=u1", nil), input, completed); code != s3err.ErrNone {
		t.Fatalf("complete = %v, want success: parts 9998 and 9999 are in the upload", s3err.GetAPIError(code).Code)
	}
	entry := f.entries[s3a.bucketDir("b")]["a.bin"]
	if entry == nil || len(entry.Chunks) != 2 ||
		entry.Chunks[0].GetFileIdString() != fmt.Sprintf("3,%x637037d6", 9998) ||
		entry.Chunks[1].GetFileIdString() != fmt.Sprintf("3,%x637037d6", 9999) {
		t.Fatalf("object = %v, want the chunks of parts 9998 and 9999", entry)
	}
}

// A completion must list at least one part; the upload it names is untouched.
func TestCompleteMultipartUploadWithoutParts(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	s3a := newFailoverTestServer(t, startFakeFiler(t, f))
	uploadsDir := s3a.genUploadsFolder("b")
	f.put(uploadsDir, &filer_pb.Entry{Name: "u1", IsDirectory: true, Extended: map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte("a.bin")}})
	f.put(uploadsDir+"/u1", &filer_pb.Entry{Name: "0001_a.part", Attributes: &filer_pb.FuseAttributes{FileSize: 1}})
	input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin"), UploadId: aws.String("u1")}
	_, code := s3a.completeMultipartUpload(httptest.NewRequest("POST", "/b/a.bin?uploadId=u1", nil), input, &CompleteMultipartUpload{})
	if code != s3err.ErrMalformedXML {
		t.Fatalf("complete = %v, want MalformedXML", s3err.GetAPIError(code).Code)
	}
	if f.entries[uploadsDir]["u1"] == nil || f.entries[uploadsDir+"/u1"]["0001_a.part"] == nil || f.entries[s3a.bucketDir("b")]["a.bin"] != nil {
		t.Fatalf("entries = %v, want the upload and its part kept and no object", f.entries)
	}
}
