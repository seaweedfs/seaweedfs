package s3api

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

func TestCompleteMultipartUploadPreservesPartLogicalLayout(t *testing.T) {
	const etag = "5eb63bbbe01eeed093cb22bb8f5acdc3"
	for _, tc := range []struct {
		name   string
		chunks []*filer_pb.FileChunk
	}{
		{"out_of_order", []*filer_pb.FileChunk{{FileId: "3,01637037d6", Offset: 4, Size: 2}, {FileId: "3,02637037d6", Size: 4}}},
		{"overlap", []*filer_pb.FileChunk{{FileId: "3,01637037d6", Offset: 2, Size: 4, ModifiedTsNs: 1}, {FileId: "3,02637037d6", Size: 4, ModifiedTsNs: 2}}},
		{"holes", []*filer_pb.FileChunk{{FileId: "3,01637037d6", Offset: 2, Size: 1}}},
		{"all_hole", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
			s3a := newCompleteTestServer(t, f)
			uploadDir := s3a.genUploadsFolder("b") + "/u1"
			f.entries[uploadDir] = map[string]*filer_pb.Entry{}
			f.put(uploadDir, &filer_pb.Entry{Name: "0001.part", Attributes: &filer_pb.FuseAttributes{FileSize: multiPartMinSize}, Chunks: tc.chunks, Extended: map[string][]byte{s3_constants.ExtETagKey: []byte(etag)}})
			f.put(uploadDir, &filer_pb.Entry{Name: "0002.part", Attributes: &filer_pb.FuseAttributes{FileSize: 4}, Chunks: []*filer_pb.FileChunk{{FileId: "3,03637037d6", Offset: 1, Size: 2}}, Extended: map[string][]byte{s3_constants.ExtETagKey: []byte(etag)}})
			input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin"), UploadId: aws.String("u1")}
			parts := &CompleteMultipartUpload{Parts: []CompletedPart{{PartNumber: 1, ETag: etag}, {PartNumber: 2, ETag: etag}}}
			_, code := s3a.completeMultipartUpload(httptest.NewRequest("POST", "/b/a.bin?uploadId=u1", nil), input, parts)
			if code != s3err.ErrNone {
				t.Fatalf("complete: %v", code)
			}
			got := f.entries[s3a.bucketDir("b")]["a.bin"]
			if got == nil || got.GetAttributes().GetFileSize() != multiPartMinSize+4 {
				t.Fatalf("wrong logical size: %v", got)
			}
			if len(got.Chunks) != len(tc.chunks)+1 {
				t.Fatalf("wrong chunk count: %d", len(got.Chunks))
			}
			for i, source := range tc.chunks {
				dest := got.Chunks[i]
				if dest.Offset != source.Offset || dest.Size != source.Size || dest.ModifiedTsNs != source.ModifiedTsNs || dest.GetFileIdString() != source.GetFileIdString() {
					t.Errorf("part 1 chunk %d changed layout: %v", i, dest)
				}
			}
			if last := got.Chunks[len(got.Chunks)-1]; last.Offset != multiPartMinSize+1 || last.Size != 2 {
				t.Errorf("part 2 rebased incorrectly: %v", last)
			}
			// The real read planner must select the same bytes after completion.
			before, err := filer.ViewFromChunks(context.Background(), nil, tc.chunks, 0, 6)
			if err != nil {
				t.Fatal(err)
			}
			after, err := filer.ViewFromChunks(context.Background(), nil, got.Chunks, 0, 6)
			if err != nil {
				t.Fatal(err)
			}
			b, a := before.Front(), after.Front()
			for b != nil && a != nil {
				if b.StartOffset != a.StartOffset || b.StopOffset != a.StopOffset || b.Value.FileId != a.Value.FileId || b.Value.OffsetInChunk != a.Value.OffsetInChunk {
					t.Fatalf("read view changed: before=%+v after=%+v", b, a)
				}
				b, a = b.Next, a.Next
			}
			if b != nil || a != nil {
				t.Fatal("read view count changed")
			}
		})
	}
}

func TestCompleteMultipartUploadRejectsHoleOnlyObject(t *testing.T) {
	const etag = "5eb63bbbe01eeed093cb22bb8f5acdc3"
	for _, sizes := range [][]uint64{{4}, {multiPartMinSize, 4}} {
		f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
		s3a := newCompleteTestServer(t, f)
		uploadDir := s3a.genUploadsFolder("b") + "/u1"
		f.entries[uploadDir] = map[string]*filer_pb.Entry{}
		parts := &CompleteMultipartUpload{}
		for i, size := range sizes {
			f.put(uploadDir, &filer_pb.Entry{Name: fmt.Sprintf("%04d.part", i+1), Attributes: &filer_pb.FuseAttributes{FileSize: size}, Extended: map[string][]byte{s3_constants.ExtETagKey: []byte(etag)}})
			parts.Parts = append(parts.Parts, CompletedPart{PartNumber: i + 1, ETag: etag})
		}
		input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin"), UploadId: aws.String("u1")}
		_, code := s3a.completeMultipartUpload(httptest.NewRequest("POST", "/b/a.bin?uploadId=u1", nil), input, parts)
		if code != s3err.ErrInvalidPart {
			t.Errorf("%d hole-only parts: got %v, want InvalidPart", len(sizes), code)
		}
		if got := f.entries[s3a.bucketDir("b")]["a.bin"]; got != nil {
			t.Errorf("%d hole-only parts committed an object GET cannot serve: %v", len(sizes), got)
		}
	}
}
