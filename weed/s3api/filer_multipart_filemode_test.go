package s3api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

func TestCompleteMultipartUploadFileMode(t *testing.T) {
	tests := []struct {
		name            string
		versioning      string
		defaultFileMode uint32
		cannedACL       string
		useCreateFlow   bool
		wantMode        uint32
	}{
		{
			name:          "non-versioned defaults to 0660",
			useCreateFlow: true,
			wantMode:      defaultFileMode,
		},
		{
			name:            "non-versioned respects configured defaultFileMode",
			defaultFileMode: 0644,
			useCreateFlow:   true,
			wantMode:        0644,
		},
		{
			name:            "non-versioned legacy upload without stored mode respects defaultFileMode",
			defaultFileMode: 0644,
			useCreateFlow:   false,
			wantMode:        0644,
		},
		{
			name:            "versioned respects configured defaultFileMode",
			versioning:      s3_constants.VersioningEnabled,
			defaultFileMode: 0644,
			useCreateFlow:   true,
			wantMode:        0644,
		},
		{
			name:            "suspended versioning respects configured defaultFileMode",
			versioning:      s3_constants.VersioningSuspended,
			defaultFileMode: 0644,
			useCreateFlow:   true,
			wantMode:        0644,
		},
		{
			name:            "canned ACL public-read from CreateMultipartUpload overrides default",
			defaultFileMode: 0660,
			cannedACL:       s3_constants.CannedAclPublicRead,
			useCreateFlow:   true,
			wantMode:        0644,
		},
		{
			name:            "canned ACL public-read-write from CreateMultipartUpload overrides default",
			defaultFileMode: 0644,
			cannedACL:       s3_constants.CannedAclPublicReadWrite,
			useCreateFlow:   true,
			wantMode:        0666,
		},
		{
			name:            "canned ACL private from CreateMultipartUpload uses 0660",
			defaultFileMode: 0644,
			cannedACL:       s3_constants.CannedAclPrivate,
			useCreateFlow:   true,
			wantMode:        defaultFileMode,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
			s3a := newCompleteTestServer(t, f)
			s3a.option.DefaultFileMode = tt.defaultFileMode
			if tt.versioning != "" {
				s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: tt.versioning})
			}

			uploadID := "u1"
			if tt.useCreateFlow {
				createReq := httptest.NewRequest(http.MethodPost, "/b/a.bin?uploads", nil)
				createReq.Header.Set(s3_constants.AmzAccountId, "100000000001")
				if tt.cannedACL != "" {
					createReq.Header.Set(s3_constants.AmzCannedAcl, tt.cannedACL)
				}
				initOut, code := s3a.createMultipartUpload(createReq, &s3.CreateMultipartUploadInput{
					Bucket: aws.String("b"),
					Key:    aws.String("a.bin"),
				})
				if code != s3err.ErrNone || initOut == nil {
					t.Fatalf("createMultipartUpload code = %v, want ErrNone", s3err.GetAPIError(code).Code)
				}
				uploadID = aws.StringValue(initOut.UploadId)
				f.put(s3a.genUploadsFolder("b")+"/"+uploadID, &filer_pb.Entry{
					Name:       "0001.part",
					Attributes: &filer_pb.FuseAttributes{FileSize: 11},
					Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 11}},
					Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("5eb63bbbe01eeed093cb22bb8f5acdc3")},
				})
			}

			input := &s3.CompleteMultipartUploadInput{
				Bucket:   aws.String("b"),
				Key:      aws.String("a.bin"),
				UploadId: aws.String(uploadID),
			}
			parts := &CompleteMultipartUpload{
				Parts: []CompletedPart{{PartNumber: 1, ETag: `"5eb63bbbe01eeed093cb22bb8f5acdc3"`}},
			}
			out, code := s3a.completeMultipartUpload(
				httptest.NewRequest(http.MethodPost, "/b/a.bin?uploadId="+uploadID, nil),
				input,
				parts,
			)
			if code != s3err.ErrNone || out == nil {
				t.Fatalf("completeMultipartUpload code = %v, want ErrNone", s3err.GetAPIError(code).Code)
			}

			var entry *filer_pb.Entry
			if tt.versioning == s3_constants.VersioningEnabled {
				versionsDir := s3a.bucketDir("b") + "/a.bin" + s3_constants.VersionsFolder
				for _, e := range f.entries[versionsDir] {
					if e != nil && !e.IsDirectory {
						entry = e
						break
					}
				}
			} else {
				entry = f.entries[s3a.bucketDir("b")]["a.bin"]
			}
			if entry == nil || entry.Attributes == nil {
				t.Fatalf("finalized object entry not found")
			}
			if got := entry.Attributes.FileMode; got != tt.wantMode {
				t.Errorf("FileMode = %#o, want %#o", got, tt.wantMode)
			}
			for _, key := range []string{s3_constants.ExtMultipartFileMode, s3_constants.ExtMultipartInitiator} {
				if _, leaked := entry.Extended[key]; leaked {
					t.Errorf("internal %s key leaked onto finalized object", key)
				}
			}
		})
	}
}

func TestMultipartFileModeKeyHiddenFromObjectHeaders(t *testing.T) {
	w := httptest.NewRecorder()
	setStoredObjectHeaders(w, &filer_pb.Entry{Extended: map[string][]byte{
		s3_constants.ExtMultipartFileMode: []byte("660"),
	}})
	if got := w.Header().Get(s3_constants.ExtMultipartFileMode); got != "" {
		t.Errorf("%s answered as a response header: %q", s3_constants.ExtMultipartFileMode, got)
	}
}
