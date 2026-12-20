package s3api

import (
	"reflect"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// TestNewChunkUploadOption_SendsAsIs checks that a copied chunk is uploaded as
// it was read: no second encryption, and no body buffer of the chunk's size.
// operation.upload_content sends the data from the caller's slice, so a
// chunk-sized buffer here would only be memory held for nothing while
// concurrent UploadPartCopy calls are in flight (see
// https://github.com/seaweedfs/seaweedfs/issues/6541).
func TestNewChunkUploadOption_SendsAsIs(t *testing.T) {
	assign := &filer_pb.AssignVolumeResponse{
		FileId:   "1,foo",
		Location: &filer_pb.Location{Url: "127.0.0.1:8080"},
	}
	opt := newChunkUploadOption(make([]byte, 8*1024*1024), assign, false, "")
	if opt.Cipher {
		t.Errorf("Cipher must be false: chunk-copy data is already " +
			"encrypted if the source had a CipherKey")
	}
	if opt.BytesBuffer != nil {
		t.Errorf("BytesBuffer cap=%d, want none: the upload does not copy the chunk", opt.BytesBuffer.Cap())
	}
	if opt.UploadUrl != "http://127.0.0.1:8080/1,foo" {
		t.Errorf("UploadUrl = %q", opt.UploadUrl)
	}
}

// TestNewChunkUploadOption_ContentLocation checks that copied chunks record the
// destination object path, and record nothing when it is unknown.
func TestNewChunkUploadOption_ContentLocation(t *testing.T) {
	assign := &filer_pb.AssignVolumeResponse{
		FileId:   "3,01",
		Location: &filer_pb.Location{Url: "v:8080"},
	}

	want := map[string]string{"Seaweed-Content-Location": "/buckets/b/a%20b"}
	if got := newChunkUploadOption(nil, assign, false, "/buckets/b/a b").PairMap; !reflect.DeepEqual(got, want) {
		t.Errorf("PairMap = %v, want %v", got, want)
	}
	if got := newChunkUploadOption(nil, assign, false, "").PairMap; got != nil {
		t.Errorf("PairMap for unknown path = %v, want nil", got)
	}
}
