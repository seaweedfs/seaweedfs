package mount_write

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

func TestParse(t *testing.T) {
	e := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: 65},
		Chunks: []*filer_pb.FileChunk{{Offset: 0, Size: 16}, {Offset: 16, Size: 17}, {Offset: 33, Size: 16}, {Offset: 49, Size: 16}}}
	for _, tc := range []struct {
		wire string
		n    int64
		ok   bool
	}{
		{"0-16,33-49", 32, true}, {"65-66", 1, true}, {"16-33", 17, true}, {"49-80", 31, true},
		{"16-33,49-65", 33, false}, {"0-65", 65, false}, {"0-66", 66, false},
		{"1-16", 15, false}, {"16-32", 16, false}, {"0-16,16-33", 33, false},
		{"0-49,33-65", 81, false}, {"49-65,0-16", 32, false}, {"0-16,0-16", 32, false},
		{"65-65", 0, false}, {"65-64", 1, false}, {"66-70", 4, false}, {"65-5368709121", 5368709056, false},
		{"-1-16", 17, false}, {"00-16", 16, false}, {"0-16,", 16, false}, {"0-16", 15, false}, {"0-16", 17, false},
		{strings.Repeat("0-16,", 500), 16, false},
	} {
		if got := Parse(tc.wire, tc.n, e); (got != nil) != tc.ok {
			t.Errorf("%s (%d bytes): %v", tc.wire, tc.n, got)
		}
	}
}

func TestEligibilityAndManifestLimit(t *testing.T) {
	c := &filer_pb.FileChunk{FileId: "3,01", Size: 32, SseType: filer_pb.SSEType_SSE_S3, SseMetadata: []byte("wrapped")}
	e := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: 32}, Chunks: []*filer_pb.FileChunk{c},
		Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("base")}}
	if Eligible(e, "A") {
		t.Fatal("unknown placement")
	}
	e.Extended[s3_constants.MountSSES3LayoutKey] = Layout("A", e.Chunks)
	if !Eligible(e, "A") || Eligible(e, "B") {
		t.Fatal("collection binding")
	}
	c.FileId = "4,02"
	if Eligible(e, "A") {
		t.Fatal("copied needles with stale placement")
	}
	c.FileId = "3,01"
	c.IsChunkManifest = true
	if Eligible(e, "A") {
		t.Fatal("manifest")
	}
	c.IsChunkManifest = false
	e.Attributes.TtlSec = 60
	if Eligible(e, "A") {
		t.Fatal("expiring object")
	}
	e.Attributes.TtlSec = 0
	c.SseMetadata = nil
	if Eligible(e, "A") {
		t.Fatal("missing per-chunk metadata")
	}
	base := make([]*filer_pb.FileChunk, filer.SmallChunkManifestBatch-1)
	for i := range base {
		base[i] = c
	}
	appendOne := Ranges{{0, 1}}
	if appendOne.FitsFlat(base) || !appendOne.FitsFlat(base[:len(base)-1]) {
		t.Fatal("small-chunk limit")
	}
}
