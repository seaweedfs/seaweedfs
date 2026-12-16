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

func TestRejectIncompleteLayout(t *testing.T) {
	entry := func(chunks ...*filer_pb.FileChunk) *filer_pb.Entry {
		return &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: 48}, Chunks: chunks}
	}
	first := &filer_pb.FileChunk{Size: 16}
	last := &filer_pb.FileChunk{Offset: 16, Size: 32}
	for name, e := range map[string]*filer_pb.Entry{
		"nil":                nil,
		"missing attributes": {},
		"missing chunk":      entry(nil, last),
		"gap":                entry(&filer_pb.FileChunk{Size: 8}, last),
		"overlap":            entry(&filer_pb.FileChunk{Size: 17}, last),
		"short tail":         entry(first, &filer_pb.FileChunk{Offset: 16, Size: 31}),
		"zero size":          entry(first, &filer_pb.FileChunk{Offset: 16}, last),
		"oversized":          entry(first, &filer_pb.FileChunk{Offset: 16, Size: ^uint64(0)}),
	} {
		t.Run(name, func(t *testing.T) {
			if Parse("0-16", 16, e) != nil || Eligible(e, "A") {
				t.Fatal("accepted an incomplete layout")
			}
		})
	}
	if Layout("A", []*filer_pb.FileChunk{nil}) != nil {
		t.Fatal("computed a layout marker for a missing chunk")
	}
}

func TestEligibility(t *testing.T) {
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
}

func TestFitsFlat(t *testing.T) {
	const small, mb = 64 << 10, 1 << 20
	const limit = filer.SmallChunkManifestBatch
	const end = (limit - 1) * small
	var base []*filer_pb.FileChunk
	for i := 0; i < limit-1; i++ {
		base = append(base, &filer_pb.FileChunk{Offset: int64(i * small), Size: small})
	}
	separated := append(base, &filer_pb.FileChunk{Offset: end, Size: mb})
	for _, tc := range []struct {
		name   string
		chunks []*filer_pb.FileChunk
		ranges Ranges
		want   bool
	}{
		{"replace one", base, Ranges{{11 * small, 12 * small}}, true},
		{"replace two disjoint", base, Ranges{{0, small}, {end - small, end}}, true},
		{"append below limit", base[:limit-2], Ranges{{end - small, end}}, true},
		{"append at limit", base, Ranges{{end, end + small}}, false},
		{"large chunk breaks run", separated, Ranges{{end + mb, end + mb + small}}, true},
		{"large upload with a tail", base, Ranges{{end, end + mb + small}}, true},
		{"replace and append at limit", base, Ranges{{0, small}, {end, end + small}}, false},
		{"missing retained chunk", []*filer_pb.FileChunk{nil}, Ranges{{end, end + small}}, false},
		{"partial replacement", base, Ranges{{0, small - 1}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.ranges.FitsFlat(tc.chunks); got != tc.want {
				t.Fatalf("FitsFlat = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestFitsFlatTotalLimit(t *testing.T) {
	var end int64
	base := make([]*filer_pb.FileChunk, filer.ManifestBatch-1)
	for i := range base {
		size := uint64(64 << 10)
		if i%128 == 0 {
			size = 2 << 20 // Separate the small runs and retain one large chunk.
		}
		base[i] = &filer_pb.FileChunk{Offset: end, Size: size}
		end += int64(size)
	}
	replace := Ranges{{base[1].Offset, base[2].Offset}}
	appendOne := Ranges{{end, end + 1}}
	if !replace.FitsFlat(base) || appendOne.FitsFlat(base) {
		t.Fatal("expected only the append to reach the total chunk limit")
	}
}
