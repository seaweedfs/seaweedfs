package mount

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestAppendedChunksOnlyForPureAppends(t *testing.T) {
	base := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{FileSize: 10},
		Chunks:     []*filer_pb.FileChunk{{FileId: "1,01", Offset: 0, Size: 10}},
	}
	with := func(size uint64, chunks ...*filer_pb.FileChunk) *filer_pb.Entry {
		return &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: size}, Chunks: chunks}
	}
	b := base.Chunks[0]
	cases := []struct {
		name  string
		entry *filer_pb.Entry
		ok    bool
	}{
		{"append", with(15, b, &filer_pb.FileChunk{FileId: "1,02", Offset: 10, Size: 5}), true},
		{"nothing new", with(10, b), false},
		{"rewrite inside", with(10, b, &filer_pb.FileChunk{FileId: "1,02", Offset: 4, Size: 2}), false},
		{"gap", with(17, b, &filer_pb.FileChunk{FileId: "1,02", Offset: 12, Size: 5}), false},
		{"base chunk gone", with(15, &filer_pb.FileChunk{FileId: "1,02", Offset: 0, Size: 15}), false},
		{"truncated after", with(12, b, &filer_pb.FileChunk{FileId: "1,02", Offset: 10, Size: 5}), false},
		{"manifest", with(15, b, &filer_pb.FileChunk{FileId: "1,02", Offset: 10, Size: 5, IsChunkManifest: true}), false},
	}
	for _, c := range cases {
		tail, ok := appendedChunks(base, c.entry)
		if ok != c.ok {
			t.Errorf("%s: ok = %v, want %v", c.name, ok, c.ok)
		}
		if ok && (len(tail) != 1 || tail[0].Offset != 0 || tail[0].Size != 5) {
			t.Errorf("%s: tail = %v, want one chunk of 5 at 0", c.name, tail)
		}
	}
}
