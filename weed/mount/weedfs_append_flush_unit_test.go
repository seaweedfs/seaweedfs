package mount

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// An append-only handle's own chunks are placed end to end after the base in
// the order they were written, wherever the kernel put them; only what cannot
// be an append is refused.
func TestAppendedChunksPlacesOwnChunksInWriteOrder(t *testing.T) {
	base := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{FileSize: 10},
		Chunks:     []*filer_pb.FileChunk{{FileId: "1,01", Offset: 0, Size: 10, ModifiedTsNs: 1}},
	}
	with := func(size uint64, chunks ...*filer_pb.FileChunk) *filer_pb.Entry {
		return &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: size}, Chunks: chunks}
	}
	own := func(fid string, offset int64, size uint64, ts int64) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{FileId: fid, Offset: offset, Size: size, ModifiedTsNs: ts}
	}
	b := base.Chunks[0]
	type placed struct {
		fid    string
		offset int64
	}
	cases := []struct {
		name  string
		entry *filer_pb.Entry
		want  []placed // nil: refused, unless empty
		empty bool
	}{
		{"append at the base's end", with(15, b, own("1,02", 10, 5, 2)), []placed{{"1,02", 0}}, false},
		{"nothing new", with(10, b), nil, true},
		// a peer's event moved the base past the end the kernel knew
		{"at a stale offset inside the base", with(10, b, own("1,02", 4, 5, 2)), []placed{{"1,02", 0}}, false},
		{"at a stale offset, the base grown past it", with(10, b, own("1,02", 6, 4, 2)), []placed{{"1,02", 0}}, false},
		{"past the base's end", with(17, b, own("1,02", 12, 5, 2)), []placed{{"1,02", 0}}, false},
		{"two records with a peer's bytes between", with(25, b, own("1,03", 20, 5, 3), own("1,02", 10, 5, 2)), []placed{{"1,02", 0}, {"1,03", 5}}, false},
		{"base chunk gone", with(15, own("1,02", 0, 15, 2)), nil, false},
		{"size short of the chunks' end", with(12, b, own("1,02", 10, 5, 2)), nil, false},
		{"manifest", with(15, b, &filer_pb.FileChunk{FileId: "1,02", Offset: 10, Size: 5, IsChunkManifest: true}), nil, false},
		{"empty chunk", with(10, b, own("1,02", 10, 0, 2)), nil, false},
		{"own chunks overlap", with(18, b, own("1,02", 10, 5, 2), own("1,03", 13, 5, 3)), nil, false},
		{"offset order against write order", with(20, b, own("1,02", 15, 5, 2), own("1,03", 10, 5, 3)), nil, false},
	}
	for _, c := range cases {
		tail, empty, err := appendedChunks(base, c.entry)
		if empty != c.empty {
			t.Errorf("%s: empty = %v, want %v", c.name, empty, c.empty)
			continue
		}
		if c.empty {
			continue
		}
		if (err == nil) != (c.want != nil) {
			t.Errorf("%s: err = %v, want placed %v", c.name, err, c.want)
			continue
		}
		if len(tail) != len(c.want) {
			t.Errorf("%s: tail = %v, want %v", c.name, tail, c.want)
			continue
		}
		for i, w := range c.want {
			if tail[i].GetFileIdString() != w.fid || tail[i].Offset != w.offset {
				t.Errorf("%s: tail[%d] = %s at %d, want %s at %d", c.name, i, tail[i].GetFileIdString(), tail[i].Offset, w.fid, w.offset)
			}
		}
	}
}
