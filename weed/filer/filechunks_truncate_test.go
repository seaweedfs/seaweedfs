package filer

import (
	"encoding/base64"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func truncateTestChunk(key uint64, offset int64, size uint64, manifest bool) *filer_pb.FileChunk {
	return &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: key, Cookie: 1}, Offset: offset, Size: size, IsChunkManifest: manifest}
}

// A cut keeps the chunks before it, shortens the one it goes through, drops
// the ones after it, and opens a manifest it goes through so that manifest's
// chunks are cut the same way.
func TestTruncateChunks(t *testing.T) {
	held := map[uint64][]*filer_pb.FileChunk{
		9: {truncateTestChunk(4, 300, 100, false), truncateTestChunk(5, 400, 100, false), truncateTestChunk(6, 500, 100, false)},
	}
	resolve := func(m *filer_pb.FileChunk) ([]*filer_pb.FileChunk, error) {
		if chunks, ok := held[m.Fid.FileKey]; ok {
			return chunks, nil
		}
		return nil, errors.New("not a manifest of this test")
	}
	chunks := []*filer_pb.FileChunk{
		truncateTestChunk(1, 0, 100, false),
		truncateTestChunk(2, 100, 100, false),
		truncateTestChunk(3, 200, 100, false),
		truncateTestChunk(9, 300, 300, true),
		truncateTestChunk(7, 600, 100, false),
	}
	type span struct {
		key          uint64
		offset, size int64
		manifest     bool
	}
	spans := func(chunks []*filer_pb.FileChunk) (s []span) {
		for _, c := range chunks {
			s = append(s, span{c.Fid.FileKey, c.Offset, int64(c.Size), c.IsChunkManifest})
		}
		return s
	}

	got, err := TruncateChunks(chunks, 450, resolve)
	if err != nil {
		t.Fatal(err)
	}
	if want := []span{{1, 0, 100, false}, {2, 100, 100, false}, {3, 200, 100, false}, {4, 300, 100, false}, {5, 400, 50, false}}; !reflect.DeepEqual(spans(got), want) {
		t.Errorf("cut at 450 = %v, want %v", spans(got), want)
	}

	got, err = TruncateChunks([]*filer_pb.FileChunk{truncateTestChunk(1, 0, 100, false), truncateTestChunk(2, 100, 100, false)}, 150, resolve)
	if err != nil {
		t.Fatal(err)
	}
	if want := []span{{1, 0, 100, false}, {2, 100, 50, false}}; !reflect.DeepEqual(spans(got), want) {
		t.Errorf("cut at 150 = %v, want %v", spans(got), want)
	}

	if _, err := TruncateChunks([]*filer_pb.FileChunk{truncateTestChunk(8, 0, 100, true)}, 50, resolve); err == nil {
		t.Error("a manifest that cannot be read did not fail the cut")
	}
}

// An entry resized without writing its bytes is not given the MD5 of the
// content before, which the chunk keeps; inline content has its own MD5.
func TestResetResizedDigest(t *testing.T) {
	needle := util.Md5([]byte("original body 123"))
	whole := func() *filer_pb.Entry {
		chunk := truncateTestChunk(1, 0, 17, false)
		chunk.ETag = base64.StdEncoding.EncodeToString(needle)
		return &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{chunk}, Attributes: &filer_pb.FuseAttributes{FileSize: 17, Md5: needle, Mtime: 5}}
	}
	resize := func(entry *filer_pb.Entry, size uint64) string {
		entry.Chunks = CutChunksAt(entry.Chunks, int64(size))
		entry.Attributes.FileSize = size
		ResetResizedDigest(entry)
		if entry.Attributes.Md5 != nil {
			t.Errorf("size %d: MD5 kept", size)
		}
		return string(entry.Extended[s3_constants.ExtETagKey])
	}

	seen := map[string]uint64{}
	for _, size := range []uint64{3, 4, 40} {
		entry := whole()
		etag := resize(entry, size)
		if !strings.HasSuffix(etag, "-1") {
			t.Errorf("size %d: ETag %q can be taken for an MD5", size, etag)
		}
		if other, found := seen[etag]; found {
			t.Errorf("sizes %d and %d share ETag %q", size, other, etag)
		}
		seen[etag] = size
		if entry.Chunks[0].ETag != whole().Chunks[0].ETag {
			t.Errorf("size %d: the chunk lost its needle's digest", size)
		}
	}
	if etag := resize(whole(), 0); etag != "" {
		t.Errorf("emptied: ETag %q stored, want the MD5 of no bytes derived", etag)
	}
	if etag := resize(&filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}}, 40); !strings.HasSuffix(etag, "-1") {
		t.Errorf("only a hole: ETag %q", etag)
	}
	inline := &filer_pb.Entry{Content: []byte("abc"), Attributes: &filer_pb.FuseAttributes{Md5: needle}}
	if etag := resize(inline, 3); etag != "" {
		t.Errorf("inline content: ETag %q stored, want its MD5 derived", etag)
	}
}

// The cut shortens a copy of the chunk it goes through: the chunks given keep
// their sizes, as a chunk a mount handle shares with its ChunkGroup must.
func TestCutChunksAtLeavesTheChunksGiven(t *testing.T) {
	chunks := []*filer_pb.FileChunk{truncateTestChunk(1, 0, 100, false), truncateTestChunk(2, 100, 100, false), truncateTestChunk(3, 200, 100, false)}
	got := CutChunksAt(chunks, 150)
	if len(got) != 2 || got[0].Fid.FileKey != 1 || got[0].Size != 100 || got[1].Fid.FileKey != 2 || got[1].Size != 50 {
		t.Fatalf("cut at 150 = %v", got)
	}
	for i, size := range []uint64{100, 100, 100} {
		if chunks[i].Size != size {
			t.Errorf("the cut changed chunk %d it was given to %d bytes", i, chunks[i].Size)
		}
	}
}
