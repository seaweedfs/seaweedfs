package filer

import (
	"errors"
	"reflect"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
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
