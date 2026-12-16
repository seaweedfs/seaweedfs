package mount

import (
	"bytes"
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestIncrementalSSES3SharedPage(t *testing.T) {
	wfs, _, gw := newCSISSES3TestMount(t)
	const key = "/b/pvc1/edge"
	const etag = "\"base\""
	old := bytes.Repeat([]byte{9}, 111)
	iv := make([]byte, 16)
	gw.objects[key] = encryptedFakeObject{ciphertext: gw.cryptCTR(iv, old), iv: iv, etag: etag}
	base := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: 111}, Chunks: []*filer_pb.FileChunk{
		{Offset: 0, Size: 17}, {Offset: 17, Size: 64}, {Offset: 81, Size: 30},
	}}
	s := &sseCSIStage{data: sseStageFile{dir: t.TempDir()}, base: base, baseSize: 111, baseETag: etag}
	defer s.data.close()
	ctx := context.Background()
	s.startRanges(wfs.option.SSES3Reader, "/buckets"+key)
	expected := append(bytes.Clone(old), 0, 0, 0, 7)
	for _, at := range []int64{114, 2, 88} {
		if err := s.writeAt(ctx, []byte{7}, at); err != nil {
			t.Fatal(err)
		}
		expected[at] = 7
	}
	b := make([]byte, len(expected))
	if _, err := s.readAt(ctx, b, 0); err != nil || !bytes.Equal(b, expected) {
		t.Fatalf("mixed staged read: %v", err)
	}
	// The first replacement ends mid-CTR-block. A full upload must fill
	// the cold gap, even though the same page already contains dirty bytes.
	if rs, n := s.planRanges(); rs != nil || n != int64(len(expected)) {
		t.Fatal("unsafe split")
	}
	if err := s.materialize(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.data.ReadAt(b, 0); err != nil || !bytes.Equal(b, expected) {
		t.Fatalf("bad materialization: %v", err)
	}
}

func TestIncrementalSSES3ReadCleanRun(t *testing.T) {
	wfs, _, gw := newCSISSES3TestMount(t)
	const key = "/b/pvc1/run"
	const etag = "\"run\""
	old := make([]byte, 64)
	for i := range old {
		old[i] = byte(i)
	}
	iv := make([]byte, 16)
	gw.objects[key] = encryptedFakeObject{ciphertext: gw.cryptCTR(iv, old), iv: iv, etag: etag}
	base := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: 64}}
	for off := int64(0); off < 64; off += 8 {
		base.Chunks = append(base.Chunks, &filer_pb.FileChunk{Offset: off, Size: 8})
	}
	s := &sseCSIStage{data: sseStageFile{dir: t.TempDir()}, base: base, baseSize: 64, baseETag: etag}
	defer s.data.close()
	ctx := context.Background()
	s.startRanges(wfs.option.SSES3Reader, "/buckets"+key)
	if err := s.writeAt(ctx, bytes.Repeat([]byte{7}, 8), 24); err != nil {
		t.Fatal(err)
	}
	expected := bytes.Clone(old)
	copy(expected[24:32], bytes.Repeat([]byte{7}, 8))
	gw.getCalls.Store(0)
	b := make([]byte, 60)
	if _, err := s.readAt(ctx, b, 2); err != nil || !bytes.Equal(b, expected[2:62]) {
		t.Fatalf("staged read: %v", err)
	}
	if got := gw.getCalls.Load(); got != 2 {
		t.Fatalf("clean runs on both sides of one dirty chunk took %d GETs", got)
	}
}

// A MiB per fsync stays incremental until the configured manifest limit.
func TestIncrementalSSES3AppendBudget(t *testing.T) {
	const mb = 1 << 20
	base := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}}
	var total int64
	steps := min(1024, filer.ManifestBatch-1)
	for i := int64(0); i < steps; i++ {
		stage := &sseCSIStage{base: base, baseSize: base.Attributes.FileSize}
		if i != 0 {
			stage.startRanges(nil, "")
		}
		stage.data.size += mb
		ranges, sent := stage.planRanges()
		if sent != mb || i > 0 && (len(ranges) != 1 || ranges[0].Start != int64(i*mb)) {
			t.Fatalf("append %d planned %d bytes (%v)", i, sent, ranges)
		}
		total += sent
		base.Chunks = append(base.Chunks, &filer_pb.FileChunk{Offset: int64(i * mb), Size: mb})
		base.Attributes.FileSize += mb
	}
	if total != steps*mb {
		t.Fatalf("cumulative upload: %d", total)
	}
	if steps+1 == filer.ManifestBatch {
		stage := &sseCSIStage{base: base, baseSize: base.Attributes.FileSize}
		stage.startRanges(nil, "")
		stage.data.size += mb
		if rs, sent := stage.planRanges(); rs != nil || sent != stage.data.size {
			t.Fatalf("manifest threshold: planned %d bytes (%v)", sent, rs)
		}
	}
}

func TestIncrementalSSES3StreamLargeChunk(t *testing.T) {
	w, _, g := newCSISSES3TestMount(t)
	const key = "/b/pvc1/stream"
	const etag = "\"pinned\""
	const size = 9<<20 + 33
	src := bytes.Repeat([]byte{19}, size)
	iv := make([]byte, 16)
	g.objects[key] = encryptedFakeObject{ciphertext: g.cryptCTR(iv, src), iv: iv, etag: etag}
	base := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: size}, Chunks: []*filer_pb.FileChunk{{Size: size}}}
	s := &sseCSIStage{data: sseStageFile{dir: t.TempDir()}, base: base, baseSize: size, baseETag: etag}
	defer s.data.close()
	s.startRanges(w.option.SSES3Reader, "/buckets"+key)
	if err := s.writeAt(t.Context(), []byte{7}, 8<<20); err != nil {
		t.Fatal(err)
	}
	src[8<<20] = 7
	b := make([]byte, len(src))
	if _, err := s.data.ReadAt(b, 0); err != nil || !bytes.Equal(b, src) || g.getCalls.Load() != 1 {
		t.Fatalf("streamed chunk: %v, GETs=%d", err, g.getCalls.Load())
	}
}
