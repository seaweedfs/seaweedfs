package mount

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A nonzero keep cuts every longer body after keep bytes, or with stall
// set, holds it there until the request ends.
type deadlineSSEClient struct {
	t          *testing.T
	client     *http.Client
	keep       int64
	stall      bool
	stalled    bool
	firstRange string
	cuts       int
}

type stalledBody struct {
	ctx    context.Context
	client *deadlineSSEClient
}

func (s stalledBody) Read([]byte) (int, error) {
	s.client.stalled = true
	<-s.ctx.Done()
	return 0, s.ctx.Err()
}

func (c *deadlineSSEClient) Do(r *http.Request) (*http.Response, error) {
	if _, ok := r.Context().Deadline(); !ok {
		c.t.Error("unbounded staged range GET")
	}
	if c.firstRange != "" && r.Header.Get("Range") != c.firstRange {
		c.t.Errorf("first range %q, want %q", r.Header.Get("Range"), c.firstRange)
	}
	resp, err := c.client.Do(r)
	if err == nil && c.keep > 0 && resp.ContentLength > c.keep {
		c.cuts++
		var rest io.Reader = iotest.ErrReader(io.ErrUnexpectedEOF)
		if c.stall {
			rest = stalledBody{r.Context(), c}
		}
		resp.Body = struct {
			io.Reader
			io.Closer
		}{io.MultiReader(io.LimitReader(resp.Body, c.keep), rest), resp.Body}
	}
	return resp, err
}

func TestIncrementalSSES3ReadAhead(t *testing.T) {
	t.Run("full", func(t *testing.T) { testIncrementalSSES3ReadAhead(t, 4<<20, 128<<10, 0) })
	t.Run("small reads", func(t *testing.T) { testIncrementalSSES3ReadAhead(t, 1<<20, 512, 0) })
	t.Run("short lookahead", func(t *testing.T) { testIncrementalSSES3ReadAhead(t, 4<<20, 128<<10, 128<<10) })
	t.Run("short requested", func(t *testing.T) { testIncrementalSSES3ReadAhead(t, 4<<20, 128<<10, (128<<10)-1) })
}

func testIncrementalSSES3ReadAhead(t *testing.T, chunk, step int, keep int64) {
	w, _, g := newCSISSES3TestMount(t)
	const key, etag = "/b/pvc1/prefix", "\"seed\""
	src := make([]byte, chunk)
	for i := range src {
		src[i] = byte(i/step) ^ byte(i)
	}
	iv := make([]byte, 16)
	g.objects[key] = encryptedFakeObject{ciphertext: g.cryptCTR(iv, src), iv: iv, etag: etag}
	reader := w.option.SSES3Reader
	client := deadlineSSEClient{t: t, client: g.server.Client(), firstRange: fmt.Sprintf("bytes=0-%d", step-1)}
	reader.cfg.HTTPClient = &client
	s := &sseCSIStage{data: sseStageFile{dir: t.TempDir()}, base: &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{{Size: uint64(chunk)}}}, baseSize: uint64(chunk), baseETag: etag}
	defer s.data.close()
	s.startRanges(reader, "/buckets"+key)
	if err := s.writeAt(t.Context(), []byte{3}, int64(chunk)); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, step)
	for i := 0; i < chunk; i += step {
		if i == step {
			client.firstRange, client.keep = "", keep
		}
		before := g.getCalls.Load()
		n, err := s.readAt(context.Background(), b, int64(i))
		if i == step && keep > 0 && keep < int64(step) {
			if err == nil || n != 0 || len(s.partial.window) != 0 {
				t.Fatal("short requested read succeeded or was cached")
			}
			return
		}
		if err != nil || n != len(b) || !bytes.Equal(b, src[i:i+step]) {
			t.Fatalf("offset %d: %d, %v", i, n, err)
		}
		// The cut response serves the read without an exact-range retry.
		if i == step && keep > 0 && (client.cuts != 1 || g.getCalls.Load() != before+1) {
			t.Fatalf("cut lookahead: %d cuts, %d GETs", client.cuts, g.getCalls.Load()-before)
		}
	}
	// One isolated GET then up to 64 caller buffers per sequential GET.
	maxGETs := int32(1 + (chunk-step+64*step-1)/(64*step))
	got := g.getCalls.Load()
	t.Logf("%d bytes in %d-byte reads: %d GETs", chunk, step, got)
	if (keep == 0 && got > maxGETs) || got < 2 || s.partial.dirty[0] {
		t.Fatalf("GETs %d, dirty %v", got, s.partial.dirty)
	}
}

func TestIncrementalSSES3StalledLookahead(t *testing.T) {
	w, _, g := newCSISSES3TestMount(t)
	const key, etag, chunk, step = "/b/pvc1/stall", "\"seed\"", 1 << 20, 4096
	src := bytes.Repeat([]byte("0123456789abcdef"), chunk/16)
	iv := make([]byte, 16)
	g.objects[key] = encryptedFakeObject{ciphertext: g.cryptCTR(iv, src), iv: iv, etag: etag}
	reader := w.option.SSES3Reader
	client := &deadlineSSEClient{t: t, client: g.server.Client(), keep: step, stall: true}
	reader.cfg.HTTPClient = client
	s := &sseCSIStage{data: sseStageFile{dir: t.TempDir()}, base: &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{{Size: chunk}}}, baseSize: chunk, baseETag: etag}
	defer s.data.close()
	s.startRanges(reader, "/buckets"+key)
	b := make([]byte, step)
	for off := int64(0); off < 2*step; off += step {
		start := time.Now()
		if n, err := s.readAt(t.Context(), b, off); err != nil || n != step || !bytes.Equal(b, src[off:off+step]) {
			t.Fatalf("offset %d: %d, %v", off, n, err)
		}
		if waited := time.Since(start); waited > 30*time.Second {
			t.Fatalf("offset %d waited %v for optional lookahead", off, waited)
		}
	}
	if !client.stalled || client.cuts != 1 || g.getCalls.Load() != 2 {
		t.Fatalf("stalled=%t cuts=%d GETs=%d", client.stalled, client.cuts, g.getCalls.Load())
	}
	if s.partial.window != nil {
		t.Fatal("cached a stalled lookahead")
	}
}

func TestIncrementalSSES3PeerRename(t *testing.T) {
	w, _, g := newCSISSES3TestMount(t)
	const path, to = util.FullPath("/buckets/b/pvc1/old"), util.FullPath("/buckets/b/pvc1/new")
	const etag = "\"before\""
	iv := make([]byte, 16)
	g.objects["/b/pvc1/new"] = encryptedFakeObject{ciphertext: g.cryptCTR(iv, []byte("abcdefgh")), iv: iv, etag: etag}
	inode := w.inodeToPath.Lookup(path, 1, false, false, 0, true)
	base := &filer_pb.Entry{Name: "old", Attributes: &filer_pb.FuseAttributes{FileSize: 8}, Chunks: []*filer_pb.FileChunk{{Size: 4}, {Offset: 4, Size: 4}}}
	fh, id, _, _ := w.fhMap.AcquireFileHandle(w, inode, base, 0, 0)
	defer w.ReleaseHandle(id)
	s := &sseCSIStage{base: base, baseSize: 8, baseETag: etag, dirty: true, data: sseStageFile{dir: t.TempDir()}}
	s.startRanges(w.option.SSES3Reader, string(path))
	fh.sseStage = s
	if err := s.writeAt(t.Context(), []byte("ABCD"), 0); err != nil {
		t.Fatal(err)
	}
	w.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: path, RenamedTo: to, TsNs: 100})
	b := make([]byte, 8)
	if _, err := s.readAt(t.Context(), b, 0); err != nil || string(b) != "ABCDefgh" {
		t.Fatalf("read after rename: %v", err)
	}
	if err := s.writeAt(t.Context(), []byte("F"), 5); err != nil {
		t.Fatal(err)
	}
	if _, err := s.readAt(t.Context(), b, 0); err != nil || string(b) != "ABCDeFgh" {
		t.Fatalf("edit after rename: %v", err)
	}
}

func TestIncrementalSSES3EmptyEdit(t *testing.T) {
	w, _, g := newCSISSES3TestMount(t)
	s := &sseCSIStage{base: &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{{Size: 8192}}}, baseSize: 8192}
	defer s.data.close()
	s.startRanges(w.option.SSES3Reader, "/buckets/b/pvc1/not-needed")
	if err := s.writeAt(t.Context(), nil, 1); err != nil || s.partial.dirty[0] || g.getCalls.Load() != 0 {
		t.Fatalf("empty edit: %v, GETs %d", err, g.getCalls.Load())
	}
	if err := s.writeAt(t.Context(), nil, -1); err != syscall.EINVAL {
		t.Fatalf("negative offset: %v", err)
	}
}

func TestIncrementalSSES3DamagedStagePage(t *testing.T) {
	w, _, g := newCSISSES3TestMount(t)
	const page = sseStagePageSize
	s := &sseCSIStage{data: sseStageFile{dir: t.TempDir()}, base: &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{{Size: page}, {Offset: page, Size: page}}}, baseSize: 2 * page}
	defer s.data.close()
	s.startRanges(w.option.SSES3Reader, "/buckets/b/pvc1/not-needed")
	if err := s.writeAt(t.Context(), make([]byte, page), page); err != nil {
		t.Fatal(err)
	}
	if err := s.data.file.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if n, err := s.readAt(t.Context(), make([]byte, 2*page), 0); n != 0 || err != io.ErrUnexpectedEOF || g.getCalls.Load() != 0 {
		t.Fatalf("read over a damaged staged page: %d, %v, GETs %d", n, err, g.getCalls.Load())
	}
}
