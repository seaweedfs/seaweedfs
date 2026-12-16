package mount

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"testing"
	"testing/iotest"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A nonzero keep cuts every longer body after keep bytes.
type deadlineSSEClient struct {
	t      *testing.T
	client *http.Client
	keep   int64
}

func (c deadlineSSEClient) Do(r *http.Request) (*http.Response, error) {
	if _, ok := r.Context().Deadline(); !ok {
		c.t.Error("unbounded staged range GET")
	}
	resp, err := c.client.Do(r)
	if err == nil && c.keep > 0 && resp.ContentLength > c.keep {
		resp.Body = struct {
			io.Reader
			io.Closer
		}{io.MultiReader(io.LimitReader(resp.Body, c.keep), iotest.ErrReader(io.ErrUnexpectedEOF)), resp.Body}
	}
	return resp, err
}

func TestIncrementalSSES3ReadAhead(t *testing.T) {
	t.Run("full", func(t *testing.T) { testIncrementalSSES3ReadAhead(t, false) })
	t.Run("short lookahead", func(t *testing.T) { testIncrementalSSES3ReadAhead(t, true) })
}

func testIncrementalSSES3ReadAhead(t *testing.T, short bool) {
	w, _, g := newCSISSES3TestMount(t)
	const key, etag = "/b/pvc1/prefix", "\"seed\""
	const chunk, step = 4 << 20, 128 << 10
	src := bytes.Repeat([]byte("abcdefgh"), chunk/8)
	iv := make([]byte, 16)
	g.objects[key] = encryptedFakeObject{ciphertext: g.cryptCTR(iv, src), iv: iv, etag: etag}
	reader := w.option.SSES3Reader
	client := deadlineSSEClient{t: t, client: g.server.Client()}
	if short {
		client.keep = step
	}
	reader.cfg.HTTPClient = client
	s := &sseCSIStage{data: sseStageFile{dir: t.TempDir()}, base: &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{{Size: chunk}}}, baseSize: chunk, baseETag: etag}
	defer s.data.close()
	s.startRanges(reader, "/buckets"+key)
	if err := s.writeAt(t.Context(), []byte{3}, chunk); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, step)
	for i := 0; i < chunk; i += step {
		if n, err := s.readAt(context.Background(), b, int64(i)); err != nil || n != len(b) || !bytes.Equal(b, src[i:i+step]) {
			t.Fatalf("offset %d: %d, %v", i, n, err)
		}
	}
	if got := g.getCalls.Load(); !short && got > 2 || got == 0 || s.partial.dirty[0] {
		t.Fatalf("GETs %d, dirty %v", got, s.partial.dirty)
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
