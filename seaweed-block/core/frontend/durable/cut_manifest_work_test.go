package durable

import (
	"bytes"
	"context"
	"log"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// slowManifestFiler takes 5 ms over each root or segment lookup while
// armed, so the manifest time is measurable on any clock.
type slowManifestFiler struct {
	*chunkstore.MemFiler
	armed atomic.Bool
}

func (f *slowManifestFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if p := path.Join(dir, name); f.armed.Load() && (strings.Contains(p, "/root/") || strings.Contains(p, "/seg/")) {
		time.Sleep(5 * time.Millisecond)
	}
	return f.MemFiler.LookupEntry(ctx, dir, name)
}

// A cut through the layout remote reports its manifest work, where the
// counters were always zero before: the time of the manifest read and the
// segment writes (ManifestNs), HEAD's root and segments read, the root and
// segments written, and their bytes, in the cut's stats and in its log line.
// The commit is the full one (the engine's): it reads every segment of HEAD
// and ensures every segment of the new root.
func TestCutReportsItsManifestWork(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	b := &kzLayoutBlobs{b: map[string][]byte{}}
	f := &slowManifestFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, err := chunkstore.NewBCatalog(f, b, "/cut-work")
	if err != nil {
		t.Fatal(err)
	}
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	ref := chunkstore.VolumeRef{Name: "v1", ID: id}
	if _, err := cat.CreateVolume(ctx, ref, layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096}); err != nil {
		t.Fatal(err)
	}
	p := kzProvider(t, t.TempDir(), &kzLayout{cat: cat, ref: ref, blobs: b})
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.RecoverVolume(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Backend("v1").Write(ctx, 0, bytes.Repeat([]byte{0x11}, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := p.CaptureVolume(ctx, "v1"); err != nil { // HEAD now names a root with one segment
		t.Fatal(err)
	}
	if _, err := p.Backend("v1").Write(ctx, 16*4096, bytes.Repeat([]byte{0x22}, 4096)); err != nil {
		t.Fatal(err)
	}
	f.armed.Store(true)
	old := log.Writer()
	var out bytes.Buffer
	log.SetOutput(&out)
	defer log.SetOutput(old)
	res, err := p.CutVolume(ctx, "v1", 0)
	if err != nil {
		t.Fatal(err)
	}
	st := res.Stats
	if st.ManifestNs < int64(5*time.Millisecond) || st.ManifestRootReads != 1 || st.ManifestSegmentReads != 1 || st.ManifestRootWrites != 1 || st.ManifestSegmentWrites != 1 || st.ManifestBytesWritten <= 0 {
		t.Fatalf("manifest work of a one-segment cut: ns=%d root reads=%d segment reads=%d root writes=%d segment writes=%d bytes=%d; want >=5ms, 1, 1, 1, 1, >0",
			st.ManifestNs, st.ManifestRootReads, st.ManifestSegmentReads, st.ManifestRootWrites, st.ManifestSegmentWrites, st.ManifestBytesWritten)
	}
	line := out.String()
	for _, field := range []string{"root_reads=1", "segment_reads=1", "root_writes=1", "segment_writes=1", "manifest_bytes_written="} {
		if !strings.Contains(line, field) {
			t.Fatalf("the cut log line lacks %s: %s", field, line)
		}
	}
}
