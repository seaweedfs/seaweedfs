package durable

import (
	"bytes"
	"context"
	"errors"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// lostAnswerFiler applies the first HEAD update after it is armed and then
// reports the answer lost; from then on each root or segment lookup takes
// 30 ms, so only a HEAD re-read after the lost answer reads the manifest
// slowly.
type lostAnswerFiler struct {
	*chunkstore.MemFiler
	volume      layout.VolumeID
	armed, lost atomic.Bool
}

func (f *lostAnswerFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	err := f.MemFiler.UpdateEntry(ctx, dir, e, expected)
	if err != nil || !f.armed.Load() || e.GetName() != layout.HeadName {
		return err
	}
	// Only the commit's update (it leaves HEAD idle), not the session's begin.
	if h, derr := layout.DecodeHead(e.Content, 0, f.volume); derr == nil && h.Activity.Kind == layout.ActIdle && f.lost.CompareAndSwap(false, true) {
		return errors.New("connection reset: the HEAD update's answer is lost")
	}
	return nil
}

func (f *lostAnswerFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if p := path.Join(dir, name); f.lost.Load() && (strings.Contains(p, "/root/") || strings.Contains(p, "/seg/")) {
		time.Sleep(30 * time.Millisecond)
	}
	return f.MemFiler.LookupEntry(ctx, dir, name)
}

// A cut whose HEAD update answer is lost settles by reading HEAD again, and
// that re-read reads the manifest inside HeadReadbackNs. ManifestNs is the
// commit check's manifest work only, so the two pre-copy parts stay
// disjoint: the slow re-read is in HeadReadbackNs and not in ManifestNs.
func TestManifestNsLeavesAHeadReReadToHeadReadback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := &lostAnswerFiler{MemFiler: chunkstore.NewMemFiler()}
	b := &kzLayoutBlobs{b: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(f, b, "/cut-readback")
	if err != nil {
		t.Fatal(err)
	}
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	ref := chunkstore.VolumeRef{Name: "v1", ID: id}
	f.volume = id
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
	if _, err := p.CaptureVolume(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Backend("v1").Write(ctx, 16*4096, bytes.Repeat([]byte{0x22}, 4096)); err != nil {
		t.Fatal(err)
	}
	f.armed.Store(true)
	res, err := p.CutVolume(ctx, "v1", 0)
	if !f.lost.Load() {
		t.Fatal("setup: the HEAD update's answer was never lost")
	}
	if err != nil {
		t.Fatalf("the cut did not settle its lost answer: %v", err)
	}
	st := res.Stats
	if st.HeadReadbackNs < int64(30*time.Millisecond) {
		t.Fatalf("setup: the settlement did not read the manifest again (HeadReadbackNs %v)", time.Duration(st.HeadReadbackNs))
	}
	if st.ManifestNs >= int64(30*time.Millisecond) {
		t.Fatalf("ManifestNs %v includes the HEAD re-read's manifest (HeadReadbackNs %v): the parts overlap", time.Duration(st.ManifestNs), time.Duration(st.HeadReadbackNs))
	}
}
