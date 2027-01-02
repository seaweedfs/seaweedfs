package durable

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// lostBeginFiler applies a cut's session begin, then (in the same call) a
// foreign record at the next generation, and answers the begin as lost: the
// holder learns of the foreign record only when its background settler reads
// HEAD. With away set it instead keeps HEAD lookups failing after the lost
// begin, so the result stays unknown.
type lostBeginFiler struct {
	*chunkstore.MemFiler
	volume layout.VolumeID
	armed  atomic.Bool
	away   bool
	lost   atomic.Bool
}

func (f *lostBeginFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	err := f.MemFiler.UpdateEntry(ctx, dir, e, expected)
	if err != nil || !f.armed.Load() || !isRecordEntry(dir, e.GetName()) {
		return err
	}
	gen, _ := strconv.ParseUint(string(e.Extended["swb.layout.gen"]), 10, 64)
	h, derr := decodeRecordEntry(dir, e.Content, gen, f.volume)
	if derr != nil || h.Activity.Kind == layout.ActIdle || !f.lost.CompareAndSwap(false, true) {
		return nil // only the session's begin
	}
	if !f.away {
		foreign := h
		foreign.Holder, foreign.ClaimID, foreign.Epoch = "s9/r9", "foreign", h.Epoch+1
		foreign.Activity = layout.Activity{Kind: layout.ActIdle}
		raw, eerr := foreign.Encode()
		if eerr != nil {
			return eerr
		}
		fe := &filerpb.Entry{Name: e.Name, Content: raw, Attributes: e.Attributes, Extended: map[string][]byte{}}
		for k, v := range e.Extended {
			fe.Extended[k] = v
		}
		fe.Extended["swb.layout.gen"] = []byte(strconv.FormatUint(gen+1, 10))
		if err := f.MemFiler.UpdateEntry(ctx, dir, fe, map[string][]byte{"swb.layout.gen": e.Extended["swb.layout.gen"], "swb.layout.volume": e.Extended["swb.layout.volume"]}); err != nil {
			return err
		}
	}
	return errors.New("connection reset: the session begin's answer is lost")
}

func (f *lostBeginFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if f.away && f.lost.Load() && isRecordEntry(dir, name) {
		return nil, errors.New("connection refused: the store is away")
	}
	return f.MemFiler.LookupEntry(ctx, dir, name)
}

// A holder whose
// background settler ALONE sees a foreign record at a higher generation
// refuses the NEXT guest write, flush or discard, with no cut and nothing
// handed to the layer (each on its own volume, so none meets the fence of another);
// an unknown result alone (the store away) still serves. Both formats.
func TestBlock12SettlerLossRefusesTheNextGuestWrite(t *testing.T) {
	const named = true // a volume without a name has no record binding (its lease is its stop)
	for _, next := range []struct {
		name string
		do   func(context.Context, *StorageBackend) error
	}{
		{"write", func(ctx context.Context, b *StorageBackend) error {
			_, err := b.Write(ctx, 4096, bytes.Repeat([]byte{0x22}, 4096))
			return err
		}},
		{"flush", func(ctx context.Context, b *StorageBackend) error { return b.Sync(ctx) }},
		{"discard", func(ctx context.Context, b *StorageBackend) error {
			return b.Discard(ctx, []frontend.ByteRange{{Length: uint64(b.DiscardUnit())}})
		}},
	} {
		for _, away := range []bool{false, true} {
			name := map[bool]string{false: "unnamed", true: "named"}[named] + map[bool]string{false: ", foreign record", true: ", unknown (control)"}[away] + ", " + next.name
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				f := &lostBeginFiler{MemFiler: chunkstore.NewMemFiler(), away: away}
				b := &kzLayoutBlobs{b: map[string][]byte{}}
				cat, err := chunkstore.NewBCatalog(f, b, "/settler-loss")
				if err != nil {
					t.Fatal(err)
				}
				id, err := layout.NewVolumeID()
				if err != nil {
					t.Fatal(err)
				}
				ref := chunkstore.VolumeRef{Name: "v1", ID: id}
				f.volume = id
				geo := layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096}
				if named { // the one create: the record's id is the volume's
					var res chunkstore.NamedCreateResult
					if res, err = cat.CreateNamed(ctx, "v1", geo); err == nil {
						ref = res.Ref
						f.volume = ref.ID
					}
				} else {
					_, err = cat.CreateVolume(ctx, ref, geo)
				}
				if err != nil {
					t.Fatal(err)
				}
				epoch := uint64(3)
				if named {
					epoch = 0 // no master: OpenAt takes its line from the record
				}
				p := kzProviderAt(t, t.TempDir(), &kzLayout{cat: cat, ref: ref, blobs: b}, "r1", epoch)
				if _, err := p.EnsureStorage("v1"); err != nil {
					t.Fatal(err)
				}
				if named { // the birth decides the path: the born record opens at its version
					born, _, err := cat.ReadHead(ctx, ref)
					if err != nil {
						t.Fatal(err)
					}
					if err := p.OpenAt(ctx, "v1", layout.At{VolumeID: born.VolumeID, Gen: born.Gen}); err != nil {
						t.Fatal(err)
					}
				} else if _, err := p.RecoverVolume(ctx, "v1"); err != nil {
					t.Fatal(err)
				}
				backend := p.Backend("v1")
				if _, err := backend.Write(ctx, 0, bytes.Repeat([]byte{0x11}, 4096)); err != nil {
					t.Fatal(err)
				}
				p.mu.Lock()
				h := p.volumes["v1"]
				lost, layer := h.bindingLost, h.chunk
				p.mu.Unlock()
				if lost == nil || layer == nil {
					t.Fatal("setup: no binding or no layer after recovery")
				}
				f.armed.Store(true)
				_, cerr := p.CutVolume(ctx, "v1", 0)
				if !f.lost.Load() {
					t.Fatalf("setup: the session begin's answer was never lost (cut: %v)", cerr)
				}
				if away {
					// Unknown alone: nothing is concluded and the guest is served.
					if lost() != nil {
						t.Fatalf("an unknown result was taken as a loss: %v", lost())
					}
					if err := next.do(ctx, backend); err != nil {
						t.Fatalf("a guest %s while the result is unknown: %v; want it served", next.name, err)
					}
					return
				}
				// Wait, passively, on the exact binding until the settler alone
				// has recorded the loss.
				wctx, wcancel := context.WithTimeout(ctx, 15*time.Second)
				defer wcancel()
				if err := waits.Poll(wctx, "the settler records the loss", 20*time.Millisecond, func(context.Context) (bool, error) {
					return lost() != nil, nil
				}); err != nil {
					t.Fatal(err)
				}
				if layer.Fenced() {
					t.Fatal("setup: the layer was fenced by another path; the test would not show the binding's loss reaching the guest")
				}
				if err := next.do(ctx, backend); !errors.Is(err, frontend.ErrStalePrimary) {
					t.Fatalf("the next guest %s after the settler saw a foreign record: %v; want ErrStalePrimary", next.name, err)
				}
				gate := p.ServingGate("v1")
				if release, err := gate.Hold(); err == nil || gate.Serves() {
					if err == nil {
						release()
					}
					t.Fatalf("a volume that refuses its guest can be given to another host: hold %v, serves %t", err, gate.Serves())
				}
			})
		}
	}
}
