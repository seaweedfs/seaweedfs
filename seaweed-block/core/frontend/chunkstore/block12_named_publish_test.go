package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// publishFixture is a named volume with one committed block, DETACHED and
// idle: what a publish takes. It returns the host, its Detached record and
// the record's entry bytes.
func publishFixture(t *testing.T) (*layoutHost, layout.Head) {
	t.Helper()
	ctx := context.Background()
	lh, s, l, r := namedLayerHost(t)
	unbind := r.BindHead(lh.head())
	writeSync(t, s, map[uint32][]byte{lrChunkBlocks + 1: block(0x51)})
	cutUntilDone(t, l)
	if _, err := l.Detach(ctx); err != nil {
		t.Fatal(err)
	}
	unbind()
	_ = l.Close()
	_ = s.Close()
	det := lh.head()
	if det.State != layout.StateDetached || det.Activity.Kind != layout.ActIdle || det.Current == nil || *det.Current == layout.EmptyRoot {
		t.Fatalf("fixture: the record is %q, activity %s, image %v; want Detached, idle, with a committed image", det.State, det.Activity.Kind, det.Current)
	}
	return lh, det
}

// recordBytes is the named record's entry as the store holds it.
func (h *layoutHost) recordBytes() []byte {
	h.ff.mu.Lock()
	defer h.ff.mu.Unlock()
	e := h.ff.entries["/blocks/"+layout.NamedRecordDir+"/"+h.v.Name]
	if e == nil {
		h.t.Fatal("no record entry of the named volume")
	}
	return append(append([]byte(nil), e.Content...), e.Extended[layoutGen]...)
}

// THE NAMED PUBLISH. One conditional write on the
// exact (id, generation) the caller names turns a Detached, idle record into
// a published image: the id and the image are the record's own, the holder
// tuple is cleared. A rerun of the same command writes nothing and answers
// by the record. Every refusal is typed and writes NOTHING.
func TestBlock12PublishNamedIsOneWriteAtTheExactVersion(t *testing.T) {
	ctx := context.Background()
	lh, det := publishFixture(t)
	at := layout.At{VolumeID: lh.v.ID, Gen: det.Gen}
	writes := lh.ff.updates
	h, err := lh.cat.PublishNamed(ctx, lh.v, at)
	if err != nil {
		t.Fatalf("the publish of the Detached record at its exact version: %v", err)
	}
	if lh.ff.updates != writes+1 {
		t.Fatalf("%d record writes; want ONE", lh.ff.updates-writes)
	}
	if h.State != layout.StatePublished || h.Gen != det.Gen+1 || h.VolumeID != det.VolumeID || h.Current == nil || *h.Current != *det.Current || h.Position != det.Position {
		t.Fatalf("the published record: state %q generation %d id %s image %v position %d; want Published at %d, the same id, image %v and position %d", h.State, h.Gen, h.VolumeID, h.Current, h.Position, det.Gen+1, det.Current, det.Position)
	}
	if h.Holder != "" || h.ClaimID != "" || h.Epoch != 0 {
		t.Fatalf("the published record still names a holder: %q claim %q epoch %d", h.Holder, h.ClaimID, h.Epoch)
	}
	if stored := lh.head(); stored.State != layout.StatePublished || stored.Gen != h.Gen {
		t.Fatalf("the record in the store: state %q generation %d; want what the call answered", stored.State, stored.Gen)
	}
	// The rerun: the same command, the same version: nothing written.
	published := lh.recordBytes()
	again, err := lh.cat.PublishNamed(ctx, lh.v, at)
	if err != nil || again.Gen != h.Gen || again.State != layout.StatePublished || lh.ff.updates != writes+1 || !bytes.Equal(lh.recordBytes(), published) {
		t.Fatalf("the rerun: generation %d, %v, %d record writes in all, record changed %t; want the same Published record and NO second write", again.Gen, err, lh.ff.updates-writes, !bytes.Equal(lh.recordBytes(), published))
	}
	// Another reader's publish (it read the Published record): refused, no write.
	if _, err := lh.cat.PublishNamed(ctx, lh.v, layout.At{VolumeID: lh.v.ID, Gen: h.Gen}); !errors.Is(err, layout.ErrStalePublish) || !bytes.Equal(lh.recordBytes(), published) {
		t.Fatalf("a publish that read the published record: %v, record changed %t; want it refused (stale), no write", err, !bytes.Equal(lh.recordBytes(), published))
	}
}

func TestBlock12PublishNamedRefusalsWriteNothing(t *testing.T) {
	ctx := context.Background()
	other, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	t.Run("a Detached record", func(t *testing.T) {
		lh, det := publishFixture(t)
		before := lh.recordBytes()
		for name, c := range map[string]struct {
			at   layout.At
			want error
		}{
			"an older generation":  {layout.At{VolumeID: lh.v.ID, Gen: det.Gen - 1}, layout.ErrStalePublish},
			"a later generation":   {layout.At{VolumeID: lh.v.ID, Gen: det.Gen + 1}, layout.ErrStalePublish},
			"another volume's id":  {layout.At{VolumeID: other, Gen: det.Gen}, layout.ErrNotAtVersion},
			"no version named":     {layout.At{}, ErrNamedPublishRefused},
			"the id, generation 0": {layout.At{VolumeID: lh.v.ID}, ErrNamedPublishRefused},
		} {
			if _, err := lh.cat.PublishNamed(ctx, lh.v, c.at); !errors.Is(err, c.want) {
				t.Errorf("%s: %v; want %v", name, err, c.want)
			}
			if !bytes.Equal(lh.recordBytes(), before) {
				t.Fatalf("%s: the refused publish changed the record", name)
			}
		}
	})
	t.Run("a Live record", func(t *testing.T) {
		lh, s, l, _ := namedLayerHost(t)
		defer s.Close() // the local file is closed before the test's directory is removed
		defer l.Close()
		live := lh.head()
		before := lh.recordBytes()
		if _, err := lh.cat.PublishNamed(ctx, lh.v, layout.At{VolumeID: lh.v.ID, Gen: live.Gen}); !errors.Is(err, layout.ErrHolderActive) || !bytes.Equal(lh.recordBytes(), before) {
			t.Fatalf("a publish of a Live record: %v, record changed %t; want a holder is active, no write", err, !bytes.Equal(lh.recordBytes(), before))
		}
	})
	t.Run("a born record with no cut", func(t *testing.T) {
		ff := newFakeFiler()
		cat, err := NewBCatalog(ff, newFakeBlobs(), "/blocks")
		if err != nil {
			t.Fatal(err)
		}
		v := createNamed(t, ctx, cat, "v", layout.Geometry{SizeBytes: lrBlocks * 4096, BlockSize: 4096, ChunkBytes: lrChunkBlocks * 4096})
		writes := ff.updates
		if _, err := cat.PublishNamed(ctx, v, layout.At{VolumeID: v.ID, Gen: 1}); !errors.Is(err, layout.ErrNothingToPublish) || ff.updates != writes {
			t.Fatalf("a publish of a born record: %v with %d writes; want nothing to publish, no write", err, ff.updates-writes)
		}
	})
	t.Run("an unnamed volume", func(t *testing.T) {
		ff := newFakeFiler()
		cat, err := NewBCatalog(ff, newFakeBlobs(), "/blocks")
		if err != nil {
			t.Fatal(err)
		}
		writes := ff.updates
		if _, err := cat.PublishNamed(ctx, VolumeRef{Name: "old", ID: other}, layout.At{VolumeID: other, Gen: 3}); !errors.Is(err, ErrNamedPublishRefused) || ff.updates != writes {
			t.Fatalf("a publish of an unnamed volume: %v with %d writes; want refused, no write", err, ff.updates-writes)
		}
	})
}

// A PUBLISH AND A CLAIM PREPARED AT THE SAME GENERATION of a Detached
// record: EXACTLY ONE LANDS, in either order; the loser is refused and
// changes nothing.
func TestBlock12PublishAndAClaimAtOneGenerationExactlyOneLands(t *testing.T) {
	ctx := context.Background()
	geo := layout.Geometry{SizeBytes: lrBlocks * 4096, BlockSize: 4096, ChunkBytes: lrChunkBlocks * 4096}
	claim := func(lh *layoutHost, det layout.Head) error {
		st, err := lh.cat.Store(lh.v)
		if err != nil {
			return err
		}
		_, err = layout.StartAt(ctx, st, "b", layout.Endpoint{}, layout.LocalRoot{Geometry: geo, ClaimID: "k-b", Fresh: true, Position: det.Position, CanStartFrom: anyStart}, layout.At{VolumeID: det.VolumeID, Gen: det.Gen})
		return err
	}
	// hold makes the FIRST record update wait at the store's door until released.
	hold := func(lh *layoutHost) (entered chan struct{}, release func()) {
		entered = make(chan struct{})
		gate := make(chan struct{})
		var first, rel sync.Once
		release = func() { rel.Do(func() { close(gate) }) }
		t.Cleanup(release)
		lh.ff.holdMu.Lock()
		lh.ff.holdUpdate = func(p string, _ *filerpb.Entry) {
			held := false
			first.Do(func() { held = isRecordPath(p) })
			if held {
				close(entered)
				<-gate
			}
		}
		lh.ff.holdMu.Unlock()
		return entered, release
	}
	t.Run("the claim lands first", func(t *testing.T) {
		lh, det := publishFixture(t)
		entered, release := hold(lh)
		published := make(chan error, 1)
		go func() {
			_, err := lh.cat.PublishNamed(ctx, lh.v, layout.At{VolumeID: lh.v.ID, Gen: det.Gen})
			published <- err
		}()
		<-entered // the publish read generation g and its write is at the door
		if err := claim(lh, det); err != nil {
			t.Fatalf("the claim at the same generation: %v", err)
		}
		claimed := lh.recordBytes()
		release()
		if err := <-published; err == nil {
			t.Fatal("the publish landed AFTER a claim took the same generation")
		}
		if h := lh.head(); h.State != layout.StateLive || h.Holder != "b" || !bytes.Equal(lh.recordBytes(), claimed) {
			t.Fatalf("the record after both: state %q holder %q, changed by the publish %t; want the claim's, untouched", h.State, h.Holder, !bytes.Equal(lh.recordBytes(), claimed))
		}
	})
	t.Run("the publish lands first", func(t *testing.T) {
		lh, det := publishFixture(t)
		entered, release := hold(lh)
		claimedErr := make(chan error, 1)
		go func() { claimedErr <- claim(lh, det) }()
		<-entered // the claim read generation g and its write is at the door
		if _, err := lh.cat.PublishNamed(ctx, lh.v, layout.At{VolumeID: lh.v.ID, Gen: det.Gen}); err != nil {
			t.Fatalf("the publish at the same generation: %v", err)
		}
		published := lh.recordBytes()
		release()
		if err := <-claimedErr; err == nil {
			t.Fatal("the claim landed AFTER the publish took the same generation")
		}
		if h := lh.head(); h.State != layout.StatePublished || !bytes.Equal(lh.recordBytes(), published) {
			t.Fatalf("the record after both: state %q, changed by the claim %t; want Published, untouched", h.State, !bytes.Equal(lh.recordBytes(), published))
		}
	})
}
