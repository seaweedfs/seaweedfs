package durable

import (
	"bytes"
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// One place decides a volume's cut timer T: a set interval holds for every
// volume (0 set explicitly: off, named included); otherwise a named (born)
// volume gets the named default and any other volume none.
func TestNamedCutTimer_OnePlaceDecides(t *testing.T) {
	for _, tc := range []struct {
		cfg    ProviderConfig
		born   bool
		want   time.Duration
		source string
	}{
		{ProviderConfig{}, true, NamedCutTimerDefault, CutTimerNamedDefault},
		{ProviderConfig{}, false, 0, CutTimerDefault},
		{ProviderConfig{ChunkCaptureIntervalSet: true}, true, 0, CutTimerFromFlag},
		{ProviderConfig{ChunkCaptureInterval: time.Minute, ChunkCaptureIntervalSet: true}, true, time.Minute, CutTimerFromFlag},
		{ProviderConfig{ChunkCaptureInterval: time.Minute, ChunkCaptureIntervalSet: true}, false, time.Minute, CutTimerFromFlag},
	} {
		got, source := (&DurableProvider{cfg: tc.cfg}).cutTimerFor(tc.born)
		if got != tc.want || source != tc.source {
			t.Fatalf("set %t interval %s born %t: T %s from %q; want %s from %q", tc.cfg.ChunkCaptureIntervalSet, tc.cfg.ChunkCaptureInterval, tc.born, got, source, tc.want, tc.source)
		}
	}
	if NamedCutTimerDefault != 5*time.Minute {
		t.Fatalf("the named default is %s; want 5m (the working value)", NamedCutTimerDefault)
	}
}

// A named volume born with no flags, written once, then nothing else asked:
// a COMMITTED cut covers that write within T plus a margin. Fake time (a
// synctest bubble), so no 5-minute wait. The margin is one second: the
// loop's poll (100 ms) plus the cut's own run; with no stagger in this
// configuration the timer's first due time is T after the loop starts,
// which is before the write. The status names T and its source.
func TestNamedCutTimer_ABornVolumeWrittenOnceGetsACommittedCutWithinT(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
		b := &kzLayoutBlobs{b: map[string][]byte{}}
		cat, err := chunkstore.NewBCatalog(f, b, "/open-at")
		if err != nil {
			t.Fatal(err)
		}
		res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096})
		if err != nil || res.Outcome != chunkstore.NamedCreated {
			t.Fatalf("create: %+v %v", res, err)
		}
		ref := res.Ref
		born, _, err := cat.ReadHead(ctx, ref)
		if err != nil {
			t.Fatal(err)
		}
		p := openAtProvider(t, t.TempDir(), cat, ref, "srv-a", noMaster) // no flags: no interval set
		if _, err := p.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		if err := p.OpenAt(ctx, "v1", layout.At{VolumeID: ref.ID, Gen: born.Gen}); err != nil {
			t.Fatalf("the claim of the born record: %v", err)
		}
		if _, err := p.Backend("v1").Write(ctx, 0, bytes.Repeat([]byte{0x6b}, 4096)); err != nil {
			t.Fatal(err)
		}
		if err := p.Backend("v1").Sync(ctx); err != nil {
			t.Fatal(err)
		}
		written := time.Now()
		const margin = time.Second
		bound, cancel := context.WithTimeout(ctx, NamedCutTimerDefault+margin)
		defer cancel()
		if err := waits.Poll(bound, "a committed cut covering the write", chunkSchedulePoll, func(c context.Context) (bool, error) {
			h, _, err := cat.ReadHead(c, ref)
			return err == nil && h.Position >= 1, err
		}); err != nil {
			t.Fatalf("no committed cut within T + %s of the write (written at %s, now %s): %v", margin, written, time.Now(), err)
		}
		var cs *ChunkStatus
		for _, st := range p.DurableStatuses() {
			if st.VolumeID == "v1" {
				cs = st.Chunk
			}
		}
		if cs == nil || cs.CutTimerNs != int64(NamedCutTimerDefault) || cs.CutTimerSource != CutTimerNamedDefault {
			t.Fatalf("status of the born volume: %+v; want T %s from %q", cs, NamedCutTimerDefault, CutTimerNamedDefault)
		}
		// The side file of a born volume has no ceiling: the status says so,
		// and the committed cut's cap is not the 1 GiB default (the probe
		// alone on Linux, none where there is no probe).
		if cs.SpillCeiling != -1 || cs.SpillCeilingFrom != CutTimerNamedDefault || cs.Stats.COWSpillCap == 1<<30 {
			t.Fatalf("spill of the born volume: ceiling %d from %q, the cut's cap %d; want -1 from %q and not the 1 GiB default", cs.SpillCeiling, cs.SpillCeilingFrom, cs.Stats.COWSpillCap, CutTimerNamedDefault)
		}
	})
}
