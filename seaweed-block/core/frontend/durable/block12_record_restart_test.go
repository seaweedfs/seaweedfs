package durable_test

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
)

// Block 1.2: who may serve is decided by the record. A restarted process whose HEAD is Live and
// names this host (ChunkHolder) and this local copy (claim id) restarts by its own record write and serves, with
// no projection and no lease from the master.

func recordProvider(t *testing.T, root string, fixture *testutil.LayoutFixture, view *stubView) *durable.DurableProvider {
	t.Helper()
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: root, BlockSize: 4096,
		NumBlocks: pcBlocks, ChunkBlocks: pcChunkBlocks, ChunkHolder: "s1/r1"}
	fixture.Configure(&cfg)
	p, err := durable.NewDurableProvider(cfg, view)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// masterDown: the view a restarted process has with no master: its configured volume and replica, no epoch.
func masterDown() *stubView { return newStubView(frontend.Projection{VolumeID: "v1", ReplicaID: "r1"}) }

// boundHolder runs a holder at epoch 3 under the master, writes LBA 33 and publishes it, then dies without a detach.
func boundHolder(t *testing.T, root string, fixture *testutil.LayoutFixture) layout.Head {
	t.Helper()
	p := recordProvider(t, root, fixture, v1View())
	writeSync(t, openRecovered(t, p), 33, 0x33)
	if _, err := p.CaptureVolume(context.Background(), "v1"); err != nil {
		t.Fatal(err)
	}
	_ = p.Close() // no detach: the record stays Live, naming this host and copy
	h := layoutHead(t, fixture)
	if h.State != layout.StateLive || h.Holder != "s1/r1" || h.Epoch != 3 {
		t.Fatalf("setup HEAD %+v", h)
	}
	return h
}

func openServing(t *testing.T, p *durable.DurableProvider) frontend.Backend {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b, err := p.Open(ctx, "v1")
	if err != nil {
		t.Fatalf("open with the master down: %v", err)
	}
	return b
}

// TestBlock12Step1_MasterDownRestartServesOnTheRecord is gone:
// an old-birth volume no longer starts on its record without the master
// (TestBlock12OldBirthRestartWaitsForTheMaster asserts the rule).

// A record WITHOUT a birth names another holder; the master's projection naming this host at a higher epoch takes it
// after the old lease (the public line's forced move). A named record is never taken while live (the claim's
// exhaustive table and the named start's refusal).
func TestBlock12Step1_AProjectionAtAHigherEpochTakesALiveRecordWithoutABirth(t *testing.T) {
	fixture := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
	other := recordProvider(t, t.TempDir(), fixture, v1View())
	writeSync(t, openRecovered(t, other), 33, 0x33)
	if _, err := other.CaptureVolume(context.Background(), "v1"); err != nil {
		t.Fatal(err)
	}
	_ = other.Close()
	before := layoutHead(t, fixture)
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096,
		NumBlocks: pcBlocks, ChunkBlocks: pcChunkBlocks, ChunkHolder: "s2/r2"}
	fixture.Configure(&cfg)
	p, err := durable.NewDurableProvider(cfg, viewAs("r2", 4))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.RecoverVolume(context.Background(), "v1"); err != nil {
		t.Fatalf("recover under a projection at a higher epoch: %v", err)
	}
	if h := layoutHead(t, fixture); h.Gen <= before.Gen || h.Holder != "s2/r2" || h.Epoch != 4 {
		t.Fatalf("HEAD after a projection naming this host at epoch 4 over another's Live record without a birth: %+v; want taken", h)
	}
	if err := p.Backend("v1").AdmitsIO(); err != nil {
		t.Fatalf("the new holder does not admit I/O: %v", err)
	}
}

// A volume WITHOUT a name follows the master's line (only a named volume's line is bound by its record): a projection
// differing in endpoint version, and an outage, each refuse I/O as a stale line until the master's line matches.
func TestBlock12Step1_AVolumeWithoutANameFollowsTheMastersLine(t *testing.T) {
	fixture := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
	view := v1View()
	p := recordProvider(t, t.TempDir(), fixture, view)
	openRecovered(t, p)
	b := openServing(t, p)
	ctx := context.Background()
	for _, step := range []struct {
		name string
		proj frontend.Projection
	}{
		{"same holder, endpoint 2", healthyProj(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 3, EndpointVersion: 2})},
		{"second outage", frontend.Projection{VolumeID: "v1", ReplicaID: "r1"}},
	} {
		view.set(step.proj)
		if _, err := b.Write(ctx, 0, block(0x6c)); err == nil {
			t.Fatalf("%s: write served; want refused (the master's line moved)", step.name)
		}
	}
}
