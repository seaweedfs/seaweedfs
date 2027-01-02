package durable_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"log"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/geometry"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A volume that is started with a larger size than its store has gets it, and
// keeps its data. It never gets smaller. Without room for the larger size on the
// disk, or when its writes wait for its replicas, it is served as it is.
func TestAVolumeStartedWithALargerSizeGrows(t *testing.T) {
	for _, c := range []struct {
		name         string
		growTo, want uint64 // blocks
		free         int64  // on the disk; 0: what there is
		replicas     bool   // its writes wait for them
		blockSize    int    // of the volume; 0: 4096
		log          string
	}{
		{"larger", 65536, 65536, 0, false, 0, "volume v1 is larger: 65536 blocks, it had 4096"},
		{"blocks of 512 bytes", 65536, 65536, 0, false, 512, "volume v1 is larger: 65536 blocks, it had 4096"},
		{"no size given", 0, 4096, 0, false, 0, ""},
		{"smaller", 2048, 4096, 0, false, 0, ""},
		{"larger than the disk", 65536, 4096, 8 << 20, false, 0, "WARNING volume v1 stays at 4096 blocks, not the 65536 it was started with"},
		{"larger than a volume can be", 1 << 32, 4096, 0, false, 0, "WARNING volume v1 stays at 4096 blocks"},
		{"larger, with replicas", 65536, 4096, 0, true, 0, "WARNING volume v1 stays at 4096 blocks, not the 65536 it was started with: its writes wait for its replicas"},
		{"the same, with replicas", 4096, 4096, 0, true, 0, "volume v1 has the 4096 blocks it was started with"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if c.free != 0 && geometry.LabBigVolume {
				t.Skip("a lab build does not ask for the room")
			}
			root, data := t.TempDir(), bytes.Repeat([]byte{0xa5}, cmp.Or(c.blockSize, 4096))
			start := func(cfg durable.ProviderConfig) *durable.DurableProvider {
				cfg.Impl, cfg.StorageRoot = durable.ImplWALStore, root
				p, err := durable.NewDurableProvider(cfg, v1View())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = p.Close() })
				if _, err := p.EnsureStorage("v1"); err != nil {
					t.Fatal(err)
				}
				if _, err := p.RecoverVolume(context.Background(), "v1"); err != nil {
					t.Fatal(err)
				}
				return p
			}
			p := start(durable.ProviderConfig{NumBlocks: 4096, BlockSize: c.blockSize})
			if _, err := p.LogicalStorage("v1").Write(4095, data); err != nil {
				t.Fatal(err)
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			if c.free != 0 {
				t.Cleanup(durable.SetRootFreeForTest(c.free))
			}
			var out bytes.Buffer
			prior := log.Writer()
			log.SetOutput(&out)
			t.Cleanup(func() { log.SetOutput(prior) })
			store := start(durable.ProviderConfig{GrowToBlocks: c.growTo, AckNeedsReplicas: c.replicas}).LogicalStorage("v1")
			if got := uint64(store.NumBlocks()); got != c.want {
				t.Fatalf("%d blocks, want %d", got, c.want)
			}
			if got, err := store.Read(4095); err != nil || !bytes.Equal(got, data) {
				t.Fatalf("the data written before: %v", err)
			}
			if c.log != "" && !strings.Contains(out.String(), c.log) || c.log == "" && strings.Contains(out.String(), "volume v1 ") {
				t.Fatalf("want the line %q in:\n%s", c.log, out.String())
			}
		})
	}
}

// A sync that fails stops the store for good. When it is one of a grow, the
// volume is not served at its old size: every write would fail.
func TestAVolumeWhoseGrowStopsItsStoreIsNotServed(t *testing.T) {
	root := t.TempDir()
	start := func(cfg durable.ProviderConfig) (*durable.DurableProvider, *storage.WALStore) {
		cfg.Impl, cfg.StorageRoot = durable.ImplWALStore, root
		p, err := durable.NewDurableProvider(cfg, v1View())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
		if _, err := p.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		return p, p.LogicalStorage("v1").(*storage.WALStore)
	}
	p, _ := start(durable.ProviderConfig{NumBlocks: 4096})
	if _, err := p.RecoverVolume(context.Background(), "v1"); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	// The syncs of a start that does not grow: the next one is of the grow.
	p, ws := start(durable.ProviderConfig{})
	syncs, recovery := 0, 0
	ws.WrapSyncForTest(func(sync func() error) error { recovery++; return sync() })
	if _, err := p.RecoverVolume(context.Background(), "v1"); err != nil {
		t.Fatal(err)
	}
	inRecovery := recovery
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p, ws = start(durable.ProviderConfig{GrowToBlocks: 65536})
	lost := errors.New("test: the disk lost a write")
	ws.WrapSyncForTest(func(sync func() error) error {
		if syncs++; syncs > inRecovery {
			return lost
		}
		return sync()
	})
	report, err := p.RecoverVolume(context.Background(), "v1")
	if !errors.Is(err, lost) || report.Err == nil || !strings.Contains(report.Evidence, "could not get 65536 blocks, it has 4096") {
		t.Fatalf("recover: %v, evidence %q; want the failed sync of the grow", err, report.Evidence)
	}
	select {
	case <-p.Backend("v1").FirstServing():
		t.Fatal("the backend takes I/O for a store that has stopped")
	default:
	}
}
