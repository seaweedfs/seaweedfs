package durable_test

import (
	"bytes"
	"context"
	"log"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/geometry"
)

// A volume that is started with a larger size than its store has gets it, and
// keeps its data. It never gets smaller. Without room for the larger size on the
// disk, or when its writes wait for its replicas, it is served as it is.
func TestAVolumeStartedWithALargerSizeGrows(t *testing.T) {
	const mib = uint64(1 << 20)
	for _, c := range []struct {
		name         string
		growTo, want uint64
		free         int64 // on the disk; 0: what there is
		replicas     bool  // its writes wait for them
		log          string
	}{
		{"larger", 256 * mib, 256 * mib, 0, false, "volume v1 is larger: 65536 blocks, it had 4096"},
		{"no size given", 0, 16 * mib, 0, false, ""},
		{"smaller", 8 * mib, 16 * mib, 0, false, ""},
		{"larger than the disk", 256 * mib, 16 * mib, 8 << 20, false, "WARNING volume v1 stays at 4096 blocks, not the 65536 it was started with"},
		{"larger than a volume can be", 1 << 62, 16 * mib, 0, false, "WARNING volume v1 stays at 4096 blocks"},
		{"larger, with replicas", 256 * mib, 16 * mib, 0, true, "WARNING volume v1 stays at 4096 blocks, not the 65536 it was started with: its writes wait for its replicas"},
		{"the same, with replicas", 16 * mib, 16 * mib, 0, true, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			if c.free != 0 && geometry.LabBigVolume {
				t.Skip("a lab build does not ask for the room")
			}
			root, data := t.TempDir(), bytes.Repeat([]byte{0xa5}, 4096)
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
			p := start(durable.ProviderConfig{NumBlocks: 4096})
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
			store := start(durable.ProviderConfig{GrowToBytes: c.growTo, AckNeedsReplicas: c.replicas}).LogicalStorage("v1")
			if got := uint64(store.NumBlocks()) * uint64(store.BlockSize()); got != c.want {
				t.Fatalf("%d bytes, want %d", got, c.want)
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
