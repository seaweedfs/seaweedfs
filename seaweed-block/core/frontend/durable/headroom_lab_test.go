//go:build swblock_lab_bigvol

package durable_test

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// A lab build creates a volume larger than the local free space, with a
// warning, where a release build refuses (TestCreateRefusesWithoutLocalHeadroom).
func TestLabBuildCreatesWithoutLocalHeadroom(t *testing.T) {
	defer durable.SetRootFreeForTest(8 << 20)()
	p, err := durable.NewDurableProvider(durable.ProviderConfig{Impl: durable.ImplWALStore, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 65536}, v1View())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatalf("a lab build refused a create without headroom: %v", err)
	}
}
