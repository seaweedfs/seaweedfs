//go:build swblock_lab_bigvol

package durable_test

import (
	"bytes"
	"log"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// A lab build creates a volume larger than the local free space where a
// release build refuses (TestCreateRefusesWithoutLocalHeadroom), and says so:
// the LAB BUILD warning names the free bytes and the size it needs.
func TestLabBuildCreatesWithoutLocalHeadroom(t *testing.T) {
	defer durable.SetRootFreeForTest(8 << 20)()
	var logged bytes.Buffer
	orig := log.Writer()
	log.SetOutput(&logged)
	defer log.SetOutput(orig)
	p, err := durable.NewDurableProvider(durable.ProviderConfig{Impl: durable.ImplWALStore, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 65536}, v1View())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatalf("a lab build refused a create without headroom: %v", err)
	}
	if out := logged.String(); !strings.Contains(out, "LAB BUILD") || !strings.Contains(out, "8388608 bytes free") || !strings.Contains(out, "below its size 268435456") {
		t.Fatalf("no LAB BUILD warning naming the free space and the size: %q", out)
	}
}
