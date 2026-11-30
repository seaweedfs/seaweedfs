package durable_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// The empty selector (ImplAuto) creates new volumes as walstore and opens an
// existing volume with the implementation its on-disk superblock names, so
// volumes created under the old smartwal default keep opening. An explicit
// selector still refuses a different on-disk format
// (TestT3b_DurableProvider_Open_ImplKindMismatch_FailsFast).

func autoProvider(t *testing.T, root string, impl durable.ImplName) *durable.DurableProvider {
	t.Helper()
	id := frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1}
	p, err := durable.NewDurableProvider(durable.ProviderConfig{
		Impl:        impl,
		StorageRoot: root,
		BlockSize:   4096,
		NumBlocks:   16,
	}, newStubView(healthyProj(id)))
	if err != nil {
		t.Fatalf("NewDurableProvider(%q): %v", impl, err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func onDiskMagic(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	magic := make([]byte, 4)
	if _, err := io.ReadFull(f, magic); err != nil {
		t.Fatal(err)
	}
	return string(magic)
}

func statusImpl(t *testing.T, p *durable.DurableProvider) string {
	t.Helper()
	st := p.DurableStatuses()
	if len(st) != 1 {
		t.Fatalf("DurableStatuses: %d entries, want 1", len(st))
	}
	return st[0].Impl
}

func TestDurableProvider_AutoCreatesWALStore(t *testing.T) {
	if durable.ImplAuto != "" {
		t.Fatalf("ImplAuto=%q; the zero value must be auto", durable.ImplAuto)
	}
	root := t.TempDir()
	p := autoProvider(t, root, durable.ImplAuto)
	defer p.Close()
	if _, err := p.Open(context.Background(), "v1"); err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got := statusImpl(t, p); got != string(durable.ImplWALStore) {
		t.Fatalf("status impl=%q, want walstore", got)
	}
	// Windows keeps the active WALStore file locked; inspect its magic after
	// the provider has released the descriptor, as a restart would.
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if got := onDiskMagic(t, filepath.Join(root, "v1.bin")); got != "SWBK" {
		t.Fatalf("on-disk magic=%q, want SWBK (walstore)", got)
	}
}

func TestDurableProvider_AutoOpensV3FallbackSlot(t *testing.T) {
	root := t.TempDir()
	p := autoProvider(t, root, durable.ImplWALStore)
	s, err := p.EnsureStorage("v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(3, bytes.Repeat([]byte{0x73}, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "v1.bin")
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteAt([]byte{0xff}, 0)
	ce := f.Close()
	if err != nil || ce != nil {
		t.Fatal(err, ce)
	}
	auto := autoProvider(t, root, durable.ImplAuto)
	if _, err := auto.EnsureStorage("v1"); err != nil {
		t.Fatalf("valid v3 fallback must pass the auto probe: %v", err)
	}
	if _, err := auto.RecoverVolume(context.Background(), "v1"); err != nil {
		t.Fatal(err)
	}
}

func TestDurableProvider_AutoOpensExistingVolumeByOnDiskFormat(t *testing.T) {
	for _, impl := range []durable.ImplName{durable.ImplSmartWAL, durable.ImplWALStore, durable.ImplParallelWALStore} {
		t.Run(string(impl), func(t *testing.T) {
			root := t.TempDir()
			created := autoProvider(t, root, impl)
			if _, err := created.Open(context.Background(), "v1"); err != nil {
				t.Fatalf("create %s: %v", impl, err)
			}
			if err := created.Close(); err != nil {
				t.Fatalf("close %s: %v", impl, err)
			}

			p := autoProvider(t, root, durable.ImplAuto)
			defer p.Close()
			if _, err := p.Open(context.Background(), "v1"); err != nil {
				if errors.Is(err, durable.ErrImplKindMismatch) {
					t.Fatalf("auto refused an existing %s volume: %v", impl, err)
				}
				t.Fatalf("auto Open of an existing %s volume: %v", impl, err)
			}
			if got := statusImpl(t, p); got != string(impl) {
				t.Fatalf("status impl=%q, want the on-disk %q", got, impl)
			}
		})
	}
}

func TestDurableProvider_AutoRefusesUnknownOnDiskFormat(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "v1.bin"), make([]byte, 8192), 0o600); err != nil {
		t.Fatal(err)
	}
	p := autoProvider(t, root, durable.ImplAuto)
	defer p.Close()
	if _, err := p.Open(context.Background(), "v1"); !errors.Is(err, durable.ErrImplKindMismatch) {
		t.Fatalf("auto Open of an unrecognized file: %v, want ErrImplKindMismatch", err)
	}
}

// removedEngineFile writes a volume file carrying a removed engine's magic:
// at offset 0, or (a parallel-walstore volume whose first header is torn)
// only in its second header at 4096.
func removedEngineFile(t *testing.T, root string, magic0, magic4096 string) []byte {
	t.Helper()
	buf := bytes.Repeat([]byte{0xA5}, 8192)
	copy(buf[0:4], magic0)
	copy(buf[4096:4100], magic4096)
	if err := os.WriteFile(filepath.Join(root, "v1.bin"), buf, 0o600); err != nil {
		t.Fatal(err)
	}
	return buf
}

// A volume created by a removed experimental engine is refused typed, with
// the advice an operator acts on, under the auto and the walstore selector
// alike (no selector coerces it), and the refusal never writes the file.
func TestDurableProvider_RefusesRemovedEngineVolumes(t *testing.T) {
	for _, c := range []struct {
		name, magic0, magic4096 string
		engine                  durable.ImplName
	}{
		{"smartwal", "SWAW", "", "smartwal"},
		{"parallel-walstore", "SWPW", "SWPW", "parallel-walstore"},
		{"parallel-walstore torn first header", "BAD!", "SWPW", "parallel-walstore"},
	} {
		for _, sel := range []durable.ImplName{durable.ImplAuto, durable.ImplWALStore} {
			t.Run(c.name+"/selector="+string(sel), func(t *testing.T) {
				root := t.TempDir()
				before := removedEngineFile(t, root, c.magic0, c.magic4096)
				p := autoProvider(t, root, sel)
				_, err := p.Open(context.Background(), "v1")
				var removed *durable.RemovedEngineError
				if !errors.As(err, &removed) || removed.Engine != c.engine || removed.Path == "" || !strings.Contains(err.Error(), durable.RemovedEngineAdvice) {
					t.Fatalf("Open: err=%v, want the typed removed-engine refusal for %s", err, c.engine)
				}
				if err := p.Close(); err != nil {
					t.Fatal(err)
				}
				after, rerr := os.ReadFile(filepath.Join(root, "v1.bin"))
				if rerr != nil || !bytes.Equal(before, after) {
					t.Fatalf("the refused volume file changed (err %v)", rerr)
				}
			})
		}
	}
}

// The removed engines' selector names are refused typed when a provider is
// built, before any volume is touched.
func TestDurableProvider_RefusesRemovedEngineNames(t *testing.T) {
	for _, name := range []durable.ImplName{"smartwal", "parallel-walstore"} {
		_, err := durable.NewDurableProvider(durable.ProviderConfig{Impl: name, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 16}, newStubView(healthyProj(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})))
		var removed *durable.RemovedEngineError
		if !errors.As(err, &removed) || removed.Engine != name || removed.Path != "" || !strings.Contains(err.Error(), durable.RemovedEngineAdvice) {
			t.Fatalf("Impl %q: err=%v, want the typed removed-engine refusal", name, err)
		}
	}
}
