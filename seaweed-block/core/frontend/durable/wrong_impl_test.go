package durable

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// The copy of a volume that saves to the store is no plain walstore volume: what
// is not loaded yet would read as zeros. Its header says what it is, whatever
// files lie beside it, and the refusal changes nothing.
func TestACopyOfAStoredVolumeIsNotOpenedAsWALStore(t *testing.T) {
	ctx := context.Background()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cat, err := chunkstore.NewBCatalog(chunkstore.NewMemFiler(), &kzLayoutBlobs{b: map[string][]byte{}}, "/open-at")
	must(err)
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096})
	must(err)
	data := bytes.Repeat([]byte{0x5a}, 4096)
	open := func(root, holder string) *DurableProvider {
		h, _, err := cat.ReadHead(ctx, res.Ref)
		must(err)
		p := openAtProvider(t, root, cat, res.Ref, holder, noMaster)
		_, err = p.EnsureStorage("v1")
		must(err)
		must(p.OpenAt(ctx, "v1", layout.At{VolumeID: h.VolumeID, Gen: h.Gen}))
		return p
	}
	first := open(t.TempDir(), "srv-a")
	_, err = first.Backend("v1").Write(ctx, 0, data)
	must(err)
	_, _, err = first.DetachVolumePlain(ctx, "v1")
	must(err)
	must(first.Close())

	made := t.TempDir() // the store file is there, and nothing was opened from the volume's record
	p := openAtProvider(t, made, cat, res.Ref, "srv-b", noMaster)
	_, err = p.EnsureStorage("v1")
	must(err)
	must(p.Close())
	used := t.TempDir() // block 0 is not loaded
	p = open(used, "srv-b")
	_, err = p.Backend("v1").Write(ctx, 100*4096, data)
	must(err)
	must(p.Close())
	must(os.WriteFile(filepath.Join(used, "v1.bin.cut-cow-left"), data, 0o600)) // an open takes this away
	bare := t.TempDir()
	must(os.CopyFS(bare, os.DirFS(used)))
	record := filepath.Join(bare, "v1.bin.chunkrecord")
	if _, err := os.Stat(record); err != nil {
		t.Fatalf("setup: %v", err)
	}
	must(os.Rename(record, filepath.Join(t.TempDir(), "gone")))

	for _, c := range []struct{ name, root string }{{"made", made}, {"used", used}, {"without its chunk record", bare}} {
		for _, impl := range []ImplName{ImplWALStore, ImplAuto} {
			t.Run(c.name+" "+string(impl), func(t *testing.T) {
				before := filesUnder(t, c.root)
				p, err := NewDurableProvider(ProviderConfig{Impl: impl, StorageRoot: c.root, BlockSize: 4096, NumBlocks: 256}, noMaster)
				must(err)
				s, err := p.EnsureStorage("v1")
				if err == nil {
					_, rerr := s.Recover()
					b, _ := s.Read(0)
					t.Errorf("it was opened (recover: %v); block 0 reads as zeros: %t", rerr, bytes.Equal(b, make([]byte, 4096)))
				} else if !errors.Is(err, ErrImplKindMismatch) {
					t.Errorf("%v; want %v", err, ErrImplKindMismatch)
				}
				_ = p.Close()
				if err != nil && !maps.Equal(before, filesUnder(t, c.root)) {
					t.Error("the refusal changed the copy")
				}
			})
		}
	}
}

// The making of a copy was cut before its header said what it is. No claim was
// made and nothing was served: it is an empty volume, as an empty directory is.
func TestACopyCutBeforeItSaysWhatItIsIsAnEmptyVolume(t *testing.T) {
	for _, impl := range []ImplName{ImplWALStore, ImplAuto, ImplWALStoreChunk} {
		root := t.TempDir()
		ws, err := storage.CreateWALStoreWithOptions(filepath.Join(root, "v1.bin"), 256, 4096, storage.WALStoreOptions{ChunkBlocks: 16})
		if err != nil {
			t.Fatal(err)
		}
		if err := ws.Close(); err != nil {
			t.Fatal(err)
		}
		var p *DurableProvider
		if impl == ImplWALStoreChunk {
			p = openAtProvider(t, root, nil, chunkstore.VolumeRef{}, "srv-a", noMaster)
		} else if p, err = NewDurableProvider(ProviderConfig{Impl: impl, StorageRoot: root, BlockSize: 4096, NumBlocks: 256}, noMaster); err != nil {
			t.Fatal(err)
		}
		_, err = p.EnsureStorage("v1")
		if refused := err != nil && strings.Contains(err.Error(), "no layout identity; recreate it"); refused != (impl == ImplWALStoreChunk) || !refused && err != nil {
			t.Errorf("as %q: %v", impl, err)
		}
		if err := p.Close(); err != nil {
			t.Error(err)
		}
	}
}

func TestAPlainWALStoreIsOpenedAgain(t *testing.T) {
	root, data := t.TempDir(), bytes.Repeat([]byte{0x5a}, 4096)
	for i, impl := range []ImplName{ImplWALStore, ImplWALStore, ImplAuto} {
		p, err := NewDurableProvider(ProviderConfig{Impl: impl, StorageRoot: root, BlockSize: 4096, NumBlocks: 256}, noMaster)
		if err != nil {
			t.Fatal(err)
		}
		s, err := p.EnsureStorage("v1")
		if err != nil {
			t.Fatalf("start %d as %q: %v", i, impl, err)
		}
		if _, err := s.Recover(); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			_, err = s.Write(7, data)
			if err == nil {
				_, err = s.Sync()
			}
		}
		if got, rerr := s.Read(7); err != nil || rerr != nil || !bytes.Equal(got, data) {
			t.Fatalf("start %d as %q: write %v, read %v; want the block that was written", i, impl, err, rerr)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func filesUnder(t *testing.T, root string) map[string]string {
	t.Helper()
	files := map[string]string{}
	if err := filepath.WalkDir(root, func(path string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			files[path] = "a directory"
			return err
		}
		b, err := os.ReadFile(path)
		files[path] = string(b)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return files
}
