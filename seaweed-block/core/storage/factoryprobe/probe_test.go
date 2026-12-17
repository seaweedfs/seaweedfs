// Package factoryprobe links the storage package WITHOUT its _test.go files,
// so it sees the production build: no test allowance exists here. A factory
// CREATE refuses with the typed error, invokes no callback and leaves no
// file; an ordinary open still enforces the intent-cell fence.
package factoryprobe

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

func TestProductionFactoryCreateRefuses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store")
	called := false
	opts := storage.WALStoreOptions{MetadataFactory: func(storage.BlockMetadataFile, storage.BlockMetadataLayout) (storage.BlockMetadataBinding, error) {
		called = true
		return storage.BlockMetadataBinding{}, nil
	}}
	s, err := storage.CreateWALStoreWithOptions(path, 16, 4096, opts)
	if err == nil {
		_ = s.Close()
		t.Fatal("a production factory create succeeded")
	}
	// The typed error is unexported; its text is the contract seen from here.
	if !strings.Contains(err.Error(), "no provable intent-cell place") {
		t.Fatalf("factory create: %v; want the no-provable-intent-cell-place refusal", err)
	}
	if called {
		t.Fatal("the factory callback ran before the refusal")
	}
	if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("the refused create left a file: %v", statErr)
	}
}

// An enrolled store whose cell page is erased refuses an ordinary open: the
// fence holds in the production build.
func TestProductionOpenEnforcesTheFence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store")
	s, err := storage.CreateWALStore(path, 16, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// A created store ends with its cell page (D2 PLACE): zero that page.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	st, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(make([]byte, 4096), st.Size()-4096); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	x, err := storage.OpenWALStore(path)
	if err == nil {
		_ = x.Close()
		t.Fatal("an enrolled store with an erased cell opened")
	}
	if !errors.Is(err, storage.ErrDescriptorIntentLost) || errors.Is(err, storage.ErrDescriptorIntentAbsent) {
		t.Fatalf("open: %v; want ErrDescriptorIntentLost (operator recovery)", err)
	}
}
