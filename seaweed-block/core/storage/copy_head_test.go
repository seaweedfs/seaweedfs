package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// The head tells which copy it is and if it was used, also of a store whose map
// cannot be read. A store without an id, or with no whole slot, tells nothing.
func TestReadCopyHead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v.bin")
	// with does something to the store and closes it: on Windows nobody reads an open one.
	with := func(open func() (*WALStore, error), do func(*WALStore) error) {
		t.Helper()
		s, err := open()
		if err == nil {
			err = errors.Join(do(s), s.Close())
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	again := func() (*WALStore, error) { return OpenWALStore(path) }
	with(func() (*WALStore, error) { return CreateWALStore(path, 1024, 4096) }, func(*WALStore) error { return nil })
	read := func() (CopyHead, error) {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		h, err := ReadCopyHead(bytes.NewReader(b))
		if after, _ := os.ReadFile(path); !bytes.Equal(b, after) {
			t.Error("the reading changed the file")
		}
		return h, err
	}
	if h, err := read(); err == nil {
		t.Errorf("a store without an id is read as %+v", h)
	}
	with(again, func(s *WALStore) error { return s.SetLayoutIdentity("copy-1", true) })
	if h, err := read(); err != nil || h != (CopyHead{ID: "copy-1"}) {
		t.Errorf("a copy that is not used: %+v, %v", h, err)
	}
	with(again, func(s *WALStore) error {
		return errors.Join(s.SetLayoutIdentity("copy-1", false), s.FenceChunkStateUpgrade(7))
	})
	want := CopyHead{ID: "copy-1", Used: true, Epoch: 7}
	if h, err := read(); err != nil || h != want {
		t.Errorf("a used copy: %+v, %v; want %+v", h, err, want)
	}
	if err := os.Truncate(path+".chunkmap", 0); err != nil {
		t.Fatal(err)
	}
	if h, err := read(); err != nil || h != want {
		t.Errorf("a used copy without its map: %+v, %v; want %+v", h, err, want)
	}
	spoil := func(at int64) {
		f, err := os.OpenFile(path, os.O_WRONLY, 0)
		if err == nil {
			_, err = f.WriteAt([]byte("spoiled"), at+100)
			err = errors.Join(err, f.Close())
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	spoil(slotAOffsetV3)
	if h, err := read(); err != nil || h != want {
		t.Errorf("a used copy with one slot spoiled: %+v, %v; want %+v", h, err, want)
	}
	spoil(slotBOffsetV3)
	if h, err := read(); err == nil {
		t.Errorf("a copy with both slots spoiled is read as %+v", h)
	}
	if h, err := ReadCopyHead(bytes.NewReader(make([]byte, 100))); err == nil {
		t.Errorf("a short file is read as %+v", h)
	}
}
