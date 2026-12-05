package chunkstore

import (
	"bytes"
	"context"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// betweenLookupAndUpdate runs before, once, ahead of the first UpdateEntry:
// what other writers do while a stale one is between its lookup and its
// conditional update.
type betweenLookupAndUpdate struct {
	Filer
	once   sync.Once
	before func()
}

func (f *betweenLookupAndUpdate) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	f.once.Do(f.before)
	return f.Filer.UpdateEntry(ctx, dir, e, expected)
}

// Witness of a known store behavior, kept so it stays visible: a stale
// metadata change (a delete-intent page's adoption by an executor that paused
// between its lookup and its update) writes the entry it looked up over an
// object that was deleted and created again with the same tags in between.
// The update is conditional only on the tags, so it passes and puts the
// deleted object's chunk reference on the new entry; on a real filer the new
// entry's chunk is then freed. Snapshot delete publication does not rely on
// this write being refused: it reads each intent page again after adopting it
// (layout TestASnapshotDeleteIsNotPublishedOverAPageWhoseDataWasFreed). When
// metadata changes are fenced against re-created objects, this test flips:
// assert the re-created object's chunk and ErrPrecondition instead.
func TestAStaleMetadataChangeOverwritesARecreatedObject(t *testing.T) {
	ctx := context.Background()
	f, b := newFakeFiler(), newFakeBlobs()
	var id layout.VolumeID
	for i := range id {
		id[i] = 0x30 + byte(i)
	}
	others, err := NewLayoutStore(f, b, "/vol", id)
	if err != nil {
		t.Fatal(err)
	}
	hooked := &betweenLookupAndUpdate{Filer: f}
	stale, err := NewLayoutStore(hooked, b, "/vol", id)
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{0x5a}, 4096)
	rel := layout.NameChunk(1, data).Path()
	dir, name, err := others.object(rel)
	if err != nil {
		t.Fatal(err)
	}
	fidOf := func() string {
		t.Helper()
		e, err := f.LookupEntry(ctx, dir, name)
		if err != nil || len(e.Chunks) != 1 {
			t.Fatalf("lookup %s: %+v %v", rel, e, err)
		}
		return e.Chunks[0].FileId
	}

	if err := others.Create(ctx, rel, data, "producer-1"); err != nil {
		t.Fatal(err)
	}
	first := fidOf()
	meta, found, err := others.Stat(ctx, rel)
	if err != nil || !found {
		t.Fatalf("stat: %v %v", found, err)
	}
	var second string
	hooked.before = func() {
		// While the stale writer is between lookup and update: a cleaner
		// marks and deletes the object, and another executor of the same
		// operation creates it again with the same producer tag.
		if err := others.Mark(ctx, rel, meta, "clean-1"); err != nil {
			t.Errorf("mark: %v", err)
		}
		if err := others.DeleteMarked(ctx, rel, "clean-1"); err != nil {
			t.Errorf("delete: %v", err)
		}
		if err := others.Create(ctx, rel, data, "producer-1"); err != nil {
			t.Errorf("re-create: %v", err)
		}
		second = fidOf()
	}
	reuseErr := stale.Reuse(ctx, rel, meta, "writer-1")

	if second == "" || second == first {
		t.Fatalf("fixture: the object was not re-created with a new chunk (first %s, second %s)", first, second)
	}
	if reuseErr != nil {
		t.Fatalf("the stale update was refused (%v): metadata changes are now fenced, flip this witness", reuseErr)
	}
	if got := fidOf(); got != first {
		t.Fatalf("the stale update left chunk %s, want the deleted object's %s written over the re-created object's %s", got, first, second)
	}
}
