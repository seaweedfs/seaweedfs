package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// betweenLookupAndUpdate runs before, once, ahead of the first update: what
// other writers do while a stale one is between its lookup and its
// conditional update. It forwards the chunk condition, so a store over it can
// run with the guard on.
type betweenLookupAndUpdate struct {
	Filer
	once   sync.Once
	before func()
}

func (f *betweenLookupAndUpdate) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	f.once.Do(f.before)
	return f.Filer.UpdateEntry(ctx, dir, e, expected)
}

func (f *betweenLookupAndUpdate) UpdateEntryIfChunks(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte, fids []string) error {
	f.once.Do(f.before)
	return f.Filer.(ChunkConditionFiler).UpdateEntryIfChunks(ctx, dir, e, expected, fids)
}

// recreatedObject is one object that a stale writer looked up, then (while
// the writer was between its lookup and its update) a cleaner marked and
// deleted, and another executor of the same operation created again with the
// same producer tag and a new chunk.
type recreatedObject struct {
	f             *fakeFiler
	others, stale *LayoutStore
	rel           string
	meta          layout.ObjectMeta
	first, second string
	fid           func() (string, bool)
}

func newRecreatedObject(t *testing.T, guard bool) *recreatedObject {
	t.Helper()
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
	stale.SetChunkGuard(guard)
	data := bytes.Repeat([]byte{0x5a}, 4096)
	o := &recreatedObject{f: f, others: others, stale: stale, rel: layout.NameChunk(1, data).Path()}
	dir, name, err := others.object(o.rel)
	if err != nil {
		t.Fatal(err)
	}
	o.fid = func() (string, bool) {
		e, err := f.LookupEntry(ctx, dir, name)
		if errors.Is(err, ErrNotFound) {
			return "", false
		}
		if err != nil || len(e.Chunks) != 1 {
			t.Fatalf("lookup %s: %+v %v", o.rel, e, err)
		}
		return e.Chunks[0].FileId, true
	}
	if err := others.Create(ctx, o.rel, data, "producer-1"); err != nil {
		t.Fatal(err)
	}
	o.first, _ = o.fid()
	meta, found, err := others.Stat(ctx, o.rel)
	if err != nil || !found {
		t.Fatalf("stat: %v %v", found, err)
	}
	o.meta = meta
	hooked.before = func() {
		if err := others.Mark(ctx, o.rel, meta, "clean-1"); err != nil {
			t.Errorf("mark: %v", err)
		}
		if err := others.DeleteMarked(ctx, o.rel, "clean-1"); err != nil {
			t.Errorf("delete: %v", err)
		}
		if err := others.Create(ctx, o.rel, data, "producer-1"); err != nil {
			t.Errorf("re-create: %v", err)
		}
		o.second, _ = o.fid()
	}
	return o
}

func (o *recreatedObject) checkRecreated(t *testing.T) {
	t.Helper()
	if o.second == "" || o.second == o.first {
		t.Fatalf("fixture: the object was not re-created with a new chunk (first %s, second %s)", o.first, o.second)
	}
}

// A stale metadata change (a delete-intent page's adoption by an executor
// that paused between its lookup and its update) must not write the entry it
// looked up over an object deleted and created again with the same tags in
// between: the update would put the deleted object's chunk on the new entry,
// and the filer would free the new entry's chunk. With the filer's chunk
// condition the write is refused, since a re-created object has a new chunk.
func TestAStaleMetadataChangeDoesNotOverwriteARecreatedObject(t *testing.T) {
	o := newRecreatedObject(t, true)
	err := o.stale.Reuse(context.Background(), o.rel, o.meta, "writer-1")
	o.checkRecreated(t)
	if !errors.Is(err, layout.ErrPrecondition) {
		t.Fatalf("the stale update over a re-created object answered %v, want ErrPrecondition", err)
	}
	if got, _ := o.fid(); got != o.second {
		t.Fatalf("the stale update wrote chunk %s over the re-created object's %s", got, o.second)
	}
}

// With the guard on, a metadata change of an object nobody touched since its
// lookup still lands: adoption retags it, and a cleaner marks and deletes it.
func TestWithTheChunkGuardAnUnchangedObjectIsStillAdoptedMarkedAndDeleted(t *testing.T) {
	ctx := context.Background()
	f, b := newFakeFiler(), newFakeBlobs()
	var id layout.VolumeID
	for i := range id {
		id[i] = 0x40 + byte(i)
	}
	st, err := NewLayoutStore(f, b, "/vol", id)
	if err != nil {
		t.Fatal(err)
	}
	st.SetChunkGuard(true)
	data := bytes.Repeat([]byte{0x3c}, 4096)
	rel := layout.NameChunk(1, data).Path()
	if err := st.Create(ctx, rel, data, "producer-1"); err != nil {
		t.Fatal(err)
	}
	meta, _, err := st.Stat(ctx, rel)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Reuse(ctx, rel, meta, "writer-1"); err != nil {
		t.Fatalf("guarded adoption of an unchanged object: %v", err)
	}
	if meta, _, err = st.Stat(ctx, rel); err != nil || meta.Session != "writer-1" {
		t.Fatalf("after adoption: %+v %v", meta, err)
	}
	if err := st.Mark(ctx, rel, meta, "clean-1"); err != nil {
		t.Fatalf("guarded mark of an unchanged object: %v", err)
	}
	if err := st.DeleteMarked(ctx, rel, "clean-1"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, found, err := st.Stat(ctx, rel); err != nil || found {
		t.Fatalf("the marked object was not deleted: found %v %v", found, err)
	}
}

// A cleaner that looked up an object to mark it, then paused, must not
// delete the object created again in between: its mark is refused, so its
// delete (which expects that mark) is refused too.
func TestAStaleCleanerMarkDoesNotDeleteARecreatedObject(t *testing.T) {
	o := newRecreatedObject(t, true)
	ctx := context.Background()
	markErr := o.stale.Mark(ctx, o.rel, o.meta, "clean-2")
	o.checkRecreated(t)
	if !errors.Is(markErr, layout.ErrPrecondition) {
		t.Fatalf("the stale mark over a re-created object answered %v, want ErrPrecondition", markErr)
	}
	if err := o.stale.DeleteMarked(ctx, o.rel, "clean-2"); !errors.Is(err, layout.ErrPrecondition) {
		t.Fatalf("deleting under the refused mark answered %v, want ErrPrecondition", err)
	}
	if got, found := o.fid(); !found || got != o.second {
		t.Fatalf("the re-created object is gone or changed: chunk %q found %v, want %s", got, found, o.second)
	}
}

// Without the chunk condition (a filer that does not enforce it) both stale
// writes land: the store behavior the delete intent page re-read exists for,
// kept visible here.
func TestWithoutTheChunkGuardAStaleMetadataChangeOverwritesARecreatedObject(t *testing.T) {
	t.Run("adoption", func(t *testing.T) {
		o := newRecreatedObject(t, false)
		err := o.stale.Reuse(context.Background(), o.rel, o.meta, "writer-1")
		o.checkRecreated(t)
		if err != nil {
			t.Fatalf("the unguarded stale update was refused (%v)", err)
		}
		if got, _ := o.fid(); got != o.first {
			t.Fatalf("the unguarded stale update left chunk %s, want the deleted object's %s", got, o.first)
		}
	})
	t.Run("cleaner", func(t *testing.T) {
		o := newRecreatedObject(t, false)
		ctx := context.Background()
		if err := o.stale.Mark(ctx, o.rel, o.meta, "clean-2"); err != nil {
			t.Fatalf("the unguarded stale mark was refused (%v)", err)
		}
		o.checkRecreated(t)
		if err := o.stale.DeleteMarked(ctx, o.rel, "clean-2"); err != nil {
			t.Fatalf("delete: %v", err)
		}
		if _, found := o.fid(); found {
			t.Fatal("the unguarded stale mark did not lead to the re-created object's deletion")
		}
	})
}
