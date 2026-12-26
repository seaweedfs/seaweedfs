package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// A command that changes chunk metadata runs the chunk condition probe on
// the catalog it opens, so its adoptions and marks send the filer's chunk
// condition as blockvolume's do; a read-only command writes nothing.
func TestOpsChunkWritingCatalogRunsTheChunkConditionProbe(t *testing.T) {
	mem := newMemChunkStore()
	prevDial, prevCheck := dialChunkFiler, checkSingleFiler
	t.Cleanup(func() { dialChunkFiler, checkSingleFiler = prevDial, prevCheck })
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		return mem, func() error { return nil }, nil
	}
	checkSingleFiler = func(context.Context, chunkstore.Filer) error { return nil }
	for _, tc := range []struct {
		writes bool
		guard  string
	}{{true, chunkstore.MetadataGuardChunks}, {false, chunkstore.MetadataGuardReread}} {
		cat, closeFn, exit := bCatalog("snapshot-delete", "filer:18888", link.TLSFiles{}, "/blocks", tc.writes, false, time.Minute, io.Discard, io.Discard)
		if exit >= 0 {
			t.Fatalf("writes=%v: catalog open exited %d", tc.writes, exit)
		}
		_ = closeFn()
		if got := cat.MetadataGuard(); got != tc.guard {
			t.Fatalf("writes=%v: metadata guard %q, want %q", tc.writes, got, tc.guard)
		}
		left, err := mem.ListEntries(context.Background(), "/blocks", "", "", 100)
		if err != nil || len(left) != 0 {
			t.Fatalf("writes=%v: %d entries left under the catalog base (%v)", tc.writes, len(left), err)
		}
	}
}

// stalledProbeFiler stalls the probe's disposable HEAD create until its
// context ends.
type stalledProbeFiler struct{ *memChunkStore }

func (f stalledProbeFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error {
	if inStartupProbe(dir, e.GetName()) {
		<-ctx.Done()
		return ctx.Err()
	}
	return f.memChunkStore.CreateEntry(ctx, dir, e, oExcl)
}

// The probe runs within the command's --timeout: after a passing census, a
// probe stalled on its filer ends at the timeout, leaves the guard off and
// refuses nothing.
func TestOpsChunkWritingCatalogProbeIsBoundedByTheTimeout(t *testing.T) {
	mem := newMemChunkStore()
	prevDial, prevCheck := dialChunkFiler, checkSingleFiler
	t.Cleanup(func() { dialChunkFiler, checkSingleFiler = prevDial, prevCheck })
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		return stalledProbeFiler{mem}, func() error { return nil }, nil
	}
	checkSingleFiler = func(context.Context, chunkstore.Filer) error { return nil }
	start := time.Now()
	cat, closeFn, exit := bCatalog("snapshot-delete", "filer:18888", link.TLSFiles{}, "/blocks", true, false, 200*time.Millisecond, io.Discard, io.Discard)
	if exit >= 0 {
		t.Fatalf("a stalled probe refused the command: exit %d", exit)
	}
	_ = closeFn()
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("a stalled probe held the command %v past its 200ms --timeout", took)
	}
	if got := cat.MetadataGuard(); got != chunkstore.MetadataGuardReread {
		t.Fatalf("metadata guard %q after a stalled probe, want %q", got, chunkstore.MetadataGuardReread)
	}
}

// betweenLookupAndUpdate runs before, once it is set, ahead of the next
// update: what other writers do while a stale one is between its lookup and
// its update.
type betweenLookupAndUpdate struct {
	*memChunkStore
	before func()
}

func (f *betweenLookupAndUpdate) runBefore() {
	if b := f.before; b != nil {
		f.before = nil
		b()
	}
}

func (f *betweenLookupAndUpdate) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	f.runBefore()
	return f.memChunkStore.UpdateEntry(ctx, dir, e, expected)
}

func (f *betweenLookupAndUpdate) UpdateEntryIfChunks(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte, fids []string) error {
	f.runBefore()
	return f.memChunkStore.UpdateEntryIfChunks(ctx, dir, e, expected, fids)
}

// A writing command's adoption that paused between its lookup and its update
// does not land on an object a cleaner deleted and another executor created
// again in between, through the store of the catalog bCatalog opens. An
// unchanged object is still adopted; a catalog that ran no probe lets the
// stale write through.
func TestOpsChunkStaleCLIAdoptionDoesNotOverwriteARecreatedObject(t *testing.T) {
	for _, tc := range []struct {
		name             string
		writes, recreate bool
	}{
		{"probed catalog, recreated object", true, true},
		{"probed catalog, unchanged object", true, false},
		{"catalog without the probe, recreated object", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mem := newMemChunkStore()
			hooked := &betweenLookupAndUpdate{memChunkStore: mem}
			prevDial, prevCheck := dialChunkFiler, checkSingleFiler
			t.Cleanup(func() { dialChunkFiler, checkSingleFiler = prevDial, prevCheck })
			dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
				return hooked, func() error { return nil }, nil
			}
			checkSingleFiler = func(context.Context, chunkstore.Filer) error { return nil }
			cat, closeFn, exit := bCatalog("snapshot-delete", "filer:18888", link.TLSFiles{}, "/blocks", tc.writes, false, time.Minute, io.Discard, io.Discard)
			if exit >= 0 {
				t.Fatalf("catalog open exited %d", exit)
			}
			defer closeFn()
			id, err := layout.NewVolumeID()
			if err != nil {
				t.Fatal(err)
			}
			ref := chunkstore.VolumeRef{Name: "v", ID: id}
			stale, err := cat.Store(ref)
			if err != nil {
				t.Fatal(err)
			}
			others, err := chunkstore.NewLayoutStore(mem, mem, path.Join("/blocks", ref.Dir()), id)
			if err != nil {
				t.Fatal(err)
			}
			data := bytes.Repeat([]byte{0x5a}, 4096)
			rel := layout.NameChunk(1, data).Path()
			obj := path.Join("/blocks", ref.Dir(), rel)
			fid := func() string {
				e, err := mem.LookupEntry(ctx, path.Dir(obj), path.Base(obj))
				if err != nil || len(e.Chunks) != 1 {
					t.Fatalf("lookup %s: %+v %v", rel, e, err)
				}
				return e.Chunks[0].FileId
			}
			if err := others.Create(ctx, rel, data, "producer-1"); err != nil {
				t.Fatal(err)
			}
			first := fid()
			meta, found, err := others.Stat(ctx, rel)
			if err != nil || !found {
				t.Fatalf("stat: %v %v", found, err)
			}
			second := first
			if tc.recreate {
				hooked.before = func() {
					if err := others.Mark(ctx, rel, meta, "clean-1"); err != nil {
						t.Errorf("mark: %v", err)
					}
					if err := others.DeleteMarked(ctx, rel, "clean-1"); err != nil {
						t.Errorf("delete: %v", err)
					}
					if err := others.Create(ctx, rel, data, "producer-1"); err != nil {
						t.Errorf("re-create: %v", err)
					}
					second = fid()
				}
			}
			err = stale.Reuse(ctx, rel, meta, "writer-1")
			if tc.recreate && second == first {
				t.Fatalf("fixture: the object was not re-created with a new chunk (%s)", first)
			}
			switch {
			case tc.writes && tc.recreate:
				if !errors.Is(err, layout.ErrPrecondition) {
					t.Fatalf("the stale CLI adoption over a re-created object answered %v, want ErrPrecondition", err)
				}
				if got := fid(); got != second {
					t.Fatalf("the stale CLI adoption wrote chunk %s over the re-created object's %s", got, second)
				}
			case tc.recreate:
				if err != nil || fid() != first {
					t.Fatalf("control: without the probe the stale adoption should land (err %v, chunk %s, first %s)", err, fid(), first)
				}
			default:
				if err != nil {
					t.Fatalf("adoption of an unchanged object: %v", err)
				}
				if m, _, err := others.Stat(ctx, rel); err != nil || m.Session != "writer-1" {
					t.Fatalf("after adoption: %+v %v", m, err)
				}
			}
		})
	}
}

// inStartupProbe reports whether dir/name lies in a catalog probe's
// disposable directory: a fake that stalls object deletes lets the probe's
// own cleanup through, as a real filer deletes its inline HEAD at once.
func inStartupProbe(dir, name string) bool {
	return strings.Contains(path.Join(dir, name), "/.startup-head-probe-")
}
