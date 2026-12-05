package main

import (
	"context"
	"io"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
)

// A command that changes chunk metadata runs the chunk condition probe on
// the catalog it opens, so its adoptions and marks send the filer's chunk
// condition as blockvolume's do; a read-only command writes nothing.
func TestOpsChunkWritingCatalogRunsTheChunkConditionProbe(t *testing.T) {
	mem := newMemChunkStore()
	prevDial, prevCheck := dialChunkFiler, checkSingleFiler
	t.Cleanup(func() { dialChunkFiler, checkSingleFiler = prevDial, prevCheck })
	dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) { return mem, func() error { return nil }, nil }
	checkSingleFiler = func(context.Context, chunkstore.Filer) error { return nil }
	for _, tc := range []struct {
		writes bool
		guard  string
	}{{true, chunkstore.MetadataGuardChunks}, {false, chunkstore.MetadataGuardReread}} {
		cat, closeFn, exit := bCatalog("snapshot-delete", "filer:18888", "/blocks", tc.writes, time.Minute, io.Discard, io.Discard)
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
	dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) {
		return stalledProbeFiler{mem}, func() error { return nil }, nil
	}
	checkSingleFiler = func(context.Context, chunkstore.Filer) error { return nil }
	start := time.Now()
	cat, closeFn, exit := bCatalog("snapshot-delete", "filer:18888", "/blocks", true, 200*time.Millisecond, io.Discard, io.Discard)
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

// inStartupProbe reports whether dir/name lies in a catalog probe's
// disposable directory: a fake that stalls object deletes lets the probe's
// own cleanup through, as a real filer deletes its inline HEAD at once.
func inStartupProbe(dir, name string) bool {
	return strings.Contains(path.Join(dir, name), "/.startup-head-probe-")
}
