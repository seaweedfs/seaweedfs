//go:build !windows

package mount

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A deferred create is published by the flush helper, after which the export
// goes through and carries a clean handle with a base.
func TestFlushForHandoverPublishesDeferredCreate(t *testing.T) {
	wfs := newHandoverWFS(t)
	wfs.option.WritebackCache = false // a plain mount: the flush is synchronous
	startFakeFiler(t, wfs, &fakeFilerServer{})
	fh, _ := openUnpublishedCreate(t, wfs, util.FullPath("/dir/file"), nil)

	if err := wfs.ExportHandoverState(&bytes.Buffer{}); err == nil {
		t.Fatalf("export before the flush: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := wfs.FlushForHandover(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if fh.dirtyMetadata || fh.baseEntry.Load() == nil || fh.dirtyPages.HasPendingUploads() {
		t.Fatalf("handle still dirty: metadata %v, base %v", fh.dirtyMetadata, fh.baseEntry.Load())
	}
	data := exportToBytes(t, wfs)

	dst := newHandoverWFS(t)
	dst.option.WritebackCache = false
	if err := dst.ImportHandoverState(bytes.NewReader(data)); err != nil {
		t.Fatalf("import: %v", err)
	}
	got := dst.fhMap.inode2fh[fh.inode]
	if got == nil || got.dirtyMetadata || got.baseEntry.Load() == nil {
		t.Fatalf("restored handle: %+v", got)
	}
}

func TestFlushForHandoverWaitsForBackgroundWork(t *testing.T) {
	wfs := newHandoverWFS(t)
	drain := make(chan struct{})
	wfs.pendingAsyncFlush[7] = drain
	wfs.asyncCreates.Add(1)
	go func() {
		time.Sleep(50 * time.Millisecond)
		close(drain)
		time.Sleep(50 * time.Millisecond)
		wfs.asyncCreates.Add(-1)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	if err := wfs.FlushForHandover(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if time.Since(start) < 90*time.Millisecond {
		t.Fatalf("returned after %v, before the background work finished", time.Since(start))
	}
}

func TestFlushForHandoverHonoursDeadline(t *testing.T) {
	wfs := newHandoverWFS(t)
	wfs.pendingAsyncFlush[7] = make(chan struct{}) // never finishes
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := wfs.FlushForHandover(ctx); err == nil {
		t.Fatal("expected the deadline to end the wait")
	}
}
