package mount

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// FlushForHandover publishes everything a handover would otherwise refuse to
// carry: every open handle with dirty pages, dirty metadata (a deferred create
// is published here: its only copy in the meta cache is a placeholder that
// does not cross) or a deferred close flush is flushed the way fsync flushes
// it, and the closed files still draining in the background and the creates
// still being sent are waited for. It adds no flush logic: each handle goes
// through doFlush with allowAsync false. ctx bounds the wait; on expiry the
// work already started carries on in the background, nothing is lost, and the
// error says so.
//
// It is safe while requests are served, like an fsync of every open file from
// another thread: run it once then, so the bulk of the uploads is not part of
// the pause, and again after the FUSE server stopped reading requests, for
// what became dirty in between. ExportHandoverState still refuses whatever is
// left (a failed flush leaves its handle dirty).
func (wfs *WFS) FlushForHandover(ctx context.Context) error {
	done := make(chan error, 1)
	go func() { done <- wfs.flushForHandover(ctx) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return fmt.Errorf("flush before handover: %w", ctx.Err())
	}
}

func (wfs *WFS) flushForHandover(ctx context.Context) error {
	// Closed files draining in the background first: their handle is still in
	// the map, and a new flush of it would race the drain.
	wfs.pendingAsyncFlushMu.Lock()
	drains := make([]chan struct{}, 0, len(wfs.pendingAsyncFlush))
	for _, done := range wfs.pendingAsyncFlush {
		drains = append(drains, done)
	}
	wfs.pendingAsyncFlushMu.Unlock()
	for _, done := range drains {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	var dirty []*FileHandle
	wfs.fhMap.RLock()
	for _, fh := range wfs.fhMap.inode2fh {
		if fh.dirtyMetadata || fh.dirtyContent || fh.asyncFlushPending || fh.dirtyPages.HasPendingUploads() {
			dirty = append(dirty, fh)
		}
	}
	wfs.fhMap.RUnlock()

	var (
		mu   sync.Mutex
		errs []error
		wg   sync.WaitGroup
	)
	concurrency := wfs.option.ConcurrentWriters
	if concurrency <= 0 {
		concurrency = 16
	}
	sem := make(chan struct{}, concurrency)
	for _, fh := range dirty {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(fh *FileHandle) {
			defer wg.Done()
			defer func() { <-sem }()
			if status := wfs.doFlush(context.Background(), fh, unknownCallerId, unknownCallerId, false, metadataFlushTimeout); !status.Ok() {
				mu.Lock()
				errs = append(errs, fmt.Errorf("flush %s: status %v", fh.FullPath(), status))
				mu.Unlock()
			}
		}(fh)
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}

	// Creates sent in the background have no handle to wait on.
	for wfs.asyncCreates.Load() > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	if len(errs) > 0 {
		glog.Warningf("flush before handover: %d handles failed to flush", len(errs))
	}
	return errors.Join(errs...)
}
