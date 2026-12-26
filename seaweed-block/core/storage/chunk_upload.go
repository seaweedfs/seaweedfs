package storage

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"
)

// putCaptured retries one immutable object, never a whole batch or HEAD CAS.
// A lost binding reply can turn the next attempt into KeyExists: only exact
// bytes read from that binding prove completion; a collision is terminal.
// Keep the point and frozen buffer through transient failures until the cut
// context ends (deadline, Close or window abort), never a fresh point.
func (l *chunkLayerImpl) putCaptured(ctx context.Context, key string, data []byte) error {
	return l.putCapturedWith(ctx, key, data, func(ctx context.Context) error { return l.remote.Put(ctx, key, data) })
}

// putCapturedWith is putCaptured over put, one object's slot in an upload
// round: every retry sends through the same put.
func (l *chunkLayerImpl) putCapturedWith(ctx context.Context, key string, data []byte, put func(context.Context) error) error {
	// Each individual call has its own deadline. A timed-out call is not
	// progress and does not end a still-live cut window or discard its image.
	backoff := 100 * time.Millisecond
	// full keeps a full store's answer through later attempts: SeaweedFS
	// says so only to the assign that tries to grow a volume, and a retry
	// may get a plainer answer.
	var lastErr, full error
	for {
		if err := ctx.Err(); err != nil {
			return errors.Join(keepFull(full, lastErr), err)
		}
		callCtx, cancelCall := context.WithTimeout(ctx, CutRequestTimeout)
		l.stMu.Lock()
		l.stats.PutsIssued++ // before the call: a lost reply is a send
		l.stMu.Unlock()
		err := put(callCtx)
		cancelCall()
		if err == nil {
			reportCompletedCutUpload(ctx)
			return nil
		}
		lastErr = err
		if errors.Is(err, errChunkStoreNotSynced) {
			// Refused before any byte was posted: the store's rule does not
			// fsync. A retry inside this attempt meets the same rule; the
			// attempt ends and the next cut asks again.
			return err
		}
		if errors.Is(err, errChunkRemoteFull) {
			full = err
		}
		// Resolve a possibly committed binding before replaying the Put.
		readCtx, cancelRead := context.WithTimeout(ctx, CutRequestTimeout)
		got, readErr := l.remote.Get(readCtx, key)
		cancelRead()
		if readErr == nil {
			if bytes.Equal(got, data) {
				reportCompletedCutUpload(ctx)
				return nil
			}
			return errChunkKeyExists
		}
		if errors.Is(err, ErrChunkPutFinal) {
			return keepFull(full, err)
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(keepFull(full, lastErr), ctx.Err())
		case <-timer.C:
		}
		backoff = min(2*time.Second, 2*backoff)
	}
}

// keepFull is err, joined with full when err itself does not say the store
// is full.
func keepFull(full, err error) error {
	if full == nil || errors.Is(err, errChunkRemoteFull) {
		return err
	}
	return errors.Join(full, err)
}

// uploadBatch owns and joins all Put calls before its caller settles intents.
// No storage/publication lock is acquired by workers. Cancellation stops new
// admission; a remote ignoring cancellation remains joined, never declared done.
func (l *chunkLayerImpl) uploadBatch(ctx context.Context, n int, put func(context.Context, int) error) error {
	if n > 0 {
		previous := l.cutPhase("upload")
		if previous != "" {
			defer l.cutPhase(previous)
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	next := 0
	var first error
	var wg sync.WaitGroup
	uploadWorkers, _, _ := l.cutPayloadWorkers()
	workers := min(uploadWorkers, n)
	for j := 0; j < workers; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				mu.Lock()
				if first != nil || next == n || ctx.Err() != nil {
					mu.Unlock()
					return
				}
				i := next
				next++
				mu.Unlock()
				if err := put(ctx, i); err != nil {
					mu.Lock()
					switch {
					case first == nil:
						first = err
						cancel()
					case !errors.Is(first, errChunkRemoteFull) && errors.Is(err, errChunkRemoteFull):
						// A full store decides the batch's answer whatever
						// failed first (see keepFull).
						first = err
					}
					mu.Unlock()
					return
				}
			}
		}()
	}
	wg.Wait()
	if first != nil {
		return first
	}
	return ctx.Err()
}
