package http

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// streamStallDelay is how long the body of a streamed chunk may pause before
// another location is asked for the rest. It is longer than
// chunkReadStallDelay, as the data before the pause has been passed on already.
// Tests shorten it.
var streamStallDelay = time.Second

// streamAttempt is one request for a chunk that is passed on as it arrives.
type streamAttempt struct {
	url       string
	hedge     bool // sent because the requests before it went quiet
	cancel    context.CancelFunc
	started   time.Time
	progress  chunkProgress
	at        int // how far into the data the request has got
	finished  bool
	abandoned bool
}

type streamResult struct {
	attempt   *streamAttempt
	retryable bool
	err       error
}

// StreamChunk makes one pass over urls for a chunk, or the size bytes of it at
// offset, and passes the data to write as it arrives, one call at a time and
// none after it returns. The first written bytes are there from an earlier pass.
//
// Like a plain loop over the locations it asks them in order and moves on to
// the next one as soon as one fails. Unlike it, it does not wait out a location
// that goes quiet: once every request in flight has been quiet for longer than
// it may be (chunkReadAnswerDelay before its response headers arrive,
// streamStallDelay after), the next location is asked as well, on the budget
// that hedgedChunkPass has, for the data that is missing. The first request
// that brings some is kept. The others are cancelled, and their locations are
// asked last if that one ends early.
//
// It returns how many bytes are written in all, whether a location failed or
// did not answer on the way, which says the caller's location list may be
// stale, and the error of the pass with whether it is worth another pass.
func StreamChunk(ctx context.Context, urls []string, selectJwt func() string, cipherKey []byte, isGzipped bool, isFullChunk bool, offset int64, size int, written int, write func(data []byte) (int, error)) (total int, failed bool, retryable bool, err error) {
	total = written
	if len(urls) == 0 {
		return total, false, false, nil
	}
	chunkReadHedges.Earn()

	ctx, stop := context.WithCancel(ctx)
	results := make(chan streamResult, 1)

	// mu guards everything below. The requests write their data themselves, and
	// this goroutine has the lock whenever it does not wait for them.
	var (
		mu         sync.Mutex
		attempts   []*streamAttempt
		running    int
		next       int       // the next location not asked yet
		hedges     int       // sent since a request was last kept over the others
		noHedgeTil time.Time // the budget was empty, look again then
		stopAsking bool
		ended      bool
		writeErr   error
		panicked   any
		finalErr   error
		throttled  error // a hedge's server was too busy to serve it
		otherErr   error // a location that failed other than with a 404
	)
	mu.Lock()
	defer func() {
		ended = true
		mu.Unlock()
		stop()
	}()

	// passOn writes what is new in the data that arrived for a request.
	passOn := func(a *streamAttempt, data []byte) {
		mu.Lock()
		defer mu.Unlock()
		if ended || a.abandoned || ctx.Err() != nil {
			return
		}
		a.at += len(data)
		if a.at <= total {
			return
		}
		for _, other := range attempts {
			if other == a || other.finished || other.abandoned {
				continue
			}
			if !other.progress.answered.Load() && time.Since(other.started) >= chunkReadAnswerDelay {
				// Not even an answer by now: tried last for a while, like a
				// location that cannot be reached.
				recordUnreachable(hostOf(other.url), errNoAnswer)
				failed = true
			}
			other.abandoned = true
			other.cancel()
			urls = append(urls[:len(urls):len(urls)], other.url)
			hedges = 0
		}
		defer func() {
			// a panic belongs to the caller's goroutine
			if panicked = recover(); panicked != nil || writeErr != nil {
				stop()
			}
		}()
		var n int
		n, writeErr = write(data[len(data)-(a.at-total):])
		total += n
		if next < len(urls) {
			a.progress.arrived() // the time of the write is not the server's
		}
	}

	askNext := func(hedge bool) {
		if stopAsking || next >= len(urls) {
			return
		}
		attemptCtx, cancel := context.WithCancel(ctx)
		a := &streamAttempt{url: urls[next], hedge: hedge, cancel: cancel}
		progress := &a.progress
		if len(urls) > 1 {
			a.started = time.Now()
			progress.lastArrival.Store(a.started.UnixNano())
		} else {
			progress = nil // there is nowhere else to ask
		}
		attempts = append(attempts, a)
		next++
		running++

		whole, from, length := isFullChunk, offset, size
		if total > 0 && total < size {
			// only the rest of it
			a.at = total
			whole, from, length = false, offset+int64(total), size-total
		}
		jwt := selectJwt()
		request := func() {
			r, e := readUrlAsStream(attemptCtx, AppendQueryParameter(a.url, "readDeleted", "true"), jwt, cipherKey, isGzipped, whole, from, length, func(data []byte) { passOn(a, data) }, progress)
			select {
			case results <- streamResult{attempt: a, retryable: r, err: e}:
			case <-ctx.Done():
			}
		}
		if len(urls) > 1 {
			go request()
			return
		}
		mu.Unlock()
		request()
		mu.Lock()
	}

	// quietAt is when every request in flight will have been quiet for longer
	// than it may be, unless something arrives first.
	quietAt := func() time.Time {
		var at time.Time
		for _, a := range attempts {
			if a.finished || a.abandoned {
				continue
			}
			limit := chunkReadAnswerDelay
			if a.progress.answered.Load() {
				limit = streamStallDelay
			}
			if t := time.Unix(0, a.progress.lastArrival.Load()).Add(limit); t.After(at) {
				at = t
			}
		}
		return at
	}

	askNext(false)

	var timer *time.Timer
	for running > 0 {
		var quiet <-chan time.Time
		if !stopAsking && next < len(urls) && hedges < maxHedgesPerRead {
			wait := max(time.Until(quietAt()), time.Until(noHedgeTil), time.Millisecond)
			if timer == nil {
				timer = time.NewTimer(wait)
				defer timer.Stop()
			} else {
				timer.Reset(wait)
			}
			quiet = timer.C
		}
		mu.Unlock()
		var r streamResult
		select {
		case <-ctx.Done():
		case <-quiet:
		case r = <-results:
		}
		mu.Lock()

		if panicked != nil {
			panic(panicked)
		}
		if writeErr != nil {
			return total, failed, false, writeErr
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return total, failed, false, ctxErr
		}

		if r.attempt == nil {
			if time.Now().Before(quietAt()) {
				continue // something arrived meanwhile
			}
			// other reads may have found out since which servers do not answer
			urls = append(urls[:next:next], ReachableFirst(urls[next:])...)
			var waitsFor []string
			for _, a := range attempts {
				if !a.finished && !a.abandoned {
					waitsFor = append(waitsFor, a.url)
				}
			}
			if !leavesUnanswering(waitsFor, urls[next]) && !chunkReadHedges.Spend() {
				noHedgeTil = time.Now().Add(chunkReadAnswerDelay)
				continue
			}
			hedges++
			glog.V(1).InfofCtx(ctx, "chunk stream went quiet after %d bytes, asking %s as well", total, urls[next])
			askNext(true)
			continue
		}

		running--
		r.attempt.finished = true
		r.attempt.cancel()
		if r.attempt.abandoned {
			continue
		}
		if r.err == nil && r.attempt.at < size {
			r.err, r.retryable = io.ErrUnexpectedEOF, true
		}
		if r.err == nil {
			return total, failed, false, nil
		}
		if !r.retryable {
			if r.attempt.hedge && errors.Is(r.err, ErrTooManyRequests) {
				// that server is busy; another location may still serve it
				throttled, otherErr = r.err, r.err
				askNext(false)
				continue
			}
			if finalErr == nil {
				finalErr = r.err
			}
			stopAsking = true
			continue
		}
		failed = true
		err = r.err
		if !errors.Is(r.err, ErrNotFound) {
			otherErr = r.err
		}
		glog.V(0).InfofCtx(ctx, "read %s failed, err: %v", r.attempt.url, r.err)
		askNext(false)
	}

	if finalErr != nil {
		return total, failed, false, finalErr
	}
	if err == nil {
		return total, failed, false, throttled
	}
	return total, failed, true, NotFoundEverywhere(err, otherErr)
}
