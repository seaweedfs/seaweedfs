package http

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// streamStallDelay is how long the body of a streamed chunk may pause before
// another location is asked for the rest. It is longer than
// chunkReadStallDelay, as the data before the pause has been passed on already.
// Tests shorten it.
var streamStallDelay = time.Second

// ErrReplicasDiffer ends a stream when the beginning of a chunk that has been passed on
// turns out to be from a damaged replica.
var ErrReplicasDiffer = errors.New("replicas of the chunk differ")

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Streamed is what has been passed on of a chunk, in one pass over its locations
// or several.
type Streamed struct {
	N         int    // how many bytes
	url       string // the location they are from
	unchecked bool   // its server may have sent them before it had checked the chunk
}

// streamAttempt is one request for a chunk that is passed on as it arrives.
type streamAttempt struct {
	url       string
	hedge     bool // sent because the requests before it went quiet
	cancel    context.CancelFunc
	started   time.Time
	progress  chunkProgress
	waits     bool        // for checksumAgain, and has not been sent yet
	at        int         // how far into the data the request has got
	compares  bool        // whether want is known
	want      uint32      // the checksum of what has been passed on
	sum       uint32      // of what the request sent of that again
	differs   bool        // it sent something else there
	silence   *time.Timer // cancels it, if it differs and pauses
	finished  bool
	abandoned bool
}

type streamResult struct {
	attempt   *streamAttempt
	retryable bool
	err       error
}

// checksumAgain returns the checksum of the first n bytes of the chunk at url as its server
// sends them now, unless nothing arrives for patience, or for streamStallDelay after that.
// The server may not proxy the request, as another replica says nothing about its own,
// unless it has none and so the beginning was from another one already.
func checksumAgain(ctx context.Context, url, jwt string, n int, patience time.Duration) (sum uint32, ok bool) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	silence := time.AfterFunc(patience, cancel)
	defer silence.Stop()
	at := 0
	url = AppendQueryParameter(url, "readDeleted", "true")
	for _, u := range []string{AppendQueryParameter(url, "proxied", "true"), url} {
		_, err := readUrlAsStream(ctx, u, jwt, nil, false, true, 0, n, func(data []byte) {
			silence.Reset(streamStallDelay)
			sum = crc32.Update(sum, castagnoli, data)
			if at += len(data); at == n {
				cancel() // the rest is of no use
			}
		}, nil)
		if !errors.Is(err, ErrNotFound) {
			break
		}
	}
	return sum, at == n
}

// StreamChunk makes one pass over urls for a chunk, or the size bytes of it at
// offset, and passes the data to write as it arrives, one call at a time and
// none after it returns. It goes on behind what streamed has from an earlier pass,
// and keeps it up to date.
//
// Like a plain loop over the locations it asks them in order and moves on to
// the next one as soon as one fails. Unlike it, it does not wait out a location
// that goes quiet: once every request in flight has been quiet for longer than
// it may be (chunkReadAnswerDelay before its response headers arrive,
// streamStallDelay after), the next location is asked as well, on the budget
// that hedgedChunkPass has. The first request that brings data that is missing is
// kept. The others are cancelled, and their locations are asked last if that one
// ends early.
//
// A location is asked for the data that is missing. But a volume server that sends a large
// chunk checks it on the way, and when it finds its replica damaged it can only break off.
// With the rest from another location the chunk would look whole. So the one that sent the
// beginning is asked for that again, which costs nothing as long as nothing fails, and the
// next one for all of the data, which has to have the same beginning. If the first one does
// not answer any more, its server was stopped or hangs rather than found something, and the
// next one is asked for the rest.
//
// A location that has another beginning is of no use, but how it ends says which of the two
// is damaged: when its server sends all of it, what has been passed on is wrong, and the
// stream ends with ErrReplicasDiffer.
//
// It returns whether a location failed or did not answer on the way, which says
// the caller's location list may be stale, and the error of the pass with whether
// it is worth another pass.
func StreamChunk(ctx context.Context, urls []string, selectJwt func() string, cipherKey []byte, isGzipped bool, isFullChunk bool, offset int64, size int, streamed *Streamed, write func(data []byte) (int, error)) (failed bool, retryable bool, err error) {
	if len(urls) == 0 {
		return false, false, nil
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
		if again := min(streamed.N-a.at, len(data)); again > 0 {
			a.at += again
			if a.compares {
				a.sum = crc32.Update(a.sum, castagnoli, data[:again])
				if a.at == streamed.N && a.sum != a.want {
					a.differs = true
					a.silence = time.AfterFunc(streamStallDelay, a.cancel)
				}
			}
			data = data[again:]
		}
		a.at += len(data)
		if a.differs {
			a.silence.Reset(streamStallDelay)
			return
		}
		if len(data) == 0 {
			return
		}
		for _, other := range attempts {
			if other == a || other.finished || other.abandoned {
				continue
			}
			if !other.waits && !other.progress.answered.Load() && time.Since(other.started) >= chunkReadAnswerDelay {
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
		n, writeErr = write(data)
		if streamed.N == 0 {
			streamed.unchecked = a.progress.unchecked.Load()
		}
		streamed.N += n
		streamed.url = a.url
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
		if len(urls) > 1 || util.RetryTotalTime > 0 {
			a.started = time.Now()
			progress.lastArrival.Store(a.started.UnixNano())
		} else {
			progress = nil // there is nowhere else to ask, now or in another pass
		}
		attempts = append(attempts, a)
		next++
		running++

		passed := *streamed
		joins := passed.unchecked && passed.url != a.url
		a.waits = joins && !isUnanswering(hostOf(passed.url))
		jwt := selectJwt()
		request := func() {
			if a.waits {
				patience := streamStallDelay
				if hedge {
					patience = chunkReadAnswerDelay // it is quiet already
				}
				a.want, a.compares = checksumAgain(attemptCtx, passed.url, jwt, passed.N, patience)
				jwt = selectJwt() // the other one may have expired
				mu.Lock()
				a.waits, a.started = false, time.Now()
				progress.arrived()
				mu.Unlock()
			}
			whole, from, length := isFullChunk, offset, size
			if passed.N > 0 && passed.N < size && (!passed.unchecked || joins && !a.compares) {
				// only the rest of it
				a.at = passed.N
				whole, from, length = false, offset+int64(passed.N), size-passed.N
			}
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
			last := time.Unix(0, a.progress.lastArrival.Load())
			if a.waits {
				last = time.Now() // that gives up by itself
			}
			if t := last.Add(limit); t.After(at) {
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
			return failed, false, writeErr
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return failed, false, ctxErr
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
			glog.V(1).InfofCtx(ctx, "chunk stream went quiet after %d bytes, asking %s as well", streamed.N, urls[next])
			askNext(true)
			continue
		}

		running--
		r.attempt.finished = true
		r.attempt.cancel()
		if r.attempt.abandoned {
			continue
		}
		if r.err == nil && r.attempt.at < max(size, streamed.N) {
			r.err, r.retryable = io.ErrUnexpectedEOF, true
		}
		if r.attempt.differs {
			paused := !r.attempt.silence.Stop()
			if r.err == nil {
				recordDamaged(streamed.url, r.attempt.url)
				err = fmt.Errorf("%w: the first %d bytes, from %s, are not what %s has", ErrReplicasDiffer, streamed.N, streamed.url, r.attempt.url)
				glog.ErrorCtx(ctx, err)
				return failed, false, err
			}
			if !paused {
				recordDamaged(r.attempt.url, "") // its server broke off, and so found something
			}
			r.err, r.retryable = fmt.Errorf("the first %d bytes are not what %s sent, and then: %w", streamed.N, streamed.url, r.err), true
		}
		if r.err == nil {
			for _, a := range attempts {
				if a.differs {
					recordDamaged(a.url, r.attempt.url)
				}
			}
			return failed, false, nil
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
		return failed, false, finalErr
	}
	if err == nil {
		return failed, false, throttled
	}
	return failed, true, NotFoundEverywhere(err, otherErr)
}
