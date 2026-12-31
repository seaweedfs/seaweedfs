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
)

// streamStallDelay is how long the body of a streamed chunk may pause before
// another location is asked for the rest. It is longer than
// chunkReadStallDelay, as the data before the pause has been passed on already.
// Tests shorten it.
var streamStallDelay = time.Second

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// PassedOn is the part of a chunk that StreamChunk has passed on, in one pass or in
// several. The zero value is none of it.
type PassedOn struct {
	Bytes int
	crc   uint32
	url   string // the location that the last of it came from
}

// streamAttempt is one request for a chunk that is passed on as it arrives.
type streamAttempt struct {
	url       string
	hedge     bool // sent because the requests before it went quiet
	cancel    context.CancelFunc
	started   time.Time
	progress  chunkProgress
	at        int    // how far into the data the request has got
	crc       uint32 // of the data that was passed on before it came
	differs   bool   // that data is not what was passed on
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
// none after it returns. What passed says is there from an earlier pass, and
// StreamChunk adds to it what it writes.
//
// Like a plain loop over the locations it asks them in order and moves on to
// the next one as soon as one fails. Unlike it, it does not wait out a location
// that goes quiet: once every request in flight has been quiet for longer than
// it may be (chunkReadAnswerDelay before its response headers arrive,
// streamStallDelay after), the next location is asked as well, on the budget
// that hedgedChunkPass has. The first request that brings new data is kept. The
// others are cancelled, and their locations are asked last if that one ends
// early.
//
// A volume server sends a whole chunk before it knows whether the checksum is
// right, and breaks off ahead of the last bytes if it is not. What came from a
// location that did not get to the end may be wrong, then. So the next one is
// asked for the whole chunk again. It goes on with the data if it has the same up
// to there, and has failed if it has not. A range is checked before any of it is
// sent: only the rest is asked for. When a location had other data and none is
// left to ask, one that stays quiet is not waited for without end.
//
// The copy that seems damaged is asked last for a while: one with other data than the
// location that got to the end, or if none did, the one that the data came from. So a
// download that failed gets good data when it is tried again.
//
// It returns whether a location failed or did not answer on the way, which says
// the caller's location list may be stale, and the error of the pass with
// whether it is worth another pass.
func StreamChunk(ctx context.Context, urls []string, selectJwt func() string, cipherKey []byte, isGzipped bool, isFullChunk bool, offset int64, size int, passed *PassedOn, write func(data []byte) (int, error)) (failed bool, retryable bool, err error) {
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
		disputed   error // a location has other data than what was passed on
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
		if ended || a.abandoned || a.differs || ctx.Err() != nil {
			return
		}
		if again := min(passed.Bytes-a.at, len(data)); again > 0 {
			a.crc = crc32.Update(a.crc, castagnoli, data[:again])
			a.at += again
			data = data[again:]
			if a.at == passed.Bytes && a.crc != passed.crc {
				a.differs = true
				a.cancel()
				return
			}
		}
		if len(data) == 0 {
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
		n, writeErr = write(data)
		passed.Bytes += n
		passed.url = a.url
		a.at += n
		passed.crc = crc32.Update(passed.crc, castagnoli, data[:n])
		a.progress.arrived() // the time of the write is not the server's
	}

	askNext := func(hedge bool) {
		if stopAsking || next >= len(urls) {
			return
		}
		attemptCtx, cancel := context.WithCancel(ctx)
		a := &streamAttempt{url: urls[next], hedge: hedge, cancel: cancel, started: time.Now()}
		progress := &a.progress
		if len(urls) > 1 {
			progress.lastArrival.Store(a.started.UnixNano())
		} else {
			progress = nil // there is nowhere else to ask
		}
		attempts = append(attempts, a)
		next++
		running++

		from, length := offset, size
		if !isFullChunk && passed.Bytes < size {
			// only the rest of it
			a.at = passed.Bytes
			from, length = offset+int64(passed.Bytes), size-passed.Bytes
		}
		jwt := selectJwt()
		request := func() {
			r, e := readUrlAsStream(attemptCtx, AppendQueryParameter(a.url, "readDeleted", "true"), jwt, cipherKey, isGzipped, isFullChunk, from, length, func(data []byte) { passOn(a, data) }, progress)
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
		var patience time.Duration
		lastWait := disputed != nil && next >= len(urls)
		if lastWait {
			patience = 10 * streamStallDelay
		}
		if lastWait || !stopAsking && next < len(urls) && hedges < maxHedgesPerRead {
			wait := max(time.Until(quietAt().Add(patience)), time.Until(noHedgeTil), time.Millisecond)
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
			if time.Now().Before(quietAt().Add(patience)) {
				continue // something arrived meanwhile
			}
			if lastWait {
				recordDamaged(passed.url)
				return true, true, disputed
			}
			// other reads may have found out since which servers do not answer
			urls = append(urls[:next:next], ReachableFirst(urls[next:])...)
			var waitsFor []string
			hang := true
			for _, a := range attempts {
				if !a.finished && !a.abandoned {
					waitsFor = append(waitsFor, a.url)
					hang = hang && a.progress.hangs()
				}
			}
			if !hang && !leavesUnanswering(waitsFor, urls[next]) && !chunkReadHedges.Spend() {
				noHedgeTil = time.Now().Add(chunkReadAnswerDelay)
				continue
			}
			hedges++
			glog.V(1).InfofCtx(ctx, "chunk stream went quiet after %d bytes, asking %s as well", passed.Bytes, urls[next])
			askNext(true)
			continue
		}

		running--
		r.attempt.finished = true
		r.attempt.cancel()
		if r.attempt.abandoned {
			continue
		}
		if r.attempt.differs {
			r.err, r.retryable = fmt.Errorf("%s has other data than the %d bytes that were passed on", r.attempt.url, passed.Bytes), true
			disputed = r.err
		} else if r.err == nil && r.attempt.at < max(size, passed.Bytes) {
			r.err, r.retryable = io.ErrUnexpectedEOF, true
		}
		if r.err == nil {
			if isFullChunk {
				// a range is right when its own blocks are
				clearDamaged(r.attempt.url, r.attempt.started)
			}
			for _, a := range attempts {
				if a.differs {
					recordDamaged(a.url)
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

	if disputed != nil {
		recordDamaged(passed.url)
	}
	if finalErr != nil {
		return failed, false, finalErr
	}
	if err == nil {
		return failed, false, throttled
	}
	return failed, true, NotFoundEverywhere(err, otherErr)
}
