package http

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util/mem"
)

// A chunk read whose location goes quiet is asked of another location as
// well. A volume server sends a chunk without pauses once it has answered, so
// a body that stops arriving for chunkReadStallDelay is waiting for a lost TCP
// segment: the retransmission timeout is at least 200 ms and doubles with
// every further loss, so on a lossy path one chunk can hold up a sequential
// reader for seconds, while a fresh request takes milliseconds. Half the
// minimum retransmission timeout still gets ahead of every such wait, and
// lets the shorter pauses that recover on their own go by without a hedge.
// Before the response headers the server is still reading the needle, which
// can take a while on a busy disk, so a location gets chunkReadAnswerDelay to
// answer; one silent for that long is on a hung or dead host, or its answer
// was lost. Tests shorten both.
var (
	chunkReadAnswerDelay = 200 * time.Millisecond
	chunkReadStallDelay  = 100 * time.Millisecond
)

// chunkReadHangDelay is how long a body may stop arriving before its server is taken
// for one that hangs, and not for one that is slow. The read then leaves it on no
// budget: once every reader waits for such a server, nobody earns a hedge. A location
// that has not answered at all runs into the timeout of the transport. Tests shorten it.
var chunkReadHangDelay = 10 * time.Second

// maxHedgesPerRead caps the extra requests a single chunk read can make.
const maxHedgesPerRead = 2

// errNoAnswer marks a location that had not even sent its response headers by
// the time another location delivered the chunk.
var errNoAnswer = errors.New("no response headers before another location delivered the chunk")

// ErrAskLater is the error of a location that was not asked, as it has no room for
// the read now. It is offered the read once more, after the other locations.
var ErrAskLater = errors.New("no room for the read now")

// Hedging is budgeted so that a cluster that is slow everywhere is not asked
// for every chunk twice: hedges stay below a tenth of the chunk reads. Reads
// that leave a server known not to answer do not count, see leavesUnanswering.
var chunkReadHedges = NewHedgeBudget()

// chunkProgress is what a chunk read reports while it runs: when something
// last arrived, and whether the response headers did. A nil one ignores it.
type chunkProgress struct {
	lastArrival atomic.Int64 // unix nanoseconds
	answered    atomic.Bool
}

func (p *chunkProgress) arrived() {
	if p != nil {
		p.lastArrival.Store(time.Now().UnixNano())
	}
}

func (p *chunkProgress) answer() {
	if p != nil {
		p.answered.Store(true)
		p.arrived()
	}
}

// hangs reports whether the body stopped arriving chunkReadHangDelay ago.
func (p *chunkProgress) hangs() bool {
	return p.answered.Load() && time.Since(time.Unix(0, p.lastArrival.Load())) >= chunkReadHangDelay
}

// progressReader reports every piece of a response body that arrives.
type progressReader struct {
	reader   io.Reader
	progress *chunkProgress
}

func (r progressReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if n > 0 {
		r.progress.arrived()
	}
	return n, err
}

// chunkAttempt reads a chunk from one location into dst and returns how many
// bytes it read. It reports to progress what arrives, and stops when ctx ends.
// A failure comes with whether another location is worth asking.
type chunkAttempt func(ctx context.Context, url string, dst []byte, progress *chunkProgress) (n int, retryable bool, err error)

// ScratchBudget accounts for the buffers that hedged chunk reads borrow. A
// caller that bounds the memory of its chunk buffers passes one in the
// context with WithScratchBudget, and a hedge that does not fit is not sent.
type ScratchBudget interface {
	// TryReserveScratch takes size bytes without waiting, or reports that
	// they do not fit.
	TryReserveScratch(size int) bool
	// ReleaseScratch returns what TryReserveScratch took.
	ReleaseScratch(size int)
}

type scratchBudgetKey struct{}

// WithScratchBudget makes the chunk reads under ctx account the buffers of
// their hedges to budget.
func WithScratchBudget(ctx context.Context, budget ScratchBudget) context.Context {
	return context.WithValue(ctx, scratchBudgetKey{}, budget)
}

// ScratchBudgetFrom returns the budget WithScratchBudget put in ctx, or nil.
func ScratchBudgetFrom(ctx context.Context) ScratchBudget {
	budget, _ := ctx.Value(scratchBudgetKey{}).(ScratchBudget)
	return budget
}

// readHedges is what one chunk read has spent on hedges, across the passes of
// its retries.
type readHedges struct {
	earned bool // the read has added its share to the hedge budget
	sent   int
}

type hedgedAttempt struct {
	url       string
	dst       []byte
	scratch   bool // dst is not the caller's buffer and is freed when the attempt ends
	hedge     bool // sent because the requests before it went quiet
	cancel    context.CancelFunc
	started   time.Time
	progress  chunkProgress
	finished  bool
	abandoned bool
}

type attemptResult struct {
	attempt   *hedgedAttempt
	n         int
	retryable bool
	err       error
}

// ReadWholeChunk makes one hedgedChunkPass over urls for a whole chunk whose
// size the caller does not know. All of it comes from one response that ended
// well: a volume server finds out that a chunk is damaged only once it has sent
// most of it, so what a failed response brought is not used. selectJwt is called
// for each request, as a token may expire while a request before it is stuck.
func ReadWholeChunk(ctx context.Context, urls []string, selectJwt func() string, cipherKey []byte, isGzipped bool) (data []byte, failed bool, retryable bool, err error) {
	if len(urls) == 0 {
		return nil, false, false, errors.New("no location to read the chunk from")
	}
	var whole atomic.Pointer[bytes.Buffer]
	_, failed, retryable, err = hedgedChunkPass(ctx, urls, nil, &readHedges{}, func(attemptCtx context.Context, url string, _ []byte, progress *chunkProgress) (int, bool, error) {
		body := &bytes.Buffer{}
		r, e := readUrlAsStream(attemptCtx, AppendQueryParameter(url, "readDeleted", "true"), selectJwt(), cipherKey, isGzipped, true, 0, 0, func(data []byte) { body.Write(data) }, progress)
		if e == nil {
			whole.CompareAndSwap(nil, body)
		}
		return 0, r, e
	})
	if err != nil {
		return nil, failed, retryable, err
	}
	return whole.Load().Bytes(), failed, false, nil
}

// hedgedChunkPass makes one pass over urls for a chunk read into buffer.
//
// Like a plain loop over the locations it asks them in order and moves on to
// the next one as soon as one fails. Unlike it, it does not wait out a location
// that goes quiet: once every request in flight has been quiet for longer than
// it may be (chunkReadAnswerDelay before its response headers arrive,
// chunkReadStallDelay after), the read is asked of the next location as well.
// Once every location has been asked, a location whose server answered and
// then went quiet is asked again over another connection: the server is up,
// and only that connection is stuck. A location that has not answered is left
// alone then, as it was before. Whichever request delivers the whole chunk
// first wins, and the others are cancelled. hedging carries what the read has
// spent on hedges over to the passes of its retries.
//
// Only one request at a time reads into buffer; the others read into buffers
// of their own, accounted to the ScratchBudget in ctx if there is one, and a
// winner's data is copied over once the request reading into buffer has
// ended. buffer is not written after hedgedChunkPass returns.
//
// It returns the number of bytes read, whether a location failed or did not
// answer at all on the way, which says the caller's location list may be
// stale, and the error of the pass with whether it is worth another pass. A
// failure that another location would not fix stops the asking, though a
// request already in flight may still deliver the chunk. A hedge throttled by
// its server is not such a failure: that server is only busy.
func hedgedChunkPass(ctx context.Context, urls []string, buffer []byte, hedging *readHedges, attempt chunkAttempt) (n int, failed bool, retryable bool, err error) {
	if len(urls) == 0 {
		return 0, false, false, nil
	}
	if !hedging.earned {
		chunkReadHedges.Earn()
		hedging.earned = true
	}
	budget := ScratchBudgetFrom(ctx)

	results := make(chan attemptResult, len(urls)+maxHedgesPerRead)
	var (
		attempts   []*hedgedAttempt
		owner      *hedgedAttempt // the request reading into buffer
		running    int
		next       int       // the next location not asked yet
		noHedgeTil time.Time // no budget or memory was left for a hedge, look again then
		stopAsking bool
		finalErr   error
		throttled  error    // a hedge's server was too busy to serve it
		otherErr   error    // a location that failed other than with a 404
		putBack    []string // the locations with ErrAskLater
	)

	// destination is where a new request reads: the caller's buffer when no
	// other request reads into it, otherwise a buffer of its own, if the
	// scratch budget has room for one.
	destination := func() (dst []byte, scratch bool, ok bool) {
		if owner == nil {
			return buffer, false, true
		}
		if budget != nil && !budget.TryReserveScratch(len(buffer)) {
			return nil, false, false
		}
		return mem.Allocate(len(buffer)), true, true
	}
	size := len(buffer)
	freeScratch := func(dst []byte) {
		mem.Free(dst)
		if budget != nil {
			budget.ReleaseScratch(size)
		}
	}

	start := func(url string, dst []byte, scratch, hedge bool) {
		a := &hedgedAttempt{url: url, dst: dst, scratch: scratch, hedge: hedge, started: time.Now()}
		if !scratch {
			owner = a
		}
		attemptCtx, cancel := context.WithCancel(ctx)
		a.cancel = cancel
		a.progress.arrived()
		attempts = append(attempts, a)
		running++
		go func() {
			m, r, e := attempt(attemptCtx, url, a.dst, &a.progress)
			results <- attemptResult{attempt: a, n: m, retryable: r, err: e}
		}()
	}

	// askNext asks the next location not asked yet, as the plain loop did
	// after a failure. When the request reading into buffer is still running
	// and there is no room for another buffer, its own failure asks it later.
	askNext := func() {
		if stopAsking || next >= len(urls) {
			return
		}
		dst, scratch, ok := destination()
		if !ok {
			return
		}
		start(urls[next], dst, scratch, false)
		next++
	}

	// settle takes in the result of a request that ended.
	settle := func(r attemptResult) {
		running--
		r.attempt.finished = true
		r.attempt.cancel()
		if r.attempt == owner {
			owner = nil
		}
	}

	// end cancels the requests still running and waits for the one reading
	// into buffer. The others release their buffers in the background.
	end := func() {
		for _, a := range attempts {
			if !a.finished {
				a.abandoned = true
				a.cancel()
			}
		}
		for owner != nil {
			r := <-results
			settle(r)
			if r.attempt.scratch {
				freeScratch(r.attempt.dst)
			}
		}
		if running > 0 {
			go func(left int) {
				for ; left > 0; left-- {
					if r := <-results; r.attempt.scratch {
						freeScratch(r.attempt.dst)
					}
				}
			}(running)
		}
	}

	// hedgeAt is when every request in flight will have been quiet for longer
	// than it may be, unless something arrives first.
	hedgeAt := func() time.Time {
		var at time.Time
		for _, a := range attempts {
			if a.finished {
				continue
			}
			quietLimit := chunkReadAnswerDelay
			if a.progress.answered.Load() {
				quietLimit = chunkReadStallDelay
			}
			if t := time.Unix(0, a.progress.lastArrival.Load()).Add(quietLimit); t.After(at) {
				at = t
			}
		}
		return at
	}

	// stuckAnswered is the request that answered and has been quiet the
	// longest, if any: its location is worth asking again.
	stuckAnswered := func() *hedgedAttempt {
		var pick *hedgedAttempt
		for _, a := range attempts {
			if !a.finished && a.progress.answered.Load() &&
				(pick == nil || a.progress.lastArrival.Load() < pick.progress.lastArrival.Load()) {
				pick = a
			}
		}
		return pick
	}

	waitsFor := func() (urls []string, hang bool) {
		hang = true
		for _, a := range attempts {
			if !a.finished {
				urls = append(urls, a.url)
				hang = hang && a.progress.hangs()
			}
		}
		return urls, hang
	}

	askNext()

	timer := time.NewTimer(chunkReadAnswerDelay)
	defer timer.Stop()

	for running > 0 {
		var hedge <-chan time.Time
		if !stopAsking && hedging.sent < maxHedgesPerRead {
			// A request that answers meanwhile may be quiet only for the
			// shorter chunkReadStallDelay from then on: look again by then.
			wait := chunkReadStallDelay
			if next < len(urls) || stuckAnswered() != nil {
				wait = min(time.Until(hedgeAt()), wait)
			}
			timer.Reset(max(wait, time.Until(noHedgeTil), time.Millisecond))
			hedge = timer.C
		}

		select {
		case <-ctx.Done():
			end()
			return 0, failed, false, ctx.Err()

		case <-hedge:
			if time.Now().Before(hedgeAt()) {
				continue // something arrived meanwhile
			}
			// a location not asked yet, or again one whose answer got stuck
			var url string
			unasked := next < len(urls)
			if unasked {
				// other reads may have found out since which servers do not answer
				urls = append(urls[:next:next], ReachableFirst(urls[next:])...)
				url = urls[next]
			} else if stuck := stuckAnswered(); stuck != nil {
				url = stuck.url
			} else {
				continue // nowhere worth asking yet
			}
			// The token comes first: room for a buffer may evict cached
			// chunks, which is only worth it for a hedge that is sent.
			waiting, hang := waitsFor()
			free := hang || unasked && leavesUnanswering(waiting, url)
			if !free && !chunkReadHedges.Spend() {
				noHedgeTil = time.Now().Add(chunkReadAnswerDelay)
				continue
			}
			dst, scratch, ok := destination()
			if !ok {
				if !free {
					chunkReadHedges.Refund()
				}
				noHedgeTil = time.Now().Add(chunkReadAnswerDelay) // no room for another buffer
				continue
			}
			if unasked {
				next++
			}
			hedging.sent++
			glog.V(1).InfofCtx(ctx, "chunk read went quiet, asking %s as well", url)
			start(url, dst, scratch, true)

		case r := <-results:
			settle(r)
			a := r.attempt
			if a.abandoned {
				if a.scratch {
					freeScratch(a.dst)
				}
				continue
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				if a.scratch {
					freeScratch(a.dst)
				}
				end()
				return 0, failed, false, ctxErr
			}
			if r.err == nil {
				// The chunk is here. A location that has not even answered by
				// now is tried last for a while, like one that cannot be
				// reached, and the location list it came from may be stale.
				// A request asked again where the server answered is only
				// waiting for a connection.
				answered := make(map[string]bool, len(attempts))
				for _, other := range attempts {
					if other.progress.answered.Load() {
						answered[other.url] = true
					}
				}
				for _, other := range attempts {
					if !other.finished && !answered[other.url] && time.Since(other.started) >= chunkReadAnswerDelay {
						recordUnreachable(hostOf(other.url), errNoAnswer)
						failed = true
					}
				}
				end()
				if a.scratch {
					copy(buffer, a.dst[:r.n])
					freeScratch(a.dst)
				}
				return r.n, failed, false, nil
			}
			if a.scratch {
				freeScratch(a.dst)
			}
			if errors.Is(r.err, ErrAskLater) {
				if err == nil {
					err, retryable = r.err, true
				}
				askNext()
				// behind the one just asked, which may not answer
				if !slices.Contains(putBack, a.url) {
					putBack = append(putBack, a.url)
					urls = append(urls[:len(urls):len(urls)], a.url)
				}
				if running == 0 {
					askNext() // it was the last one
				}
				continue
			}
			if !r.retryable {
				if a.hedge && errors.Is(r.err, ErrTooManyRequests) {
					// that server is busy; another location may still serve it
					if throttled == nil {
						throttled = r.err
					}
					otherErr = r.err
					askNext()
					continue
				}
				if finalErr == nil {
					finalErr = r.err
				}
				stopAsking = true
				continue
			}
			failed = true
			err, retryable = r.err, true
			if !errors.Is(r.err, ErrNotFound) {
				otherErr = r.err
			}
			glog.V(0).InfofCtx(ctx, "read %s failed, err: %v", a.url, r.err)
			askNext()
		}
	}

	if finalErr != nil {
		return 0, failed, false, finalErr
	}
	if err == nil && throttled != nil {
		return 0, failed, false, throttled
	}
	// a 404 from one location while another failed differently does not
	// mean the chunk is gone
	return 0, failed, retryable, NotFoundEverywhere(err, otherErr)
}

// ReadChunk fills buffer with a chunk, or with the part of it at offset, in one
// hedgedChunkPass over urls. All of it comes from one response that ended well:
// a volume server finds out that a chunk is damaged only once it has sent most
// of it, so what a failed response brought is not used.
func ReadChunk(ctx context.Context, buffer []byte, urls []string, jwt string, cipherKey []byte, isGzipped bool, isFullChunk bool, offset int64) error {
	if len(urls) == 0 {
		return errors.New("no location to read the chunk from")
	}
	_, _, _, err := hedgedChunkPass(ctx, ReachableFirst(urls), buffer, &readHedges{}, func(attemptCtx context.Context, url string, dst []byte, progress *chunkProgress) (n int, retryable bool, err error) {
		retryable, err = readUrlAsStream(attemptCtx, AppendQueryParameter(url, "readDeleted", "true"), jwt, cipherKey, isGzipped, isFullChunk, offset, len(dst), func(data []byte) {
			n += copy(dst[n:], data)
		}, progress)
		if err == nil && n < len(dst) {
			return n, true, io.ErrUnexpectedEOF
		}
		return n, retryable, err
	})
	return err
}
