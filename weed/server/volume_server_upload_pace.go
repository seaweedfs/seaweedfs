package weed_server

import (
	"io"
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// uploadQueueTarget is how long the uploads a volume server holds may take to
// finish: with more held, client writes are refused and answers to replica
// forwards report the excess. It is well below the 30s a SeaweedFS client
// waits for an answer.
const uploadQueueTarget = 10 * time.Second

// uploadPaceWindow is how long a volume server watches finished uploads
// before it takes one sample of its write rate.
const uploadPaceWindow = 2 * time.Second

// uploadPaceWeight is how much one busy window moves the rate: a quarter, so
// a few windows follow a disk that slowed down and one odd window does not.
const uploadPaceWeight = 0.25

// uploadRetryAfterMin and uploadRetryAfterMax bound the Retry-After a time
// refusal suggests. A refusal on bytes always suggests the minimum.
const (
	uploadRetryAfterMin = time.Second
	uploadRetryAfterMax = 30 * time.Second
)

// uploadPace measures how fast a volume server finishes the uploads it holds
// and, from that, how long the uploads it holds now will take. A server with a
// -concurrentUploadLimitMB has one; nil limits and reports nothing.
//
// The rate is sampled in windows where the server had a backlog all along: it
// never ran out of uploads, and still held at least as much as the window
// finished. Such a window finished uploads as fast as the server can, not as
// fast as clients happened to send. A window without a backlog proves only
// that the server is at least that fast, so it counts when it raises the rate:
// after a stall, admission keeps too little held for a backlog, and without
// those windows the low rate would go on refusing uploads. Charges are the
// unit on both sides (what is held and what was finished), so an upload of
// unknown length counts the same in both. An upload whose body broke off counts
// as finished only for the bytes that came.
//
// The time the held uploads take is held / rate (Little's law). A server that
// has not had a backlog yet has no rate and is not limited by time.
type uploadPace struct {
	mu          sync.Mutex
	windowStart time.Time
	windowBytes int64
	idle        bool    // the server held no upload at some point in the window
	rate        float64 // bytes per second finished with a backlog; 0 until measured
}

// finished records that an upload ended which the server finished bytes of
// (uploadBody.finished), leaving inFlight bytes held.
func (p *uploadPace) finished(now time.Time, bytes, inFlight int64) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.windowStart.IsZero() {
		p.windowStart = now
	}
	p.windowBytes += bytes
	if inFlight <= 0 {
		p.idle = true
	}
	elapsed := now.Sub(p.windowStart)
	if elapsed < uploadPaceWindow {
		return
	}
	sample := float64(p.windowBytes) / elapsed.Seconds()
	backlog := !p.idle && inFlight >= p.backlogNeeded(elapsed)
	if backlog || (p.rate > 0 && sample > p.rate) {
		if p.rate == 0 {
			p.rate = sample
		} else {
			p.rate += uploadPaceWeight * (sample - p.rate)
		}
		stats.VolumeServerUploadRate.Set(p.rate)
	}
	p.windowStart, p.windowBytes, p.idle = now, 0, inFlight <= 0
}

// backlogNeeded is what the server must still hold at the end of a window of
// elapsed for the window to count as a backlog: what the window finished, or
// with a window longer than uploadQueueTarget, as when no upload finished for
// a while, what it finished in the target's time. Admission keeps about a
// target's worth held, so a longer window could never end holding all it
// finished, and a disk that slowed down would not be measured.
func (p *uploadPace) backlogNeeded(elapsed time.Duration) int64 {
	if elapsed <= uploadQueueTarget {
		return p.windowBytes
	}
	return int64(float64(p.windowBytes) * uploadQueueTarget.Seconds() / elapsed.Seconds())
}

// queueTime is how long the server takes to finish held bytes at its
// measured rate, 0 while it has no rate.
func (p *uploadPace) queueTime(held int64) time.Duration {
	if p == nil || held <= 0 {
		return 0
	}
	p.mu.Lock()
	rate := p.rate
	p.mu.Unlock()
	if rate <= 0 {
		return 0
	}
	seconds := float64(held) / rate
	if seconds >= math.MaxInt64/float64(time.Second) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(seconds * float64(time.Second))
}

// admits says whether a client upload of charged bytes, joining inFlight
// held bytes, finishes within uploadQueueTarget. An idle server admits
// anything, as the byte limit does.
func (p *uploadPace) admits(inFlight, charged int64) bool {
	if p == nil || inFlight <= 0 {
		return true
	}
	return p.queueTime(inFlight+charged) <= uploadQueueTarget
}

// excess is how far beyond uploadQueueTarget held bytes take, 0 within it.
func (p *uploadPace) excess(held int64) time.Duration {
	if over := p.queueTime(held) - uploadQueueTarget; over > 0 {
		return over
	}
	return 0
}

// retryAfter is the Retry-After for a client upload refused on time: the
// excess its charge would have met, in whole seconds, at least 1 and at most
// uploadRetryAfterMax.
func (p *uploadPace) retryAfter(inFlight, charged int64) string {
	return retryAfterSeconds(p.excess(inFlight + charged))
}

func retryAfterSeconds(wait time.Duration) string {
	if wait < uploadRetryAfterMin {
		wait = uploadRetryAfterMin
	}
	if wait > uploadRetryAfterMax {
		wait = uploadRetryAfterMax
	}
	return strconv.FormatInt(int64(math.Ceil(wait.Seconds())), 10)
}

// uploadBody is an upload's body that remembers how much of it came.
type uploadBody struct {
	io.ReadCloser
	length int64 // the declared length, -1 when unknown
	read   int64
	broken bool // a read failed: the client went away, or stopped short
}

func (b *uploadBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.read += int64(n)
	if err != nil && err != io.EOF {
		b.broken = true
	}
	return n, err
}

// finished is how much of an upload charged charged bytes the server worked
// off: all of it, or the bytes that came when the body broke off or was not
// read to its declared length, as with a form too large to parse. Counting the
// charge of an upload that was given up would show a rate the server does not
// have, just when it is slow and clients give up.
func (b *uploadBody) finished(charged int64) int64 {
	if b.broken || b.read == 0 || b.read < b.length {
		return min(charged, b.read)
	}
	return charged
}

// markUploadQueue tells the primary that forwarded a write how far this
// server is beyond uploadQueueTarget, so the primary stops accepting writes for
// this server's replicas until it has caught up. Nothing is sent within the
// target.
func (p *uploadPace) markUploadQueue(h http.Header, held int64) {
	if excess := p.excess(held); excess > 0 {
		h.Set(util_http.ReplicaStateHeader, util_http.FormatReplicaBehind(excess))
	}
}

// uploadQueueMarker marks a replica forward's answer (markUploadQueue) when
// the answer is written, with what the server holds then. The primary dates
// the report when it gets the answer: measured when the forward was
// admitted, it would describe uploads the forward waited behind and that are
// written by then.
type uploadQueueMarker struct {
	http.ResponseWriter
	held   func() int64
	pace   *uploadPace
	marked bool
}

func (m *uploadQueueMarker) mark() {
	if !m.marked {
		m.marked = true
		m.pace.markUploadQueue(m.Header(), m.held())
	}
}

func (m *uploadQueueMarker) WriteHeader(code int) {
	m.mark()
	m.ResponseWriter.WriteHeader(code)
}

func (m *uploadQueueMarker) Write(b []byte) (int, error) {
	m.mark()
	return m.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (m *uploadQueueMarker) Unwrap() http.ResponseWriter { return m.ResponseWriter }
