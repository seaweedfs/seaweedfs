package http

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"
)

// shortStreamDelays makes chunk streams ask another location after d of quiet,
// and starts the test with a full hedge budget.
func shortStreamDelays(t *testing.T, d time.Duration) {
	t.Helper()
	forgetUnreachable(t)
	shortHedgeDelay(t, d)
	saved := streamStallDelay
	streamStallDelay = d
	t.Cleanup(func() { streamStallDelay = saved })
}

// stored answers like a volume server: a range is one of the plain data, and
// without one the chunk is sent as it is stored.
func stored(p readPath, payload []byte) func(n int32, w http.ResponseWriter, r *http.Request) {
	return func(n int32, w http.ResponseWriter, r *http.Request) {
		var from, to int
		if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &from, &to); err == nil {
			w.WriteHeader(http.StatusPartialContent)
			w.Write(payload[from : to+1])
			return
		}
		answers(p.body, p.isGzipped)(n, w, r)
	}
}

type streamed struct {
	data      []byte
	took      time.Duration
	total     int
	failed    bool
	retryable bool
	err       error
}

func stream(ctx context.Context, p readPath, size int, urls ...string) (s streamed) {
	start := time.Now()
	s.total, s.failed, s.retryable, s.err = StreamChunk(ctx, urls, func() string { return "" }, p.cipherKey, p.isGzipped, p.isFullChunk, 0, size, 0, func(data []byte) (int, error) {
		s.data = append(s.data, data...)
		return len(data), nil
	})
	s.took = time.Since(start)
	return s
}

func (s streamed) mustBe(t *testing.T, payload []byte) {
	t.Helper()
	if s.err != nil || !bytes.Equal(s.data, payload) || s.total != len(payload) {
		t.Fatalf("got %d bytes, %d counted, %v; want the %d bytes of the chunk", len(s.data), s.total, s.err, len(payload))
	}
}

// The first replica sends part of the chunk and then nothing, as one whose
// server hangs. The rest comes from the second one.
func TestStreamChunkGoesOnElsewhereWhenTheBodyStalls(t *testing.T) {
	payload := testPayload(3 << 20)
	for _, p := range readPaths(t, payload) {
		t.Run(p.name, func(t *testing.T) {
			shortStreamDelays(t, 100*time.Millisecond)
			var stalling *chunkServer
			stalling = newChunkServer(t, stallsAfter(&stalling, p.body, len(p.body)/2, p.isGzipped))
			asked := make(chan string, 9)
			live := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
				asked <- r.Header.Get("Range")
				stored(p, payload)(n, w, r)
			})

			got := stream(context.Background(), p, len(payload), stalling.url(), live.url())
			got.mustBe(t, payload)
			if got.took < streamStallDelay || got.took > streamStallDelay+time.Second {
				t.Fatalf("read took %v, want a little over the %v it may pause", got.took, streamStallDelay)
			}
			if got.failed {
				t.Fatal("a stalled body is no reason to look the chunk up again")
			}
			waitFor(t, "the stalled request to be given up", func() bool { return stalling.abandoned.Load() == 1 })
			if n := live.requests.Load(); n != 1 {
				t.Fatalf("second location asked %d times, want once", n)
			}
			if rest := <-asked; p.name == "direct" && rest != fmt.Sprintf("bytes=%d-%d", len(payload)/2, len(payload)-1) {
				t.Fatalf("second location asked for %q, want the second half", rest)
			}
		})
	}
}

// The first replica accepts the request and sends nothing, as one on a hung or
// dead host does. It is asked last from then on.
func TestStreamChunkPassesALocationThatDoesNotAnswer(t *testing.T) {
	payload := testPayload(1 << 20)
	for _, p := range readPaths(t, payload) {
		t.Run(p.name, func(t *testing.T) {
			shortStreamDelays(t, 100*time.Millisecond)
			var silent *chunkServer
			silent = newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) { silent.wait(r) })
			live := newChunkServer(t, stored(p, payload))

			got := stream(context.Background(), p, len(payload), silent.url(), live.url())
			got.mustBe(t, payload)
			if got.took < chunkReadAnswerDelay || got.took > chunkReadAnswerDelay+time.Second {
				t.Fatalf("read took %v, want a little over the %v for an answer", got.took, chunkReadAnswerDelay)
			}
			if !got.failed {
				t.Fatal("the list with a location that does not answer may be stale")
			}
			waitFor(t, "the silent request to be given up", func() bool { return silent.abandoned.Load() == 1 })
			assertOrder(t, ReachableFirst([]string{silent.url(), live.url()}), live.url(), silent.url())
		})
	}
}

// The first replica answers after the second one was asked, so that one is given
// up. When the first one ends early, the second one is asked for the rest.
func TestStreamChunkComesBackToALocationItGaveUp(t *testing.T) {
	shortStreamDelays(t, 100*time.Millisecond)
	payload := testPayload(1 << 20)
	p := readPath{name: "direct", body: payload, isFullChunk: true}
	broken := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
		time.Sleep(chunkReadAnswerDelay * 3 / 2)
		sendHeaders(w, payload, false)
		w.Write(payload[:len(payload)/2])
		flush(w)
		time.Sleep(chunkReadAnswerDelay / 2)
		panic(http.ErrAbortHandler)
	})
	var late *chunkServer
	late = newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
		if n == 1 {
			late.wait(r)
			return
		}
		stored(p, payload)(n, w, r)
	})

	got := stream(context.Background(), p, len(payload), broken.url(), late.url())
	got.mustBe(t, payload)
	if broken.requests.Load() != 1 || late.requests.Load() != 2 || late.abandoned.Load() != 1 {
		t.Fatalf("asked %d and %d times, %d given up", broken.requests.Load(), late.requests.Load(), late.abandoned.Load())
	}
}

// Every replica is slow to answer, and the one that does first stalls. The
// requests sent before it answered do not keep the read from moving on.
func TestStreamChunkMovesOnAfterEveryLocationWasAsked(t *testing.T) {
	shortStreamDelays(t, 100*time.Millisecond)
	payload := testPayload(1 << 20)
	p := readPath{name: "direct", body: payload, isFullChunk: true}
	var stalling *chunkServer
	stalling = newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
		time.Sleep(chunkReadAnswerDelay * 5 / 2)
		stallsAfter(&stalling, payload, len(payload)/2, false)(n, w, r)
	})
	urls := []string{stalling.url()}
	for range maxHedgesPerRead {
		var late *chunkServer
		late = newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
			if n == 1 {
				late.wait(r)
				return
			}
			stored(p, payload)(n, w, r)
		})
		urls = append(urls, late.url())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream(ctx, p, len(payload), urls...).mustBe(t, payload)
}

// A replica is not quiet while the reader does not take the data.
func TestStreamChunkWaitsForASlowReader(t *testing.T) {
	shortStreamDelays(t, 50*time.Millisecond)
	payload := testPayload(2 << 20)
	first := newChunkServer(t, answers(payload, false))
	second := newChunkServer(t, answers(payload, false))
	var got []byte
	_, _, _, err := StreamChunk(context.Background(), []string{first.url(), second.url()}, func() string { return "" }, nil, false, true, 0, len(payload), 0, func(data []byte) (int, error) {
		time.Sleep(3 * streamStallDelay)
		got = append(got, data...)
		return len(data), nil
	})
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("got %d bytes, %v; want the chunk", len(got), err)
	}
	if n := second.requests.Load(); n != 0 {
		t.Fatalf("second location asked %d times, want never", n)
	}
}

// Without a budget the read waits for the location it has asked.
func TestStreamChunkWithoutABudget(t *testing.T) {
	shortStreamDelays(t, 50*time.Millisecond)
	chunkReadHedges.tokens.Store(0)
	payload := testPayload(1000)
	slow := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
		time.Sleep(3 * chunkReadAnswerDelay)
		answers(payload, false)(n, w, r)
	})
	other := newChunkServer(t, answers(payload, false))
	stream(context.Background(), readPath{isFullChunk: true}, len(payload), slow.url(), other.url()).mustBe(t, payload)
	if n := other.requests.Load(); n != 0 {
		t.Fatalf("second location asked %d times, want never", n)
	}
}

// Many streams from a server that hangs use the budget up. They move on once
// other reads have filled it again.
func TestStreamChunkWaitsForTheBudget(t *testing.T) {
	shortStreamDelays(t, 50*time.Millisecond)
	chunkReadHedges.tokens.Store(0)
	payload := testPayload(1 << 20)
	var stalling *chunkServer
	stalling = newChunkServer(t, stallsAfter(&stalling, payload, len(payload)/2, false))
	p := readPath{name: "direct", body: payload, isFullChunk: true}
	live := newChunkServer(t, stored(p, payload))
	refill := time.AfterFunc(4*streamStallDelay, func() { chunkReadHedges.tokens.Store(hedgeTokenScale) })
	defer refill.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream(ctx, p, len(payload), stalling.url(), live.url()).mustBe(t, payload)
}

// The hedge of one stream shows that a server does not answer. The others that
// wait for it move on as well then, before it has answered or in the middle of
// the chunk, and skip another server that is known not to answer.
func TestStreamChunksAllLeaveAServerThatHangs(t *testing.T) {
	shortStreamDelays(t, 50*time.Millisecond)
	payload := testPayload(64 * 1024)
	const reads = 40
	p := readPath{name: "direct", body: payload, isFullChunk: true}
	for _, sent := range []int{0, len(payload) / 2} {
		forgetUnreachable(t)
		chunkReadHedges.tokens.Store(0)
		var hanging, alsoHanging *chunkServer
		hanging = newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
			if sent > 0 {
				stallsAfter(&hanging, payload, sent, false)(n, w, r)
				return
			}
			hanging.wait(r)
		})
		alsoHanging = newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) { alsoHanging.wait(r) })
		live := newChunkServer(t, stored(p, payload))
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		// known from the start: the streams earn some budget of their own
		recordUnreachable(hostOf(alsoHanging.url()), errNoAnswer)
		results := make(chan streamed, reads)
		for range reads {
			go func() { results <- stream(ctx, p, len(payload), hanging.url(), alsoHanging.url(), live.url()) }()
		}
		waitFor(t, "all streams to wait", func() bool { return hanging.requests.Load() == reads })
		for left := reads; left > 0; {
			// as other reads find out, more than once: an answer of before clears it
			recordUnreachable(hostOf(hanging.url()), errNoAnswer)
			select {
			case s := <-results:
				s.mustBe(t, payload)
				left--
			case <-time.After(10 * time.Millisecond):
			}
		}
		if n := alsoHanging.requests.Load(); n != 0 {
			t.Fatalf("after %d bytes: the other server that hangs was asked %d times", sent, n)
		}
	}
}

// When the next location has not answered lately either, only the budget lets a
// stream ask it.
func TestStreamChunkStaysWhenNoServerAnswers(t *testing.T) {
	shortStreamDelays(t, 50*time.Millisecond)
	payload := testPayload(1000)
	p := readPath{body: payload, isFullChunk: true}
	slow := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
		time.Sleep(5 * chunkReadAnswerDelay)
		answers(payload, false)(n, w, r)
	})
	other := newChunkServer(t, answers(payload, false))
	for _, known := range [][]*chunkServer{{}, {other}, {slow, other}} {
		forgetUnreachable(t)
		for _, s := range known {
			recordUnreachable(hostOf(s.url()), errNoAnswer)
		}
		chunkReadHedges.tokens.Store(0)
		stream(context.Background(), p, len(payload), slow.url(), other.url()).mustBe(t, payload)
		if n := other.requests.Load(); n != 0 {
			t.Fatalf("%d servers known not to answer: second location asked %d times without budget, want never", len(known), n)
		}
	}
}

// A replica that is too busy for the extra request does not end the read of the
// first one, which only takes its time.
func TestStreamChunkWithABusySecondLocation(t *testing.T) {
	shortStreamDelays(t, 50*time.Millisecond)
	payload := testPayload(1000)
	slow := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
		time.Sleep(5 * chunkReadAnswerDelay)
		answers(payload, false)(n, w, r)
	})
	busy := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusTooManyRequests) })
	stream(context.Background(), readPath{isFullChunk: true}, len(payload), slow.url(), busy.url()).mustBe(t, payload)
	if n := busy.requests.Load(); n != 1 {
		t.Fatalf("busy location asked %d times, want once", n)
	}
}

func TestStreamChunkMovesOnAfterAFailure(t *testing.T) {
	payload := testPayload(1 << 20)
	status := func(code int) func(n int32, w http.ResponseWriter, r *http.Request) {
		return func(n int32, w http.ResponseWriter, r *http.Request) { w.WriteHeader(code) }
	}
	for _, tc := range []struct {
		name  string
		first func(n int32, w http.ResponseWriter, r *http.Request)
	}{
		{"not found", status(http.StatusNotFound)},
		{"server error", status(http.StatusInternalServerError)},
		{"less than the chunk", answers(payload[:len(payload)/3], false)},
		{"cut off", func(n int32, w http.ResponseWriter, r *http.Request) {
			sendHeaders(w, payload, false)
			w.Write(payload[:len(payload)/3])
			flush(w)
			panic(http.ErrAbortHandler)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shortStreamDelays(t, 5*time.Second)
			first := newChunkServer(t, tc.first)
			live := newChunkServer(t, stored(readPath{body: payload}, payload))
			got := stream(context.Background(), readPath{isFullChunk: true}, len(payload), first.url(), live.url())
			got.mustBe(t, payload)
			if !got.failed || got.took > time.Second {
				t.Fatalf("failed: %v, took %v; want the second location at once", got.failed, got.took)
			}

			got = stream(context.Background(), readPath{isFullChunk: true}, len(payload), first.url(), first.url())
			if got.err == nil || !got.retryable || errors.Is(got.err, ErrNotFound) != (tc.name == "not found") {
				t.Fatalf("no location has the chunk: %v, worth another pass: %v", got.err, got.retryable)
			}
		})
	}

	// one 404 does not tell that the chunk is gone while another location fails
	shortStreamDelays(t, 5*time.Second)
	missing, failing := newChunkServer(t, status(http.StatusNotFound)), newChunkServer(t, status(http.StatusInternalServerError))
	for _, urls := range [][]string{{missing.url(), failing.url()}, {failing.url(), missing.url()}} {
		if got := stream(context.Background(), readPath{isFullChunk: true}, len(payload), urls...); got.err == nil || errors.Is(got.err, ErrNotFound) {
			t.Fatalf("got %v", got.err)
		}
	}
}

// A body that breaks off is read from the next location, encrypted or not.
func TestStreamChunkMovesOnWhenTheBodyBreaksOff(t *testing.T) {
	payload := testPayload(1 << 20)
	for _, p := range readPaths(t, payload) {
		t.Run(p.name, func(t *testing.T) {
			shortStreamDelays(t, 5*time.Second)
			broken := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
				sendHeaders(w, p.body, p.isGzipped)
				w.Write(p.body[:len(p.body)/2])
				flush(w)
				panic(http.ErrAbortHandler)
			})
			live := newChunkServer(t, stored(p, payload))
			got := stream(context.Background(), p, len(payload), broken.url(), live.url())
			got.mustBe(t, payload)
			if !got.failed {
				t.Fatal("the list with a location that broke off may be stale")
			}
		})
	}
}

// The reader is gone, or cannot store the data: no location helps.
func TestStreamChunkEndsWithItsReader(t *testing.T) {
	shortStreamDelays(t, 50*time.Millisecond)
	payload := testPayload(1 << 20)
	first := newChunkServer(t, answers(payload, false))
	second := newChunkServer(t, answers(payload, false))
	full := errors.New("no space left")
	written := 0
	total, _, retryable, err := StreamChunk(context.Background(), []string{first.url(), second.url()}, func() string { return "" }, nil, false, true, 0, len(payload), 0, func(data []byte) (int, error) {
		if written > 0 {
			return 0, full
		}
		written += len(data)
		return len(data), nil
	})
	if err != full || retryable || total != written || second.requests.Load() != 0 {
		t.Fatalf("got %v, worth another pass: %v, %d of %d bytes counted, second location asked %d times", err, retryable, total, written, second.requests.Load())
	}

	var silent *chunkServer
	silent = newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) { silent.wait(r) })
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	got := stream(ctx, readPath{isFullChunk: true}, len(payload), silent.url(), silent.url())
	if !errors.Is(got.err, context.DeadlineExceeded) || got.retryable || got.took > time.Second {
		t.Fatalf("got %v after %v, worth another pass: %v", got.err, got.took, got.retryable)
	}
	waitFor(t, "both requests to be given up", func() bool { return silent.abandoned.Load() == 2 })
}

// net/http recovers from a panic in the goroutine of a handler only.
func TestStreamChunkPanicsWhereItWasCalled(t *testing.T) {
	shortStreamDelays(t, time.Second)
	live := newChunkServer(t, answers(testPayload(1000), false))
	for _, urls := range [][]string{{live.url()}, {live.url(), live.url()}} {
		func() {
			defer func() {
				if p := recover(); p != http.ErrAbortHandler {
					t.Fatalf("recovered %v", p)
				}
			}()
			StreamChunk(context.Background(), urls, func() string { return "" }, nil, false, true, 0, 1000, 0, func([]byte) (int, error) { panic(http.ErrAbortHandler) })
			t.Fatal("no panic")
		}()
	}
}

// The bytes of an earlier pass are not written again.
func TestStreamChunkStartsBehindAnEarlierPass(t *testing.T) {
	shortStreamDelays(t, 5*time.Second)
	payload := testPayload(1000)
	live := newChunkServer(t, stored(readPath{body: payload}, payload))
	for _, size := range []int{len(payload), 0} { // 0: the caller does not know it
		var got bytes.Buffer
		total, _, _, err := StreamChunk(context.Background(), []string{live.url()}, func() string { return "" }, nil, false, true, 0, size, 400, got.Write)
		if err != nil || total != len(payload) || !bytes.Equal(got.Bytes(), payload[400:]) {
			t.Fatalf("size %d: got %d bytes, %d counted, %v", size, got.Len(), total, err)
		}
	}
	if _, _, _, err := StreamChunk(context.Background(), nil, nil, nil, false, true, 0, 10, 0, io.Discard.Write); err != nil {
		t.Fatalf("no locations: %v", err)
	}
}
