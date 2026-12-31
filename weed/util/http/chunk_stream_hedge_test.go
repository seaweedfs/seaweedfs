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
	var passed PassedOn
	start := time.Now()
	s.failed, s.retryable, s.err = StreamChunk(ctx, urls, func() string { return "" }, p.cipherKey, p.isGzipped, p.isFullChunk, 0, size, &passed, func(data []byte) (int, error) {
		s.data = append(s.data, data...)
		return len(data), nil
	})
	s.took = time.Since(start)
	s.total = passed.Bytes
	return s
}

func (s streamed) mustBe(t *testing.T, payload []byte) {
	t.Helper()
	if s.err != nil || !bytes.Equal(s.data, payload) || s.total != len(payload) {
		t.Fatalf("got %d bytes, %d counted, %v; want the %d bytes of the chunk", len(s.data), s.total, s.err, len(payload))
	}
}

// The first replica sends part of the chunk and then nothing, as one whose
// server hangs. The rest comes from the second one, which is asked for no more
// than that if the part was checked before it was sent.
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
			want := "" // the whole chunk
			if p.name == "range" {
				want = fmt.Sprintf("bytes=%d-%d", len(payload)/2, len(payload)-1)
			}
			if got := <-asked; got != want {
				t.Fatalf("second location asked for %q, want %q", got, want)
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
	_, _, err := StreamChunk(context.Background(), []string{first.url(), second.url()}, func() string { return "" }, nil, false, true, 0, len(payload), &PassedOn{}, func(data []byte) (int, error) {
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
		chunkReadHedges.tokens.Store(-reads * hedgeTokenEarn) // the streams earn that much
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
	var passed PassedOn
	_, retryable, err := StreamChunk(context.Background(), []string{first.url(), second.url()}, func() string { return "" }, nil, false, true, 0, len(payload), &passed, func(data []byte) (int, error) {
		if written > 0 {
			return 0, full
		}
		written += len(data)
		return len(data), nil
	})
	if err != full || retryable || passed.Bytes != written || second.requests.Load() != 0 {
		t.Fatalf("got %v, worth another pass: %v, %d of %d bytes counted, second location asked %d times", err, retryable, passed.Bytes, written, second.requests.Load())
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
			StreamChunk(context.Background(), urls, func() string { return "" }, nil, false, true, 0, 1000, &PassedOn{}, func([]byte) (int, error) { panic(http.ErrAbortHandler) })
			t.Fatal("no panic")
		}()
	}
}

// The bytes of an earlier pass are not written again.
func TestStreamChunkStartsBehindAnEarlierPass(t *testing.T) {
	shortStreamDelays(t, 5*time.Second)
	payload := testPayload(1000)
	whole := readPath{body: payload, isFullChunk: true}
	ranged := readPath{body: payload}
	for _, tc := range []struct {
		p    readPath
		size int
	}{{whole, len(payload)}, {whole, 0}, {ranged, len(payload)}} { // 0: the caller does not know it
		broken := newChunkServer(t, breaksOffAfter(payload, 400))
		live := newChunkServer(t, stored(tc.p, payload))
		var got bytes.Buffer
		var passed PassedOn
		pass := func(url string) (retryable bool, err error) {
			_, retryable, err = StreamChunk(context.Background(), []string{url}, func() string { return "" }, nil, false, tc.p.isFullChunk, 0, tc.size, &passed, got.Write)
			return retryable, err
		}
		if retryable, err := pass(broken.url()); err == nil || !retryable || passed.Bytes != 400 {
			t.Fatalf("full chunk %v, size %d: %d bytes counted, %v, worth another pass: %v", tc.p.isFullChunk, tc.size, passed.Bytes, err, retryable)
		}
		if _, err := pass(live.url()); err != nil || passed.Bytes != len(payload) || !bytes.Equal(got.Bytes(), payload) {
			t.Fatalf("full chunk %v, size %d: got %d bytes, %d counted, %v", tc.p.isFullChunk, tc.size, got.Len(), passed.Bytes, err)
		}
	}
	if _, _, err := StreamChunk(context.Background(), nil, nil, nil, false, true, 0, 10, &PassedOn{}, io.Discard.Write); err != nil {
		t.Fatalf("no locations: %v", err)
	}
}

// breaksOffAfter sends the first part of a chunk and closes the connection, as a
// volume server does that finds the checksum to be wrong at the end.
func breaksOffAfter(body []byte, part int) func(n int32, w http.ResponseWriter, r *http.Request) {
	return func(n int32, w http.ResponseWriter, r *http.Request) {
		sendHeaders(w, body, false)
		w.Write(body[:part])
		flush(w)
		panic(http.ErrAbortHandler)
	}
}

// What came before a location broke off may be wrong. The data of a good copy must
// not go behind it: that makes a chunk of the right length with wrong data.
func TestStreamChunkDoesNotGoOnBehindDamagedData(t *testing.T) {
	shortStreamDelays(t, 5*time.Second)
	payload := testPayload(1<<20 + 100) // so a gzip reader returns the last of it with the error
	damaged := bytes.Clone(payload)
	damaged[1000] ^= 1
	p := readPath{body: payload, isFullChunk: true}
	compressed := readPath{body: gzipped(t, payload), isGzipped: true, isFullChunk: true}

	mustFail := func(t *testing.T, got streamed) {
		t.Helper()
		if got.err == nil || !got.retryable || !got.failed {
			t.Fatalf("got %v, worth another pass: %v, failed: %v", got.err, got.retryable, got.failed)
		}
		if len(got.data) <= 1000 || len(got.data) == len(damaged) || !bytes.HasPrefix(damaged, got.data) || got.total != len(got.data) {
			t.Fatalf("%d bytes written, %d counted, want some that the first location sent, but not a whole chunk", len(got.data), got.total)
		}
	}
	for _, tc := range []struct {
		name string
		p    readPath
		bad  func(n int32, w http.ResponseWriter, r *http.Request)
		size int
	}{
		{"half of the chunk", p, breaksOffAfter(damaged, len(damaged)/2), len(payload)},
		{"all of a truncated chunk", p, breaksOffAfter(append(damaged[:len(damaged):len(damaged)], "what was cut off"...), len(damaged)+5), len(payload)},
		{"half of a chunk of unknown size", p, breaksOffAfter(damaged, len(damaged)/2), 0},
		{"half of a compressed chunk", compressed, func(n int32, w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Encoding", "gzip")
			body := gzipped(t, damaged)
			breaksOffAfter(body, len(body)/2)(n, w, r)
		}, len(payload)},
		{"a compressed chunk that fails its own checksum", compressed, func(n int32, w http.ResponseWriter, r *http.Request) {
			body := gzipped(t, damaged)
			body[len(body)-8] ^= 1 // the first byte of the checksum
			answers(body, true)(n, w, r)
		}, len(payload)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := newChunkServer(t, tc.bad)
			good := newChunkServer(t, stored(tc.p, payload))
			mustFail(t, stream(context.Background(), tc.p, tc.size, bad.url(), good.url(), good.url()))
			if n := good.requests.Load(); n != 2 {
				t.Fatalf("the other locations were asked %d times, want each once", n)
			}
		})
	}

	// A server that hangs has not checked what it sent either.
	t.Run("stalled", func(t *testing.T) {
		shortStreamDelays(t, 100*time.Millisecond)
		stalling := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
			sendHeaders(w, damaged, false)
			w.Write(damaged[:len(damaged)/2])
			flush(w)
			time.Sleep(5 * streamStallDelay)
			panic(http.ErrAbortHandler)
		})
		good := newChunkServer(t, stored(p, payload))
		mustFail(t, stream(context.Background(), p, len(payload), stalling.url(), good.url()))
		if n := good.requests.Load(); n != 1 {
			t.Fatalf("the other location was asked %d times, want once", n)
		}
	})

	t.Run("stalled for good", func(t *testing.T) {
		shortStreamDelays(t, 50*time.Millisecond)
		stalling := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
			sendHeaders(w, damaged, false)
			w.Write(damaged[:len(damaged)/2])
			flush(w)
			<-r.Context().Done()
		})
		good := newChunkServer(t, stored(p, payload))
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		mustFail(t, stream(ctx, p, len(payload), stalling.url(), good.url()))
	})

	// The good copy pauses, and the other one is damaged.
	t.Run("damaged copy beside one that pauses", func(t *testing.T) {
		shortStreamDelays(t, 100*time.Millisecond)
		pausing := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
			sendHeaders(w, payload, false)
			w.Write(payload[:len(payload)/2])
			flush(w)
			time.Sleep(4 * streamStallDelay)
			w.Write(payload[len(payload)/2:])
		})
		bad := newChunkServer(t, breaksOffAfter(damaged, len(damaged)*3/4))
		stream(context.Background(), p, len(payload), pausing.url(), bad.url()).mustBe(t, payload)
		if n := bad.requests.Load(); n != 1 {
			t.Fatalf("the damaged copy was asked %d times, want once", n)
		}
	})

	// The next location has less than what was passed on.
	t.Run("shorter", func(t *testing.T) {
		bad := newChunkServer(t, breaksOffAfter(damaged, len(damaged)/2))
		short := newChunkServer(t, answers(payload[:2000], false))
		mustFail(t, stream(context.Background(), p, 0, bad.url(), short.url()))
	})

	// What was passed on is good. The first location that agrees with it goes on.
	t.Run("damaged second copy", func(t *testing.T) {
		broken := newChunkServer(t, breaksOffAfter(payload, len(payload)/2))
		bad := newChunkServer(t, breaksOffAfter(damaged, len(damaged)*3/4))
		good := newChunkServer(t, stored(p, payload))
		stream(context.Background(), p, len(payload), broken.url(), bad.url(), good.url()).mustBe(t, payload)
		if bad.requests.Load() != 1 || good.requests.Load() != 1 {
			t.Fatalf("asked %d and %d times, want once each", bad.requests.Load(), good.requests.Load())
		}
	})
	t.Run("damaged behind what was passed on", func(t *testing.T) {
		bad := newChunkServer(t, breaksOffAfter(damaged, 500))
		good := newChunkServer(t, stored(p, payload))
		stream(context.Background(), p, len(payload), bad.url(), good.url()).mustBe(t, payload)
	})

	// All of a range came, and then the connection broke.
	t.Run("range", func(t *testing.T) {
		broken := newChunkServer(t, breaksOffAfter(append(payload[:len(payload):len(payload)], 'x'), len(payload)))
		good := newChunkServer(t, stored(p, payload))
		stream(context.Background(), readPath{body: payload}, len(payload), broken.url(), good.url()).mustBe(t, payload)
	})
}

// The copy that seems damaged is asked last from then on, so a download that failed over
// it gets good data when it is tried again.
func TestStreamChunkAsksADamagedCopyLast(t *testing.T) {
	payload := testPayload(1 << 20)
	damagedData := bytes.Clone(payload)
	damagedData[1000] ^= 1
	damagedLater := bytes.Clone(payload)
	damagedLater[len(payload)*5/8] ^= 1
	p := readPath{body: payload, isFullChunk: true}
	type answer = func(n int32, w http.ResponseWriter, r *http.Request)
	stalls := func(body []byte, goesOn bool) answer {
		return func(n int32, w http.ResponseWriter, r *http.Request) {
			sendHeaders(w, body, false)
			w.Write(body[:len(body)/2])
			flush(w)
			if !goesOn {
				<-r.Context().Done()
				return
			}
			time.Sleep(4 * streamStallDelay)
			w.Write(body[len(body)/2:])
		}
	}
	good := stored(p, payload)
	bad := breaksOffAfter(damagedData, len(payload)*3/4)
	for _, tc := range []struct {
		name  string
		delay time.Duration
		asked []answer
		fails bool
		then  []int // the order that they are asked in the next time
	}{
		{"damaged first copy", 5 * time.Second, []answer{bad, good, good}, true, []int{1, 2, 0}},
		{"damaged first copy that hangs", 50 * time.Millisecond, []answer{stalls(damagedData, false), good}, true, []int{1, 0}},
		{"damaged second copy", 5 * time.Second, []answer{breaksOffAfter(payload, len(payload)/2), bad, good}, false, []int{0, 2, 1}},
		{"second copy damaged behind what the first one sent", 5 * time.Second, []answer{breaksOffAfter(payload, len(payload)/2), breaksOffAfter(damagedLater, len(payload)*3/4), good}, true, []int{0, 2, 1}},
		{"damaged copy beside one that pauses", 100 * time.Millisecond, []answer{stalls(payload, true), bad}, false, []int{0, 1}},
		{"good copy that breaks off", 5 * time.Second, []answer{breaksOffAfter(payload, len(payload)/2), good}, false, []int{0, 1}},
		{"no copy", 5 * time.Second, []answer{bad, bad}, true, []int{0, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shortStreamDelays(t, tc.delay)
			var urls, then []string
			for _, a := range tc.asked {
				urls = append(urls, newChunkServer(t, a).url())
			}
			for _, i := range tc.then {
				then = append(then, urls[i])
			}
			if got := stream(context.Background(), p, len(payload), urls...); got.err == nil == tc.fails {
				t.Fatalf("got %v", got.err)
			}
			assertOrder(t, ReachableFirst(urls), then...)
			if tc.name == "no copy" {
				return
			}
			stream(context.Background(), p, len(payload), ReachableFirst(urls)...).mustBe(t, payload)
			assertOrder(t, ReachableFirst(urls), then...)
		})
	}
}

// A copy that seemed damaged and is read to its end, whole, is not asked last any more.
func TestStreamChunkClearsACopyThatIsRight(t *testing.T) {
	shortStreamDelays(t, 5*time.Second)
	payload := testPayload(1000)
	first := newChunkServer(t, answers(payload, false))
	second := newChunkServer(t, answers(payload, false))
	urls := []string{first.url(), second.url()}
	recordDamaged(first.url())
	recordDamaged(second.url())
	stream(context.Background(), readPath{body: payload}, len(payload), ReachableFirst(urls)...).mustBe(t, payload)
	if !isDamaged(first.url()) {
		t.Fatal("a range that is right cleared the whole chunk")
	}
	stream(context.Background(), readPath{body: payload, isFullChunk: true}, len(payload), ReachableFirst(urls)...).mustBe(t, payload)
	if isDamaged(first.url()) || !isDamaged(second.url()) {
		t.Fatalf("the one that was read is recorded as damaged: %v, the other one: %v", isDamaged(first.url()), isDamaged(second.url()))
	}
}

// Another read found the copy damaged while this one was under way.
func TestStreamChunkKeepsANewerDamagedMark(t *testing.T) {
	shortStreamDelays(t, 5*time.Second)
	payload := testPayload(1000)
	var url string
	server := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
		if n == 1 {
			recordDamaged(url)
		}
		answers(payload, false)(n, w, r)
	})
	url = server.url()
	p := readPath{body: payload, isFullChunk: true}
	stream(context.Background(), p, len(payload), url).mustBe(t, payload)
	if !isDamaged(url) {
		t.Fatal("an older read cleared the copy")
	}
	stream(context.Background(), p, len(payload), url).mustBe(t, payload)
	if isDamaged(url) {
		t.Fatal("a later read did not clear the copy")
	}
}
