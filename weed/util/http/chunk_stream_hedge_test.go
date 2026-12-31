package http

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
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
	var passed Streamed
	start := time.Now()
	s.failed, s.retryable, s.err = StreamChunk(ctx, urls, func() string { return "" }, p.cipherKey, p.isGzipped, p.isFullChunk, 0, size, &passed, func(data []byte) (int, error) {
		s.data = append(s.data, data...)
		return len(data), nil
	})
	s.took, s.total = time.Since(start), passed.N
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
			stalling = newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
				if n > 1 {
					stalling.wait(r)
					return
				}
				stallsAfter(&stalling, p.body, len(p.body)/2, p.isGzipped)(n, w, r)
			})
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
			waitFor(t, "the stalled requests to be given up", func() bool { return stalling.abandoned.Load() == stalling.requests.Load() })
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
	_, _, err := StreamChunk(context.Background(), []string{first.url(), second.url()}, func() string { return "" }, nil, false, true, 0, len(payload), &Streamed{}, func(data []byte) (int, error) {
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
	var passed Streamed
	_, retryable, err := StreamChunk(context.Background(), []string{first.url(), second.url()}, func() string { return "" }, nil, false, true, 0, len(payload), &passed, func(data []byte) (int, error) {
		if written > 0 {
			return 0, full
		}
		written += len(data)
		return len(data), nil
	})
	if err != full || retryable || passed.N != written || second.requests.Load() != 0 {
		t.Fatalf("got %v, worth another pass: %v, %d of %d bytes counted, second location asked %d times", err, retryable, passed.N, written, second.requests.Load())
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
			StreamChunk(context.Background(), urls, func() string { return "" }, nil, false, true, 0, 1000, &Streamed{}, func([]byte) (int, error) { panic(http.ErrAbortHandler) })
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
		streamed := Streamed{N: 400}
		var got bytes.Buffer
		_, _, err := StreamChunk(context.Background(), []string{live.url()}, func() string { return "" }, nil, false, true, 0, size, &streamed, got.Write)
		if err != nil || streamed.N != len(payload) || !bytes.Equal(got.Bytes(), payload[400:]) {
			t.Fatalf("size %d: got %d bytes, %d counted, %v", size, got.Len(), streamed.N, err)
		}
	}
	if _, _, err := StreamChunk(context.Background(), nil, nil, nil, false, true, 0, 10, &Streamed{}, io.Discard.Write); err != nil {
		t.Fatalf("no locations: %v", err)
	}
}

// breaksOff sends part of the chunk and then ends the connection, as a volume server
// does that finds its copy damaged at the end. A range it does not check.
func breaksOff(body []byte, part int) func(n int32, w http.ResponseWriter, r *http.Request) {
	return func(n int32, w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			stored(readPath{}, body)(n, w, r)
			return
		}
		sendHeaders(w, body, false)
		w.Write(body[:part])
		flush(w)
		panic(http.ErrAbortHandler)
	}
}

// largeChunk is one that a volume server can send before it has checked it, and a
// damaged copy.
func largeChunk() (good, bad []byte) {
	good = testPayload(pagedReadLimit + 1<<20)
	bad = bytes.Clone(good)
	bad[1000]++
	return good, bad
}

// The first replica is damaged in the part it has sent when it ends the connection,
// or goes quiet. The rest from another one would make that look like a good chunk.
func TestStreamChunkDoesNotCompleteADamagedReplica(t *testing.T) {
	payload, bad := largeChunk()
	for _, tt := range []struct {
		name  string
		size  int
		first func(s **chunkServer) func(n int32, w http.ResponseWriter, r *http.Request)
	}{
		{"breaks off", len(payload), func(**chunkServer) func(int32, http.ResponseWriter, *http.Request) {
			return breaksOff(bad, len(bad)/2)
		}},
		{"stalls", len(payload), func(s **chunkServer) func(int32, http.ResponseWriter, *http.Request) {
			return stallsAfter(s, bad, len(bad)/2, false)
		}},
		{"holds more than the file has of it", len(payload) / 2, func(**chunkServer) func(int32, http.ResponseWriter, *http.Request) {
			return breaksOff(bad, len(bad)-1)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			shortStreamDelays(t, 100*time.Millisecond)
			var first *chunkServer
			first = newChunkServer(t, tt.first(&first))
			live, third := newChunkServer(t, answers(payload, false)), newChunkServer(t, answers(payload, false))
			whole := readPath{isFullChunk: true}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			got := stream(ctx, whole, tt.size, first.url(), live.url(), third.url())
			if !errors.Is(got.err, ErrReplicasDiffer) || got.retryable || len(got.data) > len(payload)/2 {
				t.Fatalf("got %d of %d bytes, %v, worth another pass: %v", len(got.data), tt.size, got.err, got.retryable)
			}
			if n := third.requests.Load(); n != 0 {
				t.Errorf("the third location was asked %d times", n)
			}
			// who reads it again gets the good one
			urls := ReachableFirst([]string{first.url(), live.url(), third.url()})
			assertOrder(t, urls, live.url(), third.url(), first.url())
			stream(ctx, whole, tt.size, urls...).mustBe(t, payload[:tt.size])
		})
	}
}

// It is the same if the other one is asked in a later pass only.
func TestStreamChunkDoesNotCompleteADamagedReplicaInALaterPass(t *testing.T) {
	shortStreamDelays(t, 5*time.Second)
	payload, bad := largeChunk()
	saved := util.RetryTotalTime
	defer func() { util.RetryTotalTime = saved }()
	util.RetryTotalTime = time.Second // there are no more passes without
	broken := newChunkServer(t, breaksOff(bad, 2000))
	pass := func(size int, streamed *Streamed, got *bytes.Buffer, s *chunkServer) (bool, error) {
		_, retryable, err := StreamChunk(context.Background(), []string{s.url()}, func() string { return "" }, nil, false, true, 0, size, streamed, got.Write)
		return retryable, err
	}
	for _, tt := range []struct {
		name   string
		body   []byte
		sent   int
		whole  bool
		differ bool
	}{
		{"the same data", bad, len(bad), true, false},
		{"other data", payload, len(payload), false, true},
		{"other data, and not all of it", payload, len(payload) - 1, false, false},
		{"less data", bad[:1500], 1500, false, false},
		{"the same data, and not all of it", bad, 2000, false, false},
	} {
		later := newChunkServer(t, answers(tt.body, false))
		if tt.sent < len(tt.body) {
			later = newChunkServer(t, breaksOff(tt.body, tt.sent))
		}
		for _, size := range []int{len(payload), 0} { // 0: the caller does not know it
			var streamed Streamed
			var got bytes.Buffer
			// it broke off, and is worth another pass
			if retryable, err := pass(size, &streamed, &got, broken); err == nil || !retryable || streamed.N != 2000 {
				t.Fatalf("size %d: %d bytes, %v, worth another pass: %v", size, streamed.N, err, retryable)
			}
			retryable, err := pass(size, &streamed, &got, later)
			if tt.whole {
				if err != nil || streamed.N != len(tt.body) || !bytes.Equal(got.Bytes(), tt.body) {
					t.Errorf("%s, size %d: got %d bytes, %d counted, %v", tt.name, size, got.Len(), streamed.N, err)
				}
			} else if err == nil || got.Len() != 2000 || errors.Is(err, ErrReplicasDiffer) != tt.differ || retryable == tt.differ {
				t.Errorf("%s, size %d: got %d bytes, %v, worth another pass: %v", tt.name, size, got.Len(), err, retryable)
			}
		}
	}
}

// The server of the first replica does not answer any more, or not as far as it did. It
// did not find the replica damaged, and all that is asked for is the rest.
func TestStreamChunkOfAServerThatIsGone(t *testing.T) {
	payload, _ := largeChunk()
	half := len(payload) / 2
	for _, tt := range []struct {
		name string
		// what the first server does after it has sent half of the chunk, and when it is asked
		// again, if it is
		then  func(s *chunkServer, w http.ResponseWriter, r *http.Request)
		again func(s *chunkServer, w http.ResponseWriter, r *http.Request)
	}{
		{"hangs, and earlier", (*chunkServer).hang, func(s *chunkServer, w http.ResponseWriter, r *http.Request) {
			sendHeaders(w, payload, false)
			w.Write(payload[:half-1])
			flush(w)
			s.hang(w, r)
		}},
		{"hangs, as another read has found", func(s *chunkServer, w http.ResponseWriter, r *http.Request) {
			time.Sleep(chunkReadAnswerDelay / 2) // the answer has arrived
			recordUnreachable(r.Host, errNoAnswer)
			s.hang(w, r)
		}, nil},
		{"is stopped", func(s *chunkServer, w http.ResponseWriter, r *http.Request) {
			s.Listener.Close()
			panic(http.ErrAbortHandler)
		}, nil},
		{"is being stopped", func(s *chunkServer, w http.ResponseWriter, r *http.Request) {
			panic(http.ErrAbortHandler)
		}, func(s *chunkServer, w http.ResponseWriter, r *http.Request) {
			http.Error(w, "stopping", http.StatusServiceUnavailable)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			shortStreamDelays(t, 100*time.Millisecond)
			var first *chunkServer
			first = newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
				if n > 1 {
					if tt.again == nil {
						t.Error("the first server was asked again")
						return
					}
					tt.again(first, w, r)
					return
				}
				sendHeaders(w, payload, false)
				w.Write(payload[:half])
				flush(w)
				tt.then(first, w, r)
			})
			asked := make(chan string, 9)
			live := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
				asked <- r.Header.Get("Range")
				stored(readPath{body: payload}, payload)(n, w, r)
			})
			got := stream(context.Background(), readPath{isFullChunk: true}, len(payload), first.url(), live.url())
			got.mustBe(t, payload)
			if got.took > 2*time.Second {
				t.Errorf("read took %v", got.took)
			}
			if rest, want := <-asked, fmt.Sprintf("bytes=%d-%d", half, len(payload)-1); rest != want || live.requests.Load() != 1 {
				t.Errorf("second location asked for %q, want %q, and %d times", rest, want, live.requests.Load())
			}
		})
	}
}

// The first location is asked once as long as nothing fails, and the next one for all of
// the chunk when the first one stalls, but still answers.
func TestStreamChunkAsksTheFirstReplicaAgain(t *testing.T) {
	shortStreamDelays(t, 100*time.Millisecond)
	payload, _ := largeChunk()
	whole := readPath{isFullChunk: true}
	good := newChunkServer(t, answers(payload, false))
	var stalling *chunkServer
	stalling = newChunkServer(t, stallsAfter(&stalling, payload, len(payload)/2, false))
	stream(context.Background(), whole, len(payload), good.url(), stalling.url()).mustBe(t, payload)
	if first, second := good.requests.Load(), stalling.requests.Load(); first != 1 || second != 0 {
		t.Fatalf("asked %d and %d times", first, second)
	}
	stream(context.Background(), whole, len(payload), stalling.url(), good.url()).mustBe(t, payload)
	if first, second := stalling.requests.Load(), good.requests.Load(); first != 2 || second != 2 {
		t.Fatalf("asked %d and %d times, want 2 and 2", first, second)
	}
}

// A range is checked before it is sent, however large it is.
func TestStreamChunkAsksForTheRestOfARange(t *testing.T) {
	shortStreamDelays(t, 100*time.Millisecond)
	payload, _ := largeChunk()
	half := len(payload) / 2
	first := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
		sendHeaders(w, payload, false)
		w.Write(payload[:half])
		flush(w)
		panic(http.ErrAbortHandler)
	})
	asked := make(chan string, 9)
	next := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
		asked <- r.Header.Get("Range")
		stored(readPath{body: payload}, payload)(n, w, r)
	})
	stream(context.Background(), readPath{}, len(payload), first.url(), next.url()).mustBe(t, payload)
	if rest, want := <-asked, fmt.Sprintf("bytes=%d-%d", half, len(payload)-1); rest != want || first.requests.Load() != 1 || next.requests.Load() != 1 {
		t.Errorf("second location asked for %q, want %q; asked %d and %d times", rest, want, first.requests.Load(), next.requests.Load())
	}
}

// While the first replica sends the beginning again, the next location has not been asked
// yet. So it is not marked as one that does not answer, and no other is asked in its place.
func TestStreamChunkWaitsForTheFirstReplica(t *testing.T) {
	payload, _ := largeChunk()
	half := len(payload) / 2
	const meanwhile, afterwards = "the first request goes on meanwhile", "the first request goes on afterwards"
	for _, tt := range []string{"the first request does not go on", meanwhile, afterwards} {
		t.Run(tt, func(t *testing.T) {
			shortStreamDelays(t, 250*time.Millisecond)
			goOn := make(chan struct{})
			first := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
				sendHeaders(w, payload, false)
				if n == 1 {
					w.Write(payload[:half])
					flush(w)
					select {
					case <-goOn:
						w.Write(payload[half:])
					case <-r.Context().Done():
					}
					return
				}
				for i := range 5 {
					w.Write(payload[i*half/5 : (i+1)*half/5])
					flush(w)
					if i == 3 && tt == meanwhile {
						close(goOn)
					}
					time.Sleep(90 * time.Millisecond)
				}
			})
			next := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
				if tt == afterwards {
					close(goOn)
					<-r.Context().Done()
					return
				}
				time.Sleep(150 * time.Millisecond) // its time to answer has just begun
				answers(payload, false)(n, w, r)
			})
			other := newChunkServer(t, answers(payload, false))
			stream(context.Background(), readPath{isFullChunk: true}, len(payload), first.url(), next.url(), other.url()).mustBe(t, payload)
			want := int32(1)
			if tt == meanwhile {
				want = 0
			}
			if first.requests.Load() != 2 || next.requests.Load() != want || other.requests.Load() != 0 {
				t.Errorf("asked %d, %d and %d times, want 2, %d and 0", first.requests.Load(), next.requests.Load(), other.requests.Load(), want)
			}
			if isUnanswering(hostOf(next.url())) {
				t.Error("the next location is marked as one that does not answer")
			}
		})
	}
}

// Nothing of a location that has other data can be used, so the read only waits for it
// while it sends.
func TestStreamChunkGivesUpALocationThatDiffersAndStalls(t *testing.T) {
	shortStreamDelays(t, 100*time.Millisecond)
	payload, bad := largeChunk()
	first := newChunkServer(t, breaksOff(bad, len(bad)/2))
	var second *chunkServer
	second = newChunkServer(t, stallsAfter(&second, payload, len(payload)-1, false))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	whole := readPath{isFullChunk: true}
	got := stream(ctx, whole, len(payload), first.url(), second.url())
	if got.err == nil || errors.Is(got.err, ErrReplicasDiffer) || !got.retryable || got.took > 2*time.Second {
		t.Fatalf("got %v after %v, worth another pass: %v", got.err, got.took, got.retryable)
	}
	// it is not known which one is damaged
	assertOrder(t, ReachableFirst([]string{first.url(), second.url()}), first.url(), second.url())
	assertOrder(t, ReachableFirst([]string{second.url(), first.url()}), second.url(), first.url())

	slow := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
		sendHeaders(w, payload, false)
		w.Write(payload[:len(payload)-3])
		for i := range 3 {
			flush(w)
			time.Sleep(60 * time.Millisecond)
			w.Write(payload[len(payload)-3+i:][:1])
		}
	})
	if got = stream(ctx, whole, len(payload), first.url(), second.url(), slow.url()); !errors.Is(got.err, ErrReplicasDiffer) {
		t.Fatalf("got %v with a third location", got.err)
	}
	assertOrder(t, ReachableFirst([]string{first.url(), second.url(), slow.url()}), second.url(), slow.url(), first.url())
}

// The first replica is only slow, and the one that is asked meanwhile is damaged. The
// first one sends the chunk to its end after all, so it is the other that is asked last.
func TestStreamChunkFromASlowReplicaBesideADamagedOne(t *testing.T) {
	payload, bad := largeChunk()
	for _, stalls := range []bool{false, true} {
		t.Run(fmt.Sprintf("stalls %v", stalls), func(t *testing.T) {
			shortStreamDelays(t, 200*time.Millisecond)
			damagedWasRead := make(chan struct{})
			slow := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
				sendHeaders(w, payload, false)
				w.Write(payload[:len(payload)/2])
				flush(w)
				<-damagedWasRead
				time.Sleep(50 * time.Millisecond)
				w.Write(payload[len(payload)/2:])
			})
			var damaged *chunkServer
			damaged = newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
				sendHeaders(w, bad, false)
				w.Write(bad[:len(bad)-1])
				flush(w)
				close(damagedWasRead)
				if stalls {
					damaged.wait(r)
				}
				panic(http.ErrAbortHandler)
			})
			stream(context.Background(), readPath{isFullChunk: true}, len(payload), slow.url(), damaged.url()).mustBe(t, payload)
			assertOrder(t, ReachableFirst([]string{damaged.url(), slow.url()}), slow.url(), damaged.url())
		})
	}
}

// The first replica is good and its server is stopped, and the second one is damaged.
// The third one has what the first one sent.
func TestStreamChunkPassesADamagedReplica(t *testing.T) {
	shortStreamDelays(t, 5*time.Second)
	payload, bad := largeChunk()
	stopped := newChunkServer(t, breaksOff(payload, len(payload)/2))
	damaged := newChunkServer(t, breaksOff(bad, len(bad)-1))
	live := newChunkServer(t, answers(payload, false))
	stream(context.Background(), readPath{isFullChunk: true}, len(payload), stopped.url(), damaged.url(), live.url()).mustBe(t, payload)
	assertOrder(t, ReachableFirst([]string{damaged.url(), stopped.url(), live.url()}), stopped.url(), live.url(), damaged.url())
}

// There is no third one, but the server of the first one is back for the next pass.
func TestStreamChunkIsCompletedByTheReplicaThatBeganIt(t *testing.T) {
	shortStreamDelays(t, 5*time.Second)
	payload, bad := largeChunk()
	restarted := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
		if n == 1 {
			breaksOff(payload, len(payload)/2)(n, w, r)
		}
		answers(payload, false)(n, w, r)
	})
	damaged := newChunkServer(t, breaksOff(bad, len(bad)-1))
	var streamed Streamed
	var got bytes.Buffer
	pass := func(urls ...string) (bool, error) {
		_, retryable, err := StreamChunk(context.Background(), urls, func() string { return "" }, nil, false, true, 0, len(payload), &streamed, got.Write)
		return retryable, err
	}
	if retryable, err := pass(restarted.url(), damaged.url()); err == nil || !retryable || errors.Is(err, ErrReplicasDiffer) {
		t.Fatalf("got %d bytes, %v, worth another pass: %v", got.Len(), err, retryable)
	}
	urls := ReachableFirst([]string{damaged.url(), restarted.url()})
	assertOrder(t, urls, restarted.url(), damaged.url())
	if _, err := pass(urls...); err != nil || !bytes.Equal(got.Bytes(), payload) {
		t.Fatalf("got %d bytes, %v", got.Len(), err)
	}
}

// A server that is over its download limit proxies a read to another replica, whose
// data says nothing about what it has sent itself. One that has no replica proxies all.
func TestStreamChunkComparesWithTheReplicaThatSentTheBeginning(t *testing.T) {
	shortStreamDelays(t, 5*time.Second)
	payload, bad := largeChunk()
	damaged := breaksOff(bad, len(bad)/2)
	for name, again := range map[string]func(proxied bool) func(int32, http.ResponseWriter, *http.Request){
		"over its limit": func(proxied bool) func(int32, http.ResponseWriter, *http.Request) {
			if proxied {
				return damaged
			}
			return answers(payload, false)
		},
		"without a replica": func(proxied bool) func(int32, http.ResponseWriter, *http.Request) {
			if proxied {
				return func(_ int32, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) }
			}
			return damaged
		},
	} {
		t.Run(name, func(t *testing.T) {
			first := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
				if n == 1 {
					damaged(n, w, r)
					return
				}
				again(r.URL.Query().Get("proxied") == "true")(n, w, r)
			})
			live := newChunkServer(t, answers(payload, false))
			got := stream(context.Background(), readPath{isFullChunk: true}, len(payload), first.url(), live.url())
			if !errors.Is(got.err, ErrReplicasDiffer) {
				t.Fatalf("got %d of %d bytes, %v", len(got.data), len(payload), got.err)
			}
		})
	}
}

// Reading the beginning again takes time, and the token of that request may not outlive it.
func TestStreamChunkTakesANewTokenAfterTheChecksum(t *testing.T) {
	shortStreamDelays(t, 5*time.Second)
	payload, _ := largeChunk()
	var token atomic.Int32
	first := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
		if n > 1 {
			token.Add(1)
		}
		breaksOff(payload, len(payload)/2)(n, w, r)
	})
	next := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
		if want := security.AuthorizationValue(security.EncodedJwt(fmt.Sprint(token.Load()))); r.Header.Get("Authorization") != want {
			http.Error(w, "expired", http.StatusUnauthorized)
			return
		}
		answers(payload, false)(n, w, r)
	})
	var got bytes.Buffer
	_, _, err := StreamChunk(context.Background(), []string{first.url(), next.url()}, func() string { return fmt.Sprint(token.Load()) }, nil, false, true, 0, len(payload), &Streamed{}, got.Write)
	if err != nil || !bytes.Equal(got.Bytes(), payload) {
		t.Fatalf("got %d of %d bytes, %v", got.Len(), len(payload), err)
	}
}
