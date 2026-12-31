package http

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func openFrom(ctx context.Context, urls ...string) (*http.Response, string, error) {
	return OpenChunk(ctx, urls, func(ctx context.Context, url string) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		resp, err := DoRecordingReachability(req)
		if err == nil && resp.StatusCode >= 400 {
			resp.Body.Close()
			return nil, fmt.Errorf("%s: %s", url, resp.Status)
		}
		return resp, err
	})
}

// A location that does not answer is not waited out, and is asked last from then
// on. The body that another one sends can be read to its end, however late.
func TestOpenChunkPassesALocationThatDoesNotAnswer(t *testing.T) {
	forgetUnreachable(t)
	shortHedgeDelay(t, 100*time.Millisecond)
	payload := testPayload(3 << 20)
	var silent *chunkServer
	silent = newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) { silent.wait(r) })
	rest := make(chan struct{})
	live := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
		sendHeaders(w, payload, false)
		w.Write(payload[:len(payload)/2])
		flush(w)
		select {
		case <-rest:
			w.Write(payload[len(payload)/2:])
		case <-r.Context().Done():
		}
	})

	start := time.Now()
	resp, from, err := openFrom(context.Background(), silent.url(), live.url())
	if err != nil || from != live.url() {
		t.Fatalf("opened %q, %v; want %s", from, err, live.url())
	}
	defer resp.Body.Close()
	if took := time.Since(start); took < chunkReadAnswerDelay || took > chunkReadAnswerDelay+time.Second {
		t.Fatalf("it took %v, want a little over the %v for an answer", took, chunkReadAnswerDelay)
	}
	waitFor(t, "the silent request to be given up", func() bool { return silent.abandoned.Load() == 1 })
	close(rest)
	if body, err := io.ReadAll(resp.Body); err != nil || !bytes.Equal(body, payload) {
		t.Fatalf("read %d bytes, %v; want the %d of the chunk", len(body), err, len(payload))
	}
	assertOrder(t, ReachableFirst([]string{silent.url(), live.url()}), live.url(), silent.url())
}

// The next location is asked at once when one fails, and the error has all of the
// failures.
func TestOpenChunkMovesOnFromLocationsThatFail(t *testing.T) {
	forgetUnreachable(t)
	hedgeDelays(t, time.Hour, time.Hour)
	missing := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) })
	broken := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) { http.Error(w, "disk error", 500) })
	live := newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) { w.Write([]byte("chunk")) })
	const down = "http://127.0.0.1:1/3,abc"

	resp, from, err := openFrom(context.Background(), missing.url(), down, broken.url(), live.url())
	if err != nil || from != live.url() {
		t.Fatalf("opened %q, %v; want %s", from, err, live.url())
	}
	resp.Body.Close()

	_, _, err = openFrom(context.Background(), missing.url(), down, broken.url())
	for _, want := range []string{"404", "refused", "500"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("error %v, want it to mention %s", err, want)
		}
	}
	if _, _, err = openFrom(context.Background()); err == nil {
		t.Fatal("no error without a location")
	}
}

// A location without room for the read is passed over, and offered it once more: at
// once if all others fail, or when one of them does not answer.
func TestOpenChunkOffersAReadAgainToALocationWithoutRoom(t *testing.T) {
	forgetUnreachable(t)
	shortHedgeDelay(t, 50*time.Millisecond)
	const broken, full, alsoFull, silent = "http://broken/3,a", "http://full/3,a", "http://alsoFull/3,a", "http://silent/3,a"
	offered := make(chan string, 10)
	open := func(ctx context.Context, url string) (*http.Response, error) {
		offered <- url
		switch url {
		case broken:
			return nil, errors.New("disk error")
		case silent:
			<-ctx.Done()
			return nil, ctx.Err()
		}
		if len(offered) > 4 {
			return &http.Response{Body: http.NoBody}, nil
		}
		return nil, ErrAskLater
	}

	resp, from, err := OpenChunk(context.Background(), []string{broken, full, alsoFull, silent}, open)
	if err != nil || from != full {
		t.Fatalf("opened %q, %v; want %s", from, err, full)
	}
	resp.Body.Close()

	offered = make(chan string, 10)
	if _, _, err = OpenChunk(context.Background(), []string{full, alsoFull}, open); !errors.Is(err, ErrAskLater) {
		t.Fatalf("got %v, want %v", err, ErrAskLater)
	}
	if len(offered) != 4 {
		t.Fatalf("%d offers to two locations without room, want two each", len(offered))
	}

	offered = make(chan string, 10)
	if _, _, err = OpenChunk(context.Background(), []string{broken, full}, open); !errors.Is(err, ErrAskLater) {
		t.Fatalf("got %v, want %v", err, ErrAskLater)
	}
	if len(offered) != 3 {
		t.Fatalf("%d offers, want two to the last location, which has no room", len(offered))
	}
}

// Two locations can answer at the same moment. One response is returned, and the
// other request ends then. The one returned ends when its body is closed.
func TestOpenChunkKeepsOneOfTwoAnswers(t *testing.T) {
	hedgeDelays(t, 5*time.Millisecond, 5*time.Millisecond)
	for range 40 {
		forgetUnreachable(t)
		chunkReadHedges.tokens.Store(hedgeTokenBurst)
		second := make(chan struct{})
		var servers [2]*chunkServer
		for i := range servers {
			servers[i] = newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
				if i == 1 {
					close(second)
				}
				<-second
				w.WriteHeader(http.StatusOK)
				flush(w)
				servers[i].wait(r)
			})
		}
		// a request can be given up before it gets to its server
		open := func() int32 {
			abandoned := servers[0].abandoned.Load() + servers[1].abandoned.Load()
			return servers[0].requests.Load() + servers[1].requests.Load() - abandoned
		}

		resp, _, err := openFrom(context.Background(), servers[0].url(), servers[1].url())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { resp.Body.Close() }) // or a server waits for it without end
		waitFor(t, "the other request to be given up", func() bool { return open() == 1 })
		resp.Body.Close()
		waitFor(t, "the request to end with its body", func() bool { return open() == 0 })
	}
}

func TestOpenChunkEndsWithItsContext(t *testing.T) {
	forgetUnreachable(t)
	shortHedgeDelay(t, 10*time.Millisecond)
	var silent [2]*chunkServer
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for i := range silent {
		silent[i] = newChunkServer(t, func(n int32, w http.ResponseWriter, r *http.Request) {
			if i == 1 {
				cancel() // both have been asked
			}
			silent[i].wait(r)
		})
	}
	if _, _, err := openFrom(ctx, silent[0].url(), silent[1].url()); !errors.Is(err, context.Canceled) {
		t.Fatalf("error %v, want that of the context", err)
	}
	waitFor(t, "both requests to be given up", func() bool { return silent[0].abandoned.Load()+silent[1].abandoned.Load() == 2 })
}

// A location that failed earlier does not hide that the context has ended.
func TestOpenChunkReportsItsContextAfterAFailure(t *testing.T) {
	forgetUnreachable(t)
	shortHedgeDelay(t, 10*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	failure := errors.New("disk error")
	hedged, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	_, _, err := OpenChunk(ctx, []string{"http://broken/3,abc", "http://silent/3,abc"}, func(_ context.Context, url string) (*http.Response, error) {
		if strings.Contains(url, "broken") {
			<-hedged
			return nil, failure
		}
		close(hedged)
		time.AfterFunc(50*time.Millisecond, cancel)
		<-release
		return nil, errors.New("released")
	})
	if !errors.Is(err, context.Canceled) || !errors.Is(err, failure) {
		t.Fatalf("error %v, want that of the context and of the location", err)
	}
}
