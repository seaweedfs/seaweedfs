package http

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// setRetryBudget sets the retry knobs for one test.
func setRetryBudget(t *testing.T, waitTime, totalTime time.Duration) {
	t.Helper()
	oldWait, oldTotal := util.RetryWaitTime, util.RetryTotalTime
	util.RetryWaitTime, util.RetryTotalTime = waitTime, totalTime
	t.Cleanup(func() { util.RetryWaitTime, util.RetryTotalTime = oldWait, oldTotal })
}

// refusingServer answers status, with Retry-After unless it is empty, for the
// first refusals requests, then serves "abc". It counts every request.
func refusingServer(t *testing.T, status int, retryAfter string, refusals int32) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	return refusingServerOf(t, status, retryAfter, refusals, []byte("abc"))
}

// refusingServerOf is refusingServer serving body once it stops refusing.
func refusingServerOf(t *testing.T, status int, retryAfter string, refusals int32, body []byte) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) <= refusals {
			if retryAfter != "" {
				w.Header().Set("Retry-After", retryAfter)
			}
			w.WriteHeader(status)
			return
		}
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)
	return server, &calls
}

func forEachReadPath(t *testing.T, test func(t *testing.T, isFullChunk bool)) {
	for _, isFullChunk := range []bool{true, false} {
		name := "streamed"
		if isFullChunk {
			name = "direct"
		}
		t.Run(name, func(t *testing.T) { test(t, isFullChunk) })
	}
}

// Without a retry budget a 429 read fails at once, so that a gateway answers
// its own client SlowDown; under a budget (a mount) it is waited out.
func TestRetriedFetchChunkDataTooManyRequests(t *testing.T) {
	InitGlobalHttpClient()
	forEachReadPath(t, func(t *testing.T, isFullChunk bool) {
		t.Run("no budget fails fast", func(t *testing.T) {
			setRetryBudget(t, 6*time.Second, 0)
			server, calls := refusingServer(t, http.StatusTooManyRequests, "1", 3)
			buffer := make([]byte, 3)
			start := time.Now()
			_, err := RetriedFetchChunkData(context.Background(), buffer, []string{server.URL + "/3,abc"}, nil, false, isFullChunk, 0, "3,abc", nil)
			if !errors.Is(err, ErrTooManyRequests) || calls.Load() != 1 {
				t.Fatalf("err %v after %d requests, want ErrTooManyRequests after 1", err, calls.Load())
			}
			if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
				t.Fatalf("took %v to fail, want at once", elapsed)
			}
		})
		t.Run("budget retries", func(t *testing.T) {
			setRetryBudget(t, 20*time.Millisecond, 5*time.Second)
			server, calls := refusingServer(t, http.StatusTooManyRequests, "", 3)
			buffer := make([]byte, 3)
			n, err := RetriedFetchChunkData(context.Background(), buffer, []string{server.URL + "/3,abc"}, nil, false, isFullChunk, 0, "3,abc", nil)
			if err != nil || n != 3 || string(buffer) != "abc" || calls.Load() != 4 {
				t.Fatalf("read %d bytes %q, err %v after %d requests, want abc after 4", n, buffer[:n], err, calls.Load())
			}
		})
	})
}

// A read refused with 503 for longer than the old attempt count is served
// once the server recovers within the budget.
func TestRetriedFetchChunkDataBudgetOutlastsAttemptCount(t *testing.T) {
	InitGlobalHttpClient()
	forEachReadPath(t, func(t *testing.T, isFullChunk bool) {
		setRetryBudget(t, 20*time.Millisecond, 5*time.Second)
		server, calls := refusingServer(t, http.StatusServiceUnavailable, "", 8)
		buffer := make([]byte, 3)
		n, err := RetriedFetchChunkData(context.Background(), buffer, []string{server.URL + "/3,abc"}, nil, false, isFullChunk, 0, "3,abc", nil)
		if err != nil || n != 3 || string(buffer) != "abc" || calls.Load() != 9 {
			t.Fatalf("read %d bytes, err %v after %d requests, want abc after 9", n, err, calls.Load())
		}
	})
}

// A read refused past the budget returns the refusal once the budget is spent,
// not sooner and not much later.
func TestRetriedFetchChunkDataBudgetSpent(t *testing.T) {
	InitGlobalHttpClient()
	forEachReadPath(t, func(t *testing.T, isFullChunk bool) {
		const waitTime, budget = 20 * time.Millisecond, 300 * time.Millisecond
		setRetryBudget(t, waitTime, budget)
		server, calls := refusingServer(t, http.StatusServiceUnavailable, "", 1<<30)
		buffer := make([]byte, 3)
		start := time.Now()
		_, err := RetriedFetchChunkData(context.Background(), buffer, []string{server.URL + "/3,abc"}, nil, false, isFullChunk, 0, "3,abc", nil)
		elapsed := time.Since(start)
		if !errors.Is(err, ErrServiceUnavailable) {
			t.Fatalf("err %v, want ErrServiceUnavailable", err)
		}
		if elapsed < budget-waitTime || elapsed > budget+time.Second {
			t.Fatalf("gave up after %v and %d requests, want about %v", elapsed, calls.Load(), budget)
		}
	})
}

// A budget too short for the first pass to start in still makes that pass: a
// read of no bytes without an error would pass for the chunk's content.
func TestRetriedFetchChunkDataAlwaysMakesOnePass(t *testing.T) {
	InitGlobalHttpClient()
	for _, c := range []struct {
		name                string
		waitTime, totalTime time.Duration
	}{
		{"budget", 6 * time.Second, time.Nanosecond},
		{"attempt count", time.Second, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			forEachReadPath(t, func(t *testing.T, isFullChunk bool) {
				setRetryBudget(t, c.waitTime, c.totalTime)
				server, calls := refusingServer(t, http.StatusServiceUnavailable, "", 1)
				read := func() (int, error) {
					return RetriedFetchChunkData(context.Background(), make([]byte, 3), []string{server.URL + "/3,abc"}, nil, false, isFullChunk, 0, "3,abc", nil)
				}
				if n, err := read(); !errors.Is(err, ErrServiceUnavailable) || calls.Load() != 1 {
					t.Fatalf("refused read: %d bytes, err %v after %d requests, want ErrServiceUnavailable after 1", n, err, calls.Load())
				}
				if n, err := read(); err != nil || n != 3 {
					t.Fatalf("served read: %d bytes, err %v, want 3", n, err)
				}
			})
		})
	}
}

// A 429 or 503 read refusal carries the server's Retry-After for the retry
// loop and still matches its sentinel.
func TestReadRefusalCarriesRetryAfter(t *testing.T) {
	InitGlobalHttpClient()
	setRetryBudget(t, 6*time.Second, 0)
	for _, c := range []struct {
		status   int
		sentinel error
	}{
		{http.StatusTooManyRequests, ErrTooManyRequests},
		{http.StatusServiceUnavailable, ErrServiceUnavailable},
	} {
		forEachReadPath(t, func(t *testing.T, isFullChunk bool) {
			server, _ := refusingServer(t, c.status, "7", 1)
			// one location, refused: the first pass's error is what the loop sees
			var err error
			if isFullChunk {
				_, _, err = readUrlDirectToBuffer(context.Background(), server.URL+"/3,abc", "", make([]byte, 3), nil)
			} else {
				_, err = ReadUrlAsStream(context.Background(), server.URL+"/3,abc", "", nil, false, false, 0, 3, func([]byte) {})
			}
			var hinted util.RetryAfterError
			if !errors.Is(err, c.sentinel) || !errors.As(err, &hinted) || hinted.RetryAfter() != 7*time.Second {
				t.Fatalf("status %d: err %v, want %v carrying Retry-After 7s", c.status, err, c.sentinel)
			}
		})
		t.Run("encrypted", func(t *testing.T) {
			server, _ := refusingServer(t, c.status, "7", 1)
			_, err := readEncryptedUrl(context.Background(), server.URL+"/3,abc", "", util.GenCipherKey(), false, true, 0, 0, func([]byte) {}, nil)
			var hinted util.RetryAfterError
			if !errors.Is(err, c.sentinel) || !errors.As(err, &hinted) || hinted.RetryAfter() != 7*time.Second {
				t.Fatalf("status %d: err %v, want %v carrying Retry-After 7s", c.status, err, c.sentinel)
			}
		})
	}
}

// A chunk no location has is not an overload: a retry budget does not stretch
// its retries past the attempt count the same -readRetryTime gives.
func TestRetriedFetchChunkDataNotFoundKeepsTheAttemptCount(t *testing.T) {
	InitGlobalHttpClient()
	forEachReadPath(t, func(t *testing.T, isFullChunk bool) {
		// Waits of 1s then 1.5s: at a 1.6s cap the attempt count is two.
		setRetryBudget(t, 1600*time.Millisecond, time.Minute)
		server, calls := refusingServer(t, http.StatusNotFound, "", 1<<30)
		buffer := make([]byte, 3)
		start := time.Now()
		_, err := RetriedFetchChunkData(context.Background(), buffer, []string{server.URL + "/3,abc"}, nil, false, isFullChunk, 0, "3,abc", nil)
		if !errors.Is(err, ErrNotFound) || calls.Load() != 2 {
			t.Fatalf("err %v after %d requests, want ErrNotFound after 2", err, calls.Load())
		}
		if elapsed := time.Since(start); elapsed > 5*time.Second {
			t.Fatalf("took %v, want the attempt count, not the budget", elapsed)
		}
	})
}

// Without a budget a chunk no location has gets the attempts and the waits
// the attempt count always gave, the wait after the last attempt included:
// a context deadline that ends in that wait still ends the read.
func TestRetriedFetchChunkDataNotFoundWithoutBudgetKeepsTheWaits(t *testing.T) {
	InitGlobalHttpClient()
	forEachReadPath(t, func(t *testing.T, isFullChunk bool) {
		// One attempt, then a 1s wait: the next wait, 1.5s, reaches the 1.1s cap.
		setRetryBudget(t, 1100*time.Millisecond, 0)
		t.Run("waits", func(t *testing.T) {
			server, calls := refusingServer(t, http.StatusNotFound, "", 1<<30)
			start := time.Now()
			_, err := RetriedFetchChunkData(context.Background(), make([]byte, 3), []string{server.URL + "/3,abc"}, nil, false, isFullChunk, 0, "3,abc", nil)
			if elapsed := time.Since(start); !errors.Is(err, ErrNotFound) || calls.Load() != 1 || elapsed < time.Second {
				t.Fatalf("err %v after %d requests and %v, want ErrNotFound after 1 and the 1s wait", err, calls.Load(), elapsed)
			}
		})
		t.Run("deadline in the wait", func(t *testing.T) {
			server, calls := refusingServer(t, http.StatusNotFound, "", 1<<30)
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			_, err := RetriedFetchChunkData(ctx, make([]byte, 3), []string{server.URL + "/3,abc"}, nil, false, isFullChunk, 0, "3,abc", nil)
			if !errors.Is(err, context.DeadlineExceeded) || calls.Load() != 1 {
				t.Fatalf("err %v after %d requests, want context.DeadlineExceeded after 1", err, calls.Load())
			}
		})
	})
}

// Under a budget a refusal's Retry-After is the least the read waits, even
// past -readRetryTime.
func TestRetriedFetchChunkDataWaitsOutRetryAfter(t *testing.T) {
	InitGlobalHttpClient()
	forEachReadPath(t, func(t *testing.T, isFullChunk bool) {
		setRetryBudget(t, 20*time.Millisecond, 5*time.Second)
		server, calls := refusingServer(t, http.StatusServiceUnavailable, "1", 1)
		buffer := make([]byte, 3)
		start := time.Now()
		n, err := RetriedFetchChunkData(context.Background(), buffer, []string{server.URL + "/3,abc"}, nil, false, isFullChunk, 0, "3,abc", nil)
		elapsed := time.Since(start)
		if err != nil || n != 3 || string(buffer) != "abc" || calls.Load() != 2 {
			t.Fatalf("read %d bytes, err %v after %d requests, want abc after 2", n, err, calls.Load())
		}
		if elapsed < time.Second {
			t.Fatalf("retried after %v, want the 1s Retry-After", elapsed)
		}
	})
}

// A Retry-After longer than the budget has left ends the read at once with
// the refusal: the attempt it allows would start past the budget.
func TestRetriedFetchChunkDataGivesUpOnRetryAfterPastBudget(t *testing.T) {
	InitGlobalHttpClient()
	forEachReadPath(t, func(t *testing.T, isFullChunk bool) {
		setRetryBudget(t, 20*time.Millisecond, 300*time.Millisecond)
		server, calls := refusingServer(t, http.StatusServiceUnavailable, "1", 1<<30)
		start := time.Now()
		_, err := RetriedFetchChunkData(context.Background(), make([]byte, 3), []string{server.URL + "/3,abc"}, nil, false, isFullChunk, 0, "3,abc", nil)
		elapsed := time.Since(start)
		if !errors.Is(err, ErrServiceUnavailable) || calls.Load() != 1 || elapsed >= 300*time.Millisecond {
			t.Fatalf("err %v after %d requests and %v, want ErrServiceUnavailable after 1, at once", err, calls.Load(), elapsed)
		}
	})
}

// Fresh locations are tried at once while the budget lasts, but not once a
// slow lookup has spent it.
func TestRetriedFetchChunkDataNoFreshPassPastBudget(t *testing.T) {
	InitGlobalHttpClient()
	forEachReadPath(t, func(t *testing.T, isFullChunk bool) {
		const budget = 300 * time.Millisecond
		setRetryBudget(t, 20*time.Millisecond, budget)
		stale, _ := refusingServer(t, http.StatusServiceUnavailable, "", 1<<30)
		fresh, freshCalls := refusingServer(t, http.StatusServiceUnavailable, "", 0)
		refresh := func() []string {
			time.Sleep(budget + 100*time.Millisecond)
			return []string{fresh.URL + "/3,abc"}
		}
		_, err := RetriedFetchChunkData(context.Background(), make([]byte, 3), []string{stale.URL + "/3,abc"}, nil, false, isFullChunk, 0, "3,abc", refresh)
		if !errors.Is(err, ErrServiceUnavailable) || freshCalls.Load() != 0 {
			t.Fatalf("err %v after %d requests to the fresh location, want ErrServiceUnavailable and none", err, freshCalls.Load())
		}
	})
}

// An encrypted chunk read refused with 429 fails at once without a budget,
// as a plain read does, and under one waits out the Retry-After.
func TestRetriedFetchChunkDataEncryptedTooManyRequests(t *testing.T) {
	InitGlobalHttpClient()
	key := util.GenCipherKey()
	sealed, err := util.Encrypt([]byte("abc"), key)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("no budget fails fast", func(t *testing.T) {
		setRetryBudget(t, 6*time.Second, 0)
		server, calls := refusingServerOf(t, http.StatusTooManyRequests, "1", 1, sealed)
		_, err := RetriedFetchChunkData(context.Background(), make([]byte, 3), []string{server.URL + "/3,abc"}, key, false, true, 0, "3,abc", nil)
		if !errors.Is(err, ErrTooManyRequests) || calls.Load() != 1 {
			t.Fatalf("err %v after %d requests, want ErrTooManyRequests after 1", err, calls.Load())
		}
	})
	t.Run("budget waits it out", func(t *testing.T) {
		setRetryBudget(t, 20*time.Millisecond, 5*time.Second)
		server, calls := refusingServerOf(t, http.StatusTooManyRequests, "1", 1, sealed)
		buffer := make([]byte, 3)
		start := time.Now()
		n, err := RetriedFetchChunkData(context.Background(), buffer, []string{server.URL + "/3,abc"}, key, false, true, 0, "3,abc", nil)
		elapsed := time.Since(start)
		if err != nil || n != 3 || string(buffer) != "abc" || calls.Load() != 2 {
			t.Fatalf("read %d bytes %q, err %v after %d requests, want abc after 2", n, buffer[:n], err, calls.Load())
		}
		if elapsed < time.Second {
			t.Fatalf("retried after %v, want the 1s Retry-After", elapsed)
		}
	})
}
