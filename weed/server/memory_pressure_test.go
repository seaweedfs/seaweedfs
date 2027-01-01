package weed_server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/mempressure"
	"github.com/stretchr/testify/require"
)

// underMemoryPressure makes the process-wide monitor refuse until the test
// ends, and returns a function that lifts the pressure earlier.
func underMemoryPressure(t *testing.T) (lift func()) {
	t.Helper()
	used := uint64(95)
	m, err := mempressure.NewMonitor(80, func() (mempressure.Usage, error) {
		return mempressure.Usage{Used: used, Limit: 100}, nil
	})
	require.NoError(t, err)
	m.Sample()
	require.True(t, m.Refusing())
	t.Cleanup(mempressure.Override(m))
	return func() {
		used = 10
		m.Sample()
	}
}

// shortReadWait keeps a refused read from waiting the full
// memoryPressureReadWait in a test.
func shortReadWait(t *testing.T, wait time.Duration) {
	t.Helper()
	old := memoryPressureReadWait
	memoryPressureReadWait = wait
	t.Cleanup(func() { memoryPressureReadWait = old })
}

func TestVolumeServerReadWaitsForMemoryPressureToLift(t *testing.T) {
	vs := &VolumeServer{}
	read := func(ctx context.Context) (*httptest.ResponseRecorder, bool) {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/1,0123456789abcdef", nil).WithContext(ctx)
		return w, vs.refuseForMemoryPressure(w, r, "read")
	}

	t.Run("served when the pressure lifts within the wait", func(t *testing.T) {
		shortReadWait(t, 30*time.Second)
		lift := underMemoryPressure(t)
		time.AfterFunc(150*time.Millisecond, lift)
		start := time.Now()
		w, refused := read(context.Background())
		require.False(t, refused)
		require.Equal(t, http.StatusOK, w.Code, "a read let through must be left unanswered")
		require.Less(t, time.Since(start), 5*time.Second)
	})

	t.Run("refused when the pressure outlasts the wait", func(t *testing.T) {
		shortReadWait(t, 250*time.Millisecond)
		underMemoryPressure(t)
		start := time.Now()
		w, refused := read(context.Background())
		require.True(t, refused)
		require.Equal(t, http.StatusServiceUnavailable, w.Code)
		require.GreaterOrEqual(t, time.Since(start), 250*time.Millisecond)
	})

	t.Run("a cancelled read stops waiting", func(t *testing.T) {
		shortReadWait(t, 30*time.Second)
		underMemoryPressure(t)
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(100*time.Millisecond, cancel)
		start := time.Now()
		_, refused := read(ctx)
		require.True(t, refused)
		require.Less(t, time.Since(start), 5*time.Second)
	})

	t.Run("a write is refused at once", func(t *testing.T) {
		shortReadWait(t, 30*time.Second)
		underMemoryPressure(t)
		start := time.Now()
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, "/1,0123456789abcdef", strings.NewReader("data"))
		require.True(t, vs.refuseUploadForMemoryPressure(w, r))
		require.Less(t, time.Since(start), 5*time.Second)
	})
}

func TestVolumeServerRefusesDataRequestsUnderMemoryPressure(t *testing.T) {
	shortReadWait(t, 10*time.Millisecond)
	vs := &VolumeServer{}
	replicaForward := "/1,0123456789abcdef?type=replicate"
	gatewayFanOut := "/1,0123456789abcdef?type=replicate&" + operation.ReplicateSourceParam + "=" + operation.ReplicateSourceClient
	tests := []struct {
		name        string
		method      string
		target      string
		body        string
		upload      bool
		wantRefused bool
	}{
		{name: "needle read", method: http.MethodGet, target: "/1,0123456789abcdef", wantRefused: true},
		{name: "head reads no data", method: http.MethodHead, target: "/1,0123456789abcdef"},
		{name: "client write", method: http.MethodPost, target: "/1,0123456789abcdef", body: "data", upload: true, wantRefused: true},
		{name: "gateway fan-out write is a client write", method: http.MethodPost, target: gatewayFanOut, body: "data", upload: true, wantRefused: true},
		{name: "primary-to-replica forward is let through", method: http.MethodPost, target: replicaForward, body: "data", upload: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			run := func() (*httptest.ResponseRecorder, *strings.Reader, bool) {
				body := strings.NewReader(tt.body)
				r := httptest.NewRequest(tt.method, tt.target, body)
				w := httptest.NewRecorder()
				if tt.upload {
					return w, body, vs.refuseUploadForMemoryPressure(w, r)
				}
				return w, body, vs.refuseForMemoryPressure(w, r, "read")
			}

			_, _, refused := run()
			require.False(t, refused, "refused without memory pressure")

			lift := underMemoryPressure(t)
			w, body, refused := run()
			require.Equal(t, tt.wantRefused, refused)
			if tt.wantRefused {
				require.Equal(t, http.StatusServiceUnavailable, w.Code)
				require.Equal(t, mempressure.RetryAfterSeconds, w.Header().Get("Retry-After"))
				require.Equal(t, len(tt.body), body.Len(), "the body of a refused request was read")
				if tt.body != "" {
					require.Equal(t, "close", w.Header().Get("Connection"))
				}
			} else {
				require.Equal(t, http.StatusOK, w.Code, "a request let through must be left unanswered")
				require.Empty(t, w.Header().Get("Retry-After"))
			}

			lift()
			_, _, refused = run()
			require.False(t, refused, "still refused after memory fell under the lower mark")
		})
	}
}

// The handlers must consult the pressure before the store and the budgets: a
// VolumeServer with only a guard has no store or budget, so reaching past the
// check panics. A write's JWT is checked first, so a write without a valid one
// gets the 401 even under pressure.
func TestVolumeServerHandlersAnswerUnderMemoryPressureBeforeTouchingTheStore(t *testing.T) {
	underMemoryPressure(t)
	vs := &VolumeServer{guard: security.NewGuard(nil, "", 0, "", 0, "", "")}

	w := httptest.NewRecorder()
	vs.handleGetRequest(w, httptest.NewRequest(http.MethodGet, "/1,0123456789abcdef", nil))
	require.Equal(t, http.StatusServiceUnavailable, w.Code)

	w = httptest.NewRecorder()
	vs.handleUploadRequest(w, httptest.NewRequest(http.MethodPost, "/1,0123456789abcdef", strings.NewReader("data")))
	require.Equal(t, http.StatusServiceUnavailable, w.Code)

	signed := &VolumeServer{guard: security.NewGuard(nil, "write-key", 0, "", 0, "", "")}
	w = httptest.NewRecorder()
	signed.handleUploadRequest(w, httptest.NewRequest(http.MethodPost, "/1,0123456789abcdef", strings.NewReader("data")))
	require.Equal(t, http.StatusUnauthorized, w.Code)
}

// A read's JWT is checked before the read waits out the pressure, with or
// without a download limit: a read without a valid one gets its 401 at once,
// not a 503 after the wait.
func TestVolumeServerAnswersAReadWithoutAValidJwtWith401UnderMemoryPressure(t *testing.T) {
	shortReadWait(t, 30*time.Second)
	underMemoryPressure(t)
	answersAReadWithoutAValidJwtWith401(t)
}

// The early check runs whenever the monitor runs, not only while it refuses:
// a check made only while refusing leaves a gap for refusals that start
// between it and the admission, and a read caught there would wait and get
// a 503. Here the monitor runs but does not refuse.
func TestVolumeServerChecksTheReadJwtWheneverTheMonitorRuns(t *testing.T) {
	shortReadWait(t, 30*time.Second)
	lift := underMemoryPressure(t)
	lift()
	require.True(t, mempressure.Enabled())
	answersAReadWithoutAValidJwtWith401(t)
}

func answersAReadWithoutAValidJwtWith401(t *testing.T) {
	t.Helper()
	for _, downloadLimit := range []int64{0, 64 << 20} {
		vs := &VolumeServer{
			guard:                   security.NewGuard(nil, "", 0, "read-key", 0, "", ""),
			concurrentDownloadLimit: downloadLimit,
		}
		start := time.Now()
		w := httptest.NewRecorder()
		vs.handleGetRequest(w, httptest.NewRequest(http.MethodGet, "/1,0123456789abcdef", nil))
		require.Equal(t, http.StatusUnauthorized, w.Code, "download limit %d", downloadLimit)
		require.Less(t, time.Since(start), 5*time.Second, "download limit %d: the read waited", downloadLimit)
	}
}

// A chunk upload through the filer's proxy (?proxyChunkId) is refused like
// any other upload; a chunk read through it is not. The fid is malformed, so
// a request that reaches the proxy is answered 400 by its fid check.
func TestFilerRefusesProxiedChunkUploadsUnderMemoryPressure(t *testing.T) {
	fs := &FilerServer{
		option:     &FilerOption{},
		filerGuard: security.NewGuard(nil, "", 0, "", 0, "", ""),
	}
	underMemoryPressure(t)
	for _, tt := range []struct {
		method string
		body   string
		want   int
	}{
		{method: http.MethodPost, body: "data", want: http.StatusServiceUnavailable},
		{method: http.MethodPut, body: "data", want: http.StatusServiceUnavailable},
		{method: http.MethodGet, want: http.StatusBadRequest},
	} {
		r := httptest.NewRequest(tt.method, "http://filer:8888/?proxyChunkId=3,not-a-fid", strings.NewReader(tt.body))
		if tt.body == "" {
			r = httptest.NewRequest(tt.method, "http://filer:8888/?proxyChunkId=3,not-a-fid", nil)
		}
		w := httptest.NewRecorder()
		fs.filerHandler(w, r)
		require.Equal(t, tt.want, w.Code, tt.method)
		if tt.want == http.StatusServiceUnavailable {
			require.Equal(t, mempressure.RetryAfterSeconds, w.Header().Get("Retry-After"), tt.method)
		}
	}
}

// A tagging PUT is metadata even when a client sends a body with it; a POST
// with the same query is an upload.
func TestFilerDoesNotRefuseTaggingUnderMemoryPressure(t *testing.T) {
	store := newRenameTestStore()
	fs := &FilerServer{
		filer:                 newRenameTestFiler(t, store),
		option:                &FilerOption{},
		filerGuard:            security.NewGuard(nil, "", 0, "", 0, "", ""),
		entryLockTable:        util.NewLockTable[util.FullPath](),
		inFlightDataLimitCond: sync.NewCond(new(sync.Mutex)),
	}
	underMemoryPressure(t)
	for _, tt := range []struct {
		method, target string
		want           int
	}{
		{http.MethodPut, "/buckets/b/missing?tagging", http.StatusNotFound}, // reached the handler
		{http.MethodPut, "/buckets/b/missing", http.StatusServiceUnavailable},
		{http.MethodPost, "/buckets/b/missing?tagging", http.StatusServiceUnavailable},
	} {
		w := httptest.NewRecorder()
		fs.filerHandler(w, httptest.NewRequest(tt.method, "http://filer:8888"+tt.target, strings.NewReader("body")))
		require.Equal(t, tt.want, w.Code, tt.method+" "+tt.target)
	}
}

func TestFilerRefusesOnlyUploadsWithABodyUnderMemoryPressure(t *testing.T) {
	fs := &FilerServer{}
	tests := []struct {
		name        string
		method      string
		target      string
		body        string
		wantRefused bool
	}{
		{name: "upload", method: http.MethodPost, target: "/buckets/b/file", body: "data", wantRefused: true},
		{name: "put upload", method: http.MethodPut, target: "/buckets/b/file", body: "data", wantRefused: true},
		{name: "rename has no body", method: http.MethodPost, target: "/buckets/b/new?mv.from=/buckets/b/old"},
		{name: "directory creation has no body", method: http.MethodPost, target: "/buckets/b/dir/"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			newRequest := func() *http.Request {
				if tt.body == "" {
					return httptest.NewRequest(tt.method, tt.target, nil)
				}
				return httptest.NewRequest(tt.method, tt.target, strings.NewReader(tt.body))
			}
			require.False(t, fs.refuseUploadForMemoryPressure(httptest.NewRecorder(), newRequest()), "refused without memory pressure")

			underMemoryPressure(t)
			w := httptest.NewRecorder()
			require.Equal(t, tt.wantRefused, fs.refuseUploadForMemoryPressure(w, newRequest()))
			if tt.wantRefused {
				require.Equal(t, http.StatusServiceUnavailable, w.Code)
				require.Equal(t, mempressure.RetryAfterSeconds, w.Header().Get("Retry-After"))
			}
		})
	}
}

func TestCompactionWaitsOutMemoryPressure(t *testing.T) {
	oldPause, oldPoll := compactionMemoryPressurePause, compactionMemoryPressurePoll
	t.Cleanup(func() { compactionMemoryPressurePause, compactionMemoryPressurePoll = oldPause, oldPoll })
	compactionMemoryPressurePoll = 5 * time.Millisecond
	// a busy machine does not stretch the waits on the bubble's clock
	run := func(name string, test func(t *testing.T)) {
		t.Run(name, func(t *testing.T) { synctest.Test(t, test) })
	}

	run("no pressure does not wait", func(t *testing.T) {
		start := time.Now()
		require.True(t, (&compactionPause{}).waitOutMemoryPressure(context.Background()))
		require.Less(t, time.Since(start), 50*time.Millisecond)
	})

	run("waits until memory falls", func(t *testing.T) {
		compactionMemoryPressurePause = time.Minute
		lift := underMemoryPressure(t)
		done := make(chan bool, 1)
		go func() { done <- (&compactionPause{}).waitOutMemoryPressure(context.Background()) }()
		select {
		case <-done:
			t.Fatal("compaction went on under memory pressure")
		case <-time.After(60 * time.Millisecond):
		}
		lift()
		select {
		case ok := <-done:
			require.True(t, ok)
		case <-time.After(2 * time.Second):
			t.Fatal("compaction did not resume after memory fell")
		}
	})

	run("goes on after the pause bound", func(t *testing.T) {
		compactionMemoryPressurePause = 40 * time.Millisecond
		underMemoryPressure(t)
		start := time.Now()
		require.True(t, (&compactionPause{}).waitOutMemoryPressure(context.Background()))
		require.GreaterOrEqual(t, time.Since(start), 40*time.Millisecond)
	})

	// The bound is one compaction's: every needle reaches the check, and a
	// bound per needle would let a server that stays busy starve the vacuum.
	run("the bound is spent once per compaction", func(t *testing.T) {
		compactionMemoryPressurePause = 40 * time.Millisecond
		underMemoryPressure(t)
		var pause compactionPause
		start := time.Now()
		require.True(t, pause.waitOutMemoryPressure(context.Background()))
		require.GreaterOrEqual(t, time.Since(start), 40*time.Millisecond)
		start = time.Now()
		for i := 0; i < 10; i++ {
			require.True(t, pause.waitOutMemoryPressure(context.Background()))
		}
		require.Less(t, time.Since(start), 20*time.Millisecond, "a later needle paused again")
	})

	run("stops when the caller goes away", func(t *testing.T) {
		compactionMemoryPressurePause = time.Minute
		underMemoryPressure(t)
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(30*time.Millisecond, cancel)
		require.False(t, (&compactionPause{}).waitOutMemoryPressure(ctx))
	})

	// A caller with a deadline shorter than twice the allowance (the master
	// and the vacuum worker give a small volume three minutes) gets half its
	// time left as the allowance, so the compaction goes on and can finish
	// before the caller gives up on it.
	run("the allowance is at most half the caller's time left", func(t *testing.T) {
		compactionMemoryPressurePause = time.Minute
		underMemoryPressure(t)
		ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
		defer cancel()
		start := time.Now()
		require.True(t, (&compactionPause{}).waitOutMemoryPressure(ctx), "the pause outlasted the caller")
		waited := time.Since(start)
		require.GreaterOrEqual(t, waited, 150*time.Millisecond)
		require.Less(t, waited, 300*time.Millisecond)
		require.NoError(t, ctx.Err(), "no time was left for the compaction")
	})

	// The bound holds at every pause, not only the first: a compaction that
	// paused briefly and then copied for most of the caller's time still
	// leaves half of what is left to the copy at its second pause.
	run("every pause leaves half the caller's time left", func(t *testing.T) {
		compactionMemoryPressurePause = time.Minute
		ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
		defer cancel()
		var pause compactionPause
		lift := underMemoryPressure(t)
		time.AfterFunc(50*time.Millisecond, lift)
		require.True(t, pause.waitOutMemoryPressure(ctx))

		time.Sleep(300 * time.Millisecond) // copying, under no pressure
		underMemoryPressure(t)
		deadline, _ := ctx.Deadline()
		left := time.Until(deadline)
		start := time.Now()
		require.True(t, pause.waitOutMemoryPressure(ctx), "the second pause outlasted the caller")
		waited := time.Since(start)
		require.GreaterOrEqual(t, waited, left/2-20*time.Millisecond)
		require.Less(t, waited, left/2+60*time.Millisecond)
		require.NoError(t, ctx.Err(), "no time was left for the compaction")

		// That pause reached its bound under pressure that did not lift: the
		// copy gets the rest of the time, not half of it again.
		start = time.Now()
		require.True(t, pause.waitOutMemoryPressure(ctx))
		require.Less(t, time.Since(start), 20*time.Millisecond, "a pause after one that reached its bound")
	})

	// Only time spent paused counts: a compaction that copied for longer than
	// the allowance between two pauses can still pause the second time.
	run("time spent copying is not charged", func(t *testing.T) {
		compactionMemoryPressurePause = 200 * time.Millisecond
		var pause compactionPause
		lift := underMemoryPressure(t)
		time.AfterFunc(50*time.Millisecond, lift)
		require.True(t, pause.waitOutMemoryPressure(context.Background()))

		time.Sleep(250 * time.Millisecond) // copying, under no pressure
		underMemoryPressure(t)
		start := time.Now()
		require.True(t, pause.waitOutMemoryPressure(context.Background()))
		waited := time.Since(start)
		require.GreaterOrEqual(t, waited, 100*time.Millisecond, "the copying time was charged to the allowance")
		require.Less(t, waited, 190*time.Millisecond, "the first pause was not charged")
	})
}
