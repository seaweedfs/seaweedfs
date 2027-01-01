package s3api

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type TestLimitCase struct {
	actionName string

	limitType        string
	bucketLimitValue int64
	globalLimitValue int64

	routineCount int
	successCount int64
}

var (
	bucket         = "/test"
	action         = s3_constants.ACTION_WRITE
	fileSize int64 = 200

	TestLimitCases = []*TestLimitCase{

		//bucket-LimitTypeCount
		{action, s3_constants.LimitTypeCount, 5, 6, 60, 5},
		{action, s3_constants.LimitTypeCount, 0, 6, 6, 0},

		//global-LimitTypeCount
		{action, s3_constants.LimitTypeCount, 6, 5, 6, 5},
		{action, s3_constants.LimitTypeCount, 6, 0, 6, 0},

		//bucket-LimitTypeBytes
		{action, s3_constants.LimitTypeBytes, 1000, 1020, 6, 5},
		{action, s3_constants.LimitTypeBytes, 0, 1020, 6, 0},

		//global-LimitTypeBytes
		{action, s3_constants.LimitTypeBytes, 1020, 1000, 6, 5},
		{action, s3_constants.LimitTypeBytes, 1020, 0, 6, 0},
	}
)

func TestLimit(t *testing.T) {
	for _, tc := range TestLimitCases {
		circuitBreakerConfig := &s3_pb.S3CircuitBreakerConfig{
			Global: &s3_pb.S3CircuitBreakerOptions{
				Enabled: true,
				Actions: map[string]int64{
					s3_constants.Concat(tc.actionName, tc.limitType): tc.globalLimitValue,
					s3_constants.Concat(tc.actionName, tc.limitType): tc.globalLimitValue,
				},
			},
			Buckets: map[string]*s3_pb.S3CircuitBreakerOptions{
				bucket: {
					Enabled: true,
					Actions: map[string]int64{
						s3_constants.Concat(tc.actionName, tc.limitType): tc.bucketLimitValue,
					},
				},
			},
		}
		circuitBreaker := &CircuitBreaker{
			counters:    make(map[string]*int64),
			limitations: make(map[string]int64),
		}
		err := circuitBreaker.loadCircuitBreakerConfig(circuitBreakerConfig)
		if err != nil {
			t.Fatal(err)
		}

		successCount := doLimit(circuitBreaker, tc.routineCount, &http.Request{ContentLength: fileSize}, tc.actionName)
		if successCount != tc.successCount {
			t.Errorf("successCount not equal, expect=%d, actual=%d, case: %v", tc.successCount, successCount, tc)
		}
	}
}

func doLimit(circuitBreaker *CircuitBreaker, routineCount int, r *http.Request, action string) int64 {
	var successCounter int64
	resultCh := make(chan []func(), routineCount)
	var wg sync.WaitGroup
	for i := 0; i < routineCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rollbackFn, errCode := circuitBreaker.limit(r, bucket, action)
			if errCode == s3err.ErrNone {
				atomic.AddInt64(&successCounter, 1)
			}
			resultCh <- rollbackFn
		}()
	}
	wg.Wait()
	close(resultCh)
	for fns := range resultCh {
		for _, fn := range fns {
			fn()
		}
	}
	return successCounter
}

// limitBucket charges a bucket the route did not name, and keeps the
// breaker's rule that bucket limits apply only while it is enabled globally.
func TestLimitBucket(t *testing.T) {
	const tableBucket = "rows-bucket"
	const charge int64 = 50 << 20
	newCB := func(globalEnabled bool, bucketActions map[string]int64) *CircuitBreaker {
		cb := &CircuitBreaker{counters: make(map[string]*int64), limitations: make(map[string]int64)}
		cfg := &s3_pb.S3CircuitBreakerConfig{
			Buckets: map[string]*s3_pb.S3CircuitBreakerOptions{tableBucket: {Enabled: true, Actions: bucketActions}},
		}
		if globalEnabled {
			cfg.Global = &s3_pb.S3CircuitBreakerOptions{Enabled: true, Actions: map[string]int64{
				s3_constants.Concat(action, s3_constants.LimitTypeCount): 1000,
			}}
		}
		if err := cb.loadCircuitBreakerConfig(cfg); err != nil {
			t.Fatal(err)
		}
		return cb
	}

	t.Run("bucket limits need the global breaker", func(t *testing.T) {
		cb := newCB(false, map[string]int64{s3_constants.Concat(action, s3_constants.LimitTypeCount): 0})
		release, errCode := cb.limitBucket(tableBucket, action, charge)
		defer release()
		if errCode != s3err.ErrNone {
			t.Fatalf("errCode = %v, want none while the breaker is disabled", errCode)
		}
	})

	t.Run("bytes limit", func(t *testing.T) {
		cb := newCB(true, map[string]int64{s3_constants.Concat(action, s3_constants.LimitTypeBytes): charge + 10})
		release, errCode := cb.limitBucket(tableBucket, action, charge)
		if errCode != s3err.ErrNone {
			t.Fatalf("first request: errCode = %v", errCode)
		}
		rejected, errCode := cb.limitBucket(tableBucket, action, charge)
		rejected()
		if errCode != s3err.ErrRequestBytesExceed {
			t.Fatalf("second request: errCode = %v, want ErrRequestBytesExceed", errCode)
		}
		small, errCode := cb.limitBucket(tableBucket, action, 10)
		if errCode != s3err.ErrNone {
			t.Fatalf("a 10-byte request: errCode = %v", errCode)
		}
		small()
		release()
		again, errCode := cb.limitBucket(tableBucket, action, charge)
		if errCode != s3err.ErrNone {
			t.Fatalf("after release: errCode = %v", errCode)
		}
		again()
	})

	t.Run("count limit", func(t *testing.T) {
		cb := newCB(true, map[string]int64{s3_constants.Concat(action, s3_constants.LimitTypeCount): 1})
		release, errCode := cb.limitBucket(tableBucket, action, charge)
		if errCode != s3err.ErrNone {
			t.Fatalf("first request: errCode = %v", errCode)
		}
		defer release()
		rejected, errCode := cb.limitBucket(tableBucket, action, charge)
		rejected()
		if errCode != s3err.ErrTooManyRequest {
			t.Fatalf("second request: errCode = %v, want ErrTooManyRequest", errCode)
		}
		other, errCode := cb.limitBucket("other-bucket", action, charge)
		other()
		if errCode != s3err.ErrNone {
			t.Fatalf("another bucket: errCode = %v, want none", errCode)
		}
	})
}

// TestLimitInterceptor verifies the optional request interceptor: it is a no-op
// when nil, runs ahead of the (disabled) breaker logic, and can either reject a
// request or pass it through to the wrapped handler.
func TestLimitInterceptor(t *testing.T) {
	readAction := s3_constants.ACTION_READ
	newCB := func() *CircuitBreaker {
		// Enabled defaults to false and s3a is nil, so without an interceptor
		// Limit's handler falls straight through to the wrapped handler.
		return &CircuitBreaker{counters: make(map[string]*int64), limitations: make(map[string]int64)}
	}

	// 1. nil interceptor must not change behavior: the handler still runs.
	t.Run("nil interceptor is a no-op", func(t *testing.T) {
		cb := newCB()
		called := false
		h, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) { called = true }, readAction)
		h(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/bucket/object", nil))
		if !called {
			t.Fatal("handler should run when no interceptor is set")
		}
	})

	// 2. a rejecting interceptor runs first and prevents the handler, even
	//    though the breaker itself is disabled.
	t.Run("interceptor can reject", func(t *testing.T) {
		cb := newCB()
		var order []string
		cb.Interceptor = func(next http.HandlerFunc, action string) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				order = append(order, "interceptor")
				s3err.WriteErrorResponse(w, r, s3err.ErrTooManyRequest) // reject; do not call next
			}
		}
		handlerRan := false
		h, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) {
			handlerRan = true
			order = append(order, "handler")
		}, readAction)
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequest(http.MethodGet, "/bucket/object", nil))
		if handlerRan {
			t.Fatal("a rejecting interceptor must prevent the handler from running")
		}
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 from ErrTooManyRequest, got %d", rec.Code)
		}
		if len(order) != 1 || order[0] != "interceptor" {
			t.Fatalf("interceptor should run alone, got %v", order)
		}
	})

	// 3. a pass-through interceptor runs before the handler and sees the action.
	t.Run("interceptor can pass through", func(t *testing.T) {
		cb := newCB()
		var order []string
		var seenAction string
		cb.Interceptor = func(next http.HandlerFunc, action string) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				seenAction = action
				order = append(order, "interceptor")
				next(w, r)
			}
		}
		h, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) {
			order = append(order, "handler")
		}, readAction)
		h(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/bucket/object", nil))
		if seenAction != readAction {
			t.Fatalf("interceptor should receive the route action, got %q", seenAction)
		}
		if len(order) != 2 || order[0] != "interceptor" || order[1] != "handler" {
			t.Fatalf("interceptor must run before the handler, got %v", order)
		}
	})

	// 4. installed AFTER Limit() returns: still takes effect, because the
	//    interceptor is consulted per request rather than captured at
	//    registration time (the handlers are built during router registration,
	//    before dependencies that need the running server exist).
	t.Run("interceptor installed after registration takes effect", func(t *testing.T) {
		cb := newCB()
		h, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) {}, readAction) // built while nil
		ran := false
		cb.Interceptor = func(next http.HandlerFunc, action string) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				ran = true
				next(w, r)
			}
		}
		h(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/bucket/object", nil))
		if !ran {
			t.Fatal("interceptor set after Limit() must still run (request-time evaluation)")
		}
	})
}

func newUploadLimitedCircuitBreaker(option *S3ApiServerOption) *CircuitBreaker {
	return &CircuitBreaker{
		counters:    make(map[string]*int64),
		limitations: make(map[string]int64),
		s3a:         &S3ApiServer{option: option, inFlightDataLimitCond: sync.NewCond(new(sync.Mutex))},
	}
}

func putRequest(ctx context.Context, size int) *http.Request {
	return httptest.NewRequest(http.MethodPut, "/bucket/object", strings.NewReader(strings.Repeat("x", size))).WithContext(ctx)
}

type readRecorder struct {
	r    io.Reader
	read bool
}

func (b *readRecorder) Read(p []byte) (int, error) {
	b.read = true
	return b.r.Read(p)
}

func (b *readRecorder) Close() error { return nil }

func holdUploadSlot(t *testing.T, cb *CircuitBreaker, size int) (release func()) {
	entered, done := make(chan struct{}), make(chan struct{})
	finished := make(chan struct{})
	h, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-done
	}, s3_constants.ACTION_WRITE)
	go func() {
		defer close(finished)
		h(httptest.NewRecorder(), putRequest(context.Background(), size))
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first upload was not admitted")
	}
	return func() {
		close(done)
		<-finished
	}
}

func TestLimitUploadSlotWait(t *testing.T) {
	t.Run("wait for a slot times out with SlowDown", func(t *testing.T) {
		cb := newUploadLimitedCircuitBreaker(&S3ApiServerOption{ConcurrentFileUploadLimit: 1, InflightUploadDataTimeout: 100 * time.Millisecond})
		release := holdUploadSlot(t, cb, 10)
		defer release()

		ran := false
		h, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) { ran = true }, s3_constants.ACTION_WRITE)
		rec := httptest.NewRecorder()
		body := &readRecorder{r: strings.NewReader("0123456789")}
		req := putRequest(context.Background(), 10)
		req.Body = body
		start := time.Now()
		h(rec, req)
		if ran {
			t.Fatal("upload ran without a free slot")
		}
		if body.read {
			t.Fatal("rejected upload body was read")
		}
		if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "SlowDown") {
			t.Fatalf("got %d %q, want 503 SlowDown", rec.Code, rec.Body.String())
		}
		if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
			t.Fatalf("rejected after %v, before the wait timeout", elapsed)
		}
		if n := cb.s3a.inFlightUploads.Load(); n != 1 {
			t.Fatalf("in-flight uploads %d, want 1", n)
		}
	})

	t.Run("cancelled request stops waiting", func(t *testing.T) {
		cb := newUploadLimitedCircuitBreaker(&S3ApiServerOption{ConcurrentFileUploadLimit: 1})
		release := holdUploadSlot(t, cb, 10)
		defer release()

		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(50*time.Millisecond, cancel)
		h, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) { t.Error("cancelled upload ran") }, s3_constants.ACTION_WRITE)
		done := make(chan int)
		go func() {
			rec := httptest.NewRecorder()
			h(rec, putRequest(ctx, 10))
			done <- rec.Code
		}()
		select {
		case code := <-done:
			if code != 499 {
				t.Fatalf("got %d, want 499", code)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("cancelled upload kept waiting for a slot")
		}
	})

	t.Run("freed bytes admit every waiter that fits", func(t *testing.T) {
		cb := newUploadLimitedCircuitBreaker(&S3ApiServerOption{ConcurrentUploadLimit: 100, InflightUploadDataTimeout: time.Minute})
		// A large upload is charged at most half the budget, so two of them
		// fill it and the waiters below have to wait for a release.
		release := holdUploadSlot(t, cb, 1000)
		releaseOther := holdUploadSlot(t, cb, 1000)
		defer releaseOther()
		if got := cb.s3a.inFlightDataSize.Load(); got != 100 {
			t.Fatalf("in-flight %d, want the budget full at 100", got)
		}

		var admitted sync.WaitGroup
		var entered atomic.Int32
		admitted.Add(2)
		proceed := make(chan struct{})
		h, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) {
			entered.Add(1)
			admitted.Done()
			<-proceed
		}, s3_constants.ACTION_WRITE)
		var finished sync.WaitGroup
		for i := 0; i < 2; i++ {
			finished.Add(1)
			go func() {
				defer finished.Done()
				h(httptest.NewRecorder(), putRequest(context.Background(), 10))
			}()
		}
		time.Sleep(50 * time.Millisecond)
		if n := entered.Load(); n != 0 {
			t.Fatalf("%d waiters entered a full budget", n)
		}
		release()

		bothIn := make(chan struct{})
		go func() {
			admitted.Wait()
			close(bothIn)
		}()
		select {
		case <-bothIn:
		case <-time.After(5 * time.Second):
			t.Error("only some waiters were admitted after the large upload finished")
		}
		close(proceed)
		finished.Wait()
	})
}

func stalledPut(t *testing.T, h http.HandlerFunc) *http.Response {
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(conn, "PUT /bucket/object HTTP/1.1\r\nHost: s3\r\nContent-Length: 10\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("no reply while the body is unsent: %v", err)
	}
	return resp
}

func TestLimitUploadSlotRejectsStalledBody(t *testing.T) {
	cb := newUploadLimitedCircuitBreaker(&S3ApiServerOption{ConcurrentFileUploadLimit: 1, InflightUploadDataTimeout: 100 * time.Millisecond})
	release := holdUploadSlot(t, cb, 10)
	defer release()

	h, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) { t.Error("upload ran without a free slot") }, s3_constants.ACTION_WRITE)
	resp := stalledPut(t, h)
	if resp.StatusCode != http.StatusServiceUnavailable || !resp.Close {
		t.Fatalf("got %d close=%v, want 503 with Connection: close", resp.StatusCode, resp.Close)
	}
}

// putThroughLimit sends req through a write-limited handler and reports the
// status and the in-flight bytes seen while the handler ran (-1 if it did not).
func putThroughLimit(cb *CircuitBreaker, req *http.Request) (code int, body string, inFlight int64) {
	inFlight = -1
	h, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) {
		inFlight = cb.s3a.inFlightDataSize.Load()
	}, s3_constants.ACTION_WRITE)
	rec := httptest.NewRecorder()
	h(rec, req)
	return rec.Code, rec.Body.String(), inFlight
}

func TestLimitUploadSlotNoOvershoot(t *testing.T) {
	cb := newUploadLimitedCircuitBreaker(&S3ApiServerOption{ConcurrentUploadLimit: 10, InflightUploadDataTimeout: 50 * time.Millisecond})
	cb.s3a.inFlightDataSize.Store(8)
	code, body, _ := putThroughLimit(cb, putRequest(context.Background(), 4))
	if code != http.StatusServiceUnavailable || !strings.Contains(body, "<Code>SlowDown</Code>") {
		t.Fatalf("got %d %q, want 503 SlowDown", code, body)
	}
	if n := cb.s3a.inFlightDataSize.Load(); n != 8 {
		t.Fatalf("in-flight bytes %d, want 8", n)
	}
}

func TestLimitUploadSlotChargesUnknownLength(t *testing.T) {
	const limit = 1 << 20
	newCB := func(inFlight int64) *CircuitBreaker {
		cb := newUploadLimitedCircuitBreaker(&S3ApiServerOption{ConcurrentUploadLimit: limit, MaxMB: 4, InflightUploadDataTimeout: 50 * time.Millisecond})
		cb.s3a.inFlightDataSize.Store(inFlight)
		return cb
	}
	unknown := func() *http.Request {
		req := putRequest(context.Background(), 1)
		req.ContentLength = -1
		return req
	}

	// an unknown length is charged half the budget, not 0 and not a 4 MiB chunk
	cb := newCB(600 << 10)
	if code, _, _ := putThroughLimit(cb, unknown()); code != http.StatusServiceUnavailable {
		t.Fatalf("got %d, want 503", code)
	}
	cb = newCB(0)
	code, _, inFlight := putThroughLimit(cb, unknown())
	if code != http.StatusOK || inFlight != limit/2 {
		t.Fatalf("idle: got %d in-flight %d, want 200 and %d", code, inFlight, limit/2)
	}
	if n := cb.s3a.inFlightDataSize.Load(); n != 0 {
		t.Fatalf("in-flight bytes %d after release, want 0", n)
	}
}

func TestLimitUploadSlotUsesDecodedLengthOnlyWhenUnknown(t *testing.T) {
	newCB := func() *CircuitBreaker {
		return newUploadLimitedCircuitBreaker(&S3ApiServerOption{ConcurrentUploadLimit: 1 << 30, MaxMB: 4, InflightUploadDataTimeout: 50 * time.Millisecond})
	}
	req := putRequest(context.Background(), 1)
	req.ContentLength = 5000
	req.Header.Set("X-Amz-Decoded-Content-Length", "4096")
	if _, _, inFlight := putThroughLimit(newCB(), req); inFlight != 5000 {
		t.Fatalf("known length: in-flight %d, want 5000", inFlight)
	}
	req = putRequest(context.Background(), 1)
	req.ContentLength = -1
	req.Header.Set("X-Amz-Content-Sha256", streamingUnsignedPayload)
	req.Header.Set("X-Amz-Decoded-Content-Length", "4096")
	if _, _, inFlight := putThroughLimit(newCB(), req); inFlight != 4096 {
		t.Fatalf("unknown length, aws-chunked: in-flight %d, want 4096", inFlight)
	}
	// Only an aws-chunked body is held to the header, so on any other body it
	// cannot lower the charge below the one chunk an unknown length costs.
	req = putRequest(context.Background(), 1)
	req.ContentLength = -1
	req.Header.Set("X-Amz-Decoded-Content-Length", "0")
	if _, _, inFlight := putThroughLimit(newCB(), req); inFlight != 4<<20 {
		t.Fatalf("unknown length, plain body: in-flight %d, want one 4 MiB chunk", inFlight)
	}
}

func TestLimitUploadSlotAdmitsHugeObjectBesideSmallOnes(t *testing.T) {
	cb := newUploadLimitedCircuitBreaker(&S3ApiServerOption{ConcurrentUploadLimit: 64 << 20, MaxMB: 4, InflightUploadDataTimeout: 50 * time.Millisecond})
	cb.s3a.inFlightDataSize.Store(32 << 20)
	req := putRequest(context.Background(), 1)
	req.ContentLength = 5 << 30
	code, _, inFlight := putThroughLimit(cb, req)
	if code != http.StatusOK || inFlight != 48<<20 {
		t.Fatalf("got %d in-flight %d, want 200 and %d", code, inFlight, 48<<20)
	}
}

// The breaker's byte counters keep their meaning: what the request declares,
// with an unknown length counted as one chunk — not the upload budget's
// charge, which caps at four chunks and at half the budget.
func TestLimitBucketBytesCounterSymmetricForUnknownLength(t *testing.T) {
	for _, tc := range []struct {
		name          string
		contentLength int64
		want          int64
	}{
		{name: "unknown length counts one chunk", contentLength: -1, want: 4 << 20},
		{name: "declared length counts in full", contentLength: 64 << 20, want: 64 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A 1 MiB budget charges either request 512 KiB; the counter must not.
			cb := newUploadLimitedCircuitBreaker(&S3ApiServerOption{ConcurrentUploadLimit: 1 << 20, MaxMB: 4})
			cb.Enabled = true
			key := s3_constants.Concat(s3_constants.ACTION_WRITE, s3_constants.LimitTypeBytes)
			cb.limitations[key] = 1 << 40
			req := putRequest(context.Background(), 1)
			req.ContentLength = tc.contentLength
			var during, budget int64
			h, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) {
				during = atomic.LoadInt64(cb.counters[key])
				budget = cb.s3a.inFlightDataSize.Load()
			}, s3_constants.ACTION_WRITE)
			h(httptest.NewRecorder(), req)
			if during != tc.want {
				t.Fatalf("counter during request %d, want %d", during, tc.want)
			}
			if budget != 512<<10 {
				t.Fatalf("upload budget charge %d, want %d", budget, 512<<10)
			}
			if n := atomic.LoadInt64(cb.counters[key]); n != 0 {
				t.Fatalf("counter after request %d, want 0", n)
			}
		})
	}
}

// A bucket bytes limit still rejects one PUT that declares more than it
// allows, even though the upload budget charges that PUT far less.
func TestLimitBucketBytesRejectsDeclaredOversizedPut(t *testing.T) {
	cb := newUploadLimitedCircuitBreaker(&S3ApiServerOption{ConcurrentUploadLimit: 1 << 30, MaxMB: 4})
	cb.Enabled = true
	key := s3_constants.Concat("b", s3_constants.ACTION_WRITE, s3_constants.LimitTypeBytes)
	cb.limitations[key] = 16 << 20
	req := mux.SetURLVars(putRequest(context.Background(), 1), map[string]string{"bucket": "b"})
	req.ContentLength = 64 << 20
	ran := false
	h, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) { ran = true }, s3_constants.ACTION_WRITE)
	rec := httptest.NewRecorder()
	h(rec, req)
	if ran {
		t.Fatal("a PUT declaring 64 MiB must not pass a 16 MiB bucket bytes limit")
	}
	want := s3err.GetAPIError(s3err.ErrRequestBytesExceed)
	if rec.Code != want.HTTPStatusCode || !strings.Contains(rec.Body.String(), want.Code) {
		t.Fatalf("got %d %q, want %d %s", rec.Code, rec.Body.String(), want.HTTPStatusCode, want.Code)
	}
	if n := atomic.LoadInt64(cb.counters[key]); n != 0 {
		t.Fatalf("bucket counter after rejection %d, want 0", n)
	}
	if n := cb.s3a.inFlightDataSize.Load(); n != 0 {
		t.Fatalf("upload budget after rejection %d, want 0", n)
	}
}

// A write the breaker refuses gives back its count and its upload slot before
// the error response drains the body, so other writes are not held up by it.
func TestLimitRefusalReleasesBeforeDrain(t *testing.T) {
	cb := newUploadLimitedCircuitBreaker(&S3ApiServerOption{ConcurrentUploadLimit: 1 << 30, MaxMB: 4, InflightUploadDataTimeout: time.Minute})
	cb.Enabled = true
	countKey := s3_constants.Concat("b", s3_constants.ACTION_WRITE, s3_constants.LimitTypeCount)
	cb.limitations[countKey] = 10
	cb.limitations[s3_constants.Concat("b", s3_constants.ACTION_WRITE, s3_constants.LimitTypeBytes)] = 16 << 20
	body := &heldWhileDraining{cb: cb, countKey: countKey}
	req := mux.SetURLVars(httptest.NewRequest(http.MethodPut, "/b/object", body), map[string]string{"bucket": "b"})
	req.ContentLength = 64 << 20
	h, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) { t.Fatal("refused write ran") }, s3_constants.ACTION_WRITE)
	h(httptest.NewRecorder(), req)
	if !body.read {
		t.Fatal("refused body was not drained")
	}
	if body.count != 0 || body.uploads != 0 || body.budget != 0 {
		t.Fatalf("held while draining: bucket count %d, uploads %d, upload budget %d", body.count, body.uploads, body.budget)
	}
}

type heldWhileDraining struct {
	cb                     *CircuitBreaker
	countKey               string
	read                   bool
	count, uploads, budget int64
}

func (b *heldWhileDraining) Read(p []byte) (int, error) {
	if !b.read {
		b.read = true
		b.count = atomic.LoadInt64(b.cb.counters[b.countKey])
		b.uploads = b.cb.s3a.inFlightUploads.Load()
		b.budget = b.cb.s3a.inFlightDataSize.Load()
	}
	return 0, io.EOF
}

func TestDeletingTheCircuitBreakerConfigResetsIt(t *testing.T) {
	s3a := &S3ApiServer{cb: &CircuitBreaker{counters: make(map[string]*int64), limitations: make(map[string]int64)}}
	entry := &filer_pb.Entry{
		Name:    s3_constants.CircuitBreakerConfigFile,
		Content: []byte(`{"global": {"enabled": true, "actions": {"Read:Count": 1}}, "buckets": {"b": {"enabled": true, "actions": {"Write:Count": 2}}}}`),
	}
	if err := s3a.onCircuitBreakerConfigChange(s3_constants.CircuitBreakerConfigDir, nil, entry); err != nil {
		t.Fatal(err)
	}
	if !s3a.cb.Enabled || len(s3a.cb.limitations) != 2 {
		t.Fatalf("config not loaded: enabled=%v limitations=%v", s3a.cb.Enabled, s3a.cb.limitations)
	}

	if err := s3a.onCircuitBreakerConfigChange(s3_constants.CircuitBreakerConfigDir, entry, nil); err != nil {
		t.Fatal(err)
	}
	if s3a.cb.Enabled || len(s3a.cb.limitations) != 0 {
		t.Errorf("config not reset: enabled=%v limitations=%v", s3a.cb.Enabled, s3a.cb.limitations)
	}
}

// "s3.circuitBreaker -global" enables the global config without a global
// limit, and that is enough for the bucket limits to apply.
func TestBucketLimitsNeedOnlyTheGlobalSwitch(t *testing.T) {
	s3a := &S3ApiServer{cb: &CircuitBreaker{counters: make(map[string]*int64), limitations: make(map[string]int64)}}
	entry := &filer_pb.Entry{
		Name: s3_constants.CircuitBreakerConfigFile,
		// As the shell writes it after "-buckets b -type Count -actions Write -values 1" and "-global".
		Content: []byte(`{"global": {"enabled": true, "actions": {}}, "buckets": {"b": {"enabled": true, "actions": {"Write:Count": "1"}}}}`),
	}
	if err := s3a.onCircuitBreakerConfigChange(s3_constants.CircuitBreakerConfigDir, nil, entry); err != nil {
		t.Fatal(err)
	}

	var h http.HandlerFunc
	put := func(bucket string) int {
		r := mux.SetURLVars(httptest.NewRequest(http.MethodPut, "/"+bucket+"/k", nil), map[string]string{"bucket": bucket})
		w := httptest.NewRecorder()
		h(w, r)
		return w.Code
	}
	var nested bool
	var toB, toOther int
	h, _ = s3a.cb.Limit(func(w http.ResponseWriter, r *http.Request) {
		if nested {
			return
		}
		// This write holds the only slot of bucket b.
		nested = true
		toB, toOther = put("b"), put("other")
	}, s3_constants.ACTION_WRITE)

	if code := put("b"); code != http.StatusOK {
		t.Fatalf("first write to b: %d", code)
	}
	if toB != http.StatusServiceUnavailable {
		t.Errorf("second write to b: %d, want %d", toB, http.StatusServiceUnavailable)
	}
	if toOther != http.StatusOK {
		t.Errorf("write to another bucket: %d, want %d", toOther, http.StatusOK)
	}
	if code := put("b"); code != http.StatusOK {
		t.Errorf("write to b after the first one ended: %d", code)
	}
}

// Config changes and deletes swap the limits while requests read them.
func TestCircuitBreakerConfigChangesDuringRequests(t *testing.T) {
	s3a := &S3ApiServer{cb: &CircuitBreaker{counters: make(map[string]*int64), limitations: make(map[string]int64)}}
	entry := &filer_pb.Entry{
		Name:    s3_constants.CircuitBreakerConfigFile,
		Content: []byte(`{"global": {"enabled": true, "actions": {"Read:Count": 1000}}}`),
	}
	h, _ := s3a.cb.Limit(func(w http.ResponseWriter, r *http.Request) {}, s3_constants.ACTION_READ)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 200; i++ {
			_ = s3a.onCircuitBreakerConfigChange(s3_constants.CircuitBreakerConfigDir, nil, entry)
			_ = s3a.onCircuitBreakerConfigChange(s3_constants.CircuitBreakerConfigDir, entry, nil)
		}
	}()
	for {
		select {
		case <-done:
			return
		default:
			h(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/b/k", nil))
		}
	}
}

// LimitBucketOnly charges a bucket's own limits and none of the global ones,
// which the caller already charged through Limit without a bucket.
func TestLimitBucketOnlyChargesOnlyTheBucket(t *testing.T) {
	cb := newUploadLimitedCircuitBreaker(&S3ApiServerOption{})
	cb.s3a.cb = cb
	cb.Enabled = true
	bucketKey := s3_constants.Concat("b", s3_constants.ACTION_READ, s3_constants.LimitTypeCount)
	globalKey := s3_constants.Concat(s3_constants.ACTION_READ, s3_constants.LimitTypeCount)
	cb.limitations[bucketKey] = 1
	cb.limitations[globalKey] = 1
	r := httptest.NewRequest(http.MethodPost, "/", nil)

	release, errCode := cb.s3a.LimitBucketOnly(r, "b", s3_constants.ACTION_READ)
	if errCode != s3err.ErrNone {
		t.Fatalf("first charge: %v", errCode)
	}
	if n := atomic.LoadInt64(cb.counters[bucketKey]); n != 1 {
		t.Fatalf("bucket counter %d, want 1", n)
	}
	if c := cb.counters[globalKey]; c != nil && atomic.LoadInt64(c) != 0 {
		t.Fatalf("global counter %d, want 0", atomic.LoadInt64(c))
	}
	second, errCode := cb.s3a.LimitBucketOnly(r, "b", s3_constants.ACTION_READ)
	second()
	if errCode != s3err.ErrTooManyRequest {
		t.Fatalf("second charge: %v, want ErrTooManyRequest", errCode)
	}
	release()
	if n := atomic.LoadInt64(cb.counters[bucketKey]); n != 0 {
		t.Fatalf("bucket counter after release %d, want 0", n)
	}
}

// The bucket's byte limit is charged with the request's size, again without
// the global one.
func TestLimitBucketOnlyChargesTheBucketBytes(t *testing.T) {
	cb := newUploadLimitedCircuitBreaker(&S3ApiServerOption{})
	cb.s3a.cb = cb
	cb.Enabled = true
	bucketKey := s3_constants.Concat("b", s3_constants.ACTION_WRITE, s3_constants.LimitTypeBytes)
	globalKey := s3_constants.Concat(s3_constants.ACTION_WRITE, s3_constants.LimitTypeBytes)
	cb.limitations[bucketKey] = 10
	cb.limitations[globalKey] = 10

	release, errCode := cb.s3a.LimitBucketOnly(putRequest(context.Background(), 8), "b", s3_constants.ACTION_WRITE)
	if errCode != s3err.ErrNone {
		t.Fatalf("first charge: %v", errCode)
	}
	if n := atomic.LoadInt64(cb.counters[bucketKey]); n != 8 {
		t.Fatalf("bucket bytes %d, want 8", n)
	}
	if c := cb.counters[globalKey]; c != nil && atomic.LoadInt64(c) != 0 {
		t.Fatalf("global bytes %d, want 0", atomic.LoadInt64(c))
	}
	second, errCode := cb.s3a.LimitBucketOnly(putRequest(context.Background(), 8), "b", s3_constants.ACTION_WRITE)
	second()
	if errCode != s3err.ErrRequestBytesExceed {
		t.Fatalf("second charge: %v, want ErrRequestBytesExceed", errCode)
	}
	release()
	if n := atomic.LoadInt64(cb.counters[bucketKey]); n != 0 {
		t.Fatalf("bucket bytes after release %d, want 0", n)
	}
}

// The handler sees the charge, so the chunked upload holds no more chunk
// buffers than the budget counts for it; with no byte budget it keeps all of
// them.
func TestLimitUploadSlotHandsTheChargeToTheUpload(t *testing.T) {
	const chunk = 4 << 20
	for _, tc := range []struct {
		name          string
		option        *S3ApiServerOption
		contentLength int64
		want          int
	}{
		{"unknown length under a budget", &S3ApiServerOption{ConcurrentUploadLimit: 1 << 30, MaxMB: 4}, -1, 1},
		{"three chunks under a budget", &S3ApiServerOption{ConcurrentUploadLimit: 1 << 30, MaxMB: 4}, 3 * chunk, 3},
		{"only a file count limit", &S3ApiServerOption{ConcurrentFileUploadLimit: 8, MaxMB: 4}, -1, util.MaxChunkBuffers},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cb := newUploadLimitedCircuitBreaker(tc.option)
			req := putRequest(context.Background(), 1)
			req.ContentLength = tc.contentLength
			got := -1
			h, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) {
				got = util.ChunkBuffers(r.Context(), chunk)
			}, s3_constants.ACTION_WRITE)
			h(httptest.NewRecorder(), req)
			if got != tc.want {
				t.Fatalf("upload may hold %d chunk buffers, want %d", got, tc.want)
			}
		})
	}
}

// A small archive inflates to members of any size, so it reserves the chunk
// buffer they fill. Its spool is not memory for more chunk buffers.
func TestLimitUploadSlotChargesExtractedArchive(t *testing.T) {
	const chunk, spool = 4 << 20, 32 << 20
	for _, tc := range []struct {
		name          string
		mark          func(r *http.Request)
		limit         int64
		contentLength int64
		wantCharge    int64
		wantBuffers   int
	}{
		{"query", func(r *http.Request) { r.URL.RawQuery = "extract=zip" }, 1 << 30, 1000, 1000 + chunk, 1},
		{"header", func(r *http.Request) { r.Header.Set(s3_constants.SeaweedFSExtract, "zip") }, 1 << 30, 1000, 1000 + chunk, 1},
		{"snowball", func(r *http.Request) { r.Header.Set(s3_constants.AmzMetaSnowballAutoExtract, "true") }, 1 << 30, 1000, 1000 + chunk, 1},
		{"unknown length", func(r *http.Request) { r.URL.RawQuery = "extract=zip" }, 1 << 30, -1, spool + chunk, 1},
		{"large archive", func(r *http.Request) { r.URL.RawQuery = "extract=zip" }, 1 << 30, 1 << 30, spool + 4*chunk, 4},
		{"large archive, capped charge", func(r *http.Request) { r.URL.RawQuery = "extract=zip" }, 64 << 20, 1 << 30, 32 << 20, 4},
		{"spool in memory, capped charge", func(r *http.Request) { r.URL.RawQuery = "extract=zip" }, 64 << 20, 24 << 20, 32 << 20, 2},
		{"not extracted", func(r *http.Request) {}, 1 << 30, 1000, 1000, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cb := newUploadLimitedCircuitBreaker(&S3ApiServerOption{ConcurrentUploadLimit: tc.limit, MaxMB: 4})
			req := putRequest(context.Background(), 1)
			req.ContentLength = tc.contentLength
			tc.mark(req)
			charge, buffers := int64(-1), -1
			h, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) {
				charge = cb.s3a.inFlightDataSize.Load()
				buffers = util.ChunkBuffers(r.Context(), chunk)
			}, s3_constants.ACTION_WRITE)
			h(httptest.NewRecorder(), req)
			if charge != tc.wantCharge || buffers != tc.wantBuffers {
				t.Fatalf("charged %d for %d chunk buffers, want %d for %d", charge, buffers, tc.wantCharge, tc.wantBuffers)
			}
			if n := cb.s3a.inFlightDataSize.Load(); n != 0 {
				t.Fatalf("in-flight bytes %d after release, want 0", n)
			}
		})
	}
}

// DeleteObject uploads nothing: with every upload slot taken it goes straight to
// the other limits, while an upload, a DeleteObjects, whose body is read into
// memory, and an abort, which comes in bursts, wait. A write count limit of 0
// answers for the handlers, which would need a filer, and shows that limit still
// applies.
func TestDeleteObjectTakesNoUploadSlot(t *testing.T) {
	const multiDelete = `<Delete><Object><Key>object</Key></Object></Delete>`
	for _, tc := range []struct {
		name, method, target, body string
		waits                      bool
	}{
		{"DeleteObject", http.MethodDelete, "/bucket/object", "", false},
		{"DeleteMultipleObjects", http.MethodPost, "/bucket?delete=", multiDelete, true},
		{"AbortMultipartUpload", http.MethodDelete, "/bucket/object?uploadId=1", "", true},
		{"PutObject", http.MethodPut, "/bucket/object", "x", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a := setupRoutingTestServer(t)
			s3a.iam.isAuthEnabled = false
			s3a.option.ConcurrentFileUploadLimit = 1 // and no wait timeout: a queued request stays queued
			s3a.inFlightDataLimitCond = sync.NewCond(new(sync.Mutex))
			s3a.inFlightUploads.Store(1)
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("bucket", &BucketConfig{Name: "bucket"})
			s3a.cb = &CircuitBreaker{
				Enabled:     true,
				counters:    make(map[string]*int64),
				limitations: map[string]int64{s3_constants.Concat(s3_constants.ACTION_WRITE, s3_constants.LimitTypeCount): 0},
				s3a:         s3a,
			}
			router := mux.NewRouter()
			s3a.registerRouter(router)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req := httptest.NewRequest(tc.method, "http://localhost:8333"+tc.target, strings.NewReader(tc.body)).WithContext(ctx)
			rec, done := httptest.NewRecorder(), make(chan struct{})
			go func() {
				defer close(done)
				router.ServeHTTP(rec, req)
			}()

			if tc.waits {
				select {
				case <-done:
					t.Fatalf("answered %d %q without waiting for a slot", rec.Code, rec.Body.String())
				case <-time.After(200 * time.Millisecond):
				}
				cancel()
				<-done
				return
			}
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("waited for an upload slot")
			}
			if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "SlowDown") {
				t.Fatalf("got %d %q, want the write count limit's 503 SlowDown", rec.Code, rec.Body.String())
			}
			if n := s3a.inFlightUploads.Load(); n != 1 {
				t.Fatalf("in-flight uploads %d, want 1", n)
			}
		})
	}
}
