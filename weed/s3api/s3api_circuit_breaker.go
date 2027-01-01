package s3api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type CircuitBreaker struct {
	sync.RWMutex
	Enabled     bool
	counters    map[string]*int64
	limitations map[string]int64
	s3a         *S3ApiServer

	// Interceptor, if set, wraps the per-route handler ahead of ALL
	// circuit-breaker logic (upload limiting and the breaker checks) and runs
	// even when the breaker is disabled. It is a general per-request
	// interceptor seam: an implementation may reject the request (write its own
	// response and not call next) or wrap next to observe/shape it. Nil by
	// default, so it is a no-op unless explicitly set.
	Interceptor func(next http.HandlerFunc, action string) http.HandlerFunc
}

func NewCircuitBreaker(option *S3ApiServerOption) *CircuitBreaker {
	cb := &CircuitBreaker{
		counters:    make(map[string]*int64),
		limitations: make(map[string]int64),
	}

	// Use WithOneOfGrpcFilerClients to support multiple filers with failover
	err := pb.WithOneOfGrpcFilerClients(false, option.Filers, option.GrpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
		content, err := filer.ReadInsideFiler(context.Background(), client, s3_constants.CircuitBreakerConfigDir, s3_constants.CircuitBreakerConfigFile)
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read S3 circuit breaker config: %w", err)
		}
		return cb.LoadS3ApiConfigurationFromBytes(content)
	})

	if err != nil {
		glog.Warningf("S3 circuit breaker disabled; failed to load config from any filer: %v", err)
	}

	return cb
}

func (cb *CircuitBreaker) LoadS3ApiConfigurationFromBytes(content []byte) error {
	cbCfg := &s3_pb.S3CircuitBreakerConfig{}
	if err := filer.ParseS3ConfigurationFromBytes(content, cbCfg); err != nil {
		glog.Warningf("unmarshal error: %v", err)
		return fmt.Errorf("unmarshal error: %w", err)
	}
	if err := cb.loadCircuitBreakerConfig(cbCfg); err != nil {
		return err
	}
	return nil
}

func (cb *CircuitBreaker) loadCircuitBreakerConfig(cfg *s3_pb.S3CircuitBreakerConfig) error {

	//global
	globalEnabled := false
	globalOptions := cfg.Global
	limitations := make(map[string]int64)
	if globalOptions != nil && globalOptions.Enabled {
		globalEnabled = globalOptions.Enabled
		for action, limit := range globalOptions.Actions {
			limitations[action] = limit
		}
	}

	//buckets
	for bucket, cbOptions := range cfg.Buckets {
		if cbOptions.Enabled {
			for action, limit := range cbOptions.Actions {
				limitations[s3_constants.Concat(bucket, action)] = limit
			}
		}
	}

	cb.Lock()
	// Bucket limits need the global switch on, not a global limit; with no
	// limit set anywhere there is nothing to check.
	cb.Enabled = globalEnabled && len(limitations) > 0
	cb.limitations = limitations
	cb.Unlock()
	return nil
}

func (cb *CircuitBreaker) Limit(f func(w http.ResponseWriter, r *http.Request), action string) (http.HandlerFunc, Action) {
	return cb.limitHandler(f, action, "", false)
}

// LimitObjectData is Limit for an operation that moves object data: while the
// container is near its memory limit it is refused (see
// refuseForMemoryPressure) before it charges any upload budget. kind is
// memoryPressureWrite or memoryPressureRead.
func (cb *CircuitBreaker) LimitObjectData(f func(w http.ResponseWriter, r *http.Request), action, kind string) (http.HandlerFunc, Action) {
	return cb.limitHandler(f, action, kind, false)
}

// LimitBeforeAuth is Limit for an operation that authorizes the caller itself,
// after it has read the body. It charges the global limits only: the operation
// charges those of the bucket with LimitBucketOnly.
func (cb *CircuitBreaker) LimitBeforeAuth(f func(w http.ResponseWriter, r *http.Request), action string) (http.HandlerFunc, Action) {
	return cb.limitHandler(f, action, "", true)
}

func (cb *CircuitBreaker) limitHandler(f func(w http.ResponseWriter, r *http.Request), action, memoryPressureKind string, beforeAuth bool) (http.HandlerFunc, Action) {
	inner := func(w http.ResponseWriter, r *http.Request) {
		if refuseForMemoryPressure(w, r, memoryPressureKind) {
			return
		}
		if isAnonymousObjectRead(r) && r.ContentLength != 0 {
			// Whether this read is allowed is not decided yet, so it must not hold
			// the limits below while a body arrives that it has no use for.
			if r.ProtoMajor == 1 {
				w.Header().Set("Connection", "close")
			}
			r = r.WithContext(r.Context())
			r.Body, r.ContentLength = http.NoBody, 0
		}
		// DeleteObject uploads nothing, so it takes no upload slot.
		// AbortMultipartUpload keeps one: clients that stop together abort
		// together, and only the slot bounds that burst on the filer's store.
		// DeleteObjects, a POST, keeps one for the body it reads into memory.
		deleteObject := r.Method == http.MethodDelete && !r.URL.Query().Has("uploadId")
		releaseUploadSlot := func() {}
		if action == s3_constants.ACTION_WRITE && !deleteObject && cb.uploadLimited() {
			charged := cb.uploadCharge(r)
			if !cb.waitForUploadSlot(w, r, charged) {
				return
			}
			releaseUploadSlot = sync.OnceFunc(func() { cb.releaseUploadSlot(charged) })
			defer releaseUploadSlot()
			if cb.s3a.option.ConcurrentUploadLimit > 0 {
				r = r.WithContext(util.WithUploadCharge(r.Context(), charged))
			}
		}

		// Apply circuit breaker logic
		cb.RLock()
		enabled := cb.Enabled
		cb.RUnlock()
		if !enabled {
			f(w, r)
			return
		}

		vars := mux.Vars(r)
		bucket := vars["bucket"]
		if beforeAuth {
			bucket = ""
		}

		rollback, errCode := cb.limit(r, bucket, action)
		undo := func() {
			for _, rf := range rollback {
				rf()
			}
		}
		if errCode != s3err.ErrNone {
			// Give back what the refused request holds before its body is drained.
			undo()
			releaseUploadSlot()
			s3err.WriteErrorResponse(w, r, errCode)
			return
		}
		defer undo()
		f(w, r)
	}

	// The interceptor is consulted per request rather than captured here, so it
	// can be installed after the routes are registered (e.g. once the server and
	// its dependencies are constructed) and so a nil CircuitBreaker is never
	// dereferenced at registration time. When unset this is just a nil check.
	// It runs outermost: before upload limiting and the breaker checks, and
	// regardless of cb.Enabled.
	return func(w http.ResponseWriter, r *http.Request) {
		if cb.Interceptor != nil {
			cb.Interceptor(inner, action)(w, r)
			return
		}
		inner(w, r)
	}, Action(action)
}

// declaredUploadSize is the body length r declares: Content-Length, or, for an
// aws-chunked body only, X-Amz-Decoded-Content-Length when Content-Length is
// unknown, so a client-controlled header cannot lower what a request that
// declares its length is charged. getRequestDataReader holds an aws-chunked
// body to that length; no other body is decoded, so for one the header proves
// nothing and is ignored. -1 when neither is known.
func declaredUploadSize(r *http.Request) int64 {
	declared := r.ContentLength
	if declared < 0 && isAwsChunkedUpload(r) {
		if decoded, ok := decodedContentLength(r); ok {
			declared = decoded
		}
	}
	return declared
}

// uploadCharge is the bytes r reserves against the in-flight upload budget;
// see util.GatewayUploadCharge, filer.ZipExtractUploadCharge and formUploadCharge.
func (cb *CircuitBreaker) uploadCharge(r *http.Request) int64 {
	charge := util.GatewayUploadCharge
	switch {
	case isFormUpload(r):
		charge = formUploadCharge
	case isExtractZip(r):
		charge = filer.ZipExtractUploadCharge
	}
	return charge(declaredUploadSize(r), int64(cb.s3a.uploadChunkSize()), cb.s3a.option.ConcurrentUploadLimit)
}

// uploadLimited reports whether a write reserves an upload slot first.
func (cb *CircuitBreaker) uploadLimited() bool {
	return cb != nil && cb.s3a != nil &&
		(cb.s3a.option.ConcurrentUploadLimit != 0 || cb.s3a.option.ConcurrentFileUploadLimit != 0)
}

// waitForUploadSlot reserves charged bytes and one upload slot, or writes the
// rejection and returns false. The caller releases exactly charged.
func (cb *CircuitBreaker) waitForUploadSlot(w http.ResponseWriter, r *http.Request, charged int64) bool {
	errCode := cb.acquireUploadSlot(r, charged)
	if errCode == s3err.ErrNone {
		return true
	}
	rejectUnread(w, r, errCode)
	return false
}

// rejectUnread writes the error without reading the body: draining it would
// send an Expect: 100-continue client the go-ahead, and closing an HTTP/1
// connection stops net/http from reading it before the reply.
func rejectUnread(w http.ResponseWriter, r *http.Request, errCode s3err.ErrorCode) {
	if r.ProtoMajor == 1 {
		w.Header().Set("Connection", "close")
	}
	rejected := r.WithContext(r.Context())
	rejected.Body = http.NoBody
	s3err.WriteErrorResponse(w, rejected, errCode)
}

// acquireUploadSlot is waitForUploadSlot for a caller that answers the
// refusal itself: ErrClientDisconnected when r ends first, ErrTooManyRequest
// when no slot comes free in time.
func (cb *CircuitBreaker) acquireUploadSlot(r *http.Request, charged int64) s3err.ErrorCode {
	return cb.acquireUploadBudget(r.Context(), charged, 1)
}

// acquireUploadBudget reserves charged bytes and a number of uploads: none for what
// a request that has its slot turns out to hold in memory.
func (cb *CircuitBreaker) acquireUploadBudget(ctx context.Context, charged, uploads int64) s3err.ErrorCode {
	s3a := cb.s3a
	s3a.inFlightDataLimitCond.L.Lock()
	err := util.WaitUntil(ctx, s3a.inFlightDataLimitCond, s3a.option.InflightUploadDataTimeout, func() bool {
		inFlightDataSize := s3a.inFlightDataSize.Load()
		if !util.UploadAdmits(inFlightDataSize, charged, s3a.option.ConcurrentUploadLimit) {
			glog.V(4).Infof("wait because inflight data %d + %d > %d", inFlightDataSize, charged, s3a.option.ConcurrentUploadLimit)
			return false
		}
		inFlightUploads := s3a.inFlightUploads.Load()
		if uploads > 0 && s3a.option.ConcurrentFileUploadLimit != 0 && inFlightUploads >= s3a.option.ConcurrentFileUploadLimit {
			glog.V(4).Infof("wait because inflight uploads %d >= %d", inFlightUploads, s3a.option.ConcurrentFileUploadLimit)
			return false
		}
		return true
	})
	if err == nil {
		// Increment counters
		newUploads := s3a.inFlightUploads.Add(uploads)
		newSize := s3a.inFlightDataSize.Add(charged)
		// Update metrics
		stats.S3InFlightUploadCountGauge.Set(float64(newUploads))
		stats.S3InFlightUploadBytesGauge.Set(float64(newSize))
	}
	s3a.inFlightDataLimitCond.L.Unlock()

	if err == nil {
		return s3err.ErrNone
	}
	if ctx.Err() != nil {
		glog.V(1).Infof("upload cancelled while waiting for an upload slot: %v", err)
		return s3err.ErrClientDisconnected
	}
	glog.V(1).Infof("reject upload: no upload slot within %v", s3a.option.InflightUploadDataTimeout)
	return s3err.ErrTooManyRequest
}

// releaseUploadSlot returns what acquireUploadSlot reserved.
func (cb *CircuitBreaker) releaseUploadSlot(charged int64) {
	cb.releaseUploadBudget(charged, 1)
}

// releaseUploadBudget returns what acquireUploadBudget reserved.
func (cb *CircuitBreaker) releaseUploadBudget(charged, uploads int64) {
	s3a := cb.s3a
	s3a.inFlightDataLimitCond.L.Lock()
	defer s3a.inFlightDataLimitCond.L.Unlock()
	newUploads := s3a.inFlightUploads.Add(-uploads)
	newSize := s3a.inFlightDataSize.Add(-charged)
	stats.S3InFlightUploadCountGauge.Set(float64(newUploads))
	stats.S3InFlightUploadBytesGauge.Set(float64(newSize))
	s3a.inFlightDataLimitCond.Broadcast()
}

func (cb *CircuitBreaker) limit(r *http.Request, bucket string, action string) (rollback []func(), errCode s3err.ErrorCode) {

	// The byte counters count what the request declares, as they always have,
	// so a bucket bytes limit still rejects one PUT larger than it. An unknown
	// length counts one chunk rather than -1, which would decrement them; the
	// same value is added and rolled back.
	requestBytes := max(r.ContentLength, 0)
	if cb.s3a != nil {
		requestBytes = util.CountedUploadSize(declaredUploadSize(r), int64(cb.s3a.uploadChunkSize()))
	}
	return cb.limitBytes(bucket, action, requestBytes)
}

// limitBucket is limit for a route without a {bucket} variable: the caller
// resolves the bucket and the bytes to charge. Like Limit it checks nothing
// unless the breaker is enabled globally. The caller runs release once the
// request ends.
func (cb *CircuitBreaker) limitBucket(bucket, action string, requestBytes int64) (release func(), errCode s3err.ErrorCode) {
	release = func() {}
	if cb == nil {
		return release, s3err.ErrNone
	}
	cb.RLock()
	enabled := cb.Enabled
	cb.RUnlock()
	if !enabled {
		return release, s3err.ErrNone
	}
	rollback, errCode := cb.limitBytes(bucket, action, requestBytes)
	return func() {
		for _, rf := range rollback {
			rf()
		}
	}, errCode
}

func (cb *CircuitBreaker) limitBytes(bucket string, action string, requestBytes int64) (rollback []func(), errCode s3err.ErrorCode) {
	rollback, errCode = cb.limitBucketOnly(bucket, action, requestBytes)
	if errCode != s3err.ErrNone {
		return
	}

	//global simultaneous request count
	globalCountRollBack, errCode := cb.loadCounterAndCompare(s3_constants.Concat(action, s3_constants.LimitTypeCount), 1, s3err.ErrTooManyRequest)
	if globalCountRollBack != nil {
		rollback = append(rollback, globalCountRollBack)
	}
	if errCode != s3err.ErrNone {
		return
	}

	//global simultaneous request content bytes
	globalContentLengthRollBack, errCode := cb.loadCounterAndCompare(s3_constants.Concat(action, s3_constants.LimitTypeBytes), requestBytes, s3err.ErrRequestBytesExceed)
	if globalContentLengthRollBack != nil {
		rollback = append(rollback, globalContentLengthRollBack)
	}
	if errCode != s3err.ErrNone {
		return
	}
	return
}

// limitBucketOnly charges bucket's own count and bytes limits, not the
// global ones.
func (cb *CircuitBreaker) limitBucketOnly(bucket string, action string, requestBytes int64) (rollback []func(), errCode s3err.ErrorCode) {
	//bucket simultaneous request count
	bucketCountRollBack, errCode := cb.loadCounterAndCompare(s3_constants.Concat(bucket, action, s3_constants.LimitTypeCount), 1, s3err.ErrTooManyRequest)
	if bucketCountRollBack != nil {
		rollback = append(rollback, bucketCountRollBack)
	}
	if errCode != s3err.ErrNone {
		return
	}

	//bucket simultaneous request content bytes
	bucketContentLengthRollBack, errCode := cb.loadCounterAndCompare(s3_constants.Concat(bucket, action, s3_constants.LimitTypeBytes), requestBytes, s3err.ErrRequestBytesExceed)
	if bucketContentLengthRollBack != nil {
		rollback = append(rollback, bucketContentLengthRollBack)
	}
	return
}

func (cb *CircuitBreaker) loadCounterAndCompare(key string, inc int64, errCode s3err.ErrorCode) (f func(), e s3err.ErrorCode) {
	e = s3err.ErrNone
	cb.RLock()
	max, ok := cb.limitations[key]
	counter, exists := cb.counters[key]
	cb.RUnlock()
	if ok {
		if !exists {
			cb.Lock()
			counter, exists = cb.counters[key]
			if !exists {
				var newCounter int64
				counter = &newCounter
				cb.counters[key] = counter
			}
			cb.Unlock()
		}
		current := atomic.LoadInt64(counter)
		if current+inc > max {
			e = errCode
			return
		} else {
			current := atomic.AddInt64(counter, inc)
			f = func() {
				atomic.AddInt64(counter, -inc)
			}
			if current > max {
				e = errCode
				return
			}
		}
	}
	return
}

func (s3a *S3ApiServer) Limit(handler http.HandlerFunc, action string) http.HandlerFunc {
	if s3a.cb == nil {
		return handler
	}
	limited, _ := s3a.cb.Limit(handler, action)
	return limited
}

// LimitBucketOnly charges only bucket's own limits for r, for a route that ran
// LimitBeforeAuth, or Limit without a bucket, which charged the global limits
// and the upload slot, and knows only later that the caller is authorized on the
// bucket. Like Limit it checks nothing unless the breaker is enabled. The caller
// runs release once the request ends.
func (s3a *S3ApiServer) LimitBucketOnly(r *http.Request, bucket, action string) (release func(), errCode s3err.ErrorCode) {
	release = func() {}
	cb := s3a.cb
	if cb == nil {
		return release, s3err.ErrNone
	}
	cb.RLock()
	enabled := cb.Enabled
	cb.RUnlock()
	if !enabled {
		return release, s3err.ErrNone
	}
	requestBytes := util.CountedUploadSize(declaredUploadSize(r), int64(s3a.uploadChunkSize()))
	rollback, errCode := cb.limitBucketOnly(bucket, action, requestBytes)
	return func() {
		for _, rf := range rollback {
			rf()
		}
	}, errCode
}
