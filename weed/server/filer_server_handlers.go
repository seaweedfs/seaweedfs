package weed_server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/util/version"
)

// corsAllowOrigin returns the Access-Control-Allow-Origin value for a request
// from origin, and false if cors.allowed_origins does not list it.
func (fs *FilerServer) corsAllowOrigin(origin string) (string, bool) {
	if len(fs.option.AllowedOrigins) == 0 || fs.option.AllowedOrigins[0] == "*" {
		return "*", true
	}
	return origin, slices.Contains(fs.option.AllowedOrigins, origin)
}

func (fs *FilerServer) filerHandler(w http.ResponseWriter, r *http.Request) {
	start := time.Now()

	inFlightGauge := stats.FilerInFlightRequestsGauge.WithLabelValues(r.Method)
	inFlightGauge.Inc()
	defer inFlightGauge.Dec()

	statusRecorder := stats.NewStatusResponseWriter(w)
	w = statusRecorder
	origin := r.Header.Get("Origin")
	if origin != "" {
		var allowed bool
		if origin, allowed = fs.corsAllowOrigin(origin); !allowed {
			writeJsonError(w, r, http.StatusForbidden, errors.New("origin not allowed"))
			return
		}

		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Access-Control-Expose-Headers", "*")
		w.Header().Set("Access-Control-Allow-Headers", "*")
		w.Header().Set("Access-Control-Allow-Credentials", "true")
		w.Header().Set("Access-Control-Allow-Methods", "PUT, POST, GET, DELETE, OPTIONS")
	}

	if r.Method == http.MethodOptions {
		OptionsHandler(w, r, false)
		return
	}

	requestMethod := r.Method
	defer func(method *string) {
		stats.FilerRequestCounter.WithLabelValues(*method, strconv.Itoa(statusRecorder.Status)).Inc()
		stats.FilerRequestHistogram.WithLabelValues(*method).Observe(time.Since(start).Seconds())
	}(&requestMethod)

	isReadHttpCall := r.Method == http.MethodGet || r.Method == http.MethodHead
	claims, authenticated := fs.authenticateFilerJwt(r, !isReadHttpCall)
	if !authenticated || !authorizeFilerJwtPaths(r, claims, jwtScopedRequestPaths(r)) {
		fs.writeUnauthorized(w, r)
		return
	}
	r = withPathScope(r, claims)

	// proxy to volume servers, after the gate: this is the one port operators
	// expose, and the branch reaches any needle in the cluster by file id.
	if r.URL.Path == "/" {
		if fileId := r.URL.Query().Get(util_http.ProxyChunkIdParam); fileId != "" {
			// A proxied chunk upload carries data like any other upload.
			if (r.Method == http.MethodPost || r.Method == http.MethodPut) && fs.refuseUploadForMemoryPressure(w, r) {
				return
			}
			fs.proxyToVolumeServer(w, r, fileId)
			stats.FilerHandlerCounter.WithLabelValues(stats.ChunkProxy).Inc()
			// Name the deferred observation after the proxy rather than
			// observing a second time, which would count the request twice.
			requestMethod = stats.ChunkProxy
			return
		}
	}

	if err := checkRequestPath(r); err != nil {
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}

	fs.proxyToBucketOwner(w, r, func(w http.ResponseWriter, r *http.Request) {
		fs.serveFilerRequest(w, r, &requestMethod)
	})
}

// checkRequestPath refuses a write whose decoded path the filers would not all
// keep as it is: "/a/%2Fb" is "/a//b" here and "/a/b" for peers and backups, and
// bytes that are not UTF-8 are replaced. What was stored that way can still be
// read, and deleted unless the store has it under the name of another path.
func checkRequestPath(r *http.Request) error {
	p := r.URL.Path
	_, tagging := r.URL.Query()["tagging"]
	switch {
	case r.Method == http.MethodGet || r.Method == http.MethodHead:
		return nil
	case r.Method == http.MethodDelete && !tagging:
		named := util.NormalizePath(p)
		dir, name := named.DirAndName()
		if dir == "/" {
			dir = ""
		}
		if dir+"/"+name == string(named) {
			return nil
		}
	case cleanPath(p) == p && utf8.ValidString(p):
		return nil
	}
	return fmt.Errorf("%w: %q", errScopePathNotCanonical, p)
}

func (fs *FilerServer) serveFilerRequest(w http.ResponseWriter, r *http.Request, requestMethod *string) {
	w.Header().Set("Server", "SeaweedFS "+version.VERSION)

	switch r.Method {
	case http.MethodGet, http.MethodHead:
		fs.GetOrHeadHandler(w, r)
	case http.MethodDelete:
		if _, ok := r.URL.Query()["tagging"]; ok {
			fs.DeleteTaggingHandler(w, r)
		} else {
			fs.DeleteHandler(w, r)
		}
	case http.MethodPost, http.MethodPut:
		// A tagging change keeps its tags in headers: a body does not make it
		// an upload.
		_, tagging := r.URL.Query()["tagging"]
		tagging = tagging && r.Method == http.MethodPut
		if !tagging && fs.refuseUploadForMemoryPressure(w, r) {
			return
		}
		// wait until in flight data is less than the limit
		contentLength := getContentLength(r)
		charged := fs.uploadCharge(r)
		if !fs.waitForUploadSlot(w, r, charged) {
			return
		}
		defer func() {
			fs.inFlightDataLimitCond.L.Lock()
			defer fs.inFlightDataLimitCond.L.Unlock()
			// Decrement counters
			newUploads := atomic.AddInt64(&fs.inFlightUploads, -1)
			newSize := atomic.AddInt64(&fs.inFlightDataSize, -charged)
			// Update metrics
			stats.FilerInFlightUploadCountGauge.Set(float64(newUploads))
			stats.FilerInFlightUploadBytesGauge.Set(float64(newSize))
			fs.inFlightDataLimitCond.Broadcast()
		}()
		r = fs.withUploadCharge(r, charged)

		if tagging {
			fs.PutTaggingHandler(w, r)
		} else {
			fs.PostHandler(w, r, contentLength)
		}
	default:
		*requestMethod = "INVALID"
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

const (
	// filerDefaultChunkSizeMB is the filer's -maxMB default, used for the
	// upload charge when -maxMB is not positive.
	filerDefaultChunkSizeMB = 4
	// filerMaxChunkSizeMB keeps the chunk size within an int32, as
	// requestChunkSize does.
	filerMaxChunkSizeMB = math.MaxInt32 / (1024 * 1024) // 2047
	// requestMaxChunkSizeMB is the largest chunk that ?maxMB asks for, unless
	// -maxMB is larger: volume servers take no larger one by default.
	requestMaxChunkSizeMB = 256
)

// uploadCharge is the bytes r reserves against the in-flight upload budget.
//
// A chunked upload holds at most its chunk buffers; see util.GatewayUploadCharge.
// The chunk is the one the upload loop will cut: the request's ?maxMB, else
// -maxMB, as requestChunkSize resolves it, and the filer default when neither is
// positive, so the charge never collapses to 0.
//
// A POST or PUT stored inside the filer entry (?saveInside=true, or under /etc)
// is read into memory whole (saveInsideEntry), so with a limit set it is charged
// its whole declared length, at most the whole budget, and an unknown length is
// charged the whole budget: it then runs only on an idle filer, the one place a
// body of any size can be buffered without overshooting. With no limit the
// charge only feeds the gauge, so the chunk-based one is kept.
//
// An archive to extract is charged its spool and the member being written, which
// saveInsideEntry reads whole when it is stored inline.
func (fs *FilerServer) uploadCharge(r *http.Request) int64 {
	limit := fs.option.ConcurrentUploadLimit
	query := r.URL.Query()
	chunk := int64(fs.requestChunkSize(query))
	if chunk <= 0 {
		chunk = filerDefaultChunkSizeMB << 20
	}
	chunk = min(chunk, filerMaxChunkSizeMB<<20)
	inline := (r.Method == http.MethodPost || r.Method == http.MethodPut) && (query.Get("saveInside") == "true" || util.IsEqualOrUnder(r.URL.Path, filer.DirectoryEtcRoot))
	if isExtractZip(r) {
		chunk = int64(fs.extractChunkSize(query))
		// From the root, a member can be named etc/...
		if root := extractZipRoot(r); inline || root == "" || util.IsEqualOrUnder(root, filer.DirectoryEtcRoot) {
			chunk = max(chunk, saveInsideMaxBytes)
		}
		return filer.ZipExtractUploadCharge(r.ContentLength, chunk, limit)
	}
	if limit > 0 && inline {
		if r.ContentLength >= 0 {
			return min(r.ContentLength, limit)
		}
		return limit
	}
	return min(util.GatewayUploadCharge(r.ContentLength, chunk, limit), fs.maxChunkBuffers(chunk)*chunk)
}

// withUploadCharge records charged on r's context when the upload budget is
// enforced, so the chunked upload holds no more chunk buffers than the budget
// counts for it (util.ChunkBuffers). Without a budget it keeps all of them.
func (fs *FilerServer) withUploadCharge(r *http.Request, charged int64) *http.Request {
	if fs.option.ConcurrentUploadLimit <= 0 {
		return r
	}
	return r.WithContext(util.WithUploadCharge(r.Context(), charged))
}

// waitForUploadSlot reserves charged bytes and one upload slot, or writes the
// rejection and returns false. The caller releases exactly charged.
func (fs *FilerServer) waitForUploadSlot(w http.ResponseWriter, r *http.Request, charged int64) bool {
	fs.inFlightDataLimitCond.L.Lock()
	err := util.WaitUntil(r.Context(), fs.inFlightDataLimitCond, fs.option.InflightUploadDataTimeout, func() bool {
		inFlightDataSize := atomic.LoadInt64(&fs.inFlightDataSize)
		if !util.UploadAdmits(inFlightDataSize, charged, fs.option.ConcurrentUploadLimit) {
			glog.V(4).Infof("wait because inflight data %d + %d > %d", inFlightDataSize, charged, fs.option.ConcurrentUploadLimit)
			return false
		}
		inFlightUploads := atomic.LoadInt64(&fs.inFlightUploads)
		if fs.option.ConcurrentFileUploadLimit != 0 && inFlightUploads >= fs.option.ConcurrentFileUploadLimit {
			glog.V(4).Infof("wait because inflight uploads %d >= %d", inFlightUploads, fs.option.ConcurrentFileUploadLimit)
			return false
		}
		return true
	})
	if err == nil {
		// Increment counters
		newUploads := atomic.AddInt64(&fs.inFlightUploads, 1)
		newSize := atomic.AddInt64(&fs.inFlightDataSize, charged)
		// Update metrics
		stats.FilerInFlightUploadCountGauge.Set(float64(newUploads))
		stats.FilerInFlightUploadBytesGauge.Set(float64(newSize))
	}
	fs.inFlightDataLimitCond.L.Unlock()

	if err == nil {
		return true
	}
	// Closing an HTTP/1 connection stops net/http from reading the unread
	// body before the reply.
	if r.ProtoMajor == 1 {
		w.Header().Set("Connection", "close")
	}
	if r.Context().Err() != nil {
		glog.V(1).Infof("upload from %s cancelled while waiting for an upload slot: %v", r.RemoteAddr, err)
		writeJsonError(w, r, util.HttpStatusCancelled, r.Context().Err())
		return false
	}
	err = fmt.Errorf("reject because no upload slot freed within %v", fs.option.InflightUploadDataTimeout)
	glog.V(1).Infof("too many requests from %s: %v", r.RemoteAddr, err)
	w.Header().Set("Retry-After", "1")
	writeJsonError(w, r, http.StatusServiceUnavailable, err)
	return false
}

func (fs *FilerServer) readonlyFilerHandler(w http.ResponseWriter, r *http.Request) {

	start := time.Now()
	statusRecorder := stats.NewStatusResponseWriter(w)
	w = statusRecorder

	glog.V(4).Infof("Request: %s %s", r.Method, r.URL.Path)

	origin := r.Header.Get("Origin")
	if origin != "" {
		var allowed bool
		if origin, allowed = fs.corsAllowOrigin(origin); !allowed {
			writeJsonError(w, r, http.StatusForbidden, errors.New("origin not allowed"))
			return
		}

		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Access-Control-Allow-Headers", "OPTIONS, GET, HEAD")
		w.Header().Set("Access-Control-Allow-Credentials", "true")
	}
	requestMethod := r.Method
	defer func(method *string) {
		stats.FilerRequestCounter.WithLabelValues(*method, strconv.Itoa(statusRecorder.Status)).Inc()
		stats.FilerRequestHistogram.WithLabelValues(*method).Observe(time.Since(start).Seconds())
	}(&requestMethod)
	// We handle OPTIONS first because it never should be authenticated
	if r.Method == http.MethodOptions {
		OptionsHandler(w, r, true)
		return
	}

	if !fs.maybeCheckJwtAuthorization(r, false) {
		fs.writeUnauthorized(w, r)
		return
	}

	switch r.Method {
	case http.MethodGet, http.MethodHead:
		fs.proxyToBucketOwner(w, r, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Server", "SeaweedFS "+version.VERSION)
			fs.GetOrHeadHandler(w, r.WithContext(context.WithValue(r.Context(), readOnlyListingKey{}, true)))
		})
	default:
		w.Header().Set("Server", "SeaweedFS "+version.VERSION)
		requestMethod = "INVALID"
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func OptionsHandler(w http.ResponseWriter, r *http.Request, isReadOnly bool) {
	if isReadOnly {
		w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
	} else {
		w.Header().Set("Access-Control-Allow-Methods", "PUT, POST, GET, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Expose-Headers", "*")
	}
	w.Header().Set("Access-Control-Allow-Headers", "*")
	w.Header().Set("Access-Control-Allow-Credentials", "true")
}

// maybeCheckJwtAuthorization returns true if access should be granted, false if it should be denied
func (fs *FilerServer) maybeCheckJwtAuthorization(r *http.Request, isWrite bool) bool {
	return fs.checkJwtAuthorization(r, isWrite, jwtScopedRequestPaths(r))
}

// checkJwtAuthorization verifies the request carries a valid filer JWT for the
// requested access level and, for prefix-restricted tokens, that every path in
// scopedPaths falls within AllowedPrefixes.
func (fs *FilerServer) checkJwtAuthorization(r *http.Request, isWrite bool, scopedPaths []string) bool {
	claims, ok := fs.authenticateFilerJwt(r, isWrite)
	if !ok {
		return false
	}
	return authorizeFilerJwtPaths(r, claims, scopedPaths)
}

// authenticateFilerJwt verifies the JWT signature and method claims. A nil claims
// with ok true means authentication is disabled for this access level, or the
// request passed Basic Auth, which grants every access level. With Basic Auth
// on, an access level without a signing key is no longer open. Splitting
// authentication from path authorization lets a handler load an indirect resource
// (the TUS session target) only after the caller's credential is verified.
func (fs *FilerServer) authenticateFilerJwt(r *http.Request, isWrite bool) (*security.SeaweedFilerClaims, bool) {
	basicAuth := fs.basicAuth.Load()
	if basicAuth != nil && basicAuth.Allows(r) && fs.basicAuthOriginAllowed(r) {
		return nil, true
	}

	signingKey, previousSigningKey := fs.filerGuard.VerificationKeys(isWrite)
	if len(signingKey) == 0 {
		// Reload turns the new credential on before the old one off, so
		// loading Basic Auth on both sides of the key read never sees both off
		// while a switch is in flight.
		return nil, basicAuth == nil && fs.basicAuth.Load() == nil
	}

	tokenStr := security.GetJwt(r)
	if tokenStr == "" {
		glog.V(1).Infof("missing jwt from %s", r.RemoteAddr)
		return nil, false
	}

	token, err := security.DecodeJwt(signingKey, tokenStr, &security.SeaweedFilerClaims{}, previousSigningKey)
	if err != nil {
		glog.V(1).Infof("jwt verification error from %s: %v", r.RemoteAddr, err)
		return nil, false
	}
	if !token.Valid {
		glog.V(1).Infof("jwt invalid from %s: %v", r.RemoteAddr, tokenStr)
		return nil, false
	}

	claims, ok := token.Claims.(*security.SeaweedFilerClaims)
	if !ok {
		glog.V(1).Infof("jwt claims not of type *SeaweedFilerClaims from %s", r.RemoteAddr)
		return nil, false
	}
	if claims.SessionId != "" {
		glog.V(1).Infof("jwt is an STS session token, not a filer credential, from %s", r.RemoteAddr)
		return nil, false
	}

	if len(claims.AllowedMethods) > 0 {
		hasMethod := false
		for _, method := range claims.AllowedMethods {
			if method == r.Method {
				hasMethod = true
				break
			}
		}
		if !hasMethod {
			glog.V(1).Infof("jwt method not allowed from %s: %v", r.RemoteAddr, r.Method)
			return nil, false
		}
	}

	return claims, true
}

// basicAuthOriginAllowed keeps other websites from riding on Basic credentials
// a browser cached for the filer: a request with an Origin header must come
// from the filer's own host or an origin listed in cors.allowed_origins.
func (fs *FilerServer) basicAuthOriginAllowed(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	if u, err := url.Parse(origin); err == nil && u.Host != "" && strings.EqualFold(u.Host, r.Host) {
		return true
	}
	if fs.option != nil {
		for _, allowed := range fs.option.AllowedOrigins {
			if allowed != "*" && origin == allowed {
				return true
			}
		}
	}
	glog.V(1).Infof("basic auth refused for origin %q from %s", origin, r.RemoteAddr)
	return false
}

// writeUnauthorized answers a request that failed authentication. With Basic
// Auth on, the challenge makes browsers prompt for the credentials.
func (fs *FilerServer) writeUnauthorized(w http.ResponseWriter, r *http.Request) {
	if fs.basicAuth.Load() != nil {
		w.Header().Set("WWW-Authenticate", `Basic realm="SeaweedFS Filer", charset="UTF-8"`)
	}
	writeJsonError(w, r, http.StatusUnauthorized, errors.New("wrong jwt"))
}

// authorizeFilerJwtPaths checks the resource scope after authentication. A
// prefix-restricted token must name at least one resource path; an empty list
// fails closed, so a caller that cannot resolve its target never falls open.
func authorizeFilerJwtPaths(r *http.Request, claims *security.SeaweedFilerClaims, scopedPaths []string) bool {
	if !claims.IsScoped() {
		return true
	}
	if len(scopedPaths) == 0 {
		glog.V(1).Infof("jwt resource path missing from %s", r.RemoteAddr)
		return false
	}
	// read_prefixes cover reads only; a write (or the source of a copy/move,
	// which the write may delete) must be within allowed_prefixes.
	prefixes := claims.AllowedPrefixes
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		// New read-only grants use the same canonical path contract as gRPC.
		// In particular, relative "." must not normalize into a root grant.
		if _, err := scopeGrantsFromClaims(nil, claims.ReadPrefixes); err != nil {
			return false
		}
		prefixes = append(append([]string{}, prefixes...), claims.ReadPrefixes...)
	}
	for _, p := range scopedPaths {
		if !anyComponentPrefixMatches(prefixes, p) {
			glog.V(1).Infof("jwt path not allowed from %s: %v", r.RemoteAddr, p)
			return false
		}
	}
	return true
}

// jwtScopedRequestPaths returns every filer path a request touches that must be
// covered by the JWT AllowedPrefixes: the write target (r.URL.Path), the
// directory a zip extract writes under, and any copy/move source named by the
// cp.from / mv.from query parameters.
func jwtScopedRequestPaths(r *http.Request) []string {
	paths := []string{r.URL.Path}
	if (r.Method == http.MethodPost || r.Method == http.MethodPut) && isExtractZip(r) {
		paths = append(paths, extractZipRoot(r)+"/")
	}
	if query := r.URL.Query(); query.Has("cp.from") || query.Has("mv.from") {
		if from := query.Get("cp.from"); from != "" {
			paths = append(paths, from)
		}
		if from := query.Get("mv.from"); from != "" {
			paths = append(paths, from)
		}
	}
	return paths
}

// anyComponentPrefixMatches reports whether p is within any of the prefixes.
func anyComponentPrefixMatches(prefixes []string, p string) bool {
	for _, prefix := range prefixes {
		if pathHasComponentPrefix(p, prefix) {
			return true
		}
	}
	return false
}

// pathHasComponentPrefix reports whether reqPath is contained within the
// directory subtree denoted by prefix, treating both as "/"-separated
// path components. Both inputs are normalised with path.Clean to neutralise
// "." and ".." segments and collapse duplicate slashes. A prefix of "/"
// matches any path.
func pathHasComponentPrefix(reqPath, prefix string) bool {
	if prefix == "" {
		return false
	}
	cleanedPath := path.Clean(reqPath)
	if cleanedPath == "." {
		cleanedPath = "/"
	}
	cleanedPrefix := path.Clean(prefix)
	if cleanedPrefix == "." {
		cleanedPrefix = "/"
	}
	if cleanedPrefix == "/" {
		return true
	}
	if cleanedPath == cleanedPrefix {
		return true
	}
	return strings.HasPrefix(cleanedPath, cleanedPrefix+"/")
}

// lockRingUnhealthyGracePeriod covers the first ring update after announcing
// and the master's ring-change batching delay.
const lockRingUnhealthyGracePeriod = 30 * time.Second

// lockRingHealthy reports false once this filer has been missing from its own
// lock ring past the grace period: locked writes cannot be routed to it, and
// a restart re-registers it with the master.
func (fs *FilerServer) lockRingHealthy() bool {
	dlm := fs.filer.Dlm
	if dlm == nil || dlm.LockRing == nil || dlm.LockRing.Ring == nil {
		return true
	}
	if announce := fs.option.AnnounceCh; announce != nil {
		select {
		case <-announce:
		default:
			return true
		}
	}
	absent := fs.lockRingAbsence(func() bool { return slices.Contains(dlm.LockRing.Ring.GetServers(), dlm.Host) })
	if absent < lockRingUnhealthyGracePeriod {
		return true
	}
	glog.Warningf("filerHealthz: %s absent from lock ring for %v (ring: %v)",
		dlm.Host, absent.Round(time.Second), dlm.LockRing.Ring.GetServers())
	return false
}

// lockRingAbsence returns how long inRing has reported this filer missing,
// or 0 while it is in the ring.
func (fs *FilerServer) lockRingAbsence(inRing func() bool) time.Duration {
	since := fs.lockRingUnhealthySince.Load()
	if inRing() {
		fs.resetLockRingClock()
		return 0
	}
	// A rejoin after the load has stored a new reset value, so the clock
	// neither starts nor is read across it.
	if since <= 0 {
		fs.lockRingUnhealthySince.CompareAndSwap(since, time.Now().UnixNano())
		return 0
	}
	if fs.lockRingUnhealthySince.Load() != since {
		return 0
	}
	return time.Since(time.Unix(0, since))
}

func (fs *FilerServer) resetLockRingClock() {
	fs.lockRingUnhealthySince.Store(-fs.lockRingResets.Add(1))
}

func (fs *FilerServer) filerHealthzHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Server", "SeaweedFS "+version.VERSION)
	if _, err := fs.filer.Store.FindEntry(context.Background(), filer.TopicsDir); err != nil && err != filer_pb.ErrNotFound {
		glog.Warningf("filerHealthzHandler FindEntry: %+v", err)
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if !fs.lockRingHealthy() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}
