package weed_server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/topology"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/util/mempressure"
	"github.com/seaweedfs/seaweedfs/weed/util/version"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
)

/*

If volume server is started with a separated public port, the public port will
be more "secure".

Public port currently only supports reads.

Later writes on public port can have one of the 3
security settings:
1. not secured
2. secured by white list
3. secured by JWT(Json Web Token)

*/

// checkDownloadLimit handles download concurrency limiting with timeout and proxy fallback.
//
// Returns:
//   - true:  Request should proceed with normal processing (limit not exceeded,
//     or successfully waited for available capacity)
//   - false: Request was already handled by this function (proxied to replica,
//     timed out with 429 response, cancelled with 499 response, or
//     failed with error response). Caller should NOT continue processing.
//
// Control Flow:
//   - No limit configured → return true (proceed normally)
//   - Within limit → return true (proceed normally)
//   - Over limit, a GET without its needle's cookie → 404, return false (see readCookieMatches)
//   - Over limit + has replicas + readMode not local → proxy to replica, return false (already handled)
//   - Over limit otherwise → wait with timeout:
//   - Timeout → send 429 response, return false (already handled)
//   - Cancelled → send 499 response, return false (already handled)
//   - Capacity available → return true (proceed normally)
func (vs *VolumeServer) checkDownloadLimit(w http.ResponseWriter, r *http.Request) bool {
	inFlightDownloadSize := atomic.LoadInt64(&vs.inFlightDownloadDataSize)
	stats.VolumeServerInFlightDownloadSize.Set(float64(inFlightDownloadSize))

	if vs.concurrentDownloadLimit == 0 || inFlightDownloadSize <= vs.concurrentDownloadLimit {
		return true // no limit configured or within limit - proceed normally
	}
	if r.Method == http.MethodGet && !vs.readCookieMatches(r) {
		NotFound(w)
		return false
	}

	stats.VolumeServerHandlerCounter.WithLabelValues(stats.DownloadLimitCond).Inc()
	glog.V(4).Infof("request %s wait because inflight download data %d > %d",
		r.URL.Path, inFlightDownloadSize, vs.concurrentDownloadLimit)

	// Try to proxy to replica if available
	if vs.tryProxyToReplica(w, r) {
		return false // handled by proxy
	}

	// Wait with timeout
	return vs.waitForDownloadSlot(w, r)
}

// tryProxyToReplica attempts to proxy the request to a replica server if the volume has replication.
// Returns:
//   - true:  Request was handled (either proxied successfully or failed with error response)
//   - false: No proxy available (readMode is local, volume has no replicas, or request already proxied)
func (vs *VolumeServer) tryProxyToReplica(w http.ResponseWriter, r *http.Request) bool {
	if vs.ReadMode == "local" || r.URL.Query().Get(reqIsProxied) == "true" {
		return false
	}

	vid, _, _, _, _ := parseURLPath(r.URL.Path)
	volumeId, err := needle.NewVolumeId(vid)
	if err != nil {
		glog.V(1).Infof("parsing vid %s: %v", r.URL.Path, err)
		w.WriteHeader(http.StatusBadRequest)
		return true // handled (with error)
	}

	volume := vs.store.GetVolume(volumeId)
	if volume != nil && volume.ReplicaPlacement != nil && volume.ReplicaPlacement.HasReplication() {
		vs.proxyReqToTargetServer(w, r)
		return true // handled by proxy
	}
	return false // no proxy available
}

// waitForDownloadSlot waits for available download capacity with timeout.
//
// This function implements a blocking wait mechanism with timeout for download capacity.
// It continuously checks if download capacity becomes available and handles timeout
// and cancellation scenarios appropriately.
//
// Returns:
//   - true:  Download capacity became available, request should proceed
//   - false: Request failed (timeout or cancellation), error response already sent
//
// HTTP Status Codes:
//   - 429 Too Many Requests: Wait timeout exceeded
//   - 499 Client Closed Request: Request cancelled by client
func (vs *VolumeServer) waitForDownloadSlot(w http.ResponseWriter, r *http.Request) bool {
	ctx, cancel := context.WithTimeout(r.Context(), vs.inflightDownloadDataTimeout)
	defer cancel()

	var inFlightDownloadSize int64
	vs.inFlightDownloadDataLimitCond.L.Lock()
	err := util.WaitUntil(ctx, vs.inFlightDownloadDataLimitCond, 0, func() bool {
		inFlightDownloadSize = atomic.LoadInt64(&vs.inFlightDownloadDataSize)
		stats.VolumeServerInFlightDownloadSize.Set(float64(inFlightDownloadSize))
		return inFlightDownloadSize <= vs.concurrentDownloadLimit
	})
	vs.inFlightDownloadDataLimitCond.L.Unlock()
	if err == nil {
		return true
	}
	if r.Context().Err() != nil {
		glog.V(1).Infof("request %s cancelled from %s: %v", r.URL.Path, r.RemoteAddr, r.Context().Err())
		w.WriteHeader(util.HttpStatusCancelled)
		return false
	}
	err = fmt.Errorf("request %s because inflight download data %d > %d, and wait timeout",
		r.URL.Path, inFlightDownloadSize, vs.concurrentDownloadLimit)
	glog.V(1).Infof("too many requests: %v", err)
	writeJsonError(w, r, http.StatusTooManyRequests, err)
	return false
}

// volumeClientUploadWaitCap bounds how long a client write (anything except a
// volume server's own primary-to-replica forward) waits for upload budget,
// whatever -inflightUploadDataTimeout says.
//
// Invariant: it stays below operation.uploadBodyMinWait (10s), so the volume
// server answers 503 before the uploading client's body deadline cuts the
// request off as a stall. Only gateway chunk uploads that opt in
// (UploadOption.BodyDeadline: S3 chunk writes and the filer's chunk loop) carry
// that deadline; other clients keep the stall watchdog only.
const volumeClientUploadWaitCap = 5 * time.Second

// uploadRejectCloseThreshold is the body size above which a rejected HTTP/1
// upload is answered with Connection: close. Smaller bodies are cheaper to
// drain than a new connection is to dial, so they keep the pooled connection.
const uploadRejectCloseThreshold = 256 << 10

// errUploadLate refuses a client upload at once: the uploads held would take
// longer beyond -uploadQueueTime than the upload may wait.
var errUploadLate = errors.New("upload would finish too late")

// errUploadUncountable refuses even a replica forward: its size would wrap
// inFlightUploadDataSize negative and let later uploads past admission.
var errUploadUncountable = errors.New("upload size overflows the in-flight upload counter")

// errReplicaForwardOverLimit refuses a replica forward that comes while the
// uploads in flight are already over concurrentUploadLimit.
var errReplicaForwardOverLimit = errors.New("uploads in flight are over the limit")

// uploadCharge returns the bytes an upload reserves against
// concurrentUploadLimit. A known length is charged as-is, once for each copy
// this server answers for (see below). An unknown length (chunked transfer)
// counts as one chunk, fileSizeLimitBytes, but at most half the budget (and
// at least 1 byte): charged the whole limit, a chunked upload would only be
// admitted on an idle server; charged half, it is admitted while at most half
// the budget is in use. Counting the bytes it actually sends is left to a
// later phase.
//
// A known length written to a local replicated volume by a client is charged
// once per copy (see uploadCopies): this server forwards it to the other
// copies, and a replica admits a forward without waiting while its uploads
// in flight are within the limit (see waitForUploadSlot). Without this
// reservation the forwards into a replica are bounded only by what its peers
// admit, and a burst of copied chunks can hold well over its budget.
func (vs *VolumeServer) uploadCharge(r *http.Request) int64 {
	if r.ContentLength >= 0 {
		return util.UploadSizeForCopies(r.ContentLength, vs.uploadCopies(r), vs.concurrentUploadLimit)
	}
	unknownCharge := vs.fileSizeLimitBytes
	if vs.concurrentUploadLimit > 0 {
		unknownCharge = min(unknownCharge, max(vs.concurrentUploadLimit/2, 1))
	}
	return util.CountedUploadSize(r.ContentLength, unknownCharge)
}

// uploadCopies is how many copies of r's body this server answers for: the
// copy count of the local volume for a client write, which this server
// forwards to the volume's other copies, and 1 for anything else. A
// ?type=replicate write is 1 either way: a primary's forward is not forwarded
// again, and a gateway that fans a write out (src=client) sends it to every
// holder itself, so each holder charges its own copy. A volume this server
// does not hold is 1, as its copy count is not known without asking the
// master.
func (vs *VolumeServer) uploadCopies(r *http.Request) int {
	if r.URL.Query().Get("type") == "replicate" {
		return 1
	}
	vid, _, _, _, _ := parseURLPath(r.URL.Path)
	volumeId, err := needle.NewVolumeId(vid)
	if err != nil {
		return 1
	}
	v := vs.store.GetVolume(volumeId)
	if v == nil || v.ReplicaPlacement == nil {
		return 1
	}
	return v.ReplicaPlacement.GetCopyCount()
}

// clientUploadWait is how long a client write waits for upload budget:
// -inflightUploadDataTimeout, at most volumeClientUploadWaitCap (also when
// the timeout is 0).
func (vs *VolumeServer) clientUploadWait() time.Duration {
	if vs.inflightUploadDataTimeout > 0 && vs.inflightUploadDataTimeout < volumeClientUploadWaitCap {
		return vs.inflightUploadDataTimeout
	}
	return volumeClientUploadWaitCap
}

// SetUploadQueueTime limits client uploads by time as well as bytes
// (-uploadQueueTime): a client upload is admitted only while the uploads the
// server holds, replica forwards included, finish within d at the rate the
// server has shown with a backlog, and the server's answers to replica
// forwards say how far beyond d it is. A primary refuses client writes for
// volumes replicated to a server that said so, whatever the primary's own
// setting (topology.ReplicatedWrite): the server that is behind decides, so
// setting it on a slow server alone protects that server. 0 disables the
// limit and the reports. Call it before the server takes requests.
func (vs *VolumeServer) SetUploadQueueTime(d time.Duration) {
	topology.MarkSilentReplicas(d > 0)
	if d <= 0 {
		vs.uploadPace = nil
		return
	}
	vs.uploadPace = &uploadPace{target: d}
}

// waitForUploadSlot reserves charged bytes of upload budget for r.
//
// Returns:
//   - true:  charged bytes were added to inFlightUploadDataSize; the caller
//     owns them and must give them back with releaseUploadSlot(charged).
//   - false: nothing was reserved and the response was already written.
//
// Admission:
//   - concurrentUploadLimit == 0 and no -uploadQueueTime: counted without a
//     lock, never refused.
//   - Primary-to-replica forwards (operation.IsReplicaForward): never wait.
//     A forward is admitted while the uploads in flight are within the limit,
//     even when its own size takes them past it, and refused at once when
//     they are already over it. A forward that waited could leave primaries
//     waiting on each other; one refused at once fails its primary's write
//     with 503 (see PostHandler), which the client retries elsewhere. Client
//     writes, which must also fit their own size, are held back before
//     forwards are. With concurrentUploadLimit == 0 a forward is only counted:
//     -uploadQueueTime refuses client writes, never forwards.
//   - Everything else, including a gateway's ?type=replicate&src=client
//     fan-out: waits up to clientUploadWait until util.UploadAdmits and, with
//     -uploadQueueTime, until the held uploads finish within that time, then
//     reserves before the lock is released. When they would finish later
//     beyond that time than the wait lasts, it is refused at once.
//
// HTTP Status Codes:
//   - 503 Service Unavailable with Retry-After: no budget within the wait, or
//     at once for a forward. Retry-After is 1, or for a refusal on time how
//     far beyond the limit the upload would have finished. The body is never
//     read; an HTTP/1 connection carrying a large or unknown-length body is
//     closed rather than drained.
//   - 499 Client Closed Request: the client went away while waiting.
func (vs *VolumeServer) waitForUploadSlot(w http.ResponseWriter, r *http.Request, charged int64) bool {
	if vs.concurrentUploadLimit == 0 && !vs.uploadPace.enabled() {
		inFlight := atomic.AddInt64(&vs.inFlightUploadDataSize, charged)
		stats.VolumeServerInFlightUploadSize.Set(float64(inFlight))
		return true
	}

	limit := vs.concurrentUploadLimit
	var inFlight int64
	var err error
	forward := operation.IsReplicaForward(r.URL.Query())
	onTime := true
	vs.inFlightUploadDataLimitCond.L.Lock()
	if forward {
		if inFlight = atomic.LoadInt64(&vs.inFlightUploadDataSize); limit > 0 && inFlight > limit {
			stats.VolumeServerHandlerCounter.WithLabelValues(stats.UploadLimitCond).Inc()
			err = errReplicaForwardOverLimit
		}
	} else {
		admits := func() bool {
			inFlight = atomic.LoadInt64(&vs.inFlightUploadDataSize)
			onTime = vs.uploadPace.admits(inFlight, charged)
			return util.UploadAdmits(inFlight, charged, limit) && onTime
		}
		if !admits() {
			wait := vs.clientUploadWait()
			if !onTime && vs.uploadPace.excess(inFlight+charged) > wait && vs.uploadPace.queueTime(inFlight) > wait {
				// The queue can drain neither far enough nor empty, when
				// anything is admitted, within the wait: answer
				// now, so the client goes elsewhere instead of holding its
				// request (and a gateway's upload slot) here for nothing.
				err = errUploadLate
			} else {
				glog.V(4).Infof("wait because inflight upload data %d + %d > %d", inFlight, charged, limit)
				stats.VolumeServerHandlerCounter.WithLabelValues(stats.UploadLimitCond).Inc()
				err = util.WaitUntil(r.Context(), vs.inFlightUploadDataLimitCond, wait, admits)
			}
		}
	}
	if err == nil {
		inFlight = atomic.LoadInt64(&vs.inFlightUploadDataSize)
		if charged > math.MaxInt64-inFlight {
			err = errUploadUncountable
		} else {
			inFlight = atomic.AddInt64(&vs.inFlightUploadDataSize, charged)
		}
	}
	// Set under the lock, so a concurrent release cannot leave the gauge on
	// an older value than the counter.
	stats.VolumeServerInFlightUploadSize.Set(float64(inFlight))
	if vs.uploadPace.enabled() {
		stats.VolumeServerUploadQueueSeconds.Set(vs.uploadPace.queueTime(inFlight).Seconds())
	}
	vs.inFlightUploadDataLimitCond.L.Unlock()

	if err == nil {
		return true
	}

	if r.Context().Err() != nil {
		glog.V(1).Infof("request cancelled from %s: %v", r.RemoteAddr, r.Context().Err())
		writeJsonError(w, r, util.HttpStatusCancelled, r.Context().Err())
		return false
	}
	if onTime {
		w.Header().Set("Retry-After", retryAfterSeconds(uploadRetryAfterMin))
	} else {
		w.Header().Set("Retry-After", vs.uploadPace.retryAfter(inFlight, charged))
		stats.VolumeServerHandlerCounter.WithLabelValues(stats.UploadQueueRefused).Inc()
	}
	if r.ProtoMajor == 1 {
		if r.ContentLength < 0 || r.ContentLength > uploadRejectCloseThreshold {
			w.Header().Set("Connection", "close")
		} else if r.ContentLength > 0 {
			// net/http drains an unread body before it writes the reply's
			// headers, so a client withholding a small body would hold this
			// 503 back until it sent one. Full duplex skips that drain: the
			// reply goes out now, and the body is drained after it, which
			// keeps the connection once the body arrives. Only net/http's own
			// writer drains, so a writer without full duplex needs nothing.
			_ = http.NewResponseController(w).EnableFullDuplex()
		}
	}
	switch {
	case err == errUploadUncountable:
	case err == errReplicaForwardOverLimit:
		// The primary may have written its copy already. Told that this
		// server is behind, it refuses the next writes for the volumes
		// replicated here before it writes them.
		w.Header().Set(util_http.ReplicaStateHeader, util_http.FormatReplicaBehind(uploadRetryAfterMin))
		err = fmt.Errorf("refuse replica forward because inflight upload data %d > %d", inFlight, limit)
	case !onTime:
		err = fmt.Errorf("reject because inflight upload data %d + %d takes %v, beyond -uploadQueueTime %v",
			inFlight, charged, vs.uploadPace.queueTime(inFlight+charged).Round(time.Millisecond), vs.uploadPace.target)
	default:
		err = fmt.Errorf("reject because inflight upload data %d + %d > %d, and wait timeout",
			inFlight, charged, limit)
	}
	glog.V(1).Infof("too many requests: %v", err)
	writeJsonError(w, r, http.StatusServiceUnavailable, err)
	return false
}

// releaseUploadSlot gives back charged bytes reserved by waitForUploadSlot,
// of which the server finished finished bytes, and wakes the uploads waiting
// for budget.
func (vs *VolumeServer) releaseUploadSlot(charged, finished int64) {
	if vs.concurrentUploadLimit == 0 && !vs.uploadPace.enabled() {
		inFlight := atomic.AddInt64(&vs.inFlightUploadDataSize, -charged)
		stats.VolumeServerInFlightUploadSize.Set(float64(inFlight))
		return
	}
	vs.inFlightUploadDataLimitCond.L.Lock()
	inFlight := atomic.AddInt64(&vs.inFlightUploadDataSize, -charged)
	stats.VolumeServerInFlightUploadSize.Set(float64(inFlight))
	vs.uploadPace.finished(time.Now(), finished, inFlight)
	if vs.uploadPace.enabled() {
		stats.VolumeServerUploadQueueSeconds.Set(vs.uploadPace.queueTime(inFlight).Seconds())
	}
	vs.inFlightUploadDataLimitCond.Broadcast()
	vs.inFlightUploadDataLimitCond.L.Unlock()
}

// handleGetRequest processes GET/HEAD requests with download limiting.
//
// This function orchestrates the complete GET/HEAD request handling workflow:
// 1. Records read request statistics
// 2. Applies memory pressure and download limits with proxy fallback, read JWT checked first
// 3. Delegates to GetOrHeadHandler for actual file serving (if limits allow)
//
// The download limiting logic may handle the request completely (via proxy,
// timeout, or error), in which case normal file serving is skipped.
func (vs *VolumeServer) handleGetRequest(w http.ResponseWriter, r *http.Request) {
	stats.ReadRequest()
	if vs.concurrentDownloadLimit != 0 || mempressure.Enabled() {
		// Admission looks the needle up and may refuse the read, and memory
		// pressure may hold it and refuse it, so the read JWT is checked
		// before either: a request without a valid one gets the 401
		// GetOrHeadHandler would give it, at once, and learns nothing about
		// the needle or the download budget. It is checked whenever the
		// memory monitor runs, not only while it refuses: refusals can start
		// between this check and the one below. GetOrHeadHandler checks it
		// again, as it does for HEAD and for a server without either.
		vid, fid, _, _, _ := parseURLPath(r.URL.Path)
		if !vs.maybeCheckJwtAuthorization(r, vid, fid, false) {
			writeJsonError(w, r, http.StatusUnauthorized, errors.New("wrong jwt"))
			return
		}
	}
	if vs.refuseForMemoryPressure(w, r, "read") {
		return
	}
	if size, ok := vs.downloadSizeToReserve(r); ok {
		if !vs.reserveDownload(w, r, size) {
			return
		}
		reservation := &downloadReservation{size: size}
		defer vs.releaseReservedRead(reservation)
		vs.GetOrHeadHandler(w, r.WithContext(withDownloadReservation(r.Context(), reservation)))
		return
	}
	if vs.checkDownloadLimit(w, r) {
		vs.GetOrHeadHandler(w, r)
	}
}

// handleUploadRequest processes PUT/POST requests with upload limiting.
//
// It reserves the request's charge (see uploadCharge) with
// waitForUploadSlot, hands the request to PostHandler, and releases the
// charge when PostHandler returns. A request that gets no budget is answered
// by waitForUploadSlot (503 on timeout, or at once for a replica forward over
// the limit; 499 on cancellation).
//
// The write is tracked before the wait, so a delete that comes while it has
// no budget or its body is still being read cancels it.
func (vs *VolumeServer) handleUploadRequest(w http.ResponseWriter, r *http.Request) {
	vid, fid, _, _, _ := parseURLPath(r.URL.Path)
	// An invalid volume id is left to PostHandler, which answers 400.
	volumeId, vidErr := needle.NewVolumeId(vid)
	if vidErr == nil {
		signingKey, previousSigningKey := vs.guard.VerificationKeys(true)
		if !vs.checkUploadJwt(w, r, vid, fid, signingKey, previousSigningKey) {
			return
		}
	}
	// After the JWT, so a write without a valid one gets the 401, and before
	// the write is tracked or charged: a refused write holds nothing.
	if vs.refuseUploadForMemoryPressure(w, r) {
		return
	}
	if vidErr == nil {
		pending := vs.trackUpload(volumeId, fid)
		defer pending.Untrack()
		r = r.WithContext(storage.ContextWithPendingWrite(r.Context(), pending))
	}

	charged := vs.uploadCharge(r)
	if !vs.waitForUploadSlot(w, r, charged) {
		return
	}
	body := &uploadBody{ReadCloser: r.Body, length: r.ContentLength}
	r.Body = body
	defer func() { vs.releaseUploadSlot(charged, body.finished(charged)) }()
	if vs.uploadPace.enabled() && operation.IsReplicaForward(r.URL.Query()) {
		// What the server still holds besides this forward, which is
		// written by the time it is answered.
		w = &uploadQueueMarker{ResponseWriter: w, pace: vs.uploadPace, held: func() int64 {
			return atomic.LoadInt64(&vs.inFlightUploadDataSize) - charged
		}}
	}

	// processes uploads
	stats.WriteRequest()
	vs.PostHandler(w, r)
}

// trackUpload returns nil for an upload with no valid file id, which
// PostHandler refuses.
func (vs *VolumeServer) trackUpload(volumeId needle.VolumeId, fid string) *storage.PendingWrite {
	n := new(needle.Needle)
	if n.ParsePath(fid) != nil {
		return nil
	}
	v := vs.store.GetVolume(volumeId)
	if v == nil {
		return new(storage.PendingWrite)
	}
	return v.TrackPendingWrite(n)
}

func (vs *VolumeServer) privateStoreHandler(w http.ResponseWriter, r *http.Request) {
	inFlightGauge := stats.VolumeServerInFlightRequestsGauge.WithLabelValues(r.Method)
	inFlightGauge.Inc()
	defer inFlightGauge.Dec()

	statusRecorder := stats.NewStatusResponseWriter(w)
	w = statusRecorder
	w.Header().Set("Server", "SeaweedFS Volume "+version.VERSION)
	if r.Header.Get("Origin") != "" {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Credentials", "true")
	}

	start := time.Now()
	requestMethod := r.Method
	defer func(start time.Time, method *string, statusRecorder *stats.StatusRecorder) {
		stats.VolumeServerRequestCounter.WithLabelValues(*method, strconv.Itoa(statusRecorder.Status)).Inc()
		stats.VolumeServerRequestHistogram.WithLabelValues(*method).Observe(time.Since(start).Seconds())
	}(start, &requestMethod, statusRecorder)

	switch r.Method {
	case http.MethodGet, http.MethodHead:
		vs.handleGetRequest(w, r)
	case http.MethodDelete:
		stats.DeleteRequest()
		vs.guard.WhiteList(vs.DeleteHandler)(w, r)
	case http.MethodPut, http.MethodPost:
		vs.guard.WhiteList(vs.handleUploadRequest)(w, r)
	case http.MethodOptions:
		stats.ReadRequest()
		w.Header().Add("Access-Control-Allow-Methods", "PUT, POST, GET, DELETE, OPTIONS")
		w.Header().Add("Access-Control-Allow-Headers", "*")
	default:
		requestMethod = "INVALID"
		writeJsonError(w, r, http.StatusBadRequest, fmt.Errorf("unsupported method %s", r.Method))
	}
}

func getContentLength(r *http.Request) int64 {
	contentLength := r.Header.Get("Content-Length")
	if contentLength != "" {
		length, err := strconv.ParseInt(contentLength, 10, 64)
		if err != nil {
			return 0
		}
		return length
	}
	return 0
}

func (vs *VolumeServer) publicReadOnlyHandler(w http.ResponseWriter, r *http.Request) {
	statusRecorder := stats.NewStatusResponseWriter(w)
	w = statusRecorder
	w.Header().Set("Server", "SeaweedFS Volume "+version.VERSION)
	if r.Header.Get("Origin") != "" {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Credentials", "true")
	}

	start := time.Now()
	requestMethod := r.Method
	defer func(start time.Time, method *string, statusRecorder *stats.StatusRecorder) {
		stats.VolumeServerRequestCounter.WithLabelValues(*method, strconv.Itoa(statusRecorder.Status)).Inc()
		stats.VolumeServerRequestHistogram.WithLabelValues(*method).Observe(time.Since(start).Seconds())
	}(start, &requestMethod, statusRecorder)

	switch r.Method {
	case http.MethodGet, http.MethodHead:
		vs.handleGetRequest(w, r)
	case http.MethodOptions:
		stats.ReadRequest()
		w.Header().Add("Access-Control-Allow-Methods", "GET, OPTIONS")
		w.Header().Add("Access-Control-Allow-Headers", "*")
	}
}

func (vs *VolumeServer) maybeCheckJwtAuthorization(r *http.Request, vid, fid string, isWrite bool) bool {
	signingKey, previousSigningKey := vs.guard.VerificationKeys(isWrite)
	return vs.checkJwtAuthorizationWithKey(r, vid, fid, signingKey, previousSigningKey)
}

// baseFid strips the "_<delta>" suffix from the needle part of a file ID.
// Write JWTs are issued for the base file ID, so every check and mint of a
// volume write JWT compares against the stripped form.
func baseFid(fid string) string {
	if sep := strings.LastIndex(fid, "_"); sep > 0 {
		return fid[:sep]
	}
	return fid
}

// checkJwtAuthorizationWithKey authorizes against caller-snapshotted signing
// keys, so a write handler can classify an expired-JWT refusal against the exact
// keys it authorized under rather than re-reading ones that may have rotated
// between the two reads.
func (vs *VolumeServer) checkJwtAuthorizationWithKey(r *http.Request, vid, fid string, signingKey, previousSigningKey security.SigningKey) bool {

	if len(signingKey) == 0 {
		return true
	}

	tokenStr := security.GetJwt(r)
	if tokenStr == "" {
		glog.V(1).Infof("missing jwt from %s", r.RemoteAddr)
		return false
	}

	token, err := security.DecodeJwt(signingKey, tokenStr, &security.SeaweedFileIdClaims{}, previousSigningKey)
	if err != nil {
		glog.V(1).Infof("jwt verification error from %s: %v", r.RemoteAddr, err)
		return false
	}
	if !token.Valid {
		glog.V(1).Infof("jwt invalid from %s: %v", r.RemoteAddr, tokenStr)
		return false
	}

	if sc, ok := token.Claims.(*security.SeaweedFileIdClaims); ok {
		expectedFid := vid + "," + baseFid(fid)
		if sc.Fid != expectedFid {
			glog.V(1).Infof("jwt fid mismatch from %s: token has %q, request has %q", r.RemoteAddr, sc.Fid, expectedFid)
			return false
		}
		return true
	}
	glog.V(1).Infof("unexpected jwt from %s: %v", r.RemoteAddr, tokenStr)
	return false
}
