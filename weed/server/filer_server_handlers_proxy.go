package weed_server

import (
	"context"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/util/mem"
	"github.com/seaweedfs/seaweedfs/weed/util/request_id"

	"io"
	"math/rand/v2"
	"net/http"
	"strings"
)

// proxyReadConcurrencyPerVolumeServer limits how many concurrent proxy read
// requests the filer will issue to any single volume server. Without this,
// replication bursts can open hundreds of connections to one volume server,
// causing it to drop connections with "unexpected EOF".
const proxyReadConcurrencyPerVolumeServer = 16

var (
	proxySemaphores sync.Map // host -> chan struct{}
)

func acquireProxySemaphore(ctx context.Context, host string) error {
	v, _ := proxySemaphores.LoadOrStore(host, make(chan struct{}, proxyReadConcurrencyPerVolumeServer))
	sem := v.(chan struct{})
	select {
	case sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func releaseProxySemaphore(host string) {
	v, ok := proxySemaphores.Load(host)
	if !ok {
		return
	}
	select {
	case <-v.(chan struct{}):
	default:
		glog.Warningf("proxy semaphore for %s was already empty on release", host)
	}
}

// isProxyReadMethod reports whether a proxied request only reads. Everything
// else is treated as a write for both credential and concurrency purposes.
func isProxyReadMethod(method string) bool {
	return method == http.MethodGet || method == http.MethodHead
}

// baseFileId strips the trailing _N delta suffix that batch assigns append to a
// fid, and only that: the suffix must be a non-empty run of digits, otherwise
// the fid is returned whole for the caller to reject. The volume server compares
// a JWT's fid claim against the stripped form (see
// VolumeServer.maybeCheckJwtAuthorization), so anything minting or parsing a fid
// on this side has to agree with it.
//
// That server strips at the last "_" unconditionally, which is safe there
// because its fid already came out of a path the mux parsed and so cannot hold
// a "/". Here the value is raw query input, and an unguarded strip would reduce
// "3,01637037d6_1/../../status" to a valid fid and wave the traversal through.
func baseFileId(fileId string) string {
	sepIndex := strings.LastIndex(fileId, "_")
	if sepIndex <= 0 {
		return fileId
	}
	delta := fileId[sepIndex+1:]
	if delta == "" {
		return fileId
	}
	for _, c := range delta {
		if c < '0' || c > '9' {
			return fileId
		}
	}
	return fileId[:sepIndex]
}

// validateProxyChunkId rejects a proxyChunkId that is not a well-formed fid.
// LookupFileId only requires a single comma, and the value is pasted into the
// volume server URL path, so "3,x/../../status" resolves to a volume the caller
// never named -- the volume server's mux cleans the dot segments and redirects
// to /status, which the filer follows and relays.
func validateProxyChunkId(fileId string) error {
	_, err := needle.ParseFileIdFromString(baseFileId(fileId))
	return err
}

func (fs *FilerServer) proxyToVolumeServer(w http.ResponseWriter, r *http.Request, fileId string) {
	ctx := r.Context()

	if err := validateProxyChunkId(fileId); err != nil {
		glog.V(1).InfofCtx(ctx, "reject proxyChunkId %q: %v", fileId, err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	urlStrings, err := fs.filer.MasterClient.GetLookupFileIdFunction()(ctx, fileId)
	if err != nil {
		glog.ErrorfCtx(ctx, "locate %s: %v", fileId, err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	if len(urlStrings) == 0 {
		// Defensive: the lookup functions return an error when no location
		// exists. A 404 here is still volume-level, not a missing needle.
		w.Header().Set(util_http.VolumeNotLocalHeader, util_http.VolumeNotLocalValue)
		w.WriteHeader(http.StatusNotFound)
		return
	}

	rand.Shuffle(len(urlStrings), func(i, j int) { urlStrings[i], urlStrings[j] = urlStrings[j], urlStrings[i] })
	if !isProxyReadMethod(r.Method) {
		urlStrings = urlStrings[:1]
	}
	fs.proxyToVolumeServerURL(w, r, fileId, urlStrings...)
}

// proxyFailure is a volume server's failed answer to a read, kept while the
// other replicas are asked.
type proxyFailure struct {
	status int
	header http.Header
	body   []byte
}

// maxProxyFailureBody bounds what is kept of a failed answer's body.
const maxProxyFailureBody = 64 * 1024

// rank orders failures by how little they say about the chunk. A replica that
// failed may still have it, and one without the volume cannot tell, so neither
// may be hidden by another replica's 404 for the chunk.
func (f *proxyFailure) rank() int {
	switch {
	case f.status != http.StatusNotFound:
		return 2
	case f.header.Get(respVolumeNotLocal) != "":
		return 1
	default:
		return 0
	}
}

func isProxyReadFailure(status int) bool {
	return status == http.StatusNotFound || status == http.StatusTooManyRequests || status >= http.StatusInternalServerError
}

// proxyToVolumeServerURL forwards the request to already-resolved volume server
// URLs, one after the other until one of them serves it.
func (fs *FilerServer) proxyToVolumeServerURL(w http.ResponseWriter, r *http.Request, fileId string, targetURLs ...string) {
	failure := &proxyFailure{status: http.StatusNotFound}
	for _, targetURL := range targetURLs {
		failed := fs.proxyToOneVolumeServer(w, r, fileId, targetURL)
		if failed == nil {
			return
		}
		if failed.rank() >= failure.rank() {
			failure = failed
		}
	}
	for k, v := range failure.header {
		w.Header()[k] = v
	}
	w.WriteHeader(failure.status)
	w.Write(failure.body)
}

// proxyToOneVolumeServer returns nil once the client has its answer, and what
// went wrong if it has none yet.
func (fs *FilerServer) proxyToOneVolumeServer(w http.ResponseWriter, r *http.Request, fileId, targetURL string) *proxyFailure {
	ctx := r.Context()

	// targetURL from LookupFileId already contains the fileId in the path
	// (e.g. http://server:8080/6,08136bdce4). Forward the caller's query params
	// (e.g. readDeleted=true from weed mount) but drop the internal proxyChunkId.
	query := r.URL.Query()
	query.Del(util_http.ProxyChunkIdParam)
	// "jwt" here is the filer credential that got the caller past the gate, and
	// a volume server has no business seeing one. security.GetJwt reads that
	// parameter before the Authorization header, so relaying it would also
	// hide the volume credential the filer attaches below.
	query.Del("jwt")
	if encoded := query.Encode(); encoded != "" {
		targetURL += "?" + encoded
	}

	isRead := isProxyReadMethod(r.Method)
	body, contentLength := r.Body, r.ContentLength
	if isRead {
		body, contentLength = nil, 0
	}
	proxyReq, err := http.NewRequest(r.Method, targetURL, body)
	if err != nil {
		glog.ErrorfCtx(ctx, "NewRequest %s: %v", targetURL, err)
		return &proxyFailure{status: http.StatusInternalServerError}
	}
	// Without it the upload goes out chunked, and the volume server charges its
	// upload limit for the largest file it accepts.
	proxyReq.ContentLength = contentLength

	// Limit concurrent reads per volume server to prevent overload. Writes are
	// deliberately exempt: the bursts this exists to contain are replication
	// reads, and an upload queued behind them stalls a caller that is holding a
	// volume assignment open.
	if isRead {
		volumeHost := proxyReq.URL.Host
		if err := acquireProxySemaphore(ctx, volumeHost); err != nil {
			glog.V(0).InfofCtx(ctx, "proxy to %s cancelled while waiting: %v", volumeHost, err)
			w.WriteHeader(http.StatusServiceUnavailable)
			return nil
		}
		defer releaseProxySemaphore(volumeHost)
		// Give the slot back as soon as the client leaves. Without its context the
		// read waits for the volume server's answer, and the abandoned reads of a
		// slow disk keep every slot from the clients that are still there.
		proxyReq = proxyReq.WithContext(ctx)
	}

	proxyReq.Header.Set("Host", r.Host)
	proxyReq.Header.Set("X-Forwarded-For", r.RemoteAddr)
	request_id.InjectToRequest(ctx, proxyReq)

	for header, values := range r.Header {
		for _, value := range values {
			proxyReq.Header.Add(header, value)
		}
	}

	// Decide the volume credential explicitly rather than letting the copied
	// header stand. The caller's Authorization is the filer credential that got
	// them past the gate: a volume server has no business seeing one, and it
	// would not honour it anyway. Mint the credential the volume server does
	// ask for, at the access level this request needs, and drop the caller's
	// when there is nothing to mint.
	if jwt := fs.maybeGetVolumeJwtAuthorizationToken(fileId, !isProxyReadMethod(r.Method)); jwt != "" {
		proxyReq.Header.Set("Authorization", security.BearerPrefix+jwt)
	} else {
		proxyReq.Header.Del("Authorization")
	}

	proxyResponse, postErr := util_http.GetGlobalHttpClient().Do(proxyReq)

	if postErr != nil {
		if isRead && ctx.Err() != nil {
			glog.V(1).InfofCtx(ctx, "proxy %s canceled: %v", fileId, postErr)
			w.WriteHeader(http.StatusServiceUnavailable)
			return nil
		}
		glog.ErrorfCtx(ctx, "post to filer: %v", postErr)
		return &proxyFailure{status: http.StatusInternalServerError}
	}
	defer util_http.CloseResponse(proxyResponse)

	if isRead && isProxyReadFailure(proxyResponse.StatusCode) {
		glog.V(1).InfofCtx(ctx, "proxy %s: %s answered %s", fileId, proxyReq.URL.Host, proxyResponse.Status)
		failure := &proxyFailure{status: proxyResponse.StatusCode, header: proxyResponse.Header}
		failure.header.Del("Content-Length")
		failure.body = util_http.ReadErrorBody(proxyResponse, maxProxyFailureBody)
		return failure
	}

	for k, v := range proxyResponse.Header {
		w.Header()[k] = v
	}
	w.WriteHeader(proxyResponse.StatusCode)

	buf := mem.Allocate(128 * 1024)
	defer mem.Free(buf)
	if _, copyErr := io.CopyBuffer(w, proxyResponse.Body, buf); copyErr != nil {
		glog.V(0).InfofCtx(ctx, "proxy copy %s: %v", fileId, copyErr)
	}
	return nil
}
