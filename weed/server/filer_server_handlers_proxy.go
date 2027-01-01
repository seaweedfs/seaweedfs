package weed_server

import (
	"context"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"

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

func proxySemaphore(host string) chan struct{} {
	v, _ := proxySemaphores.LoadOrStore(host, make(chan struct{}, proxyReadConcurrencyPerVolumeServer))
	return v.(chan struct{})
}

func acquireProxySemaphore(ctx context.Context, host string) error {
	select {
	case proxySemaphore(host) <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func tryAcquireProxySemaphore(host string) bool {
	select {
	case proxySemaphore(host) <- struct{}{}:
		return true
	default:
		return false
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

func (f *proxyFailure) Error() string {
	return http.StatusText(f.status)
}

// proxyToVolumeServerURL forwards the request to already-resolved volume server
// URLs: a read to one after the other until one of them serves it, a write to the
// first.
func (fs *FilerServer) proxyToVolumeServerURL(w http.ResponseWriter, r *http.Request, fileId string, targetURLs ...string) {
	ctx := r.Context()
	var response *http.Response
	var failure *proxyFailure
	if isProxyReadMethod(r.Method) {
		response, failure = fs.proxyRead(r, fileId, targetURLs)
	} else {
		// Exempt from the limit of proxyRead: the bursts which that exists to contain
		// are replication reads, and an upload queued behind them stalls a caller that
		// is holding a volume assignment open.
		response, failure = fs.askVolumeServer(context.WithoutCancel(ctx), r, fileId, targetURLs[0])
	}

	if failure != nil {
		for k, v := range failure.header {
			w.Header()[k] = v
		}
		w.WriteHeader(failure.status)
		w.Write(failure.body)
		return
	}
	defer util_http.CloseResponse(response)

	for k, v := range response.Header {
		w.Header()[k] = v
	}
	w.WriteHeader(response.StatusCode)

	buf := mem.Allocate(128 * 1024)
	defer mem.Free(buf)
	if _, copyErr := io.CopyBuffer(w, response.Body, buf); copyErr != nil {
		glog.V(0).InfofCtx(ctx, "proxy copy %s: %v", fileId, copyErr)
		if ctx.Err() == nil {
			// Without a Content-Length, as of an answer decompressed on the way, the
			// client would take what it got for all of it.
			panic(http.ErrAbortHandler)
		}
	}
}

// proxyRead asks the volume servers for a chunk: the next one once one fails, and as
// well once one does not answer, see util_http.OpenChunk.
//
// It limits the concurrent reads per volume server to prevent overload. A read goes
// where there is room. It waits for room before it asks anybody, as a wait after that
// would pass for one for the answer of the server.
func (fs *FilerServer) proxyRead(r *http.Request, fileId string, targetURLs []string) (*http.Response, *proxyFailure) {
	ctx := r.Context()
	var mu sync.Mutex // the requests run side by side
	failure := &proxyFailure{status: http.StatusNotFound}

	for len(targetURLs) > 0 {
		targetURLs = slices.Clone(targetURLs)
		slices.SortStableFunc(targetURLs, func(a, b string) int { return proxySlotsTaken(a) - proxySlotsTaken(b) })
		targetURLs = util_http.ReachableFirst(targetURLs) // a server that hangs has room
		first := targetURLs[0]
		firstSlot := newProxySlot(hostOfUrl(first))
		if err := acquireProxySemaphore(ctx, firstSlot.host); err != nil {
			glog.V(0).InfofCtx(ctx, "proxy to %s cancelled while waiting: %v", firstSlot.host, err)
			return nil, &proxyFailure{status: http.StatusServiceUnavailable}
		}
		firstSlotFree := true       // not taken by a request yet
		var unanswered []*proxySlot // of the requests without an answer
		var asked []string

		response, _, err := util_http.OpenChunk(ctx, targetURLs, func(ctx context.Context, targetURL string) (*http.Response, error) {
			host := hostOfUrl(targetURL)
			var slot *proxySlot

			mu.Lock()
			switch {
			case targetURL == first && firstSlotFree:
				slot, firstSlotFree = firstSlot, false
			case tryAcquireProxySemaphore(host):
				slot = newProxySlot(host)
			case len(unanswered) > 0:
				// A read whose server does not answer does not wait for a slot at the
				// next one. It keeps the slot that it has until both requests have
				// ended, so there are no more of these than slots of other servers.
				slot = unanswered[0].share()
			case len(asked) == 0 && firstSlotFree:
				slot = firstSlot.share() // first was just found not to answer
			default:
				// All before it have failed. The others may have room.
				mu.Unlock()
				return nil, util_http.ErrAskLater
			}
			asked = append(asked, targetURL)
			unanswered = append(unanswered, slot)
			mu.Unlock()

			response, failed := fs.askVolumeServer(ctx, r, fileId, targetURL)

			mu.Lock()
			defer mu.Unlock()
			i := slices.Index(unanswered, slot)
			unanswered = slices.Delete(unanswered, i, i+1)
			if failed != nil {
				slot.release()
				if failed.rank() >= failure.rank() {
					failure = failed
				}
				return nil, failed
			}
			response.Body = &proxySlotBody{ReadCloser: response.Body, release: sync.OnceFunc(slot.release)}
			return response, nil
		})
		mu.Lock()
		if firstSlotFree {
			firstSlotFree = false
			firstSlot.release()
		}
		mu.Unlock()
		if err == nil {
			return response, nil
		}
		if ctx.Err() != nil {
			glog.V(1).InfofCtx(ctx, "proxy %s canceled: %v", fileId, err)
			return nil, &proxyFailure{status: http.StatusServiceUnavailable}
		}
		mu.Lock()
		targetURLs = slices.DeleteFunc(targetURLs, func(targetURL string) bool { return slices.Contains(asked, targetURL) })
		mu.Unlock()
	}
	return nil, failure
}

// proxySlot is a slot of a volume server that one or more requests of a read hold.
type proxySlot struct {
	host    string
	holders atomic.Int32
}

func newProxySlot(host string) *proxySlot {
	s := &proxySlot{host: host}
	return s.share()
}

func (s *proxySlot) share() *proxySlot {
	s.holders.Add(1)
	return s
}

// release gives the slot back with the last request that holds it.
func (s *proxySlot) release() {
	if s.holders.Add(-1) == 0 {
		releaseProxySemaphore(s.host)
	}
}

// proxySlotBody gives the slot of a read back when its body is closed.
type proxySlotBody struct {
	io.ReadCloser
	release func()
}

func (b *proxySlotBody) Close() error {
	defer b.release()
	return b.ReadCloser.Close()
}

// proxySlotsTaken is 1 for a volume server that gets as many reads as it may.
func proxySlotsTaken(targetURL string) int {
	return len(proxySemaphore(hostOfUrl(targetURL))) / proxyReadConcurrencyPerVolumeServer
}

func hostOfUrl(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return parsed.Host
}

// askVolumeServer sends the request to one volume server. For a read, the answer of a
// server that cannot serve it is a failure, too.
func (fs *FilerServer) askVolumeServer(ctx context.Context, r *http.Request, fileId, targetURL string) (*http.Response, *proxyFailure) {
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
	// Without the context of its client a read waits for the volume server's answer,
	// and the abandoned reads of a slow disk keep every slot from the clients that are
	// still there.
	proxyReq, err := http.NewRequestWithContext(ctx, r.Method, targetURL, body)
	if err != nil {
		glog.ErrorfCtx(ctx, "NewRequest %s: %v", targetURL, err)
		return nil, &proxyFailure{status: http.StatusInternalServerError}
	}
	// Without it the upload goes out chunked, and the volume server charges its
	// upload limit for the largest file it accepts.
	proxyReq.ContentLength = contentLength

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
	if jwt := fs.maybeGetVolumeJwtAuthorizationToken(fileId, !isRead); jwt != "" {
		proxyReq.Header.Set("Authorization", security.BearerPrefix+jwt)
	} else {
		proxyReq.Header.Del("Authorization")
	}

	send := util_http.GetGlobalHttpClient().Do
	if isRead {
		send = util_http.DoRecordingReachability
	}
	proxyResponse, postErr := send(proxyReq)
	if postErr != nil {
		if ctx.Err() == nil {
			glog.ErrorfCtx(ctx, "post to filer: %v", postErr)
		}
		return nil, &proxyFailure{status: http.StatusInternalServerError}
	}

	if isRead && isProxyReadFailure(proxyResponse.StatusCode) {
		defer util_http.CloseResponse(proxyResponse)
		glog.V(1).InfofCtx(ctx, "proxy %s: %s answered %s", fileId, proxyReq.URL.Host, proxyResponse.Status)
		failure := &proxyFailure{status: proxyResponse.StatusCode, header: proxyResponse.Header}
		failure.header.Del("Content-Length")
		failure.body = util_http.ReadErrorBody(proxyResponse, maxProxyFailureBody)
		return nil, failure
	}
	return proxyResponse, nil
}
