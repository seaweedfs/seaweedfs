package weed_server

import (
	"context"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

const (
	proxyTestWriteKey = "cluster-write-key"
	proxyTestReadKey  = "cluster-read-key"
	proxyTestVid      = "3"
	proxyTestFid      = "01637037d6"
	proxyTestFileId   = proxyTestVid + "," + proxyTestFid
)

// proxyTestVolume is a stand-in volume server that records what the filer
// actually sent. Recording arrival separately from the header is what keeps the
// negative assertions honest: an absent Authorization and a request that never
// left the filer are otherwise indistinguishable.
type proxyTestVolume struct {
	*httptest.Server
	hits         atomic.Int32
	auth         atomic.Value // string
	effectiveJwt atomic.Value // string
	rawQuery     atomic.Value // string
}

func newProxyTestVolume(t *testing.T) *proxyTestVolume {
	t.Helper()
	v := &proxyTestVolume{}
	v.auth.Store("")
	v.effectiveJwt.Store("")
	v.rawQuery.Store("")
	v.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v.hits.Add(1)
		v.auth.Store(r.Header.Get("Authorization"))
		v.rawQuery.Store(r.URL.RawQuery)
		// The credential the volume server would actually evaluate, which is not
		// necessarily the Authorization header.
		v.effectiveJwt.Store(string(security.GetJwt(r)))
	}))
	t.Cleanup(func() {
		v.Close()
		// proxyToVolumeServerURL keys the semaphore map by host, and every
		// httptest server binds a fresh port; drop ours so -count=N runs do not
		// grow the map without bound.
		if u, err := url.Parse(v.URL); err == nil {
			proxySemaphores.Delete(u.Host)
		}
	})
	return v
}

func (v *proxyTestVolume) seenAuth() string { return v.auth.Load().(string) }

// seenEffectiveJwt is the token the volume server would validate, resolved the
// same way VolumeServer.maybeCheckJwtAuthorization resolves it.
func (v *proxyTestVolume) seenEffectiveJwt() string { return v.effectiveJwt.Load().(string) }

func (v *proxyTestVolume) seenRawQuery() string { return v.rawQuery.Load().(string) }

func (v *proxyTestVolume) requireReached(t *testing.T) {
	t.Helper()
	if v.hits.Load() == 0 {
		t.Fatal("request never reached the volume server, so the assertion below proves nothing")
	}
}

// security.GetJwt reads the "jwt" query parameter before the Authorization
// header, so a caller-supplied one would outrank the token the filer attaches
// on a read -- the credential the volume server evaluates has to be the filer's.
func TestProxyReadDropsCallerJwtQueryParam(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			volume := newProxyTestVolume(t)
			fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, proxyTestWriteKey, 10, proxyTestReadKey, 10, "", "")}

			r := httptest.NewRequest(method,
				"http://filer:8888/?proxyChunkId="+proxyTestFileId+"&jwt=caller-supplied&readDeleted=true", nil)
			fs.proxyToVolumeServerURL(httptest.NewRecorder(), r, proxyTestFileId, volume.URL+"/"+proxyTestFileId)

			volume.requireReached(t)
			if got := volume.seenEffectiveJwt(); got == "caller-supplied" {
				t.Fatal("caller's jwt query param outranked the filer-minted token")
			}
			// The credential has to be a filer-minted read token for THIS file.
			// Comparing it against a separately minted token would also say that,
			// but only within the second that minted both: the expiry claim has
			// one-second resolution, so two mints either side of a tick differ in
			// the encoded string while carrying the same authority and file id.
			claims := &security.SeaweedFileIdClaims{}
			if _, err := security.DecodeJwt(security.SigningKey(proxyTestReadKey),
				security.EncodedJwt(volume.seenEffectiveJwt()), claims); err != nil {
				t.Fatalf("volume server would evaluate %q, which does not validate against the read key: %v",
					volume.seenEffectiveJwt(), err)
			}
			if claims.Fid != proxyTestFileId {
				t.Fatalf("token authorizes file %q, want %q", claims.Fid, proxyTestFileId)
			}
			if q := volume.seenRawQuery(); strings.Contains(q, "jwt=") {
				t.Fatalf("jwt survived in the forwarded query: %q", q)
			}
			// Unrelated params must still be forwarded.
			if q := volume.seenRawQuery(); !strings.Contains(q, "readDeleted=true") {
				t.Fatalf("readDeleted was dropped from the forwarded query: %q", q)
			}
		})
	}
}

// On a write the query parameter carries the filer credential that got the
// caller past the gate. Relaying it would hand a volume server a filer token
// and, since security.GetJwt reads it first, hide the minted volume token
// behind one the volume server cannot validate.
func TestProxyWriteDropsCallerJwtQueryParam(t *testing.T) {
	volume := newProxyTestVolume(t)
	fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, proxyTestWriteKey, 10, proxyTestReadKey, 10, "", "")}

	r := httptest.NewRequest(http.MethodPost,
		"http://filer:8888/?proxyChunkId="+proxyTestFileId+"&jwt=filer-credential", nil)
	fs.proxyToVolumeServerURL(httptest.NewRecorder(), r, proxyTestFileId, volume.URL+"/"+proxyTestFileId)

	volume.requireReached(t)
	if q := volume.seenRawQuery(); strings.Contains(q, "jwt=") {
		t.Fatalf("filer credential survived in the forwarded query: %q", q)
	}
	claims := &security.SeaweedFileIdClaims{}
	if _, err := security.DecodeJwt(security.SigningKey(proxyTestWriteKey),
		security.EncodedJwt(volume.seenEffectiveJwt()), claims); err != nil {
		t.Fatalf("volume server would evaluate %q, which does not validate against the write key: %v",
			volume.seenEffectiveJwt(), err)
	}
}

// A volume server admits an upload by its Content-Length, so the one the caller
// declared has to survive the proxy hop.
func TestProxyForwardsContentLength(t *testing.T) {
	payload := strings.Repeat("x", 300<<10)
	for _, tc := range []struct {
		name       string
		method     string
		body       io.Reader
		wantLength int64
		wantBody   string
	}{
		{"upload of known length", http.MethodPost, strings.NewReader(payload), int64(len(payload)), payload},
		{"upload of unknown length", http.MethodPost, io.MultiReader(strings.NewReader(payload)), -1, payload},
		{"empty upload", http.MethodPost, nil, 0, ""},
		{"read", http.MethodGet, nil, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			type received struct {
				length int64
				body   string
				err    error
			}
			got := make(chan received, 1)
			volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				got <- received{r.ContentLength, string(body), err}
			}))
			defer volume.Close()
			fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, "", 0, "", 0, "", "")}
			filer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fs.proxyToVolumeServerURL(w, r, proxyTestFileId, volume.URL+"/"+proxyTestFileId)
			}))
			defer filer.Close()

			req, err := http.NewRequest(tc.method, filer.URL, tc.body)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := filer.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("proxied request answered %d", resp.StatusCode)
			}
			v := <-got
			if v.err != nil {
				t.Fatalf("volume server could not read the body: %v", v.err)
			}
			if v.length != tc.wantLength {
				t.Errorf("volume server saw Content-Length %d, want %d", v.length, tc.wantLength)
			}
			if v.body != tc.wantBody {
				t.Errorf("volume server read %d bytes that differ from the %d sent", len(v.body), len(tc.wantBody))
			}
		})
	}
}

// The token is minted for the caller only once the filer has authorized them,
// so a key that is not configured means no token: on a read that is the write
// key, which would hand out more authority than the read needs.
func TestProxyMintsNothingWithoutKey(t *testing.T) {
	for _, tc := range []struct {
		name     string
		isWrite  bool
		writeKey string
		readKey  string
	}{
		{"read with only a write key", false, proxyTestWriteKey, ""},
		{"write with only a read key", true, "", proxyTestReadKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, tc.writeKey, 10, tc.readKey, 10, "", "")}

			if jwt := fs.maybeGetVolumeJwtAuthorizationToken(proxyTestFileId, tc.isWrite); jwt != "" {
				t.Fatalf("minted %q with no key configured for that access level", jwt)
			}
		})
	}
}

// A configured read key still yields a read token, and it stays read-only.
func TestProxyReadTokenIsReadOnly(t *testing.T) {
	fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, proxyTestWriteKey, 10, proxyTestReadKey, 10, "", "")}

	jwt := fs.maybeGetVolumeReadJwtAuthorizationToken(proxyTestFileId)
	if jwt == "" {
		t.Fatal("no read token minted despite a configured read key")
	}

	vs := &VolumeServer{guard: security.NewGuard([]string{}, proxyTestWriteKey, 10, proxyTestReadKey, 10, "", "")}

	read := httptest.NewRequest(http.MethodGet, "http://volume:8080/"+proxyTestFileId, nil)
	read.Header.Set("Authorization", security.BearerPrefix+jwt)
	if !vs.maybeCheckJwtAuthorization(read, proxyTestVid, proxyTestFid, false) {
		t.Fatal("read token rejected on a read")
	}

	write := httptest.NewRequest(http.MethodDelete, "http://volume:8080/"+proxyTestFileId, nil)
	write.Header.Set("Authorization", security.BearerPrefix+jwt)
	if vs.maybeCheckJwtAuthorization(write, proxyTestVid, proxyTestFid, true) {
		t.Fatal("read token authorized a write")
	}
}

// A proxied write reaches the volume server on a token the filer minted for
// this file id, never on the caller's own Authorization -- that one is the
// filer credential the caller was authorized with. POST is the method every
// in-tree proxied uploader actually sends, so it leads the table.
func TestProxyWriteCarriesMintedWriteToken(t *testing.T) {
	vs := &VolumeServer{guard: security.NewGuard([]string{}, proxyTestWriteKey, 10, proxyTestReadKey, 10, "", "")}

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			volume := newProxyTestVolume(t)
			fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, proxyTestWriteKey, 10, proxyTestReadKey, 10, "", "")}

			r := httptest.NewRequest(method, "http://filer:8888/?proxyChunkId="+proxyTestFileId, nil)
			r.Header.Set("Authorization", security.BearerPrefix+"filer-credential")
			fs.proxyToVolumeServerURL(httptest.NewRecorder(), r, proxyTestFileId, volume.URL+"/"+proxyTestFileId)

			volume.requireReached(t)
			seen := volume.seenAuth()
			if seen == security.BearerPrefix+"filer-credential" {
				t.Fatal("caller's filer credential reached the volume server")
			}
			check := httptest.NewRequest(method, "http://volume:8080/"+proxyTestFileId, nil)
			check.Header.Set("Authorization", seen)
			if !vs.maybeCheckJwtAuthorization(check, proxyTestVid, proxyTestFid, true) {
				t.Fatalf("forwarded token %q did not authorize the write", seen)
			}
		})
	}
}

// Reads keep the minted token so weed mount can read through the proxy against a
// volume server that enforces read JWTs -- and the minted token must *replace*
// whatever the caller sent, not be appended alongside it.
func TestProxyReadReplacesCallerCredential(t *testing.T) {
	volume := newProxyTestVolume(t)
	fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, proxyTestWriteKey, 10, proxyTestReadKey, 10, "", "")}

	r := httptest.NewRequest(http.MethodGet, "http://filer:8888/?proxyChunkId="+proxyTestFileId, nil)
	r.Header.Set("Authorization", security.BearerPrefix+"caller-supplied-token")
	fs.proxyToVolumeServerURL(httptest.NewRecorder(), r, proxyTestFileId, volume.URL+"/"+proxyTestFileId)

	volume.requireReached(t)
	seen := volume.seenAuth()
	if seen == security.BearerPrefix+"caller-supplied-token" {
		t.Fatal("caller's token reached the volume server instead of the minted one")
	}

	vs := &VolumeServer{guard: security.NewGuard([]string{}, proxyTestWriteKey, 10, proxyTestReadKey, 10, "", "")}
	check := httptest.NewRequest(http.MethodGet, "http://volume:8080/"+proxyTestFileId, nil)
	check.Header.Set("Authorization", seen)
	if !vs.maybeCheckJwtAuthorization(check, proxyTestVid, proxyTestFid, false) {
		t.Fatalf("forwarded token %q did not authorize the read", seen)
	}
}

// With no volume key there is nothing to mint, and the caller's Authorization
// is a filer credential -- it must be dropped, not relayed to a volume server
// that has no business seeing it.
func TestProxyDropsCallerCredentialWhenNothingMinted(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPost, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			volume := newProxyTestVolume(t)
			fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, "", 10, "", 10, "", "")}

			r := httptest.NewRequest(method, "http://filer:8888/?proxyChunkId="+proxyTestFileId, nil)
			r.Header.Set("Authorization", security.BearerPrefix+"filer-credential")
			fs.proxyToVolumeServerURL(httptest.NewRecorder(), r, proxyTestFileId, volume.URL+"/"+proxyTestFileId)

			volume.requireReached(t)
			if got := volume.seenAuth(); got != "" {
				t.Fatalf("volume server saw Authorization %q, want it dropped", got)
			}
		})
	}
}

// Writes must not queue behind the read semaphore: a proxied write carries an
// AssignVolume token that expires 10s after the assign by default, and waiting
// for a read slot can push it past expiry.
func TestProxyWriteBypassesReadSemaphore(t *testing.T) {
	volume := newProxyTestVolume(t)
	host := volume.Listener.Addr().String()

	// Fill every read slot for this host and never release them.
	for i := 0; i < proxyReadConcurrencyPerVolumeServer; i++ {
		if err := acquireProxySemaphore(context.Background(), host); err != nil {
			t.Fatalf("fill slot %d: %v", i, err)
		}
	}
	defer func() {
		for i := 0; i < proxyReadConcurrencyPerVolumeServer; i++ {
			releaseProxySemaphore(host)
		}
	}()

	fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, proxyTestWriteKey, 10, "", 10, "", "")}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r := httptest.NewRequest(http.MethodPost, "http://filer:8888/?proxyChunkId="+proxyTestFileId, nil).WithContext(ctx)

	done := make(chan struct{})
	go func() {
		defer close(done)
		fs.proxyToVolumeServerURL(httptest.NewRecorder(), r, proxyTestFileId, volume.URL+"/"+proxyTestFileId)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("proxied write blocked on the read semaphore")
	}
	volume.requireReached(t)
}

// The volume server strips a _N delta suffix before comparing the fid claim, so
// a token minted for the suffixed form would never validate.
func TestProxyReadTokenMatchesDeltaFid(t *testing.T) {
	const deltaFileId = proxyTestFileId + "_1"

	fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, proxyTestWriteKey, 10, proxyTestReadKey, 10, "", "")}
	jwt := fs.maybeGetVolumeReadJwtAuthorizationToken(deltaFileId)
	if jwt == "" {
		t.Fatal("no read token minted for a delta fid")
	}

	vs := &VolumeServer{guard: security.NewGuard([]string{}, proxyTestWriteKey, 10, proxyTestReadKey, 10, "", "")}
	r := httptest.NewRequest(http.MethodGet, "http://volume:8080/"+deltaFileId, nil)
	r.Header.Set("Authorization", security.BearerPrefix+jwt)
	if !vs.maybeCheckJwtAuthorization(r, proxyTestVid, proxyTestFid+"_1", false) {
		t.Fatal("token minted for a delta fid did not authorize the read")
	}
}

func TestValidateProxyChunkId(t *testing.T) {
	for _, tc := range []struct {
		fileId string
		ok     bool
	}{
		{"3,01637037d6", true},
		{"1,0c2b3f2f0f", true},
		{"12,04f0e6ba1d", true},
		{"3,01637037d6_1", true},  // batch-assign delta form
		{"3,01637037d6_12", true}, // multi-digit delta
		{"3,x/../../status", false},
		{"3,01637037d6/../../status", false},
		{"3,01637037d6/../../stats/counter", false},
		{"3,../../status", false},
		{"3,01637037d6/../../status_1", false}, // traversal wearing a delta suffix
		// The suffix must be digits only, or stripping it would reduce a
		// traversal payload to a valid fid and let it through.
		{"3,01637037d6_1/../../status", false},
		{"3,01637037d6_../../status", false},
		{"3,01637037d6_1/../../stats/counter", false},
		{"3,01637037d6_", false},
		{"3,01637037d6_abc", false},
		{"3,01637037d6_1a", false},
		{"3,01637037d6?readDeleted=true", false},
		{"3,01637037d6#frag", false},
		{"3,", false},
		{"3,abc", false},
		{"3", false},
		{"", false},
	} {
		err := validateProxyChunkId(tc.fileId)
		if tc.ok && err != nil {
			t.Errorf("validateProxyChunkId(%q) rejected a valid fid: %v", tc.fileId, err)
		}
		if !tc.ok && err == nil {
			t.Errorf("validateProxyChunkId(%q) accepted a malformed fid", tc.fileId)
		}
	}
}

// A fid carrying dot segments must be rejected before the lookup, so it can
// never be pasted into a volume server URL. Asserting on 400 (not merely "no
// traversal") also proves the request never left the filer.
func TestProxyRejectsTraversalBeforeLookup(t *testing.T) {
	fs := &FilerServer{}

	for _, fileId := range []string{
		"3,x/../../status",
		"3,01637037d6/../../status",
		"3,01637037d6/../../stats/counter",
		"3,01637037d6_1/../../status",
		"3,01637037d6_../../status",
	} {
		r := httptest.NewRequest(http.MethodGet, "http://filer:8888/?proxyChunkId="+fileId, nil)
		w := httptest.NewRecorder()

		// fs.filer is nil: reaching the lookup would panic, so surviving this
		// call is itself proof the fid was rejected first.
		fs.proxyToVolumeServer(w, r, fileId)

		if w.Code != http.StatusBadRequest {
			t.Errorf("proxyChunkId=%q returned %d, want 400", fileId, w.Code)
		}
	}
}

// The proxy branch reaches any needle in the cluster by file id, on the filer
// port jwt.filer_signing exists to make safe to expose, so it has to sit behind
// the same gate as every other request.
func TestFilerHandlerGatesChunkProxy(t *testing.T) {
	signingKey := "secret"
	fs := &FilerServer{
		option:     &FilerOption{},
		filerGuard: security.NewGuard(nil, signingKey, 0, signingKey, 0, "", ""),
	}

	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPut, http.MethodPost, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			r := httptest.NewRequest(method, "http://filer:8888/?proxyChunkId="+proxyTestFileId, nil)
			w := httptest.NewRecorder()

			// fs.filer is nil: reaching the lookup would panic, so surviving
			// this call is itself proof the request was refused first.
			fs.filerHandler(w, r)

			if w.Code != http.StatusUnauthorized {
				t.Errorf("anonymous %s of a chunk returned %d, want 401", method, w.Code)
			}
		})
	}
}

// ... and once past it the branch still runs. A malformed fid is refused by
// validateProxyChunkId ahead of any lookup, which is as far as this can go
// without a cluster behind the filer.
func TestFilerHandlerProxiesChunkForAuthorizedCaller(t *testing.T) {
	signingKey := "secret"
	fs := &FilerServer{
		option:     &FilerOption{},
		filerGuard: security.NewGuard(nil, signingKey, 0, signingKey, 0, "", ""),
	}
	token := security.GenJwtForFilerServer(security.SigningKey(signingKey), 60)

	r := httptest.NewRequest(http.MethodGet, "http://filer:8888/?proxyChunkId=3,not-a-fid", nil)
	r.Header.Set("Authorization", security.BearerPrefix+string(token))
	w := httptest.NewRecorder()

	fs.filerHandler(w, r)

	if w.Code != http.StatusBadRequest {
		t.Errorf("authorized chunk proxy returned %d, want 400 from the fid check", w.Code)
	}
}

// One replica's failure says nothing about the others: the client gets the chunk
// if any of them has it, and a 404 for the chunk only if all of them say so.
func TestProxyReadTriesEveryReplica(t *testing.T) {
	answer := func(status int, notLocal, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if notLocal != "" {
				w.Header().Set(respVolumeNotLocal, notLocal)
			}
			w.WriteHeader(status)
			io.WriteString(w, body)
		}
	}
	has := answer(http.StatusOK, "", "chunk")
	lacksChunk := answer(http.StatusNotFound, "", "")
	lacksVolume := answer(http.StatusNotFound, "true", "")
	broken := answer(http.StatusInternalServerError, "", "disk error")
	busy := answer(http.StatusTooManyRequests, "", "busy")
	stalls := func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}

	for _, tc := range []struct {
		name     string
		replicas []http.HandlerFunc // nil is a server that is down
		status   int
		body     string
		notLocal string
	}{
		{"one replica lacks the chunk", []http.HandlerFunc{lacksChunk, has}, http.StatusOK, "chunk", ""},
		{"one replica lacks the volume", []http.HandlerFunc{lacksVolume, has}, http.StatusOK, "chunk", ""},
		{"one replica is down", []http.HandlerFunc{nil, has}, http.StatusOK, "chunk", ""},
		{"one replica fails", []http.HandlerFunc{broken, has}, http.StatusOK, "chunk", ""},
		{"one replica is busy", []http.HandlerFunc{busy, has}, http.StatusOK, "chunk", ""},
		{"one replica stalls in its answer", []http.HandlerFunc{stalls, has}, http.StatusOK, "chunk", ""},
		{"all lack the chunk", []http.HandlerFunc{lacksChunk, lacksChunk}, http.StatusNotFound, "", ""},
		{"the other is down", []http.HandlerFunc{lacksChunk, nil}, http.StatusInternalServerError, "", ""},
		{"the other fails", []http.HandlerFunc{lacksChunk, broken}, http.StatusInternalServerError, "disk error", ""},
		{"the other is busy", []http.HandlerFunc{lacksChunk, busy}, http.StatusTooManyRequests, "busy", ""},
		{"the other lacks the volume", []http.HandlerFunc{lacksChunk, lacksVolume}, http.StatusNotFound, "", "true"},
		{"the only one fails", []http.HandlerFunc{broken}, http.StatusInternalServerError, "disk error", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var urls []string
			for _, handler := range tc.replicas {
				server := httptest.NewServer(handler)
				host := server.Listener.Addr().String()
				t.Cleanup(func() { proxySemaphores.Delete(host) })
				if handler == nil {
					server.Close()
				} else {
					t.Cleanup(server.Close)
				}
				urls = append(urls, server.URL+"/"+proxyTestFileId)
			}
			for range urls {
				fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, "", 10, "", 10, "", "")}
				w := httptest.NewRecorder()
				r := httptest.NewRequest(http.MethodGet, "http://filer:8888/?proxyChunkId="+proxyTestFileId, nil)
				fs.proxyToVolumeServerURL(w, r, proxyTestFileId, urls...)
				if w.Code != tc.status || w.Body.String() != tc.body {
					t.Errorf("got %d %q, want %d %q", w.Code, w.Body.String(), tc.status, tc.body)
				}
				if got := w.Header().Get(respVolumeNotLocal); got != tc.notLocal {
					t.Errorf("%s = %q, want %q", respVolumeNotLocal, got, tc.notLocal)
				}
				urls = append(urls[1:], urls[0])
			}
		})
	}
}

// The answer of a volume server that breaks off must not reach the client as a
// shorter chunk. A compressed one is decompressed on the way, and has no length then.
func TestProxiedChunkThatBreaksOffFails(t *testing.T) {
	content := make([]byte, 256*1024)
	rand.New(rand.NewSource(1)).Read(content)
	compressed, err := util.GzipData(content)
	if err != nil {
		t.Fatal(err)
	}
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Length", strconv.Itoa(len(compressed)))
		w.Write(compressed[:len(compressed)/2])
		panic(http.ErrAbortHandler)
	}))
	defer volume.Close()
	defer proxySemaphores.Delete(volume.Listener.Addr().String())
	fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, "", 0, "", 0, "", "")}
	filer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fs.proxyToVolumeServerURL(w, r, proxyTestFileId, volume.URL+"/"+proxyTestFileId)
	}))
	defer filer.Close()

	client := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	defer client.CloseIdleConnections()
	resp, err := client.Get(filer.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if got, err := io.ReadAll(resp.Body); err == nil {
		t.Errorf("status %d, the client takes %d of %d bytes for the whole chunk", resp.StatusCode, len(got), len(content))
	}
}

// A volume server that takes the request and does not answer, as one on a hung host
// does, keeps neither the reads that it got nor their slots.
func TestProxyReadLeavesAHungReplica(t *testing.T) {
	var asked, left atomic.Int32
	hung := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" {
			<-r.Context().Done() // the probe whether it is back
			return
		}
		asked.Add(1)
		<-r.Context().Done()
		left.Add(1)
	}))
	defer hung.Close()
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "chunk")
	}))
	defer good.Close()
	hungHost, goodHost := hung.Listener.Addr().String(), good.Listener.Addr().String()
	defer proxySemaphores.Delete(hungHost)
	defer proxySemaphores.Delete(goodHost)

	fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, "", 10, "", 10, "", "")}
	read := func(method string, urls ...string) (int, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		w := httptest.NewRecorder()
		r := httptest.NewRequest(method, "http://filer:8888/?proxyChunkId="+proxyTestFileId, nil).WithContext(ctx)
		fs.proxyToVolumeServerURL(w, r, proxyTestFileId, urls...)
		return w.Code, w.Body.String()
	}
	fillBudget := func() { // that the second requests are on
		t.Helper()
		for range 100 {
			if code, body := read(http.MethodGet, good.URL+"/"+proxyTestFileId); code != http.StatusOK || body != "chunk" {
				t.Fatalf("got %d %q from a good server", code, body)
			}
		}
	}
	fillBudget()

	var wg sync.WaitGroup
	for i := range 3 * proxyReadConcurrencyPerVolumeServer {
		method := http.MethodGet
		if i%2 == 1 {
			method = http.MethodHead
		}
		wg.Go(func() {
			if code, body := read(method, hung.URL+"/"+proxyTestFileId, good.URL+"/"+proxyTestFileId); code != http.StatusOK || body != "chunk" && method == http.MethodGet {
				t.Errorf("%s: got %d %q", method, code, body)
			}
		})
	}
	wg.Wait()
	if asked.Load() == 0 {
		t.Error("the hung server was not asked at all")
	}

	// Nor does it once the good server has no slot free: not to a read that finds out,
	// and one that comes later waits for a slot of the good server.
	fillBudget()
	for range proxyReadConcurrencyPerVolumeServer {
		if err := acquireProxySemaphore(context.Background(), goodHost); err != nil {
			t.Fatal(err)
		}
	}
	alsoHung := httptest.NewServer(hung.Config.Handler)
	defer alsoHung.Close()
	defer proxySemaphores.Delete(alsoHung.Listener.Addr().String())
	if code, body := read(http.MethodGet, alsoHung.URL+"/"+proxyTestFileId, good.URL+"/"+proxyTestFileId); code != http.StatusOK || body != "chunk" {
		t.Errorf("got %d %q while the good server has no slot free", code, body)
	}
	time.AfterFunc(300*time.Millisecond, func() { releaseProxySemaphore(goodHost) })
	if code, body := read(http.MethodGet, alsoHung.URL+"/"+proxyTestFileId, good.URL+"/"+proxyTestFileId); code != http.StatusOK || body != "chunk" {
		t.Errorf("got %d %q once a slot of the good server was free", code, body)
	}
	for range proxyReadConcurrencyPerVolumeServer - 1 {
		releaseProxySemaphore(goodHost)
	}

	for deadline := time.Now().Add(5 * time.Second); left.Load() < asked.Load() || len(proxySemaphore(hungHost))+len(proxySemaphore(goodHost)) > 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d requests to the hung server were given up, %d and %d slots are taken", left.Load(), asked.Load(), len(proxySemaphore(hungHost)), len(proxySemaphore(goodHost)))
		}
	}
}

// A volume server with as many reads as it may get is asked last, once a slot is free.
func TestProxyReadGoesWhereThereIsRoom(t *testing.T) {
	var broken atomic.Bool
	serves := func(body string, breaks bool) (url, host string) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if breaks && broken.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			io.WriteString(w, body)
		}))
		host = server.Listener.Addr().String()
		t.Cleanup(server.Close)
		t.Cleanup(func() { proxySemaphores.Delete(host) })
		return server.URL + "/" + proxyTestFileId, host
	}
	full, fullHost := serves("from the full one", false)
	other, _ := serves("from the other", true)
	for range proxyReadConcurrencyPerVolumeServer {
		if err := acquireProxySemaphore(context.Background(), fullHost); err != nil {
			t.Fatal(err)
		}
	}

	fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, "", 10, "", 10, "", "")}
	read := func(ctx context.Context) (int, string) {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "http://filer:8888/?proxyChunkId="+proxyTestFileId, nil).WithContext(ctx)
		fs.proxyToVolumeServerURL(w, r, proxyTestFileId, full, other)
		return w.Code, w.Body.String()
	}
	if code, body := read(context.Background()); code != http.StatusOK || body != "from the other" {
		t.Errorf("got %d %q while the other server has room", code, body)
	}

	broken.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if code, _ := read(ctx); code != http.StatusServiceUnavailable {
		t.Errorf("got %d, want 503 for a client that left while its read waited for a slot", code)
	}
	time.AfterFunc(50*time.Millisecond, func() { releaseProxySemaphore(fullHost) })
	if code, body := read(context.Background()); code != http.StatusOK || body != "from the full one" {
		t.Errorf("got %d %q once a slot was free", code, body)
	}
	if n := len(proxySemaphore(fullHost)); n != proxyReadConcurrencyPerVolumeServer-1 {
		t.Errorf("%d slots are taken, want the %d of the others", n, proxyReadConcurrencyPerVolumeServer-1)
	}
}

// A read does not stay with a server that hangs when the only one that can serve it
// had no slot free at first.
func TestProxyReadComesBackToAFullReplica(t *testing.T) {
	serve := func(handler http.HandlerFunc) (url, host string) {
		server := httptest.NewServer(handler)
		host = server.Listener.Addr().String()
		t.Cleanup(server.Close)
		t.Cleanup(func() { proxySemaphores.Delete(host) })
		return server.URL + "/" + proxyTestFileId, host
	}
	broken, _ := serve(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusInternalServerError) })
	full, fullHost := serve(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "chunk") })
	hung, _ := serve(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() })

	fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, "", 10, "", 10, "", "")}
	read := func(urls ...string) (int, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "http://filer:8888/?proxyChunkId="+proxyTestFileId, nil).WithContext(ctx)
		fs.proxyToVolumeServerURL(w, r, proxyTestFileId, urls...)
		return w.Code, w.Body.String()
	}
	for range 100 { // fill the budget that the second requests are on
		read(full)
	}
	if code, body := read(hung, full); code != http.StatusOK || body != "chunk" { // finds out that it hangs
		t.Fatalf("got %d %q", code, body)
	}

	for range proxyReadConcurrencyPerVolumeServer {
		if err := acquireProxySemaphore(context.Background(), fullHost); err != nil {
			t.Fatal(err)
		}
	}
	if code, body := read(broken, full, hung); code != http.StatusOK || body != "chunk" {
		t.Errorf("got %d %q, want the chunk from the full server", code, body)
	}
}

// A request to a server without a free slot counts for the server that the read left:
// that slot is free again once both requests have ended, whichever ends first.
func TestProxyReadKeepsTheSlotOfTheServerItLeft(t *testing.T) {
	const wait = 5 * time.Second
	serve := func(handler http.HandlerFunc) (url, host string) {
		server := httptest.NewServer(handler)
		host = server.Listener.Addr().String()
		t.Cleanup(server.Close)
		t.Cleanup(func() { proxySemaphores.Delete(host) })
		return server.URL + "/" + proxyTestFileId, host
	}
	fail, failed := make(chan struct{}), make(chan struct{}, 10)
	slow, slowHost := serve(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-fail: // one request, the others get no answer
			w.WriteHeader(http.StatusInternalServerError)
			failed <- struct{}{}
		case <-r.Context().Done():
		}
	})
	fullAsked, answer := make(chan struct{}, 10), make(chan struct{})
	full, fullHost := serve(func(w http.ResponseWriter, r *http.Request) {
		fullAsked <- struct{}{}
		select {
		case <-answer:
			io.WriteString(w, "chunk")
			w.(http.Flusher).Flush()
		case <-r.Context().Done():
		}
		<-r.Context().Done() // the body does not end
	})
	good, _ := serve(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "chunk") })

	fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, "", 10, "", 10, "", "")}
	read := func(ctx context.Context, urls ...string) int {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "http://filer:8888/?proxyChunkId="+proxyTestFileId, nil).WithContext(ctx)
		fs.proxyToVolumeServerURL(w, r, proxyTestFileId, urls...)
		return w.Code
	}
	receive := func(c <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-c:
		case <-time.After(wait):
			t.Fatalf("%s did not happen", what)
		}
	}
	for range 100 { // fill the budget that the second requests are on
		read(context.Background(), good)
	}
	// one slot is left at the slow server, and none at the full one
	for i := range 2*proxyReadConcurrencyPerVolumeServer - 1 {
		host := fullHost
		if i >= proxyReadConcurrencyPerVolumeServer {
			host = slowHost
		}
		if err := acquireProxySemaphore(context.Background(), host); err != nil {
			t.Fatal(err)
		}
	}
	slotIsFree := func() bool {
		t.Helper()
		for deadline := time.Now().Add(wait); len(proxySemaphore(slowHost)) == proxyReadConcurrencyPerVolumeServer; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				return false
			}
		}
		return len(proxySemaphore(slowHost)) == proxyReadConcurrencyPerVolumeServer-1
	}

	// The slow server fails while the full one does not answer.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{}, 1)
	go func() { read(ctx, slow, full); done <- struct{}{} }()
	receive(fullAsked, "the request to the full server")
	fail <- struct{}{}
	receive(failed, "the answer of the slow server")
	later, cancelLater := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancelLater()
	if code := read(later, slow, full); code != http.StatusServiceUnavailable {
		t.Errorf("got %d, want 503 for a read that waits for a slot", code)
	}
	if len(fullAsked) > 0 {
		t.Error("a later read went to the full server without a slot as well")
	}
	cancel()
	receive(done, "the end of the first read")
	if !slotIsFree() {
		t.Errorf("%d slots of the slow server are taken after the first read", len(proxySemaphore(slowHost)))
	}

	// The slow server does not answer, and the full one sends the chunk.
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	go func() { read(ctx, slow, full); done <- struct{}{} }()
	receive(fullAsked, "the request to the full server")
	close(answer)
	time.Sleep(100 * time.Millisecond) // the request to the slow server is given up
	if n := len(proxySemaphore(slowHost)); n != proxyReadConcurrencyPerVolumeServer {
		t.Errorf("%d slots of the slow server are taken while the full one sends the chunk", n)
	}
	cancel()
	receive(done, "the end of the second read")
	if !slotIsFree() {
		t.Errorf("%d slots of the slow server are taken after the second read", len(proxySemaphore(slowHost)))
	}
}

// proxyReplicasMaster tells its clients that volume 3 is on every one of hosts.
type proxyReplicasMaster struct {
	master_pb.UnimplementedSeaweedServer
	hosts []string
}

func (m *proxyReplicasMaster) KeepConnected(stream grpc.BidiStreamingServer[master_pb.KeepConnectedRequest, master_pb.KeepConnectedResponse]) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	for _, host := range m.hosts {
		if err := stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{
			Url: host, PublicUrl: host, NewVids: []uint32{3},
		}}); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

// proxyTestMasterClient is a master client that knows hosts as the locations of volume 3.
func proxyTestMasterClient(t *testing.T, hosts []string) *wdclient.MasterClient {
	masterAddr := startFakeMasterServerForLeaderLookup(t, &proxyReplicasMaster{hosts: hosts})
	masterClient := wdclient.NewMasterClient(grpc.WithTransportCredentials(insecure.NewCredentials()), "test", cluster.FilerType,
		pb.ServerAddress("localhost:0"), "", "", *pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"master": masterAddr}))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go masterClient.KeepConnectedToMaster(ctx)
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if locations, _ := masterClient.GetLocations(3); len(locations) == len(hosts) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("volume 3 does not have all locations")
		}
	}
	return masterClient
}

// A read goes on to the next replica. A write is sent once, as its body cannot
// be read again.
func TestProxyToVolumeServerReplicas(t *testing.T) {
	var hits atomic.Int32
	var hosts []string
	for _, status := range []int{http.StatusNotFound, http.StatusOK} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			if r.Method == http.MethodPost {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(status)
		}))
		host := strings.TrimPrefix(server.URL, "http://")
		t.Cleanup(func() {
			server.Close()
			proxySemaphores.Delete(host)
		})
		hosts = append(hosts, host)
	}

	masterClient := proxyTestMasterClient(t, hosts)
	fs := &FilerServer{
		filer:       &filer.Filer{MasterClient: masterClient},
		volumeGuard: security.NewGuard([]string{}, "", 10, "", 10, "", ""),
	}
	for i := 0; i < 20; i++ {
		w := httptest.NewRecorder()
		fs.proxyToVolumeServer(w, httptest.NewRequest(http.MethodGet, "http://filer:8888/?proxyChunkId="+proxyTestFileId, nil), proxyTestFileId)
		if w.Code != http.StatusOK {
			t.Fatalf("read %d got %d although one replica has the chunk", i, w.Code)
		}
	}

	hits.Store(0)
	w := httptest.NewRecorder()
	fs.proxyToVolumeServer(w, httptest.NewRequest(http.MethodPost, "http://filer:8888/?proxyChunkId="+proxyTestFileId, strings.NewReader("chunk")), proxyTestFileId)
	if w.Code != http.StatusInternalServerError || hits.Load() != 1 {
		t.Errorf("write got %d after %d requests, want 500 after 1", w.Code, hits.Load())
	}
}

// A read that breaks off is still counted as a proxied chunk.
func TestProxiedChunkThatBreaksOffIsCounted(t *testing.T) {
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "10")
		io.WriteString(w, "chunk")
	}))
	defer volume.Close()
	host := volume.Listener.Addr().String()
	defer proxySemaphores.Delete(host)
	guard := security.NewGuard([]string{}, "", 0, "", 0, "", "")
	fs := &FilerServer{
		option:      &FilerOption{},
		filer:       &filer.Filer{MasterClient: proxyTestMasterClient(t, []string{host})},
		filerGuard:  guard,
		volumeGuard: guard,
	}
	filerServer := httptest.NewServer(http.HandlerFunc(fs.filerHandler))
	defer filerServer.Close()

	requests := stats.FilerRequestCounter.WithLabelValues(stats.ChunkProxy, "200")
	before := testutil.ToFloat64(requests)
	resp, err := http.Get(filerServer.URL + "/?proxyChunkId=" + proxyTestFileId)
	if err == nil {
		_, err = io.ReadAll(resp.Body)
		resp.Body.Close()
	}
	if err == nil {
		t.Error("the client takes half of the chunk for all of it")
	}
	if counted := testutil.ToFloat64(requests) - before; counted != 1 {
		t.Errorf("counted %v proxied chunks, want 1", counted)
	}
}

func TestProxySemaphore_LimitsConcurrency(t *testing.T) {
	host := "test-volume:8080"
	defer proxySemaphores.Delete(host)

	var running atomic.Int32
	var maxSeen atomic.Int32
	var wg sync.WaitGroup

	// Launch more goroutines than the semaphore allows
	total := proxyReadConcurrencyPerVolumeServer * 3
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := acquireProxySemaphore(context.Background(), host); err != nil {
				t.Errorf("acquire: %v", err)
				return
			}
			defer releaseProxySemaphore(host)

			cur := running.Add(1)
			// Track peak concurrency
			for {
				old := maxSeen.Load()
				if cur <= old || maxSeen.CompareAndSwap(old, cur) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			running.Add(-1)
		}()
	}
	wg.Wait()

	peak := maxSeen.Load()
	if peak > int32(proxyReadConcurrencyPerVolumeServer) {
		t.Fatalf("peak concurrency %d exceeded limit %d", peak, proxyReadConcurrencyPerVolumeServer)
	}
	if peak == 0 {
		t.Fatal("no goroutines ran")
	}
}

func TestProxySemaphore_ContextCancellation(t *testing.T) {
	host := "test-cancel:8080"
	defer proxySemaphores.Delete(host)

	// Fill the semaphore
	for i := 0; i < proxyReadConcurrencyPerVolumeServer; i++ {
		if err := acquireProxySemaphore(context.Background(), host); err != nil {
			t.Fatalf("fill acquire: %v", err)
		}
	}

	// Try to acquire with a cancelled context
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := acquireProxySemaphore(ctx, host)
	if err == nil {
		t.Fatal("expected error from cancelled context")
	}

	// Clean up
	for i := 0; i < proxyReadConcurrencyPerVolumeServer; i++ {
		releaseProxySemaphore(host)
	}
}

func TestProxySemaphore_PerHostIsolation(t *testing.T) {
	hostA := "volume-a:8080"
	hostB := "volume-b:8080"
	defer proxySemaphores.Delete(hostA)
	defer proxySemaphores.Delete(hostB)

	// Fill hostA's semaphore
	for i := 0; i < proxyReadConcurrencyPerVolumeServer; i++ {
		if err := acquireProxySemaphore(context.Background(), hostA); err != nil {
			t.Fatalf("fill hostA: %v", err)
		}
	}

	// hostB should still be acquirable
	if err := acquireProxySemaphore(context.Background(), hostB); err != nil {
		t.Fatalf("hostB should not be blocked by hostA: %v", err)
	}
	releaseProxySemaphore(hostB)

	// Clean up hostA
	for i := 0; i < proxyReadConcurrencyPerVolumeServer; i++ {
		releaseProxySemaphore(hostA)
	}
}

// A read whose client has left must give its slot back at once, even though the
// volume server has not answered: otherwise the abandoned reads of a slow disk
// hold every slot and the reads of clients still waiting queue behind them.
func TestProxyAbandonedReadReleasesSlot(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()

	var arrived atomic.Int32
	var slow atomic.Bool
	slow.Store(true)
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wait := slow.Load() // before arrived, which lets the test clear slow
		arrived.Add(1)
		if wait {
			<-release
		}
	}))
	defer volume.Close()
	defer unblock()
	defer proxySemaphores.Delete(volume.Listener.Addr().String())

	fs := &FilerServer{volumeGuard: security.NewGuard([]string{}, "", 0, "", 0, "", "")}
	filer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fs.proxyToVolumeServerURL(w, r, proxyTestFileId, volume.URL+"/"+proxyTestFileId)
	}))
	defer filer.Close()
	defer unblock()

	get := func(ctx context.Context) (int, error) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, filer.URL, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0, err
		}
		resp.Body.Close()
		return resp.StatusCode, nil
	}

	ctx, leave := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := 0; i < proxyReadConcurrencyPerVolumeServer; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _, _ = get(ctx) }()
	}
	for deadline := time.Now().Add(5 * time.Second); arrived.Load() < proxyReadConcurrencyPerVolumeServer; {
		if time.Now().After(deadline) {
			t.Fatalf("only %d reads reached the volume server", arrived.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	slow.Store(false)
	leave()
	wg.Wait()

	next, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	status, err := get(next)
	if err != nil {
		t.Fatalf("a read waited behind %d reads whose clients had left: %v", proxyReadConcurrencyPerVolumeServer, err)
	}
	if status != http.StatusOK {
		t.Fatalf("read after the abandoned ones: status %d, want %d", status, http.StatusOK)
	}
	if got := arrived.Load(); got != proxyReadConcurrencyPerVolumeServer+1 {
		t.Fatalf("volume server saw %d reads, want %d", got, proxyReadConcurrencyPerVolumeServer+1)
	}
}
