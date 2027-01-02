package weed_server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestInternalErrorWritesTheReadError(t *testing.T) {
	readErr := errors.New("invalid CRC for needle 2a (got 0a1b2c3d, want 4e5f6071), data on disk corrupted: needle data corrupted")
	w := httptest.NewRecorder()
	InternalError(w, httptest.NewRequest(http.MethodGet, "/1,abc", nil), readErr)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("status %d, want 500", w.Code)
	}
	if body := strings.TrimSpace(w.Body.String()); body != `{"error":"`+readErr.Error()+`"}` {
		t.Fatalf("body %q", body)
	}

	w = httptest.NewRecorder()
	InternalError(w, httptest.NewRequest(http.MethodGet, "/1,abc", nil), nil)
	if w.Code != http.StatusInternalServerError || w.Body.Len() != 0 {
		t.Fatalf("without an error: status %d body %q, want a bare 500", w.Code, w.Body.String())
	}

	w = httptest.NewRecorder()
	InternalError(w, httptest.NewRequest(http.MethodHead, "/1,abc", nil), readErr)
	if w.Code != http.StatusInternalServerError || w.Body.Len() != 0 {
		t.Fatalf("on a HEAD request: status %d body %q, want a bare 500", w.Code, w.Body.String())
	}
}

// A HEAD only attempts a metadata-only read, like a GET: a needle up to
// PagedReadLimit is read whole. Demanding metadata only would turn that one
// read into a header read followed by a trailer read. A ranged GET skips the
// payload at any size, since it streams only the range.
func TestShouldAttemptStreamWrite(t *testing.T) {
	for _, tc := range []struct {
		name         string
		method       string
		target       string
		ext          string
		rangeHeader  string
		hasVolume    bool
		wantAttempt  bool
		wantMustMeta bool
		wantRange    bool
	}{
		{"HEAD", http.MethodHead, "/1,abc.jpg", ".jpg", "", true, true, false, false},
		{"GET", http.MethodGet, "/1,abc.jpg", ".jpg", "", true, true, false, false},
		{"ranged GET", http.MethodGet, "/1,abc", "", "bytes=0-99", true, true, false, true},
		{"ranged HEAD", http.MethodHead, "/1,abc", "", "bytes=0-99", true, true, false, false},
		{"ranged GET of a resized image", http.MethodGet, "/1,abc.jpg?width=100", ".jpg", "bytes=0-99", true, false, false, false},
		{"ranged GET to resize, no extension", http.MethodGet, "/1,abc?width=100", "", "bytes=0-99", true, true, false, false},
		{"ranged GET to crop, no extension", http.MethodGet, "/1,abc?crop_x1=0&crop_y1=0&crop_x2=10&crop_y2=10", "", "bytes=0-99", true, true, false, false},
		{"ranged GET with a width on a non-image", http.MethodGet, "/1,abc.bin?width=100", ".bin", "bytes=0-99", true, true, false, true},
		{"ranged GET without a local volume", http.MethodGet, "/1,abc", "", "bytes=0-99", false, false, false, false},
		{"GET of a resized image", http.MethodGet, "/1,abc.jpg?width=100", ".jpg", "", true, false, false, false},
		{"HEAD of a resized image", http.MethodHead, "/1,abc.jpg?width=100", ".jpg", "", true, false, false, false},
		{"HEAD of a cropped image", http.MethodHead, "/1,abc.jpg?crop_x1=0&crop_y1=0&crop_x2=100&crop_y2=100", ".jpg", "", true, false, false, false},
		{"HEAD without a local volume", http.MethodHead, "/1,abc.jpg", ".jpg", "", false, false, false, false},
	} {
		r := httptest.NewRequest(tc.method, tc.target, nil)
		if tc.rangeHeader != "" {
			r.Header.Set("Range", tc.rangeHeader)
		}
		attempt, mustMeta, hasRange := shouldAttemptStreamWrite(tc.hasVolume, tc.ext, r)
		if attempt != tc.wantAttempt || mustMeta != tc.wantMustMeta || hasRange != tc.wantRange {
			t.Errorf("%s: attempt %v, must be metadata only %v, range %v; want %v, %v, %v",
				tc.name, attempt, mustMeta, hasRange, tc.wantAttempt, tc.wantMustMeta, tc.wantRange)
		}
	}
}

func TestNotModifiedChecksIfNoneMatchFirst(t *testing.T) {
	const etag = "353dd8be"
	const lastModified = 1700000000
	before := time.Unix(lastModified-60, 0).UTC().Format(http.TimeFormat)
	after := time.Unix(lastModified+60, 0).UTC().Format(http.TimeFormat)

	tests := []struct {
		name    string
		headers [][2]string
		want    bool
	}{
		{"matching etag", [][2]string{{"If-None-Match", `"353dd8be"`}}, true},
		{"weak etag", [][2]string{{"If-None-Match", `W/"353dd8be"`}}, true},
		{"etag in a list", [][2]string{{"If-None-Match", `"x", "353dd8be"`}}, true},
		{"star", [][2]string{{"If-None-Match", `*`}}, true},
		{"other etag", [][2]string{{"If-None-Match", `"x"`}}, false},
		{"etag across repeated lines", [][2]string{{"If-None-Match", `"x"`}, {"If-None-Match", `"353dd8be"`}}, true},
		{"comma inside quotes", [][2]string{{"If-None-Match", `"353dd8be,old"`}}, false},
		{"other etag ignores If-Modified-Since", [][2]string{{"If-None-Match", `"x"`}, {"If-Modified-Since", after}}, false},
		{"empty If-None-Match ignores If-Modified-Since", [][2]string{{"If-None-Match", ``}, {"If-Modified-Since", after}}, false},
		{"not modified since", [][2]string{{"If-Modified-Since", after}}, true},
		{"modified since", [][2]string{{"If-Modified-Since", before}}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/3,01637037d6", nil)
			for _, kv := range tt.headers {
				r.Header.Add(kv[0], kv[1])
			}
			if got := notModified(r, etag, lastModified); got != tt.want {
				t.Errorf("notModified = %v, want %v", got, tt.want)
			}
		})
	}
}

type proxyTestMaster struct {
	master_pb.UnimplementedSeaweedServer
	lookup func(context.Context, *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error)
}

func (m *proxyTestMaster) LookupVolume(ctx context.Context, req *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	return m.lookup(ctx, req)
}

func newProxyTestHTTPServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// A gRPC client of an earlier test may redial this port, and net/http hands
	// its HTTP/2 preface to the handler as a PRI request.
	requestsOnly := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "PRI" {
			w.WriteHeader(http.StatusHTTPVersionNotSupported)
			return
		}
		handler.ServeHTTP(w, r)
	})
	server := &httptest.Server{Listener: listener, Config: &http.Server{Handler: requestsOnly}}
	server.Start()
	t.Cleanup(server.Close)
	return server
}

type proxyTestResponseWriter struct {
	http.ResponseWriter
	statusWritten chan struct{}
}

func (w proxyTestResponseWriter) WriteHeader(status int) {
	w.ResponseWriter.WriteHeader(status)
	w.statusWritten <- struct{}{}
}

func newProxyTestVolumeServer(t *testing.T, volumeID string, locations []*master_pb.Location, lookupErr error) *VolumeServer {
	t.Helper()
	operation.InvalidateVolumeIdLocationCache(volumeID)
	t.Cleanup(func() { operation.InvalidateVolumeIdLocationCache(volumeID) })
	vs := &VolumeServer{
		store:          &storage.Store{Ip: "192.0.2.10", Port: 8080},
		ReadMode:       "proxy",
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	vs.setCurrentMaster(newProxyTestMaster(t, locations, lookupErr))
	return vs
}

func newProxyTestMaster(t *testing.T, locations []*master_pb.Location, lookupErr error) pb.ServerAddress {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	masterAddress := pb.NewServerAddress("127.0.0.1", 9333, listener.Addr().(*net.TCPAddr).Port)
	pb.InvalidateGrpcConnection(masterAddress.ToGrpcAddress())
	masterServer := grpc.NewServer()
	master_pb.RegisterSeaweedServer(masterServer, &proxyTestMaster{lookup: func(_ context.Context, req *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
		if lookupErr != nil {
			return nil, lookupErr
		}
		if len(req.VolumeOrFileIds) == 0 {
			return nil, errors.New("lookup request contains no volume IDs")
		}
		return &master_pb.LookupVolumeResponse{VolumeIdLocations: []*master_pb.LookupVolumeResponse_VolumeIdLocation{{
			VolumeOrFileId: req.VolumeOrFileIds[0],
			Locations:      locations,
		}}}, nil
	}})
	go func() {
		_ = masterServer.Serve(listener)
	}()
	t.Cleanup(func() {
		pb.InvalidateGrpcConnection(masterAddress.ToGrpcAddress())
		masterServer.Stop()
	})
	return masterAddress
}

func TestProxyReqToTargetServerPreservesMethodAndResponse(t *testing.T) {
	const volumeID = "849300101"
	type observedRequest struct {
		method       string
		rangeHeader  string
		ifNoneMatch  string
		ifModifiedAt string
		header       http.Header
	}
	observed := make(chan observedRequest, 2)
	peer := newProxyTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		observed <- observedRequest{
			method:       r.Method,
			rangeHeader:  r.Header.Get("Range"),
			ifNoneMatch:  r.Header.Get("If-None-Match"),
			ifModifiedAt: r.Header.Get("If-Modified-Since"),
			header:       r.Header.Clone(),
		}
		w.Header().Set("ETag", `"peer-etag"`)
		w.Header().Set("Content-Range", "bytes 0-3/10")
		w.Header().Set("X-Peer-Header", "preserved")
		w.Header().Set("Keep-Alive", "timeout=5")
		w.Header().Set("X-Resp-Marker", "private")
		w.Header()["Connection"] = []string{"keep-alive, X-Resp-Marker"}
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, "data")
	}))

	remoteAddress := strings.TrimPrefix(peer.URL, "http://")
	vs := newProxyTestVolumeServer(t, volumeID, []*master_pb.Location{{Url: remoteAddress}}, nil)

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			r := httptest.NewRequest(method, "/"+volumeID+",abcdef", nil)
			r.Header.Set("Range", "bytes=0-3")
			r.Header.Set("If-None-Match", `"client-etag"`)
			r.Header.Set("If-Modified-Since", "Wed, 21 Oct 2015 07:28:00 GMT")
			r.Header.Set("Connection", "keep-alive, X-Hop-Marker")
			r.Header.Set("Keep-Alive", "timeout=5")
			r.Header.Set("Upgrade", "h2c")
			r.Header.Set("Te", "trailers")
			r.Header.Set("X-Hop-Marker", "private")
			r.Header.Set("Proxy-Connection", "keep-alive")
			r.Header.Set("Proxy-Authorization", "Basic cHJveHk6c2VjcmV0")
			w := httptest.NewRecorder()
			vs.proxyReqToTargetServer(w, r)

			var got observedRequest
			select {
			case got = <-observed:
			case <-time.After(2 * time.Second):
				t.Fatalf("peer did not receive the proxied request; proxy status %d", w.Code)
			}
			if got.method != method {
				t.Errorf("peer received method %q, want %q", got.method, method)
			}
			if got.rangeHeader != "bytes=0-3" || got.ifNoneMatch != `"client-etag"` || got.ifModifiedAt != "Wed, 21 Oct 2015 07:28:00 GMT" {
				t.Errorf("peer received conditional/range headers %+v", got)
			}
			for _, dropped := range []string{"Connection", "Keep-Alive", "Upgrade", "Te", "X-Hop-Marker", "Proxy-Connection", "Proxy-Authorization"} {
				if got.header.Get(dropped) != "" {
					t.Errorf("hop-by-hop header %s reached the replica: %v", dropped, got.header)
				}
			}
			if w.Code != http.StatusPartialContent {
				t.Errorf("status %d, want %d", w.Code, http.StatusPartialContent)
			}
			if w.Header().Get("ETag") != `"peer-etag"` || w.Header().Get("Content-Range") != "bytes 0-3/10" || w.Header().Get("X-Peer-Header") != "preserved" {
				t.Errorf("peer response headers were not preserved: %v", w.Header())
			}
			for _, dropped := range []string{"Connection", "Keep-Alive", "X-Resp-Marker"} {
				if w.Header().Get(dropped) != "" {
					t.Errorf("hop-by-hop response header %s reached the client: %v", dropped, w.Header())
				}
			}
			wantBody := "data"
			if method == http.MethodHead {
				wantBody = ""
			}
			if gotBody := w.Body.String(); gotBody != wantBody {
				t.Errorf("response body %q, want %q", gotBody, wantBody)
			}
		})
	}
}

// The answer of a server that breaks off must not reach the client as a shorter
// file. A compressed one is decompressed on the way, and has no length then.
func TestProxiedReadThatBreaksOffFails(t *testing.T) {
	const volumeID = "849300114"
	content := make([]byte, 256*1024)
	rand.New(rand.NewSource(1)).Read(content)
	compressed, err := util.GzipData(content)
	require.NoError(t, err)
	peer := newProxyTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Length", strconv.Itoa(len(compressed)))
		_, _ = w.Write(compressed[:len(compressed)/2])
		panic(http.ErrAbortHandler)
	}))
	vs := newProxyTestVolumeServer(t, volumeID, []*master_pb.Location{{Url: strings.TrimPrefix(peer.URL, "http://")}}, nil)
	front := newProxyTestHTTPServer(t, http.HandlerFunc(vs.proxyReqToTargetServer))

	client := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	defer client.CloseIdleConnections()
	response, err := client.Get(front.URL + "/" + volumeID + ",abcdef")
	require.NoError(t, err)
	defer response.Body.Close()
	got, err := io.ReadAll(response.Body)
	require.Error(t, err, "status %d, the client takes %d of %d bytes for the whole file", response.StatusCode, len(got), len(content))
}

func TestProxyReqToTargetServerSkipsInvalidLocation(t *testing.T) {
	const volumeID = "849300103"
	peer := newProxyTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
	}))
	remoteAddress := strings.TrimPrefix(peer.URL, "http://")

	t.Run("falls back past invalid entries", func(t *testing.T) {
		vs := newProxyTestVolumeServer(t, volumeID, []*master_pb.Location{
			{Url: ""},
			{Url: "http://[::1"},
			{Url: remoteAddress},
		}, nil)
		// proxyReqToTargetServer shuffles multiple locations; repeat so invalid
		// entries are exercised ahead of remoteAddress.
		for i := range 30 {
			r := httptest.NewRequest(http.MethodGet, "/"+volumeID+",abcdef", nil)
			w := httptest.NewRecorder()
			vs.proxyReqToTargetServer(w, r)
			if w.Code != http.StatusOK || w.Body.String() != "ok" {
				t.Fatalf("attempt %d: proxy status=%d body=%q, want 200 %q", i, w.Code, w.Body.String(), "ok")
			}
		}
	})

	t.Run("returns 404 when only location has empty host", func(t *testing.T) {
		vs := newProxyTestVolumeServer(t, volumeID, []*master_pb.Location{{Url: ""}}, nil)
		r := httptest.NewRequest(http.MethodGet, "/"+volumeID+",abcdef", nil)
		w := httptest.NewRecorder()
		vs.proxyReqToTargetServer(w, r)
		if w.Code != http.StatusNotFound {
			t.Fatalf("proxy status=%d, want 404", w.Code)
		}
	})
}

func TestProxyReqToTargetServerCancelsUpstreamWithInboundRequest(t *testing.T) {
	const volumeID = "849300102"
	peerStarted := make(chan struct{})
	peerCanceled := make(chan struct{})
	releasePeer := make(chan struct{})
	var releasePeerOnce sync.Once
	peer := newProxyTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(peerStarted)
		select {
		case <-r.Context().Done():
			close(peerCanceled)
		case <-releasePeer:
		}
	}))
	defer releasePeerOnce.Do(func() { close(releasePeer) })

	remoteAddress := strings.TrimPrefix(peer.URL, "http://")
	vs := newProxyTestVolumeServer(t, volumeID, []*master_pb.Location{{Url: remoteAddress}}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := httptest.NewRequest(http.MethodGet, "/"+volumeID+",abcdef", nil).WithContext(ctx)
	w := httptest.NewRecorder()
	proxyDone := make(chan struct{})
	go func() {
		vs.proxyReqToTargetServer(w, r)
		close(proxyDone)
	}()

	select {
	case <-peerStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("peer did not receive the proxied request")
	}
	cancel()
	select {
	case <-peerCanceled:
	case <-time.After(time.Second):
		t.Error("canceling the inbound request did not cancel the peer request")
	}
	releasePeerOnce.Do(func() { close(releasePeer) })
	select {
	case <-proxyDone:
	case <-time.After(2 * time.Second):
		t.Error("proxy handler did not finish after inbound cancellation")
	}
}

func TestProxyReqToTargetServerCancelsUpstreamBodyReadWithInboundRequest(t *testing.T) {
	const volumeID = "849300106"
	peerCanceled := make(chan struct{})
	releasePeer := make(chan struct{})
	var releasePeerOnce sync.Once
	peer := newProxyTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
			close(peerCanceled)
		case <-releasePeer:
		}
	}))
	defer releasePeerOnce.Do(func() { close(releasePeer) })

	remoteAddress := strings.TrimPrefix(peer.URL, "http://")
	vs := newProxyTestVolumeServer(t, volumeID, []*master_pb.Location{{Url: remoteAddress}}, nil)
	r := httptest.NewRequest(http.MethodGet, "/"+volumeID+",abcdef", nil)
	ctx, cancel := context.WithCancel(r.Context())
	r = r.WithContext(ctx)
	recorder := httptest.NewRecorder()
	statusWritten := make(chan struct{}, 1)
	w := proxyTestResponseWriter{ResponseWriter: recorder, statusWritten: statusWritten}
	proxyDone := make(chan struct{})
	go func() {
		vs.proxyReqToTargetServer(w, r)
		close(proxyDone)
	}()

	select {
	case <-statusWritten:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("proxy did not receive the peer response headers")
	}
	cancel()
	select {
	case <-peerCanceled:
	case <-time.After(time.Second):
		t.Error("canceling the inbound request did not cancel the peer response body")
	}
	releasePeerOnce.Do(func() { close(releasePeer) })
	select {
	case <-proxyDone:
	case <-time.After(2 * time.Second):
		t.Error("proxy handler did not finish reading after inbound cancellation")
	}
}

func TestProxyReqToTargetServerDistinguishesLookupFailureFromNoLocation(t *testing.T) {
	t.Run("cancelled request skips the lookup error response", func(t *testing.T) {
		const volumeID = "849300107"
		vs := newProxyTestVolumeServer(t, volumeID, nil, nil)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		w := httptest.NewRecorder()
		vs.proxyReqToTargetServer(w, httptest.NewRequest(http.MethodGet, "/"+volumeID+",abcdef", nil).WithContext(ctx))
		if w.Code != http.StatusOK {
			t.Errorf("status %d, want no response written for a cancelled request", w.Code)
		}
	})

	t.Run("master lookup failure is internal error", func(t *testing.T) {
		const volumeID = "849300103"
		vs := newProxyTestVolumeServer(t, volumeID, nil, status.Error(codes.Unavailable, "master unavailable"))
		w := httptest.NewRecorder()
		vs.proxyReqToTargetServer(w, httptest.NewRequest(http.MethodGet, "/"+volumeID+",abcdef", nil))
		if w.Code != http.StatusInternalServerError {
			t.Errorf("status %d, want %d", w.Code, http.StatusInternalServerError)
		}
		if got := w.Header().Get("X-Volume-Not-Local"); got != "" {
			t.Errorf("a failed lookup must not mark the volume as not local: %q", got)
		}
	})

	t.Run("master lookup failure in redirect mode is not a no-location answer", func(t *testing.T) {
		const volumeID = "849300111"
		vs := newProxyTestVolumeServer(t, volumeID, nil, status.Error(codes.Unavailable, "master unavailable"))
		vs.ReadMode = "redirect"
		w := httptest.NewRecorder()
		vs.proxyReqToTargetServer(w, httptest.NewRequest(http.MethodGet, "/"+volumeID+",abcdef", nil))
		if w.Code != http.StatusNotFound {
			t.Errorf("status %d, want %d", w.Code, http.StatusNotFound)
		}
		// A failed lookup is a volume-level 404, not a missing needle: mark it
		// not-local (another server may hold the volume), never no-location.
		if got := w.Header().Get("X-Volume-Not-Local"); got != "true" {
			t.Errorf("a failed lookup in redirect mode: X-Volume-Not-Local = %q, want %q", got, "true")
		}
	})

	for _, tc := range []struct {
		name      string
		locations []*master_pb.Location
	}{
		{name: "lookup returned no replica locations"},
		{name: "only local replica is not a usable proxy target", locations: []*master_pb.Location{{Url: "192.0.2.10:8080"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			volumeID := "84930010"
			if tc.name == "lookup returned no replica locations" {
				volumeID += "4"
			} else {
				volumeID += "5"
			}
			vs := newProxyTestVolumeServer(t, volumeID, tc.locations, nil)
			w := httptest.NewRecorder()
			vs.proxyReqToTargetServer(w, httptest.NewRequest(http.MethodGet, "/"+volumeID+",abcdef", nil))
			if w.Code != http.StatusNotFound {
				t.Errorf("status %d, want %d", w.Code, http.StatusNotFound)
			}
			if got := w.Header().Get("X-Volume-Not-Local"); got != "no-location" {
				t.Errorf("no other server has the volume: X-Volume-Not-Local = %q, want %q", got, "no-location")
			}
		})
	}
}

// A volume mounted here after GetOrHeadHandler found it absent must not be
// reported as "no server has it": it is marked not-local only, never
// no-location, so a replicating client keeps the 404 ambiguous rather than
// taking it for a missing needle.
func TestProxyReqToTargetServerMarksALocallyMountedVolumeNotLocalOnly(t *testing.T) {
	const volumeID = "849300112"
	vs := newProxyTestVolumeServer(t, volumeID, []*master_pb.Location{{Url: "192.0.2.10:8080"}}, nil)

	store := storage.NewStore(nil, "192.0.2.10", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{t.TempDir()}, []int32{10}, []util.MinFreeSpace{{}}, "",
		storage.NeedleMapInMemory, []types.DiskType{types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(store.Close)
	vid, err := needle.NewVolumeId(volumeID)
	require.NoError(t, err)
	require.NoError(t, store.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
	vs.store = store

	w := httptest.NewRecorder()
	vs.proxyReqToTargetServer(w, httptest.NewRequest(http.MethodGet, "/"+volumeID+",abcdef", nil))
	if w.Code != http.StatusNotFound {
		t.Fatalf("status %d, want %d", w.Code, http.StatusNotFound)
	}
	if got := w.Header().Get("X-Volume-Not-Local"); got != "true" {
		t.Errorf("a volume held locally: X-Volume-Not-Local = %q, want %q", got, "true")
	}
}

// Locations are cached for minutes. A read forwarded to a server that is down, or
// from which the volume has moved, is answered by another replica or by the
// server that the master lists then. A 404 for the file itself is the answer.
func TestProxiedReadFollowsTheVolume(t *testing.T) {
	const volumeID = "849300109"
	down := fmt.Sprintf("http://127.0.0.1:%d", refusedPort)
	asked := make(map[string]int)
	peer := func(name string, code int, notLocal bool) string {
		server := newProxyTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			asked[name]++
			if notLocal {
				w.Header().Set("X-Volume-Not-Local", "true")
			}
			w.WriteHeader(code)
			_, _ = io.WriteString(w, name)
		}))
		return server.URL
	}
	holder, moved, empty := peer("holder", http.StatusOK, false), peer("moved", http.StatusNotFound, true), peer("empty", http.StatusNotFound, false)
	// a file can be stored with any header
	marked := peer("marked", http.StatusOK, true)

	for _, tc := range []struct {
		name           string
		cached, listed []string
		status         int
		body           string
		notLocal       string
	}{
		{name: "a replica is down", cached: []string{down, holder}, listed: []string{holder}, status: http.StatusOK, body: "holder"},
		{name: "a replica has moved", cached: []string{moved, holder}, listed: []string{holder}, status: http.StatusOK, body: "holder"},
		{name: "the volume has moved", cached: []string{moved}, listed: []string{holder}, status: http.StatusOK, body: "holder"},
		{name: "the server is down, the volume is elsewhere", cached: []string{down}, listed: []string{holder}, status: http.StatusOK, body: "holder"},
		{name: "the file has the header", cached: []string{marked}, listed: []string{moved}, status: http.StatusOK, body: "marked", notLocal: "true"},
		{name: "the file does not exist", cached: []string{empty}, listed: []string{holder}, status: http.StatusNotFound, body: "empty"},
		{name: "the listed server answers a marked 404", cached: []string{moved}, listed: []string{moved}, status: http.StatusNotFound, notLocal: "true"},
		{name: "every server is down", cached: []string{down}, listed: []string{down}, status: http.StatusInternalServerError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			locations := func(urls []string) (list []*master_pb.Location) {
				for _, u := range urls {
					list = append(list, &master_pb.Location{Url: strings.TrimPrefix(u, "http://")})
				}
				return list
			}
			// the order of the replicas is random
			for range 8 {
				clear(asked)
				vs := newProxyTestVolumeServer(t, volumeID, locations(tc.cached), nil)
				if _, err := operation.LookupVolumeId(vs.GetMaster, vs.grpcDialOption, volumeID); err != nil {
					t.Fatal(err)
				}
				vs.setCurrentMaster(newProxyTestMaster(t, locations(tc.listed), nil))

				vs.ReadMode = "redirect"
				w := httptest.NewRecorder()
				vs.proxyReqToTargetServer(w, httptest.NewRequest(http.MethodGet, "/"+volumeID+",abcdef", nil))
				if want := tc.listed[0] + "/" + volumeID + ",abcdef?proxied=true"; w.Header().Get("Location") != want {
					t.Errorf("redirect to %q, want %q", w.Header().Get("Location"), want)
				}

				vs.ReadMode = "proxy"
				w = httptest.NewRecorder()
				vs.proxyReqToTargetServer(w, httptest.NewRequest(http.MethodGet, "/"+volumeID+",abcdef", nil))
				if w.Code != tc.status || w.Body.String() != tc.body {
					t.Fatalf("answer %d %q, want %d %q (asked %v)", w.Code, w.Body.String(), tc.status, tc.body, asked)
				}
				if got := w.Header().Get("X-Volume-Not-Local"); got != tc.notLocal {
					t.Errorf("X-Volume-Not-Local = %q, want %q (headers %v)", got, tc.notLocal, w.Header())
				}
				for name, times := range asked {
					if times > 1 {
						t.Errorf("%s was asked %d times", name, times)
					}
				}
			}
		})
	}
}

// A peer answering a marked 404 leaves the volume's location unknown while the
// master still lists it. Once a refreshed lookup returns no location at all,
// the 404 is the master's no-location answer.
func TestProxiedReadMarksNoLocationOnlyWhenMasterListsNoServer(t *testing.T) {
	const volumeID = "849300113"
	peer := newProxyTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Volume-Not-Local", "true")
		w.WriteHeader(http.StatusNotFound)
	}))
	remoteAddress := strings.TrimPrefix(peer.URL, "http://")

	t.Run("listed peer answers a marked 404", func(t *testing.T) {
		vs := newProxyTestVolumeServer(t, volumeID, []*master_pb.Location{{Url: remoteAddress}}, nil)
		if _, err := operation.LookupVolumeId(vs.GetMaster, vs.grpcDialOption, volumeID); err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		vs.proxyReqToTargetServer(w, httptest.NewRequest(http.MethodGet, "/"+volumeID+",abcdef", nil))
		if w.Code != http.StatusNotFound {
			t.Fatalf("status %d, want %d", w.Code, http.StatusNotFound)
		}
		if got := w.Header().Get("X-Volume-Not-Local"); got != "true" {
			t.Errorf("listed target exhausted: X-Volume-Not-Local = %q, want %q", got, "true")
		}
	})

	t.Run("refreshed lookup finds no location", func(t *testing.T) {
		vs := newProxyTestVolumeServer(t, volumeID, []*master_pb.Location{{Url: remoteAddress}}, nil)
		if _, err := operation.LookupVolumeId(vs.GetMaster, vs.grpcDialOption, volumeID); err != nil {
			t.Fatal(err)
		}
		vs.setCurrentMaster(newProxyTestMaster(t, nil, nil))
		w := httptest.NewRecorder()
		vs.proxyReqToTargetServer(w, httptest.NewRequest(http.MethodGet, "/"+volumeID+",abcdef", nil))
		if w.Code != http.StatusNotFound {
			t.Fatalf("status %d, want %d", w.Code, http.StatusNotFound)
		}
		if got := w.Header().Get("X-Volume-Not-Local"); got != "no-location" {
			t.Errorf("master lists no server: X-Volume-Not-Local = %q, want %q", got, "no-location")
		}
	})

	t.Run("lookup returns no location", func(t *testing.T) {
		vs := newProxyTestVolumeServer(t, volumeID, nil, nil)
		w := httptest.NewRecorder()
		vs.proxyReqToTargetServer(w, httptest.NewRequest(http.MethodGet, "/"+volumeID+",abcdef", nil))
		if w.Code != http.StatusNotFound {
			t.Fatalf("status %d, want %d", w.Code, http.StatusNotFound)
		}
		if got := w.Header().Get("X-Volume-Not-Local"); got != "no-location" {
			t.Errorf("master lists no location: X-Volume-Not-Local = %q, want %q", got, "no-location")
		}
	})
}

// Only this server itself is left out, not one whose address ends like its own.
func TestLookupReadTargetsLeavesOutThisServer(t *testing.T) {
	const volumeID = "849300110"
	vs := newProxyTestVolumeServer(t, volumeID, []*master_pb.Location{{Url: "92.0.2.10:8080"}, {Url: "192.0.2.10:8080"}}, nil)
	vs.store.Ip, vs.store.Port = "92.0.2.10", 8080
	targets, listed, err := vs.lookupReadTargets(context.Background(), needle.VolumeId(849300110))
	if err != nil || !listed || len(targets) != 1 || targets[0].Host != "192.0.2.10:8080" {
		t.Errorf("targets %v, this server listed %t, %v, want the other server", targets, listed, err)
	}
}

// A redirect asks the holder for what the client asked, proxied=true stopping a
// second hop.
func TestRedirectKeepsPathAndQuery(t *testing.T) {
	const volumeID = "849300108"
	vs := newProxyTestVolumeServer(t, volumeID, []*master_pb.Location{{Url: "192.0.2.20:8080"}}, nil)
	vs.ReadMode = "redirect"

	for _, tc := range []struct{ target, want string }{
		{",01637037d6", ",01637037d6?proxied=true"},
		{",01637037d6.jpg?jwt=a.b.c&width=50&proxied=false", ",01637037d6.jpg?jwt=a.b.c&proxied=true&width=50"},
		{"/01637037d6/my%20photo%23.jpg?dl=true", "/01637037d6/my%20photo%23.jpg?dl=true&proxied=true"},
	} {
		w := httptest.NewRecorder()
		vs.proxyReqToTargetServer(w, httptest.NewRequest(http.MethodGet, "/"+volumeID+tc.target, nil))
		if want := "http://192.0.2.20:8080/" + volumeID + tc.want; w.Code != http.StatusMovedPermanently || w.Header().Get("Location") != want {
			t.Errorf("%s: status %d Location %q, want 301 %q", tc.target, w.Code, w.Header().Get("Location"), want)
		}
	}
}

// A request that already carries proxied=true must not be proxied again: a
// stale lookup pointing at servers that already answered would otherwise
// bounce the read between them until the client gives up.
func TestGetOrHeadHandlerDoesNotReproxyAProxiedRequest(t *testing.T) {
	const volumeID = "849300106"
	peer := newProxyTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("a proxied request must not be forwarded again")
	}))
	remoteAddress := strings.TrimPrefix(peer.URL, "http://")
	vs := newProxyTestVolumeServer(t, volumeID, []*master_pb.Location{{Url: remoteAddress}}, nil)
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")

	w := httptest.NewRecorder()
	vs.GetOrHeadHandler(w, httptest.NewRequest(http.MethodGet, "/"+volumeID+",01637037d6?proxied=true", nil))
	if w.Code != http.StatusNotFound || w.Header().Get("X-Volume-Not-Local") != "true" {
		t.Errorf("status %d, headers %v, want %d and X-Volume-Not-Local: true", w.Code, w.Header(), http.StatusNotFound)
	}
}

func TestGetOrHeadHandlerRangeOnCompressedNeedleServesDecodedBytes(t *testing.T) {
	dir := t.TempDir()
	store := storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{dir}, []int32{10}, []util.MinFreeSpace{{}}, "",
		storage.NeedleMapInMemory, []types.DiskType{types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-store.NewVolumesChan:
			case <-store.DeletedVolumesChan:
			case <-store.NewEcShardsChan:
			case <-store.DeletedEcShardsChan:
			case <-store.StateUpdateChan:
			case <-done:
				return
			}
		}
	}()
	t.Cleanup(func() {
		store.Close()
		close(done)
	})
	if err := store.AddVolume(1, "", storage.NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatalf("add volume: %v", err)
	}

	plain := []byte(strings.Repeat("the quick brown fox jumps over the lazy dog\n", 200))
	compressed, err := util.GzipData(plain)
	if err != nil {
		t.Fatalf("gzip: %v", err)
	}
	n := &needle.Needle{Id: 1, Cookie: 0x1234, Data: compressed}
	n.SetIsCompressed()
	n.Checksum = needle.NewCRC(n.Data)
	if _, err := store.WriteVolumeNeedle(1, n, true, false); err != nil {
		t.Fatalf("write needle: %v", err)
	}
	vs := &VolumeServer{store: store, ReadMode: "local", guard: security.NewGuard(nil, "", 0, "", 0, "", "")}

	serve := func(method, rangeHeader string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "/1,0100001234", nil)
		r.Header.Set("Accept-Encoding", "gzip")
		if rangeHeader != "" {
			r.Header.Set("Range", rangeHeader)
		}
		w := httptest.NewRecorder()
		vs.GetOrHeadHandler(w, r)
		return w
	}

	// A range is over the decoded bytes, even past the compressed size.
	start, end := len(compressed)+10, len(compressed)+69
	w := serve(http.MethodGet, fmt.Sprintf("bytes=%d-%d", start, end))
	if w.Code != http.StatusPartialContent {
		t.Fatalf("ranged GET status %d, want 206", w.Code)
	}
	if ce := w.Header().Get("Content-Encoding"); ce != "" {
		t.Fatalf("ranged GET Content-Encoding %q, want none", ce)
	}
	if want := fmt.Sprintf("bytes %d-%d/%d", start, end, len(plain)); w.Header().Get("Content-Range") != want {
		t.Fatalf("ranged GET Content-Range %q, want %q", w.Header().Get("Content-Range"), want)
	}
	if got := w.Body.String(); got != string(plain[start:end+1]) {
		t.Fatalf("ranged GET body %q, want %q", got, plain[start:end+1])
	}

	w = serve(http.MethodHead, "bytes=0-9")
	if ce := w.Header().Get("Content-Encoding"); ce != "" {
		t.Fatalf("ranged HEAD Content-Encoding %q, want none", ce)
	}
	if cl := w.Header().Get("Content-Length"); cl != strconv.Itoa(len(plain)) {
		t.Fatalf("ranged HEAD Content-Length %s, want %d", cl, len(plain))
	}

	// A whole read still passes the stored gzip through.
	w = serve(http.MethodGet, "")
	if w.Code != http.StatusOK || w.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("whole GET status %d Content-Encoding %q, want 200 gzip", w.Code, w.Header().Get("Content-Encoding"))
	}
	if !bytes.Equal(w.Body.Bytes(), compressed) {
		t.Fatalf("whole GET body is not the stored gzip")
	}
}

// A needle marked compressed whose data does not decompress is served as
// stored, as by the Rust server.
func TestGetOrHeadHandlerServesStoredBytesWhenDecompressionFails(t *testing.T) {
	store := storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{t.TempDir()}, []int32{10}, []util.MinFreeSpace{{}}, "",
		storage.NeedleMapInMemory, []types.DiskType{types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(store.Close)
	require.NoError(t, store.AddVolume(1, "", storage.NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))

	compressed, err := util.GzipData([]byte(strings.Repeat("the quick brown fox ", 100)))
	require.NoError(t, err)
	stored := compressed[:len(compressed)-10]
	n := &needle.Needle{Id: 1, Cookie: 0x1234, Data: stored}
	n.SetIsCompressed()
	n.Checksum = needle.NewCRC(n.Data)
	_, err = store.WriteVolumeNeedle(1, n, true, false)
	require.NoError(t, err)
	vs := &VolumeServer{store: store, ReadMode: "local", guard: security.NewGuard(nil, "", 0, "", 0, "", "")}

	for _, tc := range []struct {
		name, path, acceptEncoding, rangeHeader string
		code                                    int
		contentEncoding                         string
		body                                    []byte
	}{
		{"whole read", "/1,0100001234", "", "", http.StatusOK, "", stored},
		{"range", "/1,0100001234", "gzip", "bytes=0-9", http.StatusPartialContent, "", stored[:10]},
		{"image resize", "/1,0100001234.jpg?width=10", "", "", http.StatusOK, "", stored},
		{"gzip passthrough", "/1,0100001234", "gzip", "", http.StatusOK, "gzip", stored},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, tc.path, nil)
			if tc.acceptEncoding != "" {
				r.Header.Set("Accept-Encoding", tc.acceptEncoding)
			}
			if tc.rangeHeader != "" {
				r.Header.Set("Range", tc.rangeHeader)
			}
			w := httptest.NewRecorder()
			vs.GetOrHeadHandler(w, r)
			require.Equal(t, tc.code, w.Code)
			require.Equal(t, tc.contentEncoding, w.Header().Get("Content-Encoding"))
			require.Equal(t, tc.body, w.Body.Bytes())
		})
	}
}

// A 404 for a needle that is not in a volume this server holds is about the
// file, not the volume, and is unmarked. A server in -readMode=local that does
// not hold the volume marks its 404 X-Volume-Not-Local: true, which says only
// that this server lacks the volume, not that no other server has it.
func TestGetOrHeadHandlerLocal404Headers(t *testing.T) {
	store := storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{t.TempDir()}, []int32{10}, []util.MinFreeSpace{{}}, "",
		storage.NeedleMapInMemory, []types.DiskType{types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(store.Close)
	require.NoError(t, store.AddVolume(1, "", storage.NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))

	stored := &needle.Needle{Id: 1, Cookie: 0x1234, Data: []byte("data")}
	stored.Checksum = needle.NewCRC(stored.Data)
	_, err := store.WriteVolumeNeedle(1, stored, true, false)
	require.NoError(t, err)

	vs := &VolumeServer{store: store, ReadMode: "proxy", guard: security.NewGuard(nil, "", 0, "", 0, "", "")}

	for _, tc := range []struct{ name, path string }{
		{"missing needle", "/1,0200001234"},
		{"cookie mismatch", "/1,0100009999"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			vs.GetOrHeadHandler(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if w.Code != http.StatusNotFound {
				t.Fatalf("status %d, want %d", w.Code, http.StatusNotFound)
			}
			if got := w.Header().Get("X-Volume-Not-Local"); got != "" {
				t.Errorf("a needle 404 must not carry X-Volume-Not-Local: %q", got)
			}
		})
	}

	t.Run("volume not held in read mode local", func(t *testing.T) {
		local := &VolumeServer{store: store, ReadMode: "local", guard: security.NewGuard(nil, "", 0, "", 0, "", "")}
		w := httptest.NewRecorder()
		local.GetOrHeadHandler(w, httptest.NewRequest(http.MethodGet, "/2,0100001234", nil))
		if w.Code != http.StatusNotFound {
			t.Fatalf("status %d, want %d", w.Code, http.StatusNotFound)
		}
		if got := w.Header().Get("X-Volume-Not-Local"); got != "true" {
			t.Errorf("a local-mode server not holding the volume: X-Volume-Not-Local = %q, want %q", got, "true")
		}
	})
}

// Data that expands past what the server holds in memory is refused, and a
// client that takes gzip gets it as it is stored.
func TestReadOfDataThatExpandsTooMuch(t *testing.T) {
	vs := newUploadLimitVolumeServer(0, 0, 0)
	vs.store = newTraversalTestStore(t.TempDir())
	t.Cleanup(vs.store.Close)
	_, err := vs.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{VolumeId: 1, Version: uint32(needle.GetCurrentVersion())})
	require.NoError(t, err)
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")

	member, err := util.GzipData(make([]byte, 64<<20))
	require.NoError(t, err)
	data := bytes.Repeat(member, 33)
	for i, manifest := range []bool{false, true} {
		fid := needle.NewFileId(1, uint64(i+1), 1)
		n := &needle.Needle{Id: fid.Key, Cookie: fid.Cookie, Data: data, Checksum: needle.NewCRC(data)}
		n.SetIsCompressed()
		if manifest {
			n.SetIsChunkManifest()
		}
		isUnchanged, err := vs.store.WriteVolumeNeedle(1, n, true, false)
		require.NoError(t, err)
		require.False(t, isUnchanged)

		r := httptest.NewRequest(http.MethodGet, "/"+fid.String(), nil)
		w := httptest.NewRecorder()
		vs.GetOrHeadHandler(w, r)
		require.Equal(t, http.StatusRequestEntityTooLarge, w.Code, "manifest %v", manifest)

		r.Header.Set("Accept-Encoding", "gzip")
		w = httptest.NewRecorder()
		vs.GetOrHeadHandler(w, r)
		require.Equal(t, http.StatusOK, w.Code, "manifest %v", manifest)
		require.True(t, bytes.Equal(data, w.Body.Bytes()), "manifest %v", manifest)
	}
}
