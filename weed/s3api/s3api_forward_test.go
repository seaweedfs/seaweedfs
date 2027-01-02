package s3api

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
)

// forwardingMaster knows which filer group has a bucket and the gateways of each.
type forwardingMaster struct {
	master_pb.SeaweedClient
	buckets  map[string]string
	gateways map[string][]string
	isDown   atomic.Bool
	asked    atomic.Int32
	isTLS    bool
}

func (m *forwardingMaster) ask(ctx context.Context, ask func(context.Context, master_pb.SeaweedClient) error) error {
	m.asked.Add(1)
	if m.isDown.Load() {
		return errors.New("no leader")
	}
	return ask(ctx, m)
}

func (m *forwardingMaster) ListBucketNames(_ context.Context, req *master_pb.ListBucketNamesRequest, _ ...grpc.CallOption) (*master_pb.ListBucketNamesResponse, error) {
	resp := &master_pb.ListBucketNamesResponse{}
	if group, found := m.buckets[req.Buckets[0]]; found {
		resp.Names = append(resp.Names, &master_pb.BucketName{Bucket: req.Buckets[0], FilerGroup: group})
	}
	return resp, nil
}

func (m *forwardingMaster) ListClusterNodes(_ context.Context, req *master_pb.ListClusterNodesRequest, _ ...grpc.CallOption) (*master_pb.ListClusterNodesResponse, error) {
	resp := &master_pb.ListClusterNodesResponse{}
	for group, gateways := range m.gateways {
		for _, gateway := range gateways {
			if req.AllFilerGroups || req.FilerGroup == group {
				host, port, _ := net.SplitHostPort(gateway)
				n, _ := strconv.Atoi(port)
				resp.ClusterNodes = append(resp.ClusterNodes, &master_pb.ListClusterNodesResponse_ClusterNode{Address: host + ":1.2", FilerGroup: group, S3Port: uint32(n), S3Tls: m.isTLS})
			}
		}
	}
	return resp, nil
}

// gatewayOf is a gateway that has buckets and answers with handle.
func gatewayOf(m *forwardingMaster, group, key string, has []string, handle http.HandlerFunc) (*S3ApiServer, *mux.Router) {
	s3a := &S3ApiServer{
		option:            &S3ApiServerOption{FilerGroup: group},
		bucketConfigCache: NewBucketConfigCache(time.Hour),
		filerGuard:        security.NewGuard(nil, key, 0, "", 0, "", ""),
	}
	for bucket := range m.buckets {
		s3a.bucketConfigCache.SetNegativeCache(bucket)
	}
	for _, bucket := range has {
		s3a.bucketConfigCache.RemoveNegativeCache(bucket)
		s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket})
	}
	s3a.forwarder = newRequestForwarder(s3a)
	s3a.forwarder.ask = m.ask
	router := mux.NewRouter().SkipClean(true)
	router.Use(s3a.acceptForwarded)
	sub := router.PathPrefix("/{bucket}").Subrouter()
	sub.Use(s3a.forwardToFilerGroup)
	sub.Methods(http.MethodPut).Path("").Name(createBucketRoute).HandlerFunc(handle)
	sub.PathPrefix("/").HandlerFunc(handle)
	return s3a, router
}

func says(text string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, text) }
}

func serve(t *testing.T, h http.Handler) string {
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	return server.Listener.Addr().String()
}

func TestForwardedRequestArrivesAsItWasSent(t *testing.T) {
	m := &forwardingMaster{buckets: map[string]string{"photos": "east"}, gateways: map[string][]string{}}
	var got *http.Request
	var gotBody string
	_, east := gatewayOf(m, "east", "key", []string{"photos"}, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got, gotBody = r, string(body)
		w.Header().Set("Etag", `"x"`)
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusPartialContent)
		fmt.Fprint(w, "not gzip")
	})
	m.gateways["east"] = []string{serve(t, east)}
	_, west := gatewayOf(m, "west", "key", nil, says("west"))

	const target = "/photos//a%2Fb%20c//d%3B+e?versionId=a%3Bb&x=%zz&partNumber=1"
	conn, err := net.Dial("tcp", serve(t, west))
	require.NoError(t, err)
	defer conn.Close()
	fmt.Fprintf(conn, "PUT %s HTTP/1.1\r\nHost: s3.example.com\r\nAuthorization: AWS4-HMAC-SHA256 x\r\nX-Forwarded-For: 1.2.3.4\r\nX-Forwarded-Proto: https\r\nContent-Length: 5\r\n\r\nhello", target)
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8))
	require.NoError(t, err)
	require.Equal(t, http.StatusPartialContent, resp.StatusCode, "a client that did not ask gets no 100 Continue")
	require.Equal(t, "not gzip", string(body))
	require.Equal(t, []string{`"x"`}, resp.Header["Etag"])

	require.Equal(t, "hello", gotBody)
	require.EqualValues(t, 5, got.ContentLength)
	require.Equal(t, target, got.RequestURI)
	require.Equal(t, "s3.example.com", got.Host)
	require.Equal(t, conn.LocalAddr().String(), got.RemoteAddr, "the client, not the gateway")
	require.Nil(t, got.TLS)
	got.Header.Del("Expect")
	require.Equal(t, http.Header{
		"Authorization": {"AWS4-HMAC-SHA256 x"}, "X-Forwarded-For": {"1.2.3.4"}, "X-Forwarded-Proto": {"https"}, "Content-Length": {"5"},
	}, got.Header)
}

func TestForwardedByAnybodyIsRefused(t *testing.T) {
	m := &forwardingMaster{buckets: map[string]string{}, gateways: map[string][]string{"west": {"10.0.0.1:8333"}}}
	signed := func(key, client string) string {
		return client + "," + signForwarded([]byte(key), client, hostNames{domains: "a,b"}, httptest.NewRequest(http.MethodGet, "http://s3/photos/a", nil)) + ",,a,b"
	}
	now, old := time.Now().Unix(), time.Now().Add(-time.Hour).Unix()
	for _, tc := range []struct {
		name, key, from, header string
		want                    int
	}{
		{"signed", "key", "10.9.9.9:1", signed("key", fmt.Sprintf("9.9.9.9:5,772,%d", now)), http.StatusOK},
		{"another key", "key", "10.0.0.1:1", signed("other", fmt.Sprintf("9.9.9.9:5,0,%d", now)), http.StatusForbidden},
		{"not signed", "key", "10.0.0.1:1", fmt.Sprintf("9.9.9.9:5,0,%d,,,", now), http.StatusForbidden},
		{"another client", "key", "10.0.0.1:1", "1.1.1.1:5" + strings.TrimPrefix(signed("key", fmt.Sprintf("9.9.9.9:5,0,%d", now)), "9.9.9.9:5"), http.StatusForbidden},
		{"other domain names", "key", "10.0.0.1:1", signed("key", fmt.Sprintf("9.9.9.9:5,0,%d", now)) + ",c", http.StatusForbidden},
		{"long ago", "key", "10.0.0.1:1", signed("key", fmt.Sprintf("9.9.9.9:5,0,%d", old)), http.StatusForbidden},
		{"no key, a gateway", "", "10.0.0.1:1", fmt.Sprintf("9.9.9.9:5,772,%d,,,", now), http.StatusOK},
		{"no key, another address", "", "10.0.0.2:1", fmt.Sprintf("9.9.9.9:5,0,%d,,,", now), http.StatusForbidden},
		{"malformed", "", "10.0.0.1:1", "1", http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, east := gatewayOf(m, "east", tc.key, []string{"photos"}, func(w http.ResponseWriter, r *http.Request) {
				require.Equal(t, "9.9.9.9:5", r.RemoteAddr)
				require.EqualValues(t, tls.VersionTLS13, r.TLS.Version)
				require.Empty(t, r.Header.Get(forwardedHeader))
			})
			r := httptest.NewRequest(http.MethodGet, "http://s3/photos/a", nil)
			r.RemoteAddr = tc.from
			r.Header.Set(forwardedHeader, tc.header)
			w := httptest.NewRecorder()
			east.ServeHTTP(w, r)
			require.Equal(t, tc.want, w.Code)
		})
	}
}

func TestForwardFindsTheGateway(t *testing.T) {
	m := &forwardingMaster{buckets: map[string]string{"photos": "east", "new": "west"}, gateways: map[string][]string{}}
	readBody := func(group string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			fmt.Fprintf(w, "%s %s", group, body)
		}
	}
	_, east := gatewayOf(m, "east", "", nil, readBody("east"))
	_, south := gatewayOf(m, "south", "", []string{"photos"}, readBody("south"))
	s3a, west := gatewayOf(m, "west", "", []string{"docs"}, readBody("west"))
	m.gateways["east"], m.gateways["south"] = []string{serve(t, east)}, []string{serve(t, south)}
	front := "http://" + serve(t, west)
	put := func(path string) (int, string) {
		req, err := http.NewRequest(http.MethodPut, front+path, strings.NewReader("hello"))
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}
	expect := func(path, want string) {
		t.Helper()
		code, body := put(path)
		require.Equal(t, http.StatusOK, code, body)
		require.Equal(t, want, body)
	}

	expect("/docs/a", "west hello")
	expect("/photos", "west hello") // CreateBucket
	expect("/nobody/a", "west hello")
	expect("/new/a", "west hello") // just made by a peer

	// the bucket went from east to south, which this gateway does not know yet
	s3a.forwarder.owners.Add("photos", bucketOwner{filerGroup: "east", at: time.Now()})
	m.buckets["photos"] = "south"
	expect("/photos/a", "south hello")

	m.isDown.Store(true)
	expect("/docs/a", "west hello")
	expect("/photos/a", "south hello")
	s3a.forwarder.owners.Purge()
	code, _ := put("/photos/a")
	require.Equal(t, http.StatusServiceUnavailable, code, "not a 404: the bucket may exist")
	m.isDown.Store(false)

	// one that does not run is skipped, with the body still there
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	gone := listener.Addr().String()
	listener.Close()
	for range 5 {
		s3a.forwarder.failed = map[string]time.Time{}
		m.gateways["south"] = []string{gone, serve(t, south)}
		s3a.forwarder.gateways = map[string]gatewayList{}
		expect("/photos/a", "south hello")
	}
	m.gateways["south"] = nil
	s3a.forwarder.gateways = map[string]gatewayList{}
	code, _ = put("/photos/a")
	require.Equal(t, http.StatusServiceUnavailable, code)
}

func TestForwardSendsABucketToOneGateway(t *testing.T) {
	m := &forwardingMaster{gateways: map[string][]string{"east": {"10.0.0.1:1", "10.0.0.2:1", "10.0.0.3:1"}}}
	first := func(bucket string) string {
		s3a, _ := gatewayOf(m, "west", "", nil, nil)
		gateways, err := s3a.forwarder.gatewaysOf(context.Background(), "east", bucket)
		require.NoError(t, err)
		require.Len(t, gateways, 3)
		return gateways[0].Host
	}
	used := map[string]int{}
	for i := range 300 {
		bucket := fmt.Sprint("bucket-", i)
		host := first(bucket)
		used[host]++
		slices.Reverse(m.gateways["east"])
		require.Equal(t, host, first(bucket))
	}
	require.Len(t, used, 3)
	for host, buckets := range used {
		require.Greater(t, buckets, 50, host)
	}
}

func TestForwardWithoutMasters(t *testing.T) {
	m := &forwardingMaster{buckets: map[string]string{"photos": "east"}, gateways: map[string][]string{"west": {"127.0.0.1:1"}}}
	east, eastHandler := gatewayOf(m, "east", "", []string{"photos"}, says("east"))
	m.gateways["east"] = []string{serve(t, eastHandler)}
	west, westHandler := gatewayOf(m, "west", "", nil, says("west"))
	front := "http://" + serve(t, westHandler)
	get := func() {
		t.Helper()
		resp, err := http.Get(front + "/photos/a")
		require.NoError(t, err)
		resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
	}
	get()
	m.isDown.Store(true)
	long := time.Now().Add(-time.Hour)
	west.forwarder.owners.Add("photos", bucketOwner{filerGroup: "east", at: long})
	list := west.forwarder.gateways["east"]
	list.at = long
	west.forwarder.gateways["east"] = list
	east.forwarder.trustedAt = long
	m.asked.Store(0)
	for range 5 {
		get()
	}
	require.EqualValues(t, 3, m.asked.Load(), "a request does not wait for the masters each time")
}

func TestForwardedForABucketNotSeenYet(t *testing.T) {
	m := &forwardingMaster{buckets: map[string]string{"new": "east"}, gateways: map[string][]string{}}
	east, eastHandler := gatewayOf(m, "east", "key", nil, says("east"))
	get := func() int {
		r := httptest.NewRequest(http.MethodGet, "http://s3/new/a", nil)
		client := fmt.Sprintf("9.9.9.9:5,0,%d", time.Now().Unix())
		r.Header.Set(forwardedHeader, client+","+signForwarded([]byte("key"), client, hostNames{}, r)+",,")
		w := httptest.NewRecorder()
		eastHandler.ServeHTTP(w, r)
		return w.Code
	}
	m.isDown.Store(true)
	require.Equal(t, http.StatusServiceUnavailable, get(), "not a 404: another group may have it")
	require.True(t, east.bucketConfigCache.IsNegativelyCached("new"))
	m.isDown.Store(false)
	require.Equal(t, http.StatusOK, get())
	require.False(t, east.bucketConfigCache.IsNegativelyCached("new"), "the handler looks again")
}

// The gateways of another filer group can have other domain names and another
// external URL. The client signed for the ones of the gateway it asked.
func TestForwardBetweenGatewaysOfOtherHostNames(t *testing.T) {
	signV4 := func(r *http.Request) { signRoutingTestRequest(t, r, "", "s3") }
	signV2 := func(r *http.Request) {
		r.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
		mac := hmac.New(sha1.New, []byte(routingTestSecretKey))
		fmt.Fprintf(mac, "GET\n\n\n%s\n/docs/?location", r.Header.Get("Date"))
		r.Header.Set("Authorization", "AWS "+routingTestAccessKey+":"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	}
	for _, tc := range []struct {
		name, url    string
		receivedHost string
		sign         func(*http.Request)
		west, east   S3ApiServerOption
	}{
		{"bucket in the host name", "http://docs.west.example/?location", "", signV4,
			S3ApiServerOption{DomainName: "west.example"}, S3ApiServerOption{DomainName: "east.example"}},
		{"bucket in the host name, signature V2", "http://docs.west.example/?location", "", signV2,
			S3ApiServerOption{DomainName: "west.example"}, S3ApiServerOption{}},
		{"bucket in the path, of a host that looks like a bucket there", "http://s3.east.example/docs?location", "", signV4,
			S3ApiServerOption{}, S3ApiServerOption{DomainName: "east.example"}},
		{"external URL", "http://s3.west.example/docs?location", "10.0.0.7:8333", signV4,
			S3ApiServerOption{ExternalUrl: "http://s3.west.example"}, S3ApiServerOption{ExternalUrl: "http://s3.east.example"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &forwardingMaster{buckets: map[string]string{"docs": "east"}, gateways: map[string][]string{}}
			gateway := func(group string, option S3ApiServerOption, has []string) http.Handler {
				s3a := setupRoutingTestServer(t)
				s3a.iam.identities[0].Account = &AccountAdmin
				names, _ := gatewayOf(m, group, "key", has, nil)
				external, err := parseExternalUrlToHost(option.ExternalUrl)
				require.NoError(t, err)
				s3a.option.FilerGroup, s3a.option.DomainName = group, option.DomainName
				s3a.iam.domain, s3a.iam.externalHost = option.DomainName, external
				s3a.bucketConfigCache, s3a.filerGuard = names.bucketConfigCache, names.filerGuard
				s3a.cb, s3a.policyEngine = NewCircuitBreaker(s3a.option), NewBucketPolicyEngine()
				s3a.forwarder = newRequestForwarder(s3a)
				s3a.forwarder.ask = m.ask
				router := mux.NewRouter().SkipClean(true)
				s3a.registerRouter(router)
				return router
			}
			m.gateways["east"] = []string{serve(t, gateway("east", tc.east, []string{"docs"}))}
			r := httptest.NewRequest(http.MethodGet, tc.url, nil)
			tc.sign(r)
			if tc.receivedHost != "" {
				r.Host = tc.receivedHost
			}
			w := httptest.NewRecorder()
			gateway("west", tc.west, nil).ServeHTTP(w, r)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			require.Contains(t, w.Body.String(), "LocationConstraint")
		})
	}
}

func TestForwardDoesNotRepeatAWrite(t *testing.T) {
	m := &forwardingMaster{buckets: map[string]string{"photos": "east"}, gateways: map[string][]string{}}
	var requests atomic.Int32
	hangUp := func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		panic(http.ErrAbortHandler)
	}
	_, east := gatewayOf(m, "east", "", []string{"photos"}, hangUp)
	m.gateways["east"] = []string{serve(t, east), serve(t, east)}
	s3a, west := gatewayOf(m, "west", "", nil, says("west"))
	front := "http://" + serve(t, west)
	for method, want := range map[string]int32{http.MethodDelete: 1, http.MethodGet: 2} {
		requests.Store(0)
		s3a.forwarder.failed = map[string]time.Time{}
		req, err := http.NewRequest(method, front+"/photos/a", nil)
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		resp.Body.Close()
		require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
		require.Equal(t, want, requests.Load(), method)
	}
}

func TestForwardOverTLS(t *testing.T) {
	m := &forwardingMaster{buckets: map[string]string{"photos": "east"}, gateways: map[string][]string{}, isTLS: true}
	_, handler := gatewayOf(m, "east", "", []string{"photos"}, says("east"))
	east := httptest.NewTLSServer(handler)
	defer east.Close()
	own := east.TLS.Certificates[0]
	u, _ := url.Parse(east.URL)
	m.gateways["east"] = []string{u.Host}
	s3a, west := gatewayOf(m, "west", "", nil, says("west"))
	get := func() int {
		r := httptest.NewRequest(http.MethodGet, "http://s3/photos/a", nil)
		w := httptest.NewRecorder()
		west.ServeHTTP(w, r)
		return w.Code
	}
	require.Equal(t, http.StatusServiceUnavailable, get(), "nobody vouches for the certificate")
	s3a.SetServerTLSConfig(&tls.Config{GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return &own, nil }})
	require.Equal(t, http.StatusOK, get(), "it is the one of this gateway too")

	s3a.forwarder.ownCert.Store(nil)
	roots := x509.NewCertPool()
	roots.AddCert(east.Certificate())
	state := tls.ConnectionState{PeerCertificates: []*x509.Certificate{east.Certificate()}}
	require.NoError(t, s3a.forwarder.verifyGateway(state, roots, "127.0.0.1"))
	require.Error(t, s3a.forwarder.verifyGateway(state, roots, "10.0.0.1"), "a certificate of another host")
}

func TestForwardNeedsTLSIfServersUseIt(t *testing.T) {
	m := &forwardingMaster{buckets: map[string]string{"photos": "east"}, gateways: map[string][]string{}}
	_, east := gatewayOf(m, "east", "", []string{"photos"}, says("east"))
	m.gateways["east"] = []string{serve(t, east)}
	s3a, west := gatewayOf(m, "west", "", nil, says("west"))
	s3a.forwarder.httpsOnly = true
	w := httptest.NewRecorder()
	west.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "http://s3/photos/a", nil))
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
}
