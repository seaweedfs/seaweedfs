package s3_backend

import (
	"bufio"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/aws/aws-sdk-go/service/s3/s3iface"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
)

func backendTransport(t *testing.T, s *S3BackendStorage) *http.Transport {
	t.Helper()
	client, ok := s.conn.(*s3.S3)
	if !ok {
		t.Fatalf("unexpected client type %T", s.conn)
	}
	httpClient := client.Client.Config.HTTPClient
	if httpClient == nil {
		return nil
	}
	transport, _ := httpClient.Transport.(*http.Transport)
	return transport
}

func TestS3BackendHTTPOptionsReachTheClient(t *testing.T) {
	s, err := newS3BackendStorage(testProperties{
		"endpoint":                        "http://127.0.0.1:1",
		"disable_http2":                   "true",
		"max_connections":                 "64",
		"idle_connection_timeout_seconds": "50",
	}, "", "http-options")
	if err != nil {
		t.Fatal(err)
	}
	transport := backendTransport(t, s)
	if transport == nil {
		t.Fatal("configured HTTP options did not reach the S3 client")
	}
	if transport.ForceAttemptHTTP2 || transport.TLSNextProto == nil || len(transport.TLSNextProto) != 0 {
		t.Errorf("HTTP/2 not disabled: ForceAttemptHTTP2=%v TLSNextProto=%v", transport.ForceAttemptHTTP2, transport.TLSNextProto)
	}
	if transport.MaxConnsPerHost != 64 {
		t.Errorf("MaxConnsPerHost = %d, want 64", transport.MaxConnsPerHost)
	}
	if transport.IdleConnTimeout != 50*time.Second {
		t.Errorf("IdleConnTimeout = %v, want 50s", transport.IdleConnTimeout)
	}

	props := s.ToProperties()
	if props["disable_http2"] != "true" || props["max_connections"] != "64" || props["idle_connection_timeout_seconds"] != "50" {
		t.Errorf("ToProperties: %v", props)
	}
}

func TestS3BackendDefaultTransportHasTimeouts(t *testing.T) {
	s, err := newS3BackendStorage(testProperties{"endpoint": "http://127.0.0.1:2"}, "", "http-defaults")
	if err != nil {
		t.Fatal(err)
	}
	transport := backendTransport(t, s)
	if transport == nil || transport == http.DefaultTransport {
		t.Fatalf("the client must not use the shared default transport, got %+v", transport)
	}
	if transport.ResponseHeaderTimeout != s3ReadTimeout {
		t.Errorf("ResponseHeaderTimeout = %v, want %v", transport.ResponseHeaderTimeout, s3ReadTimeout)
	}
	if transport.DialContext == nil {
		t.Error("no dialer with a connect timeout")
	}
	if !transport.ForceAttemptHTTP2 {
		t.Error("default options must keep HTTP/2")
	}
}

// stallingEndpoint accepts connections and holds them open. With a non-empty
// head, it answers each request with head and then sends nothing more.
func stallingEndpoint(t *testing.T, head string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var conns []net.Conn
	var mu sync.Mutex
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
			if head != "" {
				go func() {
					if _, err := http.ReadRequest(bufio.NewReader(c)); err == nil {
						c.Write([]byte(head))
					}
				}()
			}
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			c.Close()
		}
	})
	return "http://" + ln.Addr().String()
}

func readFromStallingEndpoint(t *testing.T, head, wantErr string) {
	old := s3ReadTimeout
	s3ReadTimeout = 100 * time.Millisecond
	defer func() { s3ReadTimeout = old }()

	s, err := newS3BackendStorage(testProperties{
		"endpoint":              stallingEndpoint(t, head),
		"region":                "us-east-1",
		"bucket":                "b",
		"aws_access_key_id":     "k",
		"aws_secret_access_key": "s",
	}, "", "stalling")
	if err != nil {
		t.Fatal(err)
	}
	f := s.NewStorageFile("key", &volume_server_pb.VolumeInfo{Files: []*volume_server_pb.RemoteFile{{FileSize: 1024}}})

	done := make(chan error, 1)
	go func() {
		_, err := f.ReadAt(make([]byte, 8), 0)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), wantErr) {
			t.Fatalf("want an error containing %q from a stalled endpoint, got %v", wantErr, err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("a read from a stalled endpoint did not give up")
	}
}

func TestS3BackendReadFailsAgainstSilentEndpoint(t *testing.T) {
	readFromStallingEndpoint(t, "", "timeout")
}

func TestS3BackendReadFailsWhenBodyStalls(t *testing.T) {
	readFromStallingEndpoint(t, "HTTP/1.1 206 Partial Content\r\nContent-Length: 8\r\nContent-Range: bytes 0-7/1024\r\n\r\n", "no data for")
}

func TestS3BackendSessionsDifferByHTTPOptions(t *testing.T) {
	a, err := createSession("", "", "us-east-1", "http://127.0.0.1:3", true, httpOptions{})
	if err != nil {
		t.Fatal(err)
	}
	b, err := createSession("", "", "us-east-1", "http://127.0.0.1:3", true, httpOptions{disableHTTP2: true})
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Fatal("backends with different HTTP options share one client")
	}
	c, err := createSession("", "", "us-east-1", "http://127.0.0.1:3", true, httpOptions{disableHTTP2: true})
	if err != nil {
		t.Fatal(err)
	}
	if b != c {
		t.Fatal("the same endpoint and options must reuse the cached client")
	}
}

func TestS3BackendSessionsDifferByCredentials(t *testing.T) {
	create := func(accessKey, secretKey string, pathStyle bool) s3iface.S3API {
		t.Helper()
		client, err := createSession(accessKey, secretKey, "us-east-1", "http://127.0.0.1:5", pathStyle, httpOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	base := create("key-a", "secret-a", true)
	if create("key-a", "secret-a", true) != base {
		t.Fatal("the same credentials must reuse the cached client")
	}
	for name, other := range map[string]s3iface.S3API{
		"access key": create("key-b", "secret-a", true),
		"secret key": create("key-a", "secret-b", true),
		"path style": create("key-a", "secret-a", false),
	} {
		if other == base {
			t.Errorf("backends with a different %s share one client", name)
		}
	}
	if create("k|s", "t", true) == create("k", "s|t", true) {
		t.Error("credentials that only join to the same text share one client")
	}
}

func TestParseNonNegative(t *testing.T) {
	for _, c := range []struct {
		in   string
		want int
	}{{"", 0}, {"0", 0}, {"12", 12}, {"-1", 0}, {"x", 0}} {
		if got := parseNonNegative(c.in, "test"); got != c.want {
			t.Errorf("parseNonNegative(%q) = %d, want %d", c.in, got, c.want)
		}
	}
}

func TestS3BackendIdleTimeoutOverflowFallsBackToDefault(t *testing.T) {
	maxSeconds := int64(math.MaxInt64 / int64(time.Second))
	for i, c := range []struct {
		in   string
		want time.Duration
	}{
		{strconv.FormatInt(maxSeconds, 10), time.Duration(maxSeconds) * time.Second},
		{strconv.FormatInt(maxSeconds+1, 10), 0},
		{"10000000000", 0},
		{"-1", 0},
		{"x", 0},
	} {
		s, err := newS3BackendStorage(testProperties{
			"endpoint":                        "http://127.0.0.1:4",
			"idle_connection_timeout_seconds": c.in,
		}, "", "idle-overflow-"+strconv.Itoa(i))
		if err != nil {
			t.Fatal(err)
		}
		if s.httpOptions.idleConnTimeout != c.want {
			t.Errorf("idle_connection_timeout_seconds=%s: timeout %v, want %v", c.in, s.httpOptions.idleConnTimeout, c.want)
		}
		want := strconv.FormatInt(int64(c.want/time.Second), 10)
		if got := s.ToProperties()["idle_connection_timeout_seconds"]; got != want {
			t.Errorf("idle_connection_timeout_seconds=%s: ToProperties exports %s, want %s", c.in, got, want)
		}
	}
}

// With disable_http2 each request needs its own connection, so the client
// gets a 30 s bound on response headers and 5 retries. The idle pool of 100
// applies to every client: a plain http:// endpoint is HTTP/1.1 without the flag.
func TestS3BackendHTTP1ClientDefaults(t *testing.T) {
	s, err := newS3BackendStorage(testProperties{"endpoint": "http://127.0.0.1:11", "disable_http2": "true"}, "", "http1-defaults")
	if err != nil {
		t.Fatal(err)
	}
	tr := backendTransport(t, s)
	if tr == nil {
		t.Fatal("disable_http2 set, yet the client has no transport of its own")
	}
	if tr.MaxIdleConns != http1MaxIdleConns || tr.MaxIdleConnsPerHost != http1MaxIdleConns {
		t.Errorf("idle pool %d/%d per host, want %d/%d", tr.MaxIdleConns, tr.MaxIdleConnsPerHost, http1MaxIdleConns, http1MaxIdleConns)
	}
	if tr.ResponseHeaderTimeout != http1ResponseHeaderTimeout {
		t.Errorf("response header timeout %v, want %v", tr.ResponseHeaderTimeout, http1ResponseHeaderTimeout)
	}
	if got := s.conn.(*s3.S3).Client.Config.MaxRetries; got == nil || *got != http1MaxRetries {
		t.Errorf("MaxRetries %v, want %d", got, http1MaxRetries)
	}

	// without disable_http2 the client keeps the SDK's retries and the
	// s3ReadTimeout header bound, but still gets the idle pool
	plain, err := newS3BackendStorage(testProperties{"endpoint": "http://127.0.0.1:12", "max_connections": "8"}, "", "http1-plain")
	if err != nil {
		t.Fatal(err)
	}
	if got := plain.conn.(*s3.S3).Client.Config.MaxRetries; got != nil && *got == http1MaxRetries {
		t.Error("MaxRetries raised without disable_http2")
	}
	tr = backendTransport(t, plain)
	if tr == nil || tr.ResponseHeaderTimeout != s3ReadTimeout {
		t.Error("disable_http2 header bound applied to a client without disable_http2")
	}
	if tr != nil && (tr.MaxIdleConns != http1MaxIdleConns || tr.MaxIdleConnsPerHost != http1MaxIdleConns) {
		t.Errorf("idle pool %d/%d per host without disable_http2, want %d/%d", tr.MaxIdleConns, tr.MaxIdleConnsPerHost, http1MaxIdleConns, http1MaxIdleConns)
	}
}
