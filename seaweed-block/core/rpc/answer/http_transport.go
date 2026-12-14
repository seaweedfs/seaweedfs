package answer

import (
	"net"
	"net/http"
	"time"
)

// HTTPPool sets idle connection retention, not request concurrency. Zero values
// use the standard transport defaults. No dial or protocol callback is exposed.
type HTTPPool struct {
	MaxIdleConns, MaxIdleConnsPerHost int
}

// NewHTTPTransport owns a native transport whose request path cannot be replaced
// with RegisterProtocol. Caller-supplied RoundTrippers have no such provenance.
func NewHTTPTransport(pool HTTPPool) http.RoundTripper {
	maxIdle := pool.MaxIdleConns
	if maxIdle == 0 {
		maxIdle = 100
	}
	return &nativeHTTPTransport{transport: &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          maxIdle,
		MaxIdleConnsPerHost:   pool.MaxIdleConnsPerHost,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}}
}

type nativeHTTPTransport struct{ transport *http.Transport }

func (tr *nativeHTTPTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return tr.transport.RoundTrip(req)
}

func (tr *nativeHTTPTransport) CloseIdleConnections() { tr.transport.CloseIdleConnections() }

var defaultHTTPTransport = NewHTTPTransport(HTTPPool{})
