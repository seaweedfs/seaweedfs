package client

import (
	"context"
	"net"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

type HttpClientOpt = func(clientCfg *HTTPClient)

func AddDialContext(httpClient *HTTPClient) {
	dialContext := (&net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 10 * time.Second,
	}).DialContext

	httpClient.Transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if conn, ok, err := util.DialInProcess(ctx, address, nil); ok {
			return conn, err
		}
		return dialContext(ctx, network, address)
	}
	httpClient.Client.Transport = httpClient.Transport
}

// WithResponseHeaderTimeout overrides the transport's default response-header
// timeout. Mainly for tests that need a short deadline against an unresponsive
// peer without mutating the package default.
func WithResponseHeaderTimeout(timeout time.Duration) HttpClientOpt {
	return func(httpClient *HTTPClient) {
		if httpClient.Transport != nil {
			httpClient.Transport.ResponseHeaderTimeout = timeout
		}
	}
}
