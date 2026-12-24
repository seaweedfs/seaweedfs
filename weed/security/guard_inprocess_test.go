package security

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestWhiteListReloadReachesAReusedInProcessConnection(t *testing.T) {
	const address = "127.0.0.1:9"
	g := NewGuard([]string{"127.0.0.1"}, "", 0, "", 0, "", "")
	l := util.NewInProcessListener(address, 0, g.IsWhiteListed)
	defer l.Close()
	server := &http.Server{Handler: g.WhiteList(func(http.ResponseWriter, *http.Request) {})}
	go server.Serve(l)
	defer server.Close()

	transport := &http.Transport{DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
		if c, ok, err := util.DialInProcess(ctx, addr, nil); ok {
			return c, err
		}
		return nil, errors.New("dialed the network")
	}}
	defer transport.CloseIdleConnections()
	get := func() (status int, reused bool) {
		trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused }}
		req, err := http.NewRequestWithContext(httptrace.WithClientTrace(context.Background(), trace), http.MethodGet, "http://"+address+"/", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := transport.RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode, reused
	}

	if status, _ := get(); status != http.StatusOK {
		t.Fatalf("status %d from a whitelisted host", status)
	}
	g.UpdateWhiteList([]string{"10.0.0.1"})
	status, reused := get()
	if !reused {
		t.Fatal("the request after the reload did not reuse the connection")
	}
	if status != http.StatusUnauthorized {
		t.Fatalf("status %d on a reused connection from a host the reloaded whitelist drops, want %d", status, http.StatusUnauthorized)
	}
	if _, ok, _ := util.DialInProcess(context.Background(), address, nil); ok {
		t.Fatal("a new dial went in process for a host the reloaded whitelist drops")
	}
}
