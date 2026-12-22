package gateway

import (
	"net"
	"testing"
)

func TestStartKeepsTheBracketsOfAnIPv6AdvertisedHost(t *testing.T) {
	t.Setenv("KAFKA_ADVERTISED_HOST", "[::1]")
	srv := NewTestServerForUnitTests(Options{Listen: "127.0.0.1:0"})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Close()
	_, port, err := net.SplitHostPort(srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	if got, want := srv.GetHandler().GetGatewayAddress(), "[::1]:"+port; got != want {
		t.Errorf("gateway address %q, want %q", got, want)
	}
}
