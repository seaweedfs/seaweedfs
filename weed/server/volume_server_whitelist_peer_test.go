package weed_server

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"google.golang.org/grpc/peer"

	"github.com/seaweedfs/seaweedfs/weed/security"
)

// test_whitelist_matches_peer_addresses_like_go in the Rust volume server holds
// the same table.
func TestWhiteListPeerAddresses(t *testing.T) {
	loopback, err := net.InterfaceByIndex(1)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		entry, peer string
		grpc, http  bool
	}{
		{"fd00::/64", "[fd00::5]:1", true, true},
		{"fd00::/64", "[fd00::a:b:c:d]:1", true, true},
		{"fd00::/64", "[fd00:0:0:0:1:2:3:4]:1", true, true},
		{"fd00::/64", "[fd00::5:1:2:3:4]:1", false, false},
		{"fd00:1::/96", "[fd00:1::5:a:b]:1", false, false},
		{"fd00::10", "[fd00::10]:1", true, true},
		{"fd00::10", "[fd00::10:1]:1", false, false},
		{"10.0.0.0/8", "10.1.2.3:1", true, true},
		{"10.0.0.0/8", "[::ffff:10.1.2.3]:1", true, true},
		{"10.1.2.3", "[::ffff:10.1.2.3]:1", true, true},
		{"10.1.2.3", "[::ffff:10.1.2.4]:1", false, false},
		{"::ffff:10.0.0.0/104", "[::ffff:10.1.2.3]:1", true, true},
		{"::ffff:10.0.0.0/104", "10.1.2.3:1", true, true},
		{"::ffff:10.0.0.0/104", "11.1.2.3:1", false, false},
		{"::/0", "10.1.2.3:1", false, false},
		// Only HTTP looks at the zone.
		{"fe80::/10", "[fe80::1%" + loopback.Name + "]:1", true, false},
		{"fe80::1", "[fe80::1%" + loopback.Name + "]:1", true, false},
		{"fe80::1%" + loopback.Name, "[fe80::1%" + loopback.Name + "]:1", false, true},
	} {
		remote := net.TCPAddrFromAddrPort(netip.MustParseAddrPort(tc.peer))
		vs := &VolumeServer{guard: security.NewGuard([]string{tc.entry}, "", 0, "", 0, "", "")}

		ctx := peer.NewContext(context.Background(), &peer.Peer{Addr: remote})
		if got := vs.checkGrpcAdminAuth(ctx) == nil; got != tc.grpc {
			t.Errorf("gRPC: %s %s: admitted %v, want %v", tc.entry, tc.peer, got, tc.grpc)
		}

		r := httptest.NewRequest(http.MethodDelete, "/1,01637037d6", nil)
		r.RemoteAddr = remote.String()
		admitted := false
		vs.guard.WhiteList(func(http.ResponseWriter, *http.Request) { admitted = true })(httptest.NewRecorder(), r)
		if admitted != tc.http {
			t.Errorf("HTTP: %s %s: admitted %v, want %v", tc.entry, tc.peer, admitted, tc.http)
		}
	}
}
