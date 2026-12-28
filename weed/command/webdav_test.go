package command

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// -ip.bind takes a bare IPv6 address, as the other servers do.
func TestWebDavListensOnAnIPv6Address(t *testing.T) {
	probe, err := net.Listen("tcp", "[::1]:0")
	if err != nil {
		t.Skipf("no IPv6 loopback: %v", err)
	}
	port := probe.Addr().(*net.TCPAddr).Port
	require.NoError(t, probe.Close())

	filerAddress, _ := startFiler(t, &configurationFiler{})
	filer, ip, root, empty, cacheDir := string(filerAddress), "::1", "/", "", t.TempDir()
	cacheMB, maxMB := int64(0), 4
	ctx, cancel := context.WithCancel(context.Background())
	webdav := WebDavOption{
		filer: &filer, ipBind: &ip, port: &port, filerRootPath: &root,
		collection: &empty, replication: &empty, disk: &empty,
		tlsPrivateKey: &empty, tlsCertificate: &empty,
		cacheDir: &cacheDir, cacheSizeMB: &cacheMB, maxMB: &maxMB,
		shutdownCtx: ctx, skipAutoSSE: true,
	}
	stopped := make(chan bool, 1)
	go func() { stopped <- webdav.startWebDav() }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(10 * time.Second):
			t.Error("webdav did not stop")
		}
	})

	require.Eventually(t, func() bool {
		conn, err := net.Dial("tcp", net.JoinHostPort("::1", strconv.Itoa(port)))
		if err != nil {
			return false
		}
		conn.Close()
		return true
	}, 10*time.Second, 50*time.Millisecond)
}
