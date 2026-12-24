//go:build !freebsd

package mount

import (
	"bytes"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A filer may be named with both of its ports, host:http.grpc. An upload
// through its chunk proxy goes to the first.
func TestProxyUploadToAFilerNamedWithBothPorts(t *testing.T) {
	proxy := &proxyVolume{g6ConditionalPeer: &g6ConditionalPeer{}, stored: map[string][]byte{}}
	http := httptest.NewServer(proxy)
	defer http.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, proxy)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()

	wfs := newInvalidateTestWFS(t)
	wfs.option.VolumeServerAccess = "filerProxy"
	filer := pb.NewServerAddressWithGrpcPort(strings.TrimPrefix(http.URL, "http://"), listener.Addr().(*net.TCPAddr).Port)
	if !strings.Contains(string(filer)[strings.LastIndex(string(filer), ":"):], ".") {
		t.Fatalf("%s names one port only", string(filer))
	}
	wfs.option.FilerAddresses = []pb.ServerAddress{filer}

	chunk, err := wfs.saveDataAsChunk(util.FullPath("/f"))(bytes.NewReader([]byte("data")), "f", 0, time.Now().UnixNano(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(proxy.stored[chunk.GetFileIdString()]); got != "data" {
		t.Fatalf("the filer's proxy got %q", got)
	}
}
