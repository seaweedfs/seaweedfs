package chunkstore

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/masterpb"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// With SWFSConfig.TLS the filer link and the census's master links use the
// cluster's TLS: a filer and a master that serve only mutual TLS pass the
// single-filer check. A partial set of files is refused before any dial.
func TestCheckSingleFilerOverTLS(t *testing.T) {
	shortBounds(t)
	ca := authtest.NewCA(t, "seaweedfs-ca")
	dir := t.TempDir()
	caPath := ca.WriteCA(t, dir)
	srvCert, srvKey := ca.Issue(t, "seaweedfs", time.Now().Add(time.Hour)).WriteFiles(t, dir, "server")
	cliCert, cliKey := ca.Issue(t, "sw-block", time.Now().Add(time.Hour)).WriteFiles(t, dir, "client")
	creds, err := link.ServerCredentials(link.TLSFiles{Cert: srvCert, Key: srvKey, CA: caPath})
	if err != nil {
		t.Fatal(err)
	}
	serve := func(register func(*grpc.Server)) string {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv := grpc.NewServer(creds)
		register(srv)
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(srv.Stop)
		_, port, _ := net.SplitHostPort(lis.Addr().String())
		return port
	}
	f := &configFiler{group: "g1"}
	filerPort := serve(func(s *grpc.Server) { filerpb.RegisterSeaweedFilerServer(s, f) })
	m := &nodesMaster{filers: []string{"127.0.0.1:8888." + filerPort}}
	master := "127.0.0.1:9333." + serve(func(s *grpc.Server) { masterpb.RegisterSeaweedServer(s, m) })
	m.mu.Lock()
	m.leader = master
	m.mu.Unlock()
	f.mu.Lock()
	f.masters = []string{master}
	f.mu.Unlock()

	filer := net.JoinHostPort("127.0.0.1", filerPort)
	c, err := DialSWFS(SWFSConfig{FilerGRPC: filer, TLS: link.TLSFiles{Cert: cliCert, Key: cliKey, CA: caPath}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.CheckSingleFiler(context.Background()); err != nil {
		t.Fatalf("census over TLS: %v", err)
	}
	if m.callCount() == 0 {
		t.Fatal("the master's filer list was not read")
	}
	if _, err := DialSWFS(SWFSConfig{FilerGRPC: filer, TLS: link.TLSFiles{Cert: cliCert, Key: cliKey}}); err == nil {
		t.Fatal("a certificate and key without a CA were accepted")
	}
}
