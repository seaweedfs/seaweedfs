package chunkstore

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/masterpb"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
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

// A master whose certificate another CA signed is a terminal trust failure:
// the census answers not_authorized at once instead of retrying the whole
// window and reporting the masters as unavailable.
func TestCheckSingleFilerRefusesAMasterFromAnotherCA(t *testing.T) {
	shortBounds(t)
	singleFilerWait, singleFilerAttempt = 10*time.Second, 2*time.Second
	ca := authtest.NewCA(t, "seaweedfs-ca")
	dir := t.TempDir()
	caPath := ca.WriteCA(t, dir)
	srvCert, srvKey := ca.Issue(t, "seaweedfs", time.Now().Add(time.Hour)).WriteFiles(t, dir, "server")
	cliCert, cliKey := ca.Issue(t, "sw-block", time.Now().Add(time.Hour)).WriteFiles(t, dir, "client")
	other := authtest.NewCA(t, "other-ca")
	odir := t.TempDir()
	otherCert, otherKey := other.Issue(t, "master", time.Now().Add(time.Hour)).WriteFiles(t, odir, "master")
	serve := func(files link.TLSFiles, register func(*grpc.Server)) string {
		creds, err := link.ServerCredentials(files)
		if err != nil {
			t.Fatal(err)
		}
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
	filerPort := serve(link.TLSFiles{Cert: srvCert, Key: srvKey, CA: caPath}, func(s *grpc.Server) { filerpb.RegisterSeaweedFilerServer(s, f) })
	m := &nodesMaster{filers: []string{"127.0.0.1:8888." + filerPort}}
	master := "127.0.0.1:9333." + serve(link.TLSFiles{Cert: otherCert, Key: otherKey, CA: caPath}, func(s *grpc.Server) { masterpb.RegisterSeaweedServer(s, m) })
	m.mu.Lock()
	m.leader = master
	m.mu.Unlock()
	f.mu.Lock()
	f.masters = []string{master}
	f.mu.Unlock()

	c, err := DialSWFS(SWFSConfig{FilerGRPC: net.JoinHostPort("127.0.0.1", filerPort), TLS: link.TLSFiles{Cert: cliCert, Key: cliKey, CA: caPath}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	start := time.Now()
	err = c.CheckSingleFiler(context.Background())
	got, check := answer.PolicyOf(err)
	if !errors.Is(err, ErrNotSingleFiler) || check != nil || got.Code != "not_authorized" || got.Retryable || time.Since(start) > singleFilerWait/2 {
		t.Fatalf("after %s: policy=%+v check=%v error=%v; want not_authorized at once", time.Since(start), got, check, err)
	}
}
