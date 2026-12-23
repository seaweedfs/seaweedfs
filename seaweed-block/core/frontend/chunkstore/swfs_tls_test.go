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
	f := onStore(7)
	f.group = "g1"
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
	second := onStore(7)
	port := serve(func(s *grpc.Server) { filerpb.RegisterSeaweedFilerServer(s, second) })
	m.mu.Lock()
	m.filers = append(m.filers, "127.0.0.1:8888."+port)
	m.mu.Unlock()
	if err := c.CheckSingleFiler(context.Background()); err != nil || second.calls == 0 {
		t.Fatalf("census of two filers over TLS: %v after %d calls to the second", err, second.calls)
	}
	if _, err := DialSWFS(SWFSConfig{FilerGRPC: filer, TLS: link.TLSFiles{Cert: cliCert, Key: cliKey}}); err == nil {
		t.Fatal("a certificate and key without a CA were accepted")
	}
}

// A master whose certificate another CA signed is a terminal trust failure:
// the census answers not_authorized at once instead of retrying the whole
// window and reporting the masters as unavailable.
func TestCheckSingleFilerRefusesAMasterFromAnotherCA(t *testing.T) {
	refusesAServerFromAnotherCA(t, "master")
}

// So is another filer of the group.
func TestCheckSingleFilerRefusesAListedFilerFromAnotherCA(t *testing.T) {
	refusesAServerFromAnotherCA(t, "filer")
}

func refusesAServerFromAnotherCA(t *testing.T, role string) {
	t.Helper()
	shortBounds(t)
	singleFilerWait, singleFilerAttempt = 10*time.Second, 2*time.Second
	ca := authtest.NewCA(t, "seaweedfs-ca")
	dir := t.TempDir()
	caPath := ca.WriteCA(t, dir)
	srvCert, srvKey := ca.Issue(t, "seaweedfs", time.Now().Add(time.Hour)).WriteFiles(t, dir, "server")
	cliCert, cliKey := ca.Issue(t, "sw-block", time.Now().Add(time.Hour)).WriteFiles(t, dir, "client")
	other := authtest.NewCA(t, "other-ca")
	odir := t.TempDir()
	otherCert, otherKey := other.Issue(t, role, time.Now().Add(time.Hour)).WriteFiles(t, odir, role)
	files := func(of string) link.TLSFiles {
		if of == role {
			return link.TLSFiles{Cert: otherCert, Key: otherKey, CA: caPath}
		}
		return link.TLSFiles{Cert: srvCert, Key: srvKey, CA: caPath}
	}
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
	f := onStore(7)
	f.group = "g1"
	filerPort := serve(files("configured filer"), func(s *grpc.Server) { filerpb.RegisterSeaweedFilerServer(s, f) })
	listedPort := serve(files("filer"), func(s *grpc.Server) { filerpb.RegisterSeaweedFilerServer(s, onStore(7)) })
	m := &nodesMaster{filers: []string{"127.0.0.1:8888." + filerPort, "127.0.0.1:8888." + listedPort}}
	master := "127.0.0.1:9333." + serve(files("master"), func(s *grpc.Server) { masterpb.RegisterSeaweedServer(s, m) })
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

// A filer's certificate refusal is as terminal as a master's: the census
// reads the filer's configuration without waiting for the connection, on a
// connection of its own each time, so it answers not_authorized at once
// instead of waiting out the window as an unavailable filer. That holds when
// another CA signed the filer's certificate, also if the filer starts only
// after the census began, and when the filer refuses sw-block's certificate.
func TestCheckSingleFilerRefusesAFilerFromAnotherCA(t *testing.T) {
	ca := authtest.NewCA(t, "seaweedfs-ca")
	dir := t.TempDir()
	caPath := ca.WriteCA(t, dir)
	filerCert, filerKey := ca.Issue(t, "filer", time.Now().Add(time.Hour)).WriteFiles(t, dir, "filer")
	cliCert, cliKey := ca.Issue(t, "sw-block", time.Now().Add(time.Hour)).WriteFiles(t, dir, "client")
	other := authtest.NewCA(t, "other-ca")
	odir := t.TempDir()
	otherFilerCert, otherFilerKey := other.Issue(t, "filer", time.Now().Add(time.Hour)).WriteFiles(t, odir, "filer")
	otherCliCert, otherCliKey := other.Issue(t, "sw-block", time.Now().Add(time.Hour)).WriteFiles(t, odir, "client")
	for _, tc := range []struct {
		name     string
		filer    link.TLSFiles
		client   link.TLSFiles
		starting bool
	}{
		{"filer certificate from another CA", link.TLSFiles{Cert: otherFilerCert, Key: otherFilerKey, CA: caPath}, link.TLSFiles{Cert: cliCert, Key: cliKey, CA: caPath}, false},
		{"filer from another CA starts after the census began", link.TLSFiles{Cert: otherFilerCert, Key: otherFilerKey, CA: caPath}, link.TLSFiles{Cert: cliCert, Key: cliKey, CA: caPath}, true},
		{"our certificate from another CA", link.TLSFiles{Cert: filerCert, Key: filerKey, CA: caPath}, link.TLSFiles{Cert: otherCliCert, Key: otherCliKey, CA: caPath}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shortBounds(t)
			singleFilerWait = 10 * time.Second
			creds, err := link.ServerCredentials(tc.filer)
			if err != nil {
				t.Fatal(err)
			}
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			filer := lis.Addr().String()
			serve := func(lis net.Listener) {
				srv := grpc.NewServer(creds)
				filerpb.RegisterSeaweedFilerServer(srv, &configFiler{group: "g1", masters: []string{"127.0.0.1:9333"}})
				go func() { _ = srv.Serve(lis) }()
				t.Cleanup(srv.Stop)
			}
			// A starting filer holds its port and closes connections until it
			// serves, as in TestCheckSingleFilerPasses.
			gate := &startingListener{Listener: lis, serving: make(chan struct{})}
			if !tc.starting {
				serve(lis)
			} else if squatter, err := net.Listen("tcp", filer); err == nil {
				_ = squatter.Close()
				t.Fatalf("another process could bind the starting filer's port %s", filer)
			} else {
				serve(gate)
			}
			c, err := DialSWFS(SWFSConfig{FilerGRPC: filer, TLS: tc.client})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			start := time.Now()
			result := make(chan error, 1)
			go func() { result <- c.CheckSingleFiler(context.Background()) }()
			if tc.starting {
				for deadline := time.Now().Add(singleFilerWait); gate.closed.Load() == 0; time.Sleep(10 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatal("the census never reached the filer before it served")
					}
				}
				close(gate.serving)
			}
			err = <-result
			got, check := answer.PolicyOf(err)
			if !errors.Is(err, ErrNotSingleFiler) || check != nil || got.Code != "not_authorized" || got.Retryable || time.Since(start) > singleFilerWait/2 {
				t.Fatalf("after %s: policy=%+v check=%v error=%v; want not_authorized at once", time.Since(start), got, check, err)
			}
		})
	}
}
