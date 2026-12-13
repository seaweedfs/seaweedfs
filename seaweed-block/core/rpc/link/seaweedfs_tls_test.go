package link_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// A SeaweedFS link presents the client certificate a SeaweedFS server
// requires and verifies the server's chain against the CA, but not the
// dialed name, as SeaweedFS's own gRPC clients do. Control: the master
// link's name check refuses the same server. A server certificate from
// another CA is refused as a trust failure; partial files at start.
func TestSeaweedFSLinkVerifiesTheChainNotTheName(t *testing.T) {
	ca := authtest.NewCA(t, "seaweedfs-ca")
	dir := t.TempDir()
	caPath := ca.WriteCA(t, dir)
	srvCert, srvKey := ca.Issue(t, "filer01", time.Now().Add(time.Hour)).WriteFiles(t, dir, "filer")
	cliCert, cliKey := ca.Issue(t, "sw-block", time.Now().Add(time.Hour)).WriteFiles(t, dir, "client")
	files := link.TLSFiles{Cert: cliCert, Key: cliKey, CA: caPath}

	// Each server requires a client certificate from the CA, as a SeaweedFS
	// server with [grpc] TLS does.
	serve := func(cert, key string) string {
		creds, err := link.ServerCredentials(link.TLSFiles{Cert: cert, Key: key, CA: caPath})
		if err != nil {
			t.Fatal(err)
		}
		srv := link.NewServer(link.ServerConfig{}, creds)
		healthpb.RegisterHealthServer(srv, health.NewServer())
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = srv.Serve(ln) }()
		t.Cleanup(srv.Stop)
		return ln.Addr().String()
	}
	// The server's certificate names 127.0.0.1 and localhost, never the
	// name dialed here.
	call := func(addr string, tls grpc.DialOption) error {
		conn, err := link.DialSeaweedFS(addr, tls, grpc.WithAuthority("filer01.invalid"))
		if err != nil {
			return err
		}
		defer conn.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
		return err
	}
	addr := serve(srvCert, srvKey)
	seaweedfs, err := link.SeaweedFSCredentials(files)
	if err != nil {
		t.Fatal(err)
	}
	if err := call(addr, seaweedfs); err != nil {
		t.Fatalf("a server certificate from the CA that does not name the dialed host: %v", err)
	}
	named, err := link.ClientCredentials(files, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := call(addr, named); err == nil {
		t.Fatal("control: the name check accepted a name the server's certificate does not carry")
	}
	if err := call(addr, nil); err == nil {
		t.Fatal("a plaintext client was served by the TLS server")
	}

	other := authtest.NewCA(t, "other-ca")
	odir := t.TempDir()
	oc, ok := other.Issue(t, "filer01", time.Now().Add(time.Hour)).WriteFiles(t, odir, "filer")
	err = call(serve(oc, ok), seaweedfs)
	if err == nil {
		t.Fatal("a server certificate from another CA was accepted")
	}
	got, check := answer.PolicyOf(err)
	if check != nil || got.Code != "not_authorized" || got.Retryable || got.Cure != "fix the trusted CA before retrying" {
		t.Fatalf("another CA: policy=%+v check=%v error=%v", got, check, err)
	}

	if _, err := link.SeaweedFSCredentials(link.TLSFiles{Cert: cliCert, Key: cliKey}); err == nil {
		t.Fatal("a certificate and key without a CA were accepted")
	}
}
