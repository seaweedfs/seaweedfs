package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// The direct commands' SeaweedFS TLS identity is --chunk-tls-cert,
// --chunk-tls-key and --chunk-ca, by default SW_BLOCK_CHUNK_TLS_CERT/_KEY/_CA.
// With it they reach a filer that serves only mutual TLS (its answer,
// Unimplemented here, is the filer's); with the flags emptied over the
// environment they do not; a partial set is refused before any dial.
func TestDirectCommandsTakeSeaweedFSTLSFromFlagsOrTheEnvironment(t *testing.T) {
	ca := authtest.NewCA(t, "seaweedfs-ca")
	dir := t.TempDir()
	caPath := ca.WriteCA(t, dir)
	srvCert, srvKey := ca.Issue(t, "filer", time.Now().Add(time.Hour)).WriteFiles(t, dir, "filer")
	cert, key := ca.Issue(t, "operator", time.Now().Add(time.Hour)).WriteFiles(t, dir, "operator")
	creds, err := link.ServerCredentials(link.TLSFiles{Cert: srvCert, Key: srvKey, CA: caPath})
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(creds)
	filerpb.RegisterSeaweedFilerServer(srv, filerpb.UnimplementedSeaweedFilerServer{})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	lookup := func(tls link.TLSFiles) error {
		f, closeFn, err := dialChunkFiler(lis.Addr().String(), tls)
		if err != nil {
			return err
		}
		defer closeFn()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err = f.LookupEntry(ctx, "/swblock", "v")
		return err
	}
	parse := func(args ...string) link.TLSFiles {
		fs := flag.NewFlagSet("chunk", flag.ContinueOnError)
		var tls link.TLSFiles
		chunkTLSFlags(fs, &tls)
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
		return tls
	}

	t.Setenv(envChunkTLSCert, cert)
	t.Setenv(envChunkTLSKey, key)
	t.Setenv(envChunkTLSCA, caPath)
	if err := lookup(parse()); status.Code(err) != codes.Unimplemented {
		t.Fatalf("the environment's identity: %v; want the filer's Unimplemented", err)
	}
	if err := lookup(parse("--chunk-tls-cert", "", "--chunk-tls-key", "", "--chunk-ca", "")); err == nil || status.Code(err) == codes.Unimplemented {
		t.Fatalf("control: a plaintext client got the TLS filer's answer: %v", err)
	}
	t.Setenv(envChunkTLSCert, "")
	t.Setenv(envChunkTLSKey, "")
	t.Setenv(envChunkTLSCA, "")
	if err := lookup(parse("--chunk-tls-cert", cert, "--chunk-tls-key", key, "--chunk-ca", caPath)); status.Code(err) != codes.Unimplemented {
		t.Fatalf("the flags' identity: %v; want the filer's Unimplemented", err)
	}
	if err := lookup(link.TLSFiles{Cert: cert}); err == nil || !strings.Contains(err.Error(), "--chunk-tls-cert/--chunk-tls-key/--chunk-ca") {
		t.Fatalf("a partial TLS identity: %v; want a refusal naming the flags", err)
	}
}

// The catalog commands and verify hand their TLS flags to the filer dial.
func TestDirectCommandsDialWithTheirTLSFlags(t *testing.T) {
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	prevDial, prevResolve := dialChunkFiler, resolveVolumeID
	t.Cleanup(func() { dialChunkFiler, resolveVolumeID = prevDial, prevResolve })
	resolveVolumeID = func(context.Context, string, string) (layout.VolumeID, error) { return id, nil }
	var got []link.TLSFiles
	dialChunkFiler = func(_ string, tls link.TLSFiles) (chunkstore.Filer, func() error, error) {
		got = append(got, tls)
		return nil, nil, errors.New("not dialed in this test")
	}
	args := []string{"--master", "127.0.0.1:9180", "--volume", "v", "--chunk-filer", "127.0.0.1:18888",
		"--chunk-tls-cert", "/tls/c.pem", "--chunk-tls-key", "/tls/k.pem", "--chunk-ca", "/tls/ca.pem"}
	chunkSnapshots(args, io.Discard, io.Discard)
	chunkVerify(args, io.Discard, io.Discard)
	want := link.TLSFiles{Cert: "/tls/c.pem", Key: "/tls/k.pem", CA: "/tls/ca.pem"}
	if len(got) != 2 || got[0] != want || got[1] != want {
		t.Fatalf("dialed with %+v; want snapshots and verify both with %+v", got, want)
	}
}
