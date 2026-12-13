package main

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// --chunk-tls-cert, --chunk-tls-key and --chunk-ca go together, are loaded
// at start, and only with walstore-chunk.
func TestWALStoreChunkTLSFlags(t *testing.T) {
	base := func(extra ...string) []string {
		return append(phase150RequiredBlockvolumeArgs(), extra...)
	}
	ca := authtest.NewCA(t, "seaweedfs-ca")
	dir := t.TempDir()
	caPath := ca.WriteCA(t, dir)
	cert, key := ca.Issue(t, "sw-block", time.Now().Add(time.Hour)).WriteFiles(t, dir, "client")
	chunk := []string{"--durable-root=/tmp/sw-block", "--durable-impl=walstore-chunk", "--workspace-lease", "--chunk-filer=x:1"}
	tls := []string{"--chunk-tls-cert=" + cert, "--chunk-tls-key=" + key, "--chunk-ca=" + caPath}
	f, err := parseFlags(base(append(chunk, tls...)...))
	if err != nil || f.chunk.tls != (link.TLSFiles{Cert: cert, Key: key, CA: caPath}) {
		t.Fatalf("walstore-chunk with SeaweedFS TLS: %+v %v", f.chunk.tls, err)
	}
	for name, args := range map[string][]string{
		"no CA":        base(append(chunk, tls[:2]...)...),
		"missing file": base(append(chunk, "--chunk-tls-cert="+filepath.Join(dir, "missing"), tls[1], tls[2])...),
		"on walstore":  base(append([]string{"--durable-root=/tmp/sw-block", "--durable-impl=walstore"}, tls...)...),
	} {
		want := "--chunk-tls-cert/--chunk-tls-key/--chunk-ca"
		if name == "on walstore" {
			want = "--chunk-* flags require --durable-impl=walstore-chunk"
		}
		if _, err := parseFlags(args); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v; want a refusal naming %q", name, err, want)
		}
	}
}

// The holder's catalog link takes the TLS files: a partial set reaches the
// SeaweedFS client, which refuses it at once, before any dial.
func TestChunkWiringDialsWithTheTLSFiles(t *testing.T) {
	ca := authtest.NewCA(t, "seaweedfs-ca")
	cert, _ := ca.Issue(t, "sw-block", time.Now().Add(time.Hour)).WriteFiles(t, t.TempDir(), "client")
	_, err := newChunkWiring(chunkFlags{filer: "127.0.0.1:1", path: defaultChunkPath, tls: link.TLSFiles{Cert: cert}}, nil)
	if err == nil || !strings.Contains(err.Error(), "mutual TLS needs a certificate, its key and a CA") {
		t.Fatalf("a partial TLS set: %v; want the SeaweedFS client's TLS refusal", err)
	}
}
