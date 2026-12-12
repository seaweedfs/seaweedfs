package main

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// With --workspace-rpc (the chunk store's only use), --chunk-tls-cert,
// --chunk-tls-key and --chunk-ca are loaded when the flags are read: a
// partial set or a missing file is refused before blockmaster starts.
func TestParseFlags_ChunkTLSLoadedAtParse(t *testing.T) {
	ca := authtest.NewCA(t, "seaweedfs-ca")
	dir := t.TempDir()
	caPath := ca.WriteCA(t, dir)
	cert, key := ca.Issue(t, "sw-block", time.Now().Add(time.Hour)).WriteFiles(t, dir, "client")
	args := func(extra ...string) []string {
		return append([]string{"--authority-store", "authority-dir", "--workspace-rpc", "--chunk-filer", "127.0.0.1:18888"}, extra...)
	}
	f, err := parseFlags(args("--chunk-tls-cert", cert, "--chunk-tls-key", key, "--chunk-ca", caPath))
	if err != nil || f.chunkTLS != (link.TLSFiles{Cert: cert, Key: key, CA: caPath}) {
		t.Fatalf("SeaweedFS TLS files: %+v %v", f.chunkTLS, err)
	}
	if _, err := parseFlags([]string{"--authority-store", "authority-dir", "--chunk-tls-cert", filepath.Join(dir, "missing")}); err != nil {
		t.Fatalf("without --workspace-rpc the files are not used, and not read: %v", err)
	}
	for name, a := range map[string][]string{
		"no CA":        args("--chunk-tls-cert", cert, "--chunk-tls-key", key),
		"missing file": args("--chunk-tls-cert", filepath.Join(dir, "missing"), "--chunk-tls-key", key, "--chunk-ca", caPath),
	} {
		if _, err := parseFlags(a); err == nil || !strings.Contains(err.Error(), "--chunk-tls-cert/--chunk-tls-key/--chunk-ca") {
			t.Errorf("%s: %v; want a refusal naming the flags", name, err)
		}
	}
}
