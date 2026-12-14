//go:build chunkstore_integration

package chunkstore

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"github.com/seaweedfs/seaweed-block/internal/weedtest"
)

// A SeaweedFS cluster with gRPC TLS on (security.toml [grpc]: every server
// requires a client certificate from grpc.ca). With its TLS files sw-block
// opens the catalog (the single-filer census over the masters' TLS, the
// conditional HEAD probe), commits a snapshot, and writes and reads a
// chunk. Control: the same cluster refuses a plaintext client.
func TestIntegration_GRPCTLSCluster(t *testing.T) {
	weed := os.Getenv("CHUNKSTORE_WEED")
	if weed == "" {
		t.Skip("CHUNKSTORE_WEED not set")
	}
	ca := authtest.NewCA(t, "seaweedfs-ca")
	dir := t.TempDir()
	caPath := ca.WriteCA(t, dir)
	security := fmt.Sprintf("[grpc]\nca = %q\n", caPath)
	for _, role := range []string{"master", "volume", "filer"} {
		cert, key := ca.Issue(t, role, time.Now().Add(time.Hour)).WriteFiles(t, dir, role)
		security += fmt.Sprintf("\n[grpc.%s]\ncert = %q\nkey = %q\n", role, cert, key)
	}
	cert, key := ca.Issue(t, "sw-block", time.Now().Add(time.Hour)).WriteFiles(t, dir, "sw-block")
	files := link.TLSFiles{Cert: cert, Key: key, CA: caPath}
	c := weedtest.Start(t, weed, t.TempDir(), weedtest.Options{SizeMB: 256, Max: 32, Security: security,
		Ready: func(filerGRPC string) error {
			cl, err := DialSWFS(SWFSConfig{FilerGRPC: filerGRPC, Collection: "swblock", AssignPath: "/swblock/vols/probe", TLS: files})
			if err != nil {
				return err
			}
			defer cl.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err = cl.Put(ctx, []byte("probe"))
			return err
		}})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	const base = "/swblock/tls"
	cat, client, err := DialBCatalog(ctx, SWFSConfig{FilerGRPC: c.FilerGRPC, Collection: "swblock", AssignPath: base, TLS: files})
	if err != nil {
		t.Fatalf("catalog over TLS: %v", err)
	}
	defer client.Close()
	v := newRef(t, "v")
	if _, err := cat.CreateVolume(ctx, v, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	commitSnapshot(t, cat, v, []byte("a chunk over TLS"), "daily")
	data := bytes.Repeat([]byte("tls|"), 1024)
	fid, err := client.Put(ctx, data)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := client.Get(ctx, fid); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("read back %d bytes of %s: %v", len(got), fid, err)
	}

	plain, cancelPlain := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelPlain()
	if _, _, err := DialBCatalog(plain, SWFSConfig{FilerGRPC: c.FilerGRPC, AssignPath: base}); err == nil {
		t.Fatal("control: a plaintext client opened the catalog of a TLS cluster")
	}
}
