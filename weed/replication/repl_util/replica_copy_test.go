package repl_util

import (
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/security"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

func TestCopyChunkFromReplicas(t *testing.T) {
	var goodReads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/missing":
			w.WriteHeader(http.StatusNotFound)
		case "/busy":
			w.WriteHeader(http.StatusTooManyRequests)
		case "/truncated":
			w.Header().Set("Content-Length", "4")
			io.WriteString(w, "AB")
		case "/short":
			io.WriteString(w, "AB")
		case "/good":
			goodReads.Add(1)
			io.WriteString(w, "ABCD")
		}
	}))
	defer srv.Close()
	view := &filer.ChunkView{ViewSize: 4, ChunkSize: 4, FileId: "1,aa"}
	for _, tc := range []struct {
		name      string
		paths     []string
		want      string
		wantErr   error
		goodReads int32
	}{
		{"retry before writing", []string{"/missing", "/good"}, "ABCD", nil, 1},
		{"all replicas missing", []string{"/missing", "/missing"}, "", util_http.ErrNotFound, 0},
		{"terminal read error", []string{"/busy"}, "", util_http.ErrTooManyRequests, 0},
		{"partial read error", []string{"/truncated", "/good"}, "AB", io.ErrUnexpectedEOF, 0},
		{"short successful response", []string{"/short", "/good"}, "AB", io.ErrUnexpectedEOF, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			goodReads.Store(0)
			var urls []string
			for _, p := range tc.paths {
				urls = append(urls, srv.URL+p)
			}
			var out bytes.Buffer
			err := copyChunkFromReplicas(view, urls, nil, func(p []byte) error { _, err := out.Write(p); return err })
			if !errors.Is(err, tc.wantErr) || out.String() != tc.want || goodReads.Load() != tc.goodReads {
				t.Fatalf("got %q, err %v, good replica reads %d", out.Bytes(), err, goodReads.Load())
			}
		})
	}
	wantErr := errors.New("destination write failed")
	var writes int
	err := copyChunkFromReplicas(view, []string{srv.URL + "/good", srv.URL + "/good"}, nil, func([]byte) error {
		writes++
		return wantErr
	})
	if !errors.Is(err, wantErr) || writes != 1 {
		t.Fatalf("write failure: got %v after %d writes", err, writes)
	}
}

func TestCopyChunkFromReplicasSendsSourceCredentialToFilerProxy(t *testing.T) {
	check := security.NewBasicAuth("admin", "secret")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !check.Allows(r) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		io.WriteString(w, "ABCD")
	}))
	defer srv.Close()
	view := &filer.ChunkView{ViewSize: 4, ChunkSize: 4, FileId: "1,aa"}
	basic := security.FilerBasicAuth("admin", "secret")
	provider := func(bool) security.EncodedJwt { return basic }
	var out bytes.Buffer
	err := copyChunkFromReplicas(view, []string{util_http.ProxyChunkUrl(srv.Listener.Addr().String(), view.FileId)}, provider, func(p []byte) error { _, err := out.Write(p); return err })
	if err != nil || out.String() != "ABCD" {
		t.Fatalf("got %q, err %v", out.Bytes(), err)
	}
}

func TestViewFromChunksResolvesManifestWithSourceCredential(t *testing.T) {
	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 4, ModifiedTsNs: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	filerSource := startBasicAuthProxySource(t, map[string]string{"3,01637037d6": string(manifest), "3,02637037d6": "ABCD"})
	entry := &filer_pb.Entry{
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 4, IsChunkManifest: true, ModifiedTsNs: 1}},
		Attributes: &filer_pb.FuseAttributes{FileSize: 4},
	}
	got, err := copyEntry(t, filerSource, entry)
	if err != nil || string(got) != "ABCD" {
		t.Fatalf("got %q, err %v", got, err)
	}
}

func TestCopyFromChunkViewsDecryptsManifestWithSourceCredential(t *testing.T) {
	upload := newKMSUpload(t, setupLocalKMS(t))
	want := randomPlaintext(t, 2*kmsTestChunkSize+5)
	upload.addPart(t, want, true)
	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: upload.chunks})
	if err != nil {
		t.Fatal(err)
	}
	chunks := map[string]string{"9,abc": string(manifest)}
	for _, chunk := range upload.chunks {
		chunks[chunk.FileId] = string(upload.ciphertext[chunk.Offset : chunk.Offset+int64(chunk.Size)])
	}
	filerSource := startBasicAuthProxySource(t, chunks)
	entry := upload.entry()
	entry.Chunks = []*filer_pb.FileChunk{{FileId: "9,abc", Size: uint64(len(want)), IsChunkManifest: true}}
	entry.Attributes = &filer_pb.FuseAttributes{FileSize: uint64(len(want))}
	got, err := copyEntry(t, filerSource, entry)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("got %d bytes, err %v", len(got), err)
	}
}

// startBasicAuthProxySource serves chunks through a filer proxy that requires
// Basic Auth, and directly from a volume server found by LookupVolume.
func startBasicAuthProxySource(t *testing.T, chunks map[string]string) *source.FilerSource {
	t.Helper()
	check := security.NewBasicAuth("admin", "secret")
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !check.Allows(r) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		io.WriteString(w, chunks[r.URL.Query().Get(util_http.ProxyChunkIdParam)])
	}))
	t.Cleanup(proxy.Close)
	volumeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, chunks[r.URL.Path[1:]])
	}))
	t.Cleanup(volumeServer.Close)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, &chunkLookupFiler{volumeServer: volumeServer.Listener.Addr().String()})
	go server.Serve(listener)
	t.Cleanup(func() { server.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })

	filerSource := &source.FilerSource{}
	if err := filerSource.DoInitialize(proxy.Listener.Addr().String(), listener.Addr().String(), "/", true); err != nil {
		t.Fatal(err)
	}
	filerSource.SetGrpcDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))
	noJwt := func(bool) security.EncodedJwt { return "" }
	filerSource.SetFilerJwtProvider(util_http.WithFilerBasicAuth(noJwt, security.FilerBasicAuth("admin", "secret")))
	return filerSource
}
