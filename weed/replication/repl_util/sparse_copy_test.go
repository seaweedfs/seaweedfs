package repl_util

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse/ssetest"
)

type chunkLookupFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	volumeServer string
}

func (s *chunkLookupFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	locationsMap := make(map[string]*filer_pb.Locations)
	for _, vid := range req.VolumeIds {
		locationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: s.volumeServer}}}
	}
	return &filer_pb.LookupVolumeResponse{LocationsMap: locationsMap}, nil
}

func startChunkSource(t *testing.T, chunks map[string]string) *source.FilerSource {
	t.Helper()
	volumeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, chunks[r.URL.Path[1:]])
	}))
	t.Cleanup(volumeServer.Close)
	return startSource(t, volumeServer.Listener.Addr().String())
}

// startSource starts a filer whose chunks are all on volumeServer.
func startSource(t *testing.T, volumeServer string) *source.FilerSource {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, &chunkLookupFiler{volumeServer: volumeServer})
	go server.Serve(listener)
	t.Cleanup(func() { server.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })

	address := listener.Addr().String()
	filerSource := &source.FilerSource{}
	if err := filerSource.DoInitialize(address, address, "/", false); err != nil {
		t.Fatal(err)
	}
	filerSource.SetGrpcDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))
	return filerSource
}

func copyEntry(t *testing.T, filerSource *source.FilerSource, entry *filer_pb.Entry) ([]byte, error) {
	t.Helper()
	views, err := ViewFromChunks(filerSource, entry.GetChunks(), int64(entry.GetAttributes().GetFileSize()))
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	err = CopyFromChunkViews(views, filerSource, func(p []byte) error { _, err := out.Write(p); return err }, entry)
	return out.Bytes(), err
}

func TestCopyFromChunkViewsAllHole(t *testing.T) {
	entry := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: 9}}
	views := filer.NewIntervalList[*filer.ChunkView]()
	var out bytes.Buffer
	write := func(p []byte) error { _, err := out.Write(p); return err }
	if err := CopyFromChunkViews(views, nil, write, entry); err != nil || !bytes.Equal(out.Bytes(), make([]byte, 9)) {
		t.Fatalf("all-hole file: got %q, %v", out.Bytes(), err)
	}

	wantErr := errors.New("sink full")
	if err := CopyFromChunkViews(views, nil, func([]byte) error { return wantErr }, entry); !errors.Is(err, wantErr) {
		t.Fatalf("padding write error = %v, want %v", err, wantErr)
	}

	out.Reset()
	entry.RemoteEntry = &filer_pb.RemoteEntry{RemoteSize: 9}
	if err := CopyFromChunkViews(views, nil, write, entry); err != nil || out.Len() != 0 {
		t.Fatalf("remote-only file: wrote %d bytes, err = %v", out.Len(), err)
	}
}

func TestCopyFromChunkViewsPreservesGaps(t *testing.T) {
	filerSource := startChunkSource(t, map[string]string{"1,aa": "AB", "1,bb": "CD"})
	entry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{FileSize: 9},
		Chunks:     []*filer_pb.FileChunk{{FileId: "1,aa", Offset: 1, Size: 2}, {FileId: "1,bb", Offset: 5, Size: 2}},
	}
	if got, err := copyEntry(t, filerSource, entry); err != nil || string(got) != "\x00AB\x00\x00CD\x00\x00" {
		t.Fatalf("got %q, %v", got, err)
	}
}

// The copy of an encrypted object is what S3 reads from it: chunks with keys of
// their own, chunks that are not encrypted, newer chunks over older ones, holes.
func TestCopyFromChunkViewsDecryptsMixedChunks(t *testing.T) {
	ssetest.UseKEK(t)
	volume := ssetest.NewVolume(t)
	filerSource := startSource(t, volume.Addr())
	check := func(name string, entry *filer_pb.Entry, want []byte) {
		t.Helper()
		if got, err := copyEntry(t, filerSource, entry); err != nil || !bytes.Equal(got, want) {
			t.Errorf("%s: %d bytes of %d, equal: %v, %v", name, len(got), len(want), bytes.Equal(got, want), err)
		}
	}

	entry, plain := volume.Overlapping(t)
	check("overlapping", entry, plain)
	check("overlapping, in a manifest", volume.Manifest(t, entry), plain)

	// Of two parts only one is encrypted.
	for keyed := range 2 {
		parts := [][]byte{ssetest.Random(t, 1000), ssetest.Random(t, 700)}
		entry := volume.Multipart(t, parts, 1000)
		beside := volume.Plain(entry.Chunks[1-keyed].Offset, parts[1-keyed])
		entry.Chunks[1-keyed] = beside
		check(fmt.Sprintf("only part %d encrypted", keyed+1), entry, slices.Concat(parts...))
	}

	plain = ssetest.Random(t, 1000)
	entry = volume.SinglePart(t, plain, 1000, false)
	check("single chunk", entry, plain)
	entry.Attributes.FileSize = 1500
	check("single chunk, then a hole", entry, append(plain, make([]byte, 500)...))
}

func TestCopyFromChunkViewsCachedRemoteFile(t *testing.T) {
	filerSource := startChunkSource(t, map[string]string{"1,aa": "AB"})
	entry := &filer_pb.Entry{
		Attributes:  &filer_pb.FuseAttributes{FileSize: 2, Mtime: 50},
		RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 9, RemoteMtime: 100},
		Chunks:      []*filer_pb.FileChunk{{FileId: "1,aa", Offset: 0, Size: 2}},
	}
	if got, err := copyEntry(t, filerSource, entry); err != nil || string(got) != "AB" {
		t.Fatalf("cached file with a stale remote size: got %q, %v", got, err)
	}
}

func TestCopyInlineContent(t *testing.T) {
	entry := &filer_pb.Entry{Content: []byte("abc"), Attributes: &filer_pb.FuseAttributes{}}
	for _, tc := range []struct {
		size   uint64
		remote *filer_pb.RemoteEntry
		want   string
	}{
		{6, nil, "abc\x00\x00\x00"},
		{3, nil, "abc"},
		{2, nil, "abc"},
		// A remote object may supply the rest of the file.
		{6, &filer_pb.RemoteEntry{RemoteSize: 6}, "abc"},
	} {
		entry.Attributes.FileSize = tc.size
		entry.RemoteEntry = tc.remote
		var out bytes.Buffer
		err := CopyInlineContent(entry, func(p []byte) error { _, err := out.Write(p); return err })
		if err != nil || out.String() != tc.want {
			t.Errorf("size %d: got %q, %v, want %q", tc.size, out.Bytes(), err, tc.want)
		}
	}
}

func TestCopyInlineContentPaddingError(t *testing.T) {
	entry := &filer_pb.Entry{Content: []byte("abc"), Attributes: &filer_pb.FuseAttributes{FileSize: 1 << 20}}
	wantErr := errors.New("sink full")
	writes := 0
	err := CopyInlineContent(entry, func(p []byte) error {
		writes++
		if writes == 1 {
			return nil
		}
		if len(p) > 256*1024 {
			t.Fatalf("padding write too large: %d", len(p))
		}
		return wantErr
	})
	if !errors.Is(err, wantErr) || writes != 2 {
		t.Fatalf("got %d writes and %v, want 2 writes and %v", writes, err, wantErr)
	}
}
