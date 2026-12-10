package repl_util

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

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

	out.Reset()
	cached := &filer_pb.Entry{
		Attributes:  &filer_pb.FuseAttributes{FileSize: 2, Mtime: 50},
		RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 9, RemoteMtime: 100},
		Chunks:      []*filer_pb.FileChunk{{FileId: "1,aa", Offset: 0, Size: 2}},
	}
	if err := CopyFromChunkViews(views, nil, write, cached); err != nil || out.Len() != 2 {
		t.Fatalf("cached file with a stale remote size: wrote %d bytes, err = %v", out.Len(), err)
	}
}

func TestCopyChunkViewsPreservesGaps(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, map[string]string{"/1,aa": "AB", "/1,bb": "CD"}[r.URL.Path])
	}))
	defer srv.Close()
	lookup := func(_ context.Context, id string) ([]string, error) { return []string{srv.URL + "/" + id}, nil }
	chunks := []*filer_pb.FileChunk{{FileId: "1,aa", Offset: 1, Size: 2}, {FileId: "1,bb", Offset: 5, Size: 2}}
	views, err := filer.ViewFromChunks(context.Background(), lookup, chunks, 0, 9)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	err = copyChunkViews(views, lookup, func(p []byte) error { _, err := out.Write(p); return err }, 9)
	if err != nil || out.String() != "\x00AB\x00\x00CD\x00\x00" {
		t.Fatalf("got %q, %v", out.Bytes(), err)
	}
}
