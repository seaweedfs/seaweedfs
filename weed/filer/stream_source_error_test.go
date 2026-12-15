package filer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestChunkStreamReaderSourceError(t *testing.T) {
	server := createTestServer(map[string][]byte{})
	defer server.Close()

	lookup := func(ctx context.Context, fileId string) ([]string, error) {
		return []string{server.URL + "/" + fileId}, nil
	}
	reader := NewChunkStreamReaderFromLookup(context.Background(), lookup,
		[]*filer_pb.FileChunk{{FileId: "7,01637037d6", Size: 8}})

	if _, err := io.ReadAll(reader); err == nil {
		t.Fatal("reading a gone chunk succeeded")
	}
	sourceErr := reader.SourceError()
	if sourceErr == nil {
		t.Fatal("reader kept no source error")
	}
	if !strings.Contains(sourceErr.Error(), "404") {
		t.Fatalf("source error does not name the volume answer: %v", sourceErr)
	}
	if ReaderSourceError(reader) != sourceErr {
		t.Fatal("ReaderSourceError does not return the kept error")
	}
}

func TestChunkStreamReaderSourceErrorOnLookup(t *testing.T) {
	master := &testMasterClient{urls: map[string][]string{}}
	reader := NewChunkStreamReaderFromLookup(context.Background(), master.GetLookupFileIdFunction(),
		[]*filer_pb.FileChunk{{FileId: "7,01637037d6", Size: 8}})

	if _, err := io.ReadAll(reader); err == nil {
		t.Fatal("reading a chunk with no location succeeded")
	}
	if reader.SourceError() == nil {
		t.Fatal("reader kept no source error")
	}
}

// The mount reads metadata log files through this reader. A lookup marked
// unanswered has to reach the log replay intact, or the replay skips the file
// as if its volume were gone.
func TestChunkStreamReaderKeepsAnUnansweredLookup(t *testing.T) {
	lookupErr := fmt.Errorf("volume 7 not found for fileId 7,01637037d6: provider lookup failed: %w: all filers down", pb.ErrLookupUnanswered)
	lookup := func(ctx context.Context, fileId string) ([]string, error) {
		return nil, lookupErr
	}
	refs := []*filer_pb.LogFileChunkRef{{
		FilerId:  "f0",
		FileTsNs: 1,
		Chunks:   []*filer_pb.FileChunk{{FileId: "7,01637037d6", Size: 8}},
	}}
	_, err := pb.ReadLogFileRefs(context.Background(), refs, func(chunks []*filer_pb.FileChunk) (io.ReadCloser, error) {
		return NewChunkStreamReaderFromLookup(context.Background(), lookup, chunks), nil
	}, 0, 0, pb.PathFilter{PathPrefix: "/"}, func(*filer_pb.SubscribeMetadataResponse) error { return nil }, nil)
	if !errors.Is(err, pb.ErrLookupUnanswered) {
		t.Fatalf("the log replay did not keep the unanswered lookup, err=%v", err)
	}
}

func TestReaderSourceErrorInlineEntry(t *testing.T) {
	reader := NewFileReader(nil, &filer_pb.Entry{Content: []byte("inline")})
	if err := ReaderSourceError(reader); err != nil {
		t.Fatalf("inline content reported a source error: %v", err)
	}
}
