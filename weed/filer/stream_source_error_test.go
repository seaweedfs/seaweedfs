package filer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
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

// Metadata log files are read through this reader. A chunk it does not find has
// to reach the log replay as a missing one, and one it could not read has not.
func TestLogReplayKnowsAMissingChunk(t *testing.T) {
	gone := createTestServer(map[string][]byte{})
	defer gone.Close()
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "disk failure", http.StatusInternalServerError)
	}))
	defer broken.Close()

	for name, test := range map[string]struct {
		url       string
		lookupErr error
		missing   bool
	}{
		"not on its volume":  {url: gone.URL, missing: true},
		"volume not known":   {lookupErr: errors.New("volume 7 not found for fileId 7,01637037d6"), missing: true},
		"lookup unanswered":  {lookupErr: fmt.Errorf("provider lookup failed: %w: all filers down", pb.ErrLookupUnanswered), missing: true},
		"not read":           {url: broken.URL},
		"lookup not allowed": {lookupErr: errors.New("wrong signature")},
	} {
		t.Run(name, func(t *testing.T) {
			lookup := func(ctx context.Context, fileId string) ([]string, error) {
				return []string{test.url + "/" + fileId}, test.lookupErr
			}
			refs := []*filer_pb.LogFileChunkRef{{
				FilerId:  "f0",
				FileTsNs: 1,
				Chunks:   []*filer_pb.FileChunk{{FileId: "7,01637037d6", Size: 8}},
			}}
			_, err := pb.ReadLogFileRefs(context.Background(), refs, func(chunks []*filer_pb.FileChunk) (io.ReadCloser, error) {
				return NewChunkStreamReaderFromLookup(context.Background(), lookup, chunks), nil
			}, 0, 0, pb.PathFilter{PathPrefix: "/"}, func(*filer_pb.SubscribeMetadataResponse) error { return nil }, nil)
			if err == nil || errors.Is(err, pb.ErrLogFileMissing) != test.missing {
				t.Fatalf("the log replay ended with %v, want a missing chunk: %v", err, test.missing)
			}
		})
	}
}

func TestReaderSourceErrorInlineEntry(t *testing.T) {
	reader := NewFileReader(nil, &filer_pb.Entry{Content: []byte("inline")})
	if err := ReaderSourceError(reader); err != nil {
		t.Fatalf("inline content reported a source error: %v", err)
	}
}
