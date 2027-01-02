package iceberg

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"path"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc"
)

// stubFilerClient answers only the calls the metadata writers make, tracking
// which paths exist so exclusive creates can be exercised.
type stubFilerClient struct {
	filer_pb.SeaweedFilerClient
	entries map[string][]byte
}

func newStubFilerClient() *stubFilerClient {
	return &stubFilerClient{entries: make(map[string][]byte)}
}

func (c *stubFilerClient) WithFilerClient(_ bool, fn func(client filer_pb.SeaweedFilerClient) error) error {
	return fn(c)
}

func (c *stubFilerClient) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	key := path.Join(req.Directory, req.Name)
	if _, ok := c.entries[key]; !ok {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name}}, nil
}

func (c *stubFilerClient) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest, _ ...grpc.CallOption) (*filer_pb.CreateEntryResponse, error) {
	key := path.Join(req.Directory, req.Entry.Name)
	if _, exists := c.entries[key]; exists && req.OExcl {
		return &filer_pb.CreateEntryResponse{
			Error:     "entry already exists",
			ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS,
		}, nil
	}
	c.entries[key] = req.Entry.Content
	return &filer_pb.CreateEntryResponse{}, nil
}

// Two commits racing off the same base metadata pick the same v{N} file name.
// The loser must be told, not allowed to replace the winner's metadata.
func TestSaveMetadataFileExclusiveRefusesToOverwrite(t *testing.T) {
	client := newStubFilerClient()
	s := &Server{filerClient: client}
	ctx := context.Background()

	if err := s.saveMetadataFile(ctx, "bkt", "ns/tbl", "v2.metadata.json", []byte(`{"winner":true}`), true); err != nil {
		t.Fatalf("first write failed: %v", err)
	}

	err := s.saveMetadataFile(ctx, "bkt", "ns/tbl", "v2.metadata.json", []byte(`{"loser":true}`), true)
	if !errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
		t.Fatalf("second write err = %v, want ErrEntryAlreadyExists", err)
	}

	stored := string(client.entries[path.Join(metadataDirPath("bkt", "ns/tbl"), "v2.metadata.json")])
	if stored != `{"winner":true}` {
		t.Errorf("stored metadata = %s, want the first writer's content", stored)
	}
}

func TestSaveMetadataFileInChunks(t *testing.T) {
	ctx := context.Background()
	stored := func(url, fid string) bool {
		resp, err := http.Get("http://" + url + "/" + fid)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}
	for _, tc := range []struct{ size, chunks int }{
		{inlineContentLimit, 0},
		{inlineContentLimit + 1, 1},
		{2*metadataChunkSize + 1, 3},
		{maxMetadataFileSize, maxMetadataFileSize / metadataChunkSize},
	} {
		for _, cipher := range []bool{false, true} {
			fc := newMemFiler()
			volume, url := fc.serveVolumes(t)
			s := &Server{filerClient: fc, cipher: cipher}
			save := func(name string, content []byte) error {
				return s.saveMetadataFile(ctx, "bkt", "ns/tbl", name, content, true)
			}
			content := bytes.Repeat([]byte("0123456789abcdef"), tc.size/16+1)[:tc.size]
			if err := save("v1.metadata.json", content); err != nil {
				t.Fatalf("%d bytes: %v", tc.size, err)
			}
			entry := fc.entries[path.Join(metadataDirPath("bkt", "ns/tbl"), "v1.metadata.json")]
			if len(entry.Chunks) != tc.chunks || (len(entry.Content) == 0) != (tc.chunks > 0) || entry.Attributes.FileSize != uint64(tc.size) {
				t.Errorf("%d bytes: %d chunks, %d bytes inline, file size %d", tc.size, len(entry.Chunks), len(entry.Content), entry.Attributes.FileSize)
			}
			for _, chunk := range entry.Chunks {
				if (len(chunk.CipherKey) > 0) != cipher {
					t.Errorf("%d bytes: cipher = %v, chunk has a key of %d bytes", tc.size, cipher, len(chunk.CipherKey))
				}
			}
			if got, err := s.loadMetadataFile(ctx, "bkt", "ns/tbl", "v1.metadata.json"); err != nil || !bytes.Equal(got, content) {
				t.Errorf("%d bytes: read %d bytes back, %v", tc.size, len(got), err)
			}

			// A refused entry leaves no chunks.
			if err := save("v1.metadata.json", content); !errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
				t.Errorf("%d bytes: second write: %v", tc.size, err)
			}
			uploads := volume.Uploads()
			if len(uploads) != 2*tc.chunks {
				t.Errorf("%d bytes: %d uploads, want %d", tc.size, len(uploads), 2*tc.chunks)
			}
			for i, upload := range uploads {
				if stored(url, upload.FileID) != (i < tc.chunks) {
					t.Errorf("%d bytes: chunk %d of %d is stored: %v", tc.size, i, len(uploads), i >= tc.chunks)
				}
			}

			// Without a reply the entry may exist, so its chunks stay.
			fc.failFileCreate = errors.New("connection reset")
			if err := save("v2.metadata.json", content); err == nil {
				t.Errorf("%d bytes: no error for a lost reply", tc.size)
			}
			for _, upload := range volume.Uploads()[2*tc.chunks:] {
				if !stored(url, upload.FileID) {
					t.Errorf("%d bytes: chunk %s was deleted after a lost reply", tc.size, upload.FileID)
				}
			}
		}
	}
}

func TestSaveMetadataFileTooLarge(t *testing.T) {
	fc := newMemFiler()
	s := &Server{filerClient: fc}
	err := s.saveMetadataFile(context.Background(), "bkt", "ns/tbl", "v1.metadata.json", make([]byte, maxMetadataFileSize+1), true)
	if reqErr := saveMetadataError("metadata file", err); err == nil || reqErr.status != http.StatusBadRequest {
		t.Errorf("err = %v", err)
	}
	if len(fc.entries) != 0 {
		t.Errorf("%d entries were written", len(fc.entries))
	}
}

// A metadata file left behind by an interrupted commit must not wedge the
// table: the next commit stages under a unique name rather than failing or
// overwriting, and the catalog pointer still decides the winner.
func TestStageOwnedMetadataFallsBackToAUniqueName(t *testing.T) {
	client := newStubFilerClient()
	s := &Server{filerClient: client}
	ctx := context.Background()

	name, location, _, err := s.stageOwnedMetadata(ctx, "bkt", "ns/tbl", "s3://bkt/ns/tbl", "v2.metadata.json", []byte(`{"orphan":true}`))
	if err != nil {
		t.Fatalf("first stage failed: %v", err)
	}
	if name != "v2.metadata.json" {
		t.Errorf("first stage used %q, want the plain versioned name", name)
	}
	if location != "s3://bkt/ns/tbl/metadata/v2.metadata.json" {
		t.Errorf("location = %q", location)
	}

	name, location, _, err = s.stageOwnedMetadata(ctx, "bkt", "ns/tbl", "s3://bkt/ns/tbl", "v2.metadata.json", []byte(`{"second":true}`))
	if err != nil {
		t.Fatalf("second stage failed: %v", err)
	}
	if !strings.HasPrefix(name, "v2-") || !strings.HasSuffix(name, ".metadata.json") {
		t.Errorf("second stage used %q, want a unique v2-* name", name)
	}
	if location != "s3://bkt/ns/tbl/metadata/"+name {
		t.Errorf("location = %q, want it to match the staged name", location)
	}

	stored := string(client.entries[path.Join(metadataDirPath("bkt", "ns/tbl"), "v2.metadata.json")])
	if stored != `{"orphan":true}` {
		t.Errorf("the first file was overwritten: %s", stored)
	}
	if fallback := string(client.entries[path.Join(metadataDirPath("bkt", "ns/tbl"), name)]); fallback != `{"second":true}` {
		t.Errorf("fallback file holds %s, want the second writer's metadata", fallback)
	}
}

// Without the exclusive flag a write still replaces what is there.
func TestSaveMetadataFileOverwrites(t *testing.T) {
	client := newStubFilerClient()
	s := &Server{filerClient: client}
	ctx := context.Background()

	if err := s.saveMetadataFile(ctx, "bkt", "ns/tbl", "v2.metadata.json", []byte(`{"first":true}`), false); err != nil {
		t.Fatalf("first write failed: %v", err)
	}
	if err := s.saveMetadataFile(ctx, "bkt", "ns/tbl", "v2.metadata.json", []byte(`{"second":true}`), false); err != nil {
		t.Fatalf("second write failed: %v", err)
	}

	stored := string(client.entries[path.Join(metadataDirPath("bkt", "ns/tbl"), "v2.metadata.json")])
	if stored != `{"second":true}` {
		t.Errorf("stored metadata = %s, want the second write", stored)
	}
}
