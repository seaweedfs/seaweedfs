package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeVolumeServer accepts chunk uploads and records what it received, so a
// test can check the bytes actually left the filer entry. It also serves
// chunk reads of what it holds.
type fakeVolumeServer struct {
	mu     sync.Mutex
	server *httptest.Server
	parts  map[string][]byte // fid → data
}

func startFakeVolumeServer(t *testing.T) *fakeVolumeServer {
	t.Helper()
	initGlobalHTTPClientOnce.Do(util_http.InitGlobalHttpClient)

	v := &fakeVolumeServer{parts: make(map[string][]byte)}
	v.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fid := strings.TrimPrefix(r.URL.Path, "/")
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			// A chunk read, answered as a volume server does (ranges included).
			v.mu.Lock()
			data, ok := v.parts[fid]
			v.mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(data))
			return
		}
		// The uploader sends the payload as a single form-data part named
		// "file" with an empty filename, which FormFile will not match.
		reader, err := r.MultipartReader()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		part, err := reader.NextPart()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		data, err := io.ReadAll(part)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		v.mu.Lock()
		v.parts[fid] = data
		v.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"name": fid, "size": len(data)})
	}))
	t.Cleanup(v.server.Close)
	return v
}

func (v *fakeVolumeServer) put(fid string, data []byte) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.parts[fid] = data
}

func (v *fakeVolumeServer) hostPort(t *testing.T) string {
	t.Helper()
	u, err := url.Parse(v.server.URL)
	if err != nil {
		t.Fatalf("parse fake volume url: %v", err)
	}
	return u.Host
}

func (v *fakeVolumeServer) uploaded() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.parts)
}

func (v *fakeVolumeServer) dataFor(fid string) []byte {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.parts[fid]
}

// AssignVolume on the fake filer hands out sequential fids pointing at the
// fake volume server.
func (f *fakeFilerServer) enableAssign(volumeServer string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.assignVolumeServer = volumeServer
}

func TestSaveFilerFileKeepsSmallContentInline(t *testing.T) {
	fakeServer, client := startFakeFiler(t)

	content := []byte(strings.Repeat("m", inlineContentLimit))
	if err := saveFilerFile(context.Background(), client, "/buckets/lake/ns/tbl/metadata", "snap.avro", content); err != nil {
		t.Fatalf("saveFilerFile: %v", err)
	}

	entry := fakeServer.getEntry("/buckets/lake/ns/tbl/metadata", "snap.avro")
	if entry == nil {
		t.Fatal("entry not created")
	}
	if len(entry.Content) != len(content) {
		t.Errorf("inline content is %d bytes, want %d", len(entry.Content), len(content))
	}
	if len(entry.Chunks) != 0 {
		t.Errorf("small file got %d chunks, want inline only", len(entry.Chunks))
	}
}

// A compacted data file must land in volumes, not in Entry.Content: an inline
// entry that big is stored verbatim by the filer store and rides the metadata
// change log as one event too large for a volume server to accept.
func TestSaveFilerFileChunksLargeContent(t *testing.T) {
	fakeServer, client := startFakeFiler(t)
	volumeServer := startFakeVolumeServer(t)
	fakeServer.enableAssign(volumeServer.hostPort(t))

	content := make([]byte, 3*filerFileChunkSize/2)
	for i := range content {
		content[i] = byte(i)
	}

	if err := saveFilerFile(context.Background(), client, "/buckets/lake/ns/tbl/data", "compact-1.parquet", content); err != nil {
		t.Fatalf("saveFilerFile: %v", err)
	}

	entry := fakeServer.getEntry("/buckets/lake/ns/tbl/data", "compact-1.parquet")
	if entry == nil {
		t.Fatal("entry not created")
	}
	if len(entry.Content) != 0 {
		t.Errorf("large file kept %d bytes inline, want none", len(entry.Content))
	}
	if len(entry.Chunks) != 2 {
		t.Fatalf("got %d chunks, want 2", len(entry.Chunks))
	}
	if entry.Attributes.FileSize != uint64(len(content)) {
		t.Errorf("file size %d, want %d", entry.Attributes.FileSize, len(content))
	}
	if volumeServer.uploaded() != 2 {
		t.Errorf("volume server received %d uploads, want 2", volumeServer.uploaded())
	}

	// Reassembling the chunks in offset order gives back the original bytes.
	rejoined := make([]byte, len(content))
	for _, chunk := range entry.Chunks {
		data := volumeServer.dataFor(chunk.FileId)
		if uint64(len(data)) != chunk.Size {
			t.Fatalf("chunk %s holds %d bytes, entry says %d", chunk.FileId, len(data), chunk.Size)
		}
		copy(rejoined[chunk.Offset:], data)
	}
	if string(rejoined) != string(content) {
		t.Error("reassembled chunks differ from the original content")
	}
}

// A failed upload must not silently fall back to an inline entry.
func TestSaveFilerFileFailsWhenUploadFails(t *testing.T) {
	fakeServer, client := startFakeFiler(t)

	content := make([]byte, filerFileChunkSize+1)
	err := saveFilerFile(context.Background(), client, "/buckets/lake/ns/tbl/data", "compact-2.parquet", content)
	if err == nil {
		t.Fatal("expected an error when no volume can be assigned")
	}
	if entry := fakeServer.getEntry("/buckets/lake/ns/tbl/data", "compact-2.parquet"); entry != nil {
		t.Errorf("entry created despite the failed upload: %d inline bytes", len(entry.Content))
	}
}

// The volume servers of a filer run with -encryptVolumeData hold no plaintext,
// so a file the worker writes is encrypted there too, each chunk under the key
// its entry holds. The worker reads its own file back, and the chunk digests are
// those of the plaintext, in the filer's digest, whether it encrypts or not.
func TestSaveFilerFileFollowsTheFilersSettings(t *testing.T) {
	const dir, name = "/buckets/lake/ns/tbl/data", "compact-1.parquet"
	content := make([]byte, 3*filerFileChunkSize/2)
	for i := range content {
		content[i] = byte(i)
	}
	for _, encrypt := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypt=%v", encrypt), func(t *testing.T) {
			srv, client := startRemoteCachingFiler(t)
			srv.enableAssign(srv.volumeHost)
			srv.configuration = &filer_pb.GetFilerConfigurationResponse{Cipher: encrypt, Digest: util.DigestSha256}
			if err := saveFilerFile(context.Background(), client, dir, name, content); err != nil {
				t.Fatalf("saveFilerFile: %v", err)
			}

			entry := srv.getEntry(dir, name)
			if len(entry.GetChunks()) != 2 {
				t.Fatalf("got %d chunks, want 2", len(entry.GetChunks()))
			}
			for _, chunk := range entry.Chunks {
				plain := content[chunk.Offset : chunk.Offset+int64(chunk.Size)]
				if got := !bytes.Contains(srv.volume.dataFor(chunk.FileId), plain[:1024]); got != encrypt {
					t.Errorf("chunk at %d: encrypted on the volume server is %v, want %v", chunk.Offset, got, encrypt)
				}
				if got := len(chunk.CipherKey) > 0; got != encrypt {
					t.Errorf("chunk at %d: has a key is %v, want %v", chunk.Offset, got, encrypt)
				}
				if want := util.Base64Encode(util.Md5For(util.DigestSha256, plain)); chunk.ETag != want {
					t.Errorf("chunk at %d: digest %q, want the plaintext's %q", chunk.Offset, chunk.ETag, want)
				}
			}
			got, err := readEntryContent(context.Background(), client, entry, name)
			if err != nil || !bytes.Equal(got, content) {
				t.Errorf("the file does not read back as written: %d bytes, %v", len(got), err)
			}
		})
	}
}

// Without the filer's settings, or with a digest this process cannot write, a
// large file is not written at all.
func TestSaveFilerFileNeedsTheFilersSettings(t *testing.T) {
	const dir, name = "/buckets/lake/ns/tbl/data", "compact-1.parquet"
	for _, tc := range []struct {
		name          string
		configuration *filer_pb.GetFilerConfigurationResponse
		err           error
		want          string
	}{
		{"unknown digest", &filer_pb.GetFilerConfigurationResponse{Digest: "sha3"}, nil, "unknown digest"},
		{"no answer", nil, status.Error(codes.Unavailable, "filer is restarting"), "filer is restarting"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, client := startRemoteCachingFiler(t)
			srv.enableAssign(srv.volumeHost)
			srv.configuration, srv.configurationErr = tc.configuration, tc.err
			err := saveFilerFile(context.Background(), client, dir, name, make([]byte, inlineContentLimit+1))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("saveFilerFile: %v, want %q", err, tc.want)
			}
			if srv.volume.uploaded() != 0 || srv.getEntry(dir, name) != nil {
				t.Error("the file was written")
			}
		})
	}
}
