package weed_server

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

type chunkCopyMaster struct {
	master_pb.UnimplementedSeaweedServer
	volumeURL string
	nextID    atomic.Uint64
}

func (m *chunkCopyMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{
		Url: m.volumeURL, PublicUrl: m.volumeURL, NewVids: []uint32{1},
	}}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

func (m *chunkCopyMaster) Assign(context.Context, *master_pb.AssignRequest) (*master_pb.AssignResponse, error) {
	return &master_pb.AssignResponse{Fid: fmt.Sprintf("1,%x00000001", 100+m.nextID.Add(1)), Location: &master_pb.Location{Url: m.volumeURL}, Count: 1}, nil
}

func (m *chunkCopyMaster) LookupVolume(_ context.Context, req *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	resp := &master_pb.LookupVolumeResponse{}
	for _, id := range req.VolumeOrFileIds {
		resp.VolumeIdLocations = append(resp.VolumeIdLocations, &master_pb.LookupVolumeResponse_VolumeIdLocation{
			VolumeOrFileId: id, Locations: []*master_pb.Location{{Url: m.volumeURL, PublicUrl: m.volumeURL}},
		})
	}
	return resp, nil
}

// startChunkCopyFixture serves chunks from a fake volume server, keeps what is
// written to it, and returns a filer server whose store holds nothing yet.
func startChunkCopyFixture(t *testing.T, ctx context.Context, chunks map[string][]byte) (*FilerServer, *renameTestStore, *wdclient.MasterClient) {
	t.Helper()
	return startChunkCopyFixtureWithUploadHook(t, ctx, chunks, nil)
}

// onUpload, when set, runs as the volume server receives a chunk upload,
// before the upload is answered.
func startChunkCopyFixtureWithUploadHook(t *testing.T, ctx context.Context, chunks map[string][]byte, onUpload func()) (*FilerServer, *renameTestStore, *wdclient.MasterClient) {
	t.Helper()
	operation.InvalidateVolumeIdLocationCache("1")
	t.Cleanup(func() { operation.InvalidateVolumeIdLocationCache("1") })
	var mu sync.Mutex
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodGet:
			data, ok := chunks[r.URL.Path]
			if !ok {
				http.NotFound(w, r)
				return
			}
			http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(data))
		case http.MethodPut:
			data, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			chunks[r.URL.Path] = data
			if onUpload != nil {
				onUpload()
			}
			w.WriteHeader(http.StatusCreated)
		case http.MethodPost:
			form, err := r.MultipartReader()
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			part, err := form.NextRawPart()
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			data, err := io.ReadAll(part)
			if err == nil && part.Header.Get("Content-Encoding") == "gzip" {
				// a volume server unzips a needle for a reader that does not take gzip
				data, err = util.DecompressData(data)
			}
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			chunks[r.URL.Path] = data
			w.WriteHeader(http.StatusCreated)
			fmt.Fprintf(w, `{"size":%d}`, len(data))
		}
	}))
	t.Cleanup(volume.Close)
	masterAddr := startFakeMasterServerForLeaderLookup(t, &chunkCopyMaster{volumeURL: strings.TrimPrefix(volume.URL, "http://")})
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	mc := wdclient.NewMasterClient(dialOption, "", cluster.FilerType, "", "", "",
		*pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"m": masterAddr}))
	go mc.KeepConnectedToMaster(ctx)
	mc.WaitUntilConnected(ctx)
	if ctx.Err() != nil {
		t.Fatal(ctx.Err())
	}
	store := newRenameTestStore()
	fs := &FilerServer{filer: newRenameTestFiler(t, store), option: &FilerOption{}, grpcDialOption: dialOption,
		entryLockTable: util.NewLockTable[util.FullPath]()}
	fs.filer.MasterClient = mc
	return fs, store, mc
}

func copyEntryThroughHandler(t *testing.T, ctx context.Context, fs *FilerServer, src, dst string) *filer.Entry {
	t.Helper()
	rec := httptest.NewRecorder()
	fs.PostHandler(rec, httptest.NewRequest(http.MethodPost, dst+"?cp.from="+src, http.NoBody).WithContext(ctx), 0)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("copy: status %d, body %s", rec.Code, rec.Body.String())
	}
	entry, err := fs.filer.FindEntry(ctx, util.FullPath(dst))
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

func TestCopyChunkManifestPreservesOverwrites(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	old := &filer_pb.FileChunk{FileId: "1,0100000001", Size: 7, ModifiedTsNs: 1}
	filer_pb.BeforeEntrySerialization([]*filer_pb.FileChunk{old})
	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: []*filer_pb.FileChunk{old}})
	if err != nil {
		t.Fatal(err)
	}
	fs, store, mc := startChunkCopyFixture(t, ctx, map[string][]byte{"/1,0100000001": []byte("OLD old"), "/1,0200000001": []byte("NEW"), "/1,0300000001": manifest})

	src := newFileEntry("/src", 1)
	src.Chunks = []*filer_pb.FileChunk{
		{FileId: "1,0300000001", Size: old.Size, ModifiedTsNs: 1, IsChunkManifest: true},
		{FileId: "1,0200000001", Size: 3, ModifiedTsNs: 2},
	}
	filer_pb.BeforeEntrySerialization(src.Chunks)
	filer_pb.AfterEntryDeserialization(src.Chunks)
	store.entries["/src"] = src
	read := func(entry *filer.Entry) string {
		t.Helper()
		var buf bytes.Buffer
		if err := filer.StreamContent(mc, &buf, entry.Chunks, 0, int64(old.Size)); err != nil {
			t.Fatal(err)
		}
		return buf.String()
	}
	if got := read(src); got != "NEW old" {
		t.Fatalf("source reads %q, want NEW old", got)
	}
	if got := read(copyEntryThroughHandler(t, ctx, fs, "/src", "/dst")); got != "NEW old" {
		t.Fatalf("copied file reads %q, want NEW old", got)
	}
}

func TestCopyChunkKeepsEncryption(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	plain := []byte(strings.Repeat("encrypted chunk data ", 20))
	compressed, err := util.GzipData(plain)
	if err != nil {
		t.Fatal(err)
	}
	cipherKey := util.GenCipherKey()
	ciphertext, err := util.Encrypt(compressed, cipherKey)
	if err != nil {
		t.Fatal(err)
	}
	fs, store, mc := startChunkCopyFixture(t, ctx, map[string][]byte{"/1,0100000001": ciphertext})

	src := newFileEntry("/src", 1)
	src.Chunks = []*filer_pb.FileChunk{{FileId: "1,0100000001", Size: uint64(len(plain)), ModifiedTsNs: 1,
		CipherKey: cipherKey, IsCompressed: true, SseType: filer_pb.SSEType_SSE_S3, SseMetadata: []byte("per-chunk")}}
	filer_pb.BeforeEntrySerialization(src.Chunks)
	filer_pb.AfterEntryDeserialization(src.Chunks)
	store.entries["/src"] = src

	dst := copyEntryThroughHandler(t, ctx, fs, "/src", "/dst")
	if len(dst.Chunks) != 1 {
		t.Fatalf("copied %d chunks, want 1", len(dst.Chunks))
	}
	if got := dst.Chunks[0]; got.SseType != filer_pb.SSEType_SSE_S3 || string(got.SseMetadata) != "per-chunk" {
		t.Fatalf("copied chunk SSE %v %q, want SSE_S3 per-chunk", got.SseType, got.SseMetadata)
	}
	var buf bytes.Buffer
	if err := filer.StreamContent(mc, &buf, dst.Chunks, 0, int64(len(plain))); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf.Bytes(), plain) {
		t.Fatalf("copied file reads %q, want %q", buf.Bytes(), plain)
	}
}

// A manifest lists the cipher key of each of its chunks. Whoever reads the
// volume servers must not find those keys in the manifest a copy writes.
func TestCopiedManifestKeepsKeysEncrypted(t *testing.T) {
	for _, tt := range []struct {
		name                                       string
		filerEncrypts, chunkHasKey, manifestHasKey bool
		wantEncrypted                              bool
	}{
		{"encrypting filer, encrypted file", true, true, true, true},
		{"encrypted by a writer with its own setting", false, true, true, true},
		{"encrypted chunks in a plain manifest", false, true, false, true},
		{"plain chunks in an encrypted manifest", false, false, true, true},
		{"encrypting filer, plain file", true, false, false, true},
		{"plain file", false, false, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			onVolume := func(data []byte, encrypt bool) (stored, key []byte) {
				t.Helper()
				if !encrypt {
					return data, nil
				}
				key = util.GenCipherKey()
				stored, err := util.Encrypt(data, key)
				if err != nil {
					t.Fatal(err)
				}
				return stored, key
			}
			plain := []byte("chunk data")
			chunk := &filer_pb.FileChunk{FileId: "1,0100000001", Size: uint64(len(plain)), ModifiedTsNs: 1}
			volume := map[string][]byte{}
			volume["/1,0100000001"], chunk.CipherKey = onVolume(plain, tt.chunkHasKey)
			dataKey := chunk.CipherKey
			filer_pb.BeforeEntrySerialization([]*filer_pb.FileChunk{chunk})
			manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: []*filer_pb.FileChunk{chunk}})
			if err != nil {
				t.Fatal(err)
			}
			src := newFileEntry("/src", 1)
			src.Chunks = []*filer_pb.FileChunk{{FileId: "1,0300000001", Size: uint64(len(plain)), ModifiedTsNs: 1, IsChunkManifest: true}}
			volume["/1,0300000001"], src.Chunks[0].CipherKey = onVolume(manifest, tt.manifestHasKey)
			filer_pb.BeforeEntrySerialization(src.Chunks)
			filer_pb.AfterEntryDeserialization(src.Chunks)

			fs, store, mc := startChunkCopyFixture(t, ctx, volume)
			fs.option.Cipher = tt.filerEncrypts
			store.entries["/src"] = src
			dst := copyEntryThroughHandler(t, ctx, fs, "/src", "/dst")

			if len(dst.Chunks) != 1 || !dst.Chunks[0].IsChunkManifest || dst.Chunks[0].Size != uint64(len(plain)) {
				t.Fatalf("copied chunks %v, want one manifest of %d bytes", dst.Chunks, len(plain))
			}
			stored := volume["/"+dst.Chunks[0].GetFileIdString()]
			if len(stored) == 0 {
				t.Fatal("the copied manifest is not on the volume server")
			}
			if len(dataKey) > 0 && bytes.Contains(stored, dataKey) {
				t.Error("the volume server holds the data chunk's key in the clear")
			}
			copied := &filer_pb.FileChunkManifest{}
			readable := proto.Unmarshal(stored, copied) == nil && len(copied.Chunks) == 1
			if hasKey := len(dst.Chunks[0].CipherKey) > 0; hasKey != tt.wantEncrypted || readable == tt.wantEncrypted {
				t.Errorf("copied manifest has key %v and is readable as stored %v, want encrypted %v", hasKey, readable, tt.wantEncrypted)
			}
			var buf bytes.Buffer
			if err := filer.StreamContent(mc, &buf, dst.Chunks, 0, int64(len(plain))); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(buf.Bytes(), plain) {
				t.Fatalf("copied file reads %q, want %q", buf.Bytes(), plain)
			}
		})
	}
}
