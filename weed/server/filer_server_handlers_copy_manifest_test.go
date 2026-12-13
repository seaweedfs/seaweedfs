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
