package rowchannel

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// volumeHarness admits through real volume uploads to an in-memory volume
// server.
func volumeHarness(t *testing.T) (*harness, *s3tablestest.Volume) {
	h := newHarness(t, Limits{})
	volume := h.fs.ServeVolumes(t)
	h.in.blobs = volumeBlobs{filer: testFiler{h.fs.Client}}
	return h, volume
}

// storedChunks returns the uploaded file IDs the volume server still serves.
func storedChunks(t *testing.T, h *harness, volume *s3tablestest.Volume) []string {
	t.Helper()
	var stored []string
	for _, u := range volume.Uploads() {
		resp, err := http.Get(fmt.Sprintf("http://%s/%s", h.fs.VolumeURL, u.FileID))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			stored = append(stored, u.FileID)
		}
	}
	return stored
}

// The chunks a multi-chunk upload wrote before a later chunk failed are
// deleted from their volume.
func TestFailedUploadDeletesItsChunks(t *testing.T) {
	h, volume := volumeHarness(t)
	var mu sync.Mutex
	assigns := 0
	h.fs.OnAssignVolume(func(req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
		mu.Lock()
		defer mu.Unlock()
		if assigns++; assigns > 1 {
			return &filer_pb.AssignVolumeResponse{Error: "no writable volumes"}, nil
		}
		return &filer_pb.AssignVolumeResponse{FileId: "7,01234567", Count: req.Count, Location: &filer_pb.Location{Url: h.fs.VolumeURL, PublicUrl: h.fs.VolumeURL}}, nil
	})
	content := bytes.Repeat([]byte("x"), uploadChunkSize+1)
	if err := h.in.writeFile(context.Background(), h.table.batchesDir(), "b", placement{collection: testBucket, replication: "000"}, content, nil, batchMime); err == nil {
		t.Fatal("upload succeeded without its second chunk")
	}
	if len(volume.Uploads()) != 1 {
		t.Fatalf("%d chunks uploaded, want the first", len(volume.Uploads()))
	}
	if stored := storedChunks(t, h, volume); len(stored) != 0 {
		t.Fatalf("chunks %v kept after the upload failed", stored)
	}
}

// The chunks of a batch the filer refused to create, as under a read-only
// path, are deleted; those of a batch it created stay.
func TestRefusedCreateDeletesItsChunks(t *testing.T) {
	h, volume := volumeHarness(t)
	h.admit(t, 1)
	h.fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		if req.Directory == h.table.batchesDir() {
			return &filer_pb.CreateEntryResponse{Error: "read only", ErrorCode: filer_pb.FilerError_READ_ONLY}, nil
		}
		return nil, nil
	})
	if _, err := h.in.Admit(context.Background(), h.table, 1, h.batch(t, 2)); err == nil {
		t.Fatal("admitted a batch the filer refused")
	}
	uploads := volume.Uploads()
	if stored := storedChunks(t, h, volume); len(stored) != 1 || stored[0] != uploads[0].FileID {
		t.Fatalf("chunks %v stored of uploads %v", stored, uploads)
	}
}

// replayingFiler replays fn once after a transport error, as the gateway's
// filer failover does.
type replayingFiler struct{ testFiler }

func (r replayingFiler) WithFilerClient(streaming bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	err := r.testFiler.WithFilerClient(streaming, fn)
	if status.Code(err) == codes.Unavailable {
		err = r.testFiler.WithFilerClient(streaming, fn)
	}
	return err
}

// A create whose first attempt was lost in transit and whose replay the
// filer refused keeps its chunks: the first attempt may still link them.
func TestReplayedCreateKeepsChunksOfUnknownAttempt(t *testing.T) {
	h, volume := volumeHarness(t)
	h.in.filer = replayingFiler{testFiler{h.fs.Client}}
	h.in.blobs = volumeBlobs{filer: h.in.filer}
	var mu sync.Mutex
	var inFlight *filer_pb.CreateEntryRequest
	h.fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		if req.Directory != h.table.batchesDir() {
			return nil, nil
		}
		mu.Lock()
		defer mu.Unlock()
		if inFlight == nil {
			inFlight = proto.Clone(req).(*filer_pb.CreateEntryRequest)
			return nil, status.Error(codes.Unavailable, "connection reset")
		}
		return &filer_pb.CreateEntryResponse{Error: "read only", ErrorCode: filer_pb.FilerError_READ_ONLY}, nil
	})
	if _, err := h.in.Admit(context.Background(), h.table, 1, h.batch(t, 1)); err == nil {
		t.Fatal("admitted a batch the filer refused")
	}
	// the first attempt lands now
	h.fs.OnCreate(nil)
	if _, err := h.fs.Client.CreateEntry(context.Background(), inFlight); err != nil {
		t.Fatal(err)
	}
	stored := storedChunks(t, h, volume)
	for _, chunk := range inFlight.Entry.Chunks {
		if !slices.Contains(stored, chunk.GetFileIdString()) {
			t.Fatalf("chunk %s of the landed create deleted; stored %v", chunk.GetFileIdString(), stored)
		}
	}
}

// cipherFiler is a filer run with -encryptVolumeData.
type cipherFiler struct{ filer_pb.SeaweedFilerClient }

func (c cipherFiler) GetFilerConfiguration(ctx context.Context, in *filer_pb.GetFilerConfigurationRequest, opts ...grpc.CallOption) (*filer_pb.GetFilerConfigurationResponse, error) {
	resp, err := c.SeaweedFilerClient.GetFilerConfiguration(ctx, in, opts...)
	if resp != nil {
		resp.Cipher = true
	}
	return resp, err
}

// The volume servers of a filer that encrypts volume data hold a batch only
// encrypted, each chunk under the key its entry holds, and it reads back.
func TestUploadFollowsTheFilersCipher(t *testing.T) {
	h, _ := volumeHarness(t)
	v := volumeBlobs{filer: testFiler{cipherFiler{h.fs.Client}}}
	content := make([]byte, uploadChunkSize+1024)
	rand.Read(content)
	ctx := context.Background()
	chunks, _, err := v.put(ctx, h.table.batchesDir()+"/b", placement{collection: testBucket, replication: "000"}, content)
	if err != nil {
		t.Fatal(err)
	}
	if len(chunks) != 2 {
		t.Fatalf("got %d chunks, want 2", len(chunks))
	}
	for _, chunk := range chunks {
		resp, err := http.Get(fmt.Sprintf("http://%s/%s", h.fs.VolumeURL, chunk.GetFileIdString()))
		if err != nil {
			t.Fatal(err)
		}
		stored, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(stored, content[chunk.Offset:chunk.Offset+1024]) {
			t.Errorf("chunk at %d is on the volume server in the clear", chunk.Offset)
		}
		if _, err := util.Decrypt(stored, util.CipherKey(chunk.CipherKey)); err != nil {
			t.Errorf("chunk at %d does not open with its key of %d bytes: %v", chunk.Offset, len(chunk.CipherKey), err)
		}
	}
	got, err := v.get(ctx, &filer_pb.Entry{Chunks: chunks})
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("the batch does not read back as written: %d bytes, %v", len(got), err)
	}
}
