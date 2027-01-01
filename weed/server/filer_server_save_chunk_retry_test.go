package weed_server

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

// failoverMaster assigns the first file id on a failing volume server, and the
// ones after it on a good one.
type failoverMaster struct {
	chunkCopyMaster
	failing string
	assigns int
}

func (m *failoverMaster) Assign(context.Context, *master_pb.AssignRequest) (*master_pb.AssignResponse, error) {
	m.assigns++
	url := m.volumeURL
	if m.assigns == 1 {
		url = m.failing
	}
	return &master_pb.AssignResponse{Fid: fmt.Sprintf("1,%x00000001", 100+m.assigns), Location: &master_pb.Location{Url: url}, Count: 1}, nil
}

// A manifest that is saved on a second volume server must be the one that the
// first did not take, not what is left of its reader.
func TestManifestIsWholeAfterAFailedUpload(t *testing.T) {
	answer := func(status int, body string) func(*testing.T) string {
		return func(t *testing.T) string {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				w.WriteHeader(status)
				io.WriteString(w, body)
			}))
			t.Cleanup(server.Close)
			return strings.TrimPrefix(server.URL, "http://")
		}
	}
	for _, tt := range []struct {
		name     string
		start    func(*testing.T) string
		wantFlat bool
	}{
		{"no failure", nil, false},
		{"replica unreachable", answer(http.StatusInternalServerError, `{"error":"failed to write to replicas for volume 1: dial tcp: connect: connection refused"}`), false},
		// the fold gives up, and the entry keeps its flat list
		{"overloaded", answer(http.StatusTooManyRequests, `{"error":"reject because inflight upload data 2 > 1, and wait timeout"}`), true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			var mu sync.Mutex
			stored := make(map[string][]byte)
			good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
				data, _ := io.ReadAll(part)
				if part.Header.Get("Content-Encoding") == "gzip" {
					data, _ = util.DecompressData(data)
				}
				mu.Lock()
				stored[strings.TrimPrefix(r.URL.Path, "/")] = data
				mu.Unlock()
				w.WriteHeader(http.StatusCreated)
				fmt.Fprintf(w, `{"size":%d}`, len(data))
			}))
			defer good.Close()
			master := &failoverMaster{chunkCopyMaster: chunkCopyMaster{volumeURL: strings.TrimPrefix(good.URL, "http://")}}
			master.failing = master.volumeURL
			if tt.start != nil {
				master.failing = tt.start(t)
			}
			dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
			mc := wdclient.NewMasterClient(dialOption, "", cluster.FilerType, "", "", "",
				*pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"m": startFakeMasterServerForLeaderLookup(t, master)}))
			go mc.KeepConnectedToMaster(ctx)
			mc.WaitUntilConnected(ctx)
			fs := &FilerServer{filer: newRenameTestFiler(t, newRenameTestStore()), option: &FilerOption{}, grpcDialOption: dialOption}
			fs.filer.MasterClient = mc

			var chunks []*filer_pb.FileChunk
			for i := range filer.SmallChunkManifestBatch {
				chunks = append(chunks, &filer_pb.FileChunk{FileId: fmt.Sprintf("1,%x00000001", 1000+i), Offset: int64(i * 4), Size: 4, ModifiedTsNs: 1})
			}
			folded, err := filer.MaybeManifestize(fs.saveAsChunk(ctx, &operation.StorageOption{}, false), nil, chunks)
			if tt.wantFlat {
				if err == nil || len(folded) != len(chunks) {
					t.Fatalf("err %v and %d chunks, want an error and the %d flat chunks", err, len(folded), len(chunks))
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(folded) != 1 || !folded[0].IsChunkManifest {
				t.Fatalf("folded into %d chunks, want one manifest", len(folded))
			}
			manifest := &filer_pb.FileChunkManifest{}
			if err := proto.Unmarshal(stored[folded[0].GetFileIdString()], manifest); err != nil {
				t.Fatal(err)
			}
			if len(manifest.Chunks) != len(chunks) {
				t.Fatalf("the saved manifest lists %d of %d chunks", len(manifest.Chunks), len(chunks))
			}
		})
	}
}
