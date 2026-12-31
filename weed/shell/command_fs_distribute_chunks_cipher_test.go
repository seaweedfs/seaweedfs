package shell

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

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// needleStore is a volume server that keeps the bytes it is sent.
type needleStore struct {
	address string
	mu      sync.Mutex
	needles map[string][]byte
}

func startNeedleStore(t *testing.T) *needleStore {
	s := &needleStore{needles: make(map[string][]byte)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fileId := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodGet:
			data := s.get(fileId)
			if data == nil {
				http.NotFound(w, r)
				return
			}
			w.Write(data)
		case http.MethodPost:
			data, err := uploadedNeedle(r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			s.put(fileId, data)
			w.WriteHeader(http.StatusCreated)
			fmt.Fprintf(w, `{"size":%d}`, len(data))
		}
	}))
	t.Cleanup(server.Close)
	util_http.InitGlobalHttpClient()
	s.address = strings.TrimPrefix(server.URL, "http://")
	return s
}

// uploadedNeedle returns the bytes a reader without gzip support would get back.
func uploadedNeedle(r *http.Request) ([]byte, error) {
	form, err := r.MultipartReader()
	if err != nil {
		return nil, err
	}
	part, err := form.NextRawPart()
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(part)
	if err == nil && part.Header.Get("Content-Encoding") == "gzip" {
		data, err = util.DecompressData(data)
	}
	return data, err
}

func (s *needleStore) get(fileId string) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.needles[fileId]
}

func (s *needleStore) put(fileId string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.needles[fileId] = data
}

// numberedMaster hands out a new file id on volume 9 each time.
type numberedMaster struct {
	fullNodeMaster
	last atomic.Uint32
}

func (m *numberedMaster) Assign(context.Context, *master_pb.AssignRequest) (*master_pb.AssignResponse, error) {
	return &master_pb.AssignResponse{Fid: fmt.Sprintf("9,%x00000001", 256+m.last.Add(1)), Count: 1, Location: &master_pb.Location{Url: m.volumeServer}}, nil
}

// oneVolumeServerFiler finds every volume on one server.
type oneVolumeServerFiler struct {
	mountFiler
	volumeServer string
}

func (f *oneVolumeServerFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: make(map[string]*filer_pb.Locations)}
	for _, volumeId := range req.VolumeIds {
		resp.LocationsMap[volumeId] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: f.volumeServer, PublicUrl: f.volumeServer}}}
	}
	return resp, nil
}

// A manifest lists the cipher key of each of its chunks. Whoever reads the
// volume servers must not find those keys in the manifest the command writes.
func TestDistributedManifestKeepsKeysEncrypted(t *testing.T) {
	const manifestFid = "3,0200000001"

	node := func(id string, volumes ...*master_pb.VolumeInformationMessage) *master_pb.DataNodeInfo {
		return &master_pb.DataNodeInfo{Id: id, DiskInfos: map[string]*master_pb.DiskInfo{"": {VolumeInfos: volumes}}}
	}
	// distribute moves half of the chunks to node b and folds the chunks again.
	distribute := func(t *testing.T, volume *needleStore, manifest *filer_pb.FileChunk) *filer_pb.FileChunk {
		commandEnv := placementEnv(t, &numberedMaster{fullNodeMaster: fullNodeMaster{
			placementMaster: placementMaster{volumeServer: volume.address},
			nodes:           []*master_pb.DataNodeInfo{node("a", &master_pb.VolumeInformationMessage{Id: 3}), node("b")},
		}})
		files := &oneVolumeServerFiler{volumeServer: volume.address, mountFiler: mountFiler{entries: map[util.FullPath]*filer_pb.Entry{
			"/f": {Name: "f", Attributes: &filer_pb.FuseAttributes{}, Chunks: []*filer_pb.FileChunk{manifest}},
		}}}
		commandEnv.option.FilerAddress = newFsDuTestCommandEnv(t, files).FilerAddress()
		var out bytes.Buffer
		require.NoError(t, (&commandFsDistributeChunks{}).Do([]string{"-path=/f", "-apply"}, commandEnv, &out), out.String())
		require.Len(t, files.entries["/f"].Chunks, 1, out.String())
		return files.entries["/f"].Chunks[0]
	}

	for _, tt := range []struct {
		name                        string
		chunksHaveKeys, manifestKey bool
		wantEncrypted               bool
	}{
		{"encrypted file", true, true, true},
		{"encrypted chunks in a plain manifest", true, false, true},
		{"plain chunks in an encrypted manifest", false, true, true},
		{"plain file", false, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			volume := startNeedleStore(t)
			keys := make(map[int64][]byte)
			var chunks []*filer_pb.FileChunk
			for i := range filer.SmallChunkManifestBatch {
				chunk := makeChunk(3, uint64(1000+i), int64(i*4))
				chunk.Size = 4
				if tt.chunksHaveKeys {
					chunk.CipherKey = util.GenCipherKey()
					keys[chunk.Offset] = chunk.CipherKey
				}
				volume.put(chunk.GetFileIdString(), []byte("data"))
				chunks = append(chunks, chunk)
			}
			filer_pb.BeforeEntrySerialization(chunks)
			data, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: chunks})
			require.NoError(t, err)
			manifest := &filer_pb.FileChunk{FileId: manifestFid, Size: uint64(4 * len(chunks)), IsChunkManifest: true}
			if tt.manifestKey {
				key := util.GenCipherKey()
				data, err = util.Encrypt(data, key)
				require.NoError(t, err)
				manifest.CipherKey = key
			}
			volume.put(manifestFid, data)

			rewritten := distribute(t, volume, manifest)

			require.True(t, rewritten.IsChunkManifest)
			require.NotEqual(t, manifestFid, rewritten.GetFileIdString())
			stored := volume.get(rewritten.GetFileIdString())
			require.NotEmpty(t, stored)
			leaked := 0
			for _, key := range keys {
				if bytes.Contains(stored, key) {
					leaked++
				}
			}
			assert.Zero(t, leaked, "chunk keys the volume server holds in the clear")
			assert.Equal(t, tt.wantEncrypted, len(rewritten.CipherKey) > 0)

			if len(rewritten.CipherKey) > 0 {
				stored, err = util.Decrypt(stored, util.CipherKey(rewritten.CipherKey))
				require.NoError(t, err)
				if rewritten.IsCompressed {
					stored, err = util.DecompressData(stored)
					require.NoError(t, err)
				}
			}
			listed := &filer_pb.FileChunkManifest{}
			require.NoError(t, proto.Unmarshal(stored, listed))
			require.Len(t, listed.Chunks, len(chunks))
			for _, chunk := range listed.Chunks {
				assert.Equal(t, keys[chunk.Offset], chunk.CipherKey)
			}
		})
	}
}
