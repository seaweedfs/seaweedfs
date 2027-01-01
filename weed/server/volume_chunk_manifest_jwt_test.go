package weed_server

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func putManifest(vs *VolumeServer, fid, query string, token security.EncodedJwt) int {
	r := httptest.NewRequest(http.MethodPut, "/"+fid+query, strings.NewReader(`{"chunks":[{"fid":"1,0200005678"}]}`))
	r.Header.Set("Authorization", security.BearerPrefix+string(token))
	w := httptest.NewRecorder()
	vs.PostHandler(w, r)
	return w.Code
}

// A JWT for one file id does not cover the file ids a manifest lists, on a
// replica forward as well.
func TestChunkManifestUploadNeedsItsOwnJwt(t *testing.T) {
	const fid = "1,0100001234"
	key := security.SigningKey("manifest-key")
	plain := security.GenJwtForVolumeServer(key, 10, fid)
	vs := expiryVolume(t, key)
	incoming := httptest.NewRequest(http.MethodPut, "/"+fid, nil)

	for _, query := range []string{"?cm=true", "?cm=1&type=replicate"} {
		for _, token := range []security.EncodedJwt{
			plain,
			security.GenJwtForChunkManifest(key, 10, "1,0300001234"),
			vs.replicaJwt(incoming, "1", "0100001234", false, key)(),
		} {
			require.Equal(t, http.StatusUnauthorized, putManifest(vs, fid, query, token), query)
		}
	}
	_, err := vs.store.ReadVolumeNeedle(1, &needle.Needle{Id: 1}, nil, nil)
	require.Error(t, err, "a refused manifest must not be stored")

	require.Equal(t, http.StatusCreated, putManifest(vs, fid, "", plain))
	require.Equal(t, http.StatusCreated, putManifest(vs, "1,0400001234", "?cm=true", security.GenJwtForChunkManifest(key, 10, "1,0400001234")))
	require.Equal(t, http.StatusCreated, putManifest(vs, "1,0500001234", "?cm=true&type=replicate", vs.replicaJwt(incoming, "1", "0500001234", true, key)()))
}

// With only a read key, a manifest is still what lets a read token reach the
// chunks it lists.
func TestChunkManifestUploadWithOnlyAReadKey(t *testing.T) {
	const fid = "1,0100001234"
	key := security.SigningKey("read-key")
	vs := expiryVolume(t, nil)
	vs.guard = security.NewGuard(nil, "", 0, string(key), 10, "", "")

	require.Equal(t, http.StatusCreated, putManifest(vs, fid, "", ""))
	require.Equal(t, http.StatusUnauthorized, putManifest(vs, fid, "?cm=true", ""))
	require.Equal(t, http.StatusUnauthorized, putManifest(vs, fid, "?cm=true", security.GenJwtForVolumeServer(key, 10, fid)))
	require.Equal(t, http.StatusCreated, putManifest(vs, "1,0300001234", "?cm=true", security.GenJwtForChunkManifest(key, 10, "1,0300001234")))

	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
	require.Equal(t, http.StatusCreated, putManifest(vs, "1,0400001234", "?cm=true", ""), "without any key")
}

// Storing the manifest can outlast its JWT, so the forward carries a fresh one.
func TestChunkManifestForwardWithOnlyAReadKey(t *testing.T) {
	const fid = "1,0100001234"
	key := security.SigningKey("read-key")
	vs := expiryVolume(t, nil)
	vs.guard = security.NewGuard(nil, "", 0, string(key), 10, "", "")
	incoming := httptest.NewRequest(http.MethodPut, "/"+fid+"?cm=true", nil)
	incoming.Header.Set("Authorization", security.BearerPrefix+expirySignedToken(t, key, fid, time.Now().Add(-time.Minute)))

	forwarded := vs.replicaJwt(incoming, "1", "0100001234", true, nil)()
	require.Equal(t, http.StatusCreated, putManifest(vs, fid, "?cm=true&type=replicate", forwarded))
}

func TestLookupGivesManifestJwtOnlyOnRequest(t *testing.T) {
	const fid = "7,01637037d6"
	ms := newLeaderMaster()
	node := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "node1", map[string]uint32{"": 10})
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{Id: 7, Size: 100}}, node)

	for _, tc := range []struct {
		name, writeKey, readKey, verifyKey string
	}{
		{"write key", "write-key", "read-key", "write-key"},
		{"read key only", "", "read-key", "read-key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ms.guard = security.NewGuard(nil, tc.writeKey, 10, tc.readKey, 10, "", "")
			allows := func(token string) bool {
				return security.AllowsChunkManifest(security.SigningKey(tc.verifyKey), security.EncodedJwt(token), fid, time.Now())
			}
			for _, asked := range []bool{false, true} {
				resp, err := ms.LookupVolume(context.Background(), &master_pb.LookupVolumeRequest{VolumeOrFileIds: []string{fid}, ChunkManifest: asked})
				require.NoError(t, err)
				require.Equal(t, asked, allows(resp.VolumeIdLocations[0].Auth))

				w := httptest.NewRecorder()
				ms.dirLookupHandler(w, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/dir/lookup?fileId=%s&cm=%t", fid, asked), nil))
				require.Equal(t, asked, allows(strings.TrimPrefix(w.Header().Get("Authorization"), security.BearerPrefix)))
			}
			w := httptest.NewRecorder()
			ms.dirLookupHandler(w, httptest.NewRequest(http.MethodGet, "/dir/lookup?fileId="+fid+"&read=yes&cm=true", nil))
			require.False(t, allows(strings.TrimPrefix(w.Header().Get("Authorization"), security.BearerPrefix)), "a read token")
		})
	}
}

// A file above the chunk size starts out with the JWT of its assignment, so
// the upload looks up the one for its manifest.
func TestChunkedUploadStoresItsManifest(t *testing.T) {
	key := security.SigningKey("write-key")
	vs := expiryVolume(t, key)
	volume := httptest.NewServer(http.HandlerFunc(vs.PostHandler))
	defer volume.Close()

	ms := newLeaderMaster()
	ms.guard = security.NewGuard(nil, string(key), 10, "", 0, "", "")
	node := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "node1", map[string]uint32{"": 10})
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{Id: 1, Size: 100}}, node)
	master := &chunkAssignMaster{MasterServer: ms, key: key, url: strings.TrimPrefix(volume.URL, "http://")}
	masterPort := serveGrpc(t, func(s *grpc.Server) { master_pb.RegisterSeaweedServer(s, master) })
	masterFn := func(context.Context) pb.ServerAddress {
		return pb.NewServerAddress("127.0.0.1", masterPort-10000, masterPort)
	}

	data := bytes.Repeat([]byte("x"), 1<<20+1)
	file := &operation.FilePart{Reader: bytes.NewReader(data), FileName: "large.bin", FileSize: int64(len(data)), Server: master.url, Fid: "1,0100001234_1"}
	_, err := file.Upload(1, masterFn, false, security.GenJwtForVolumeServer(key, 10, "1,0100001234"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	manifest := &needle.Needle{Id: 2}
	_, err = vs.store.ReadVolumeNeedle(1, manifest, nil, nil)
	require.NoError(t, err)
	require.True(t, manifest.IsChunkedManifest())
}

type chunkAssignMaster struct {
	*MasterServer
	key      security.SigningKey
	url      string
	assigned atomic.Uint32
}

func (m *chunkAssignMaster) Assign(context.Context, *master_pb.AssignRequest) (*master_pb.AssignResponse, error) {
	fid := fmt.Sprintf("1,%02x00005678", 0x10+m.assigned.Add(1))
	return &master_pb.AssignResponse{
		Fid:      fid,
		Count:    1,
		Auth:     string(security.GenJwtForVolumeServer(m.key, 10, fid)),
		Location: &master_pb.Location{Url: m.url},
	}, nil
}
