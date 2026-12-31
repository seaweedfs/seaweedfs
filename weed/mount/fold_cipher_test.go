//go:build !freebsd

package mount

import (
	"net"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A mount that does not encrypt can write to a file that a gateway encrypted.
// It must not fold the keys of those chunks into a manifest in the clear.
func TestMountFoldKeepsChunkKeysEncrypted(t *testing.T) {
	for _, encrypted := range []bool{true, false} {
		t.Run(map[bool]string{true: "encrypted", false: "plain"}[encrypted], func(t *testing.T) {
			proxy := &proxyVolume{g6ConditionalPeer: &g6ConditionalPeer{}, stored: map[string][]byte{}}
			volume := httptest.NewServer(proxy)
			defer volume.Close()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			server := grpc.NewServer()
			filer_pb.RegisterSeaweedFilerServer(server, proxy)
			go func() { _ = server.Serve(listener) }()
			defer server.Stop()
			wfs := newInvalidateTestWFS(t)
			wfs.option.FilerAddresses = []pb.ServerAddress{pb.NewServerAddressWithGrpcPort(strings.TrimPrefix(volume.URL, "http://"), listener.Addr().(*net.TCPAddr).Port)}

			var chunks []*filer_pb.FileChunk
			for i := range filer.SmallChunkManifestBatch {
				chunks = append(chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: uint64(i + 1), Cookie: 1}, Offset: int64(i) * 4, Size: 4, ModifiedTsNs: 1})
			}
			// one chunk of the gateway is enough
			if encrypted {
				chunks[7].CipherKey = util.GenCipherKey()
			}

			folded, err := wfs.maybeManifestize("/f", chunks)
			require.NoError(t, err)
			require.Len(t, folded, 1)
			require.Equal(t, encrypted, len(folded[0].CipherKey) > 0, "manifest is encrypted")
			if encrypted {
				blob, err := util.Decrypt(proxy.stored[folded[0].GetFileIdString()], folded[0].CipherKey)
				require.NoError(t, err)
				if folded[0].IsCompressed {
					blob, err = util.DecompressData(blob)
					require.NoError(t, err)
				}
				manifest := &filer_pb.FileChunkManifest{}
				require.NoError(t, proto.Unmarshal(blob, manifest))
				require.Len(t, manifest.Chunks, len(chunks))
				require.Equal(t, chunks[7].CipherKey, manifest.Chunks[7].CipherKey)
			}
		})
	}
}
