package weed_server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/stretchr/testify/require"
)

// Whatever a needle stores as pairs, its reply is framed by the body that goes
// out, on every read path; other pairs are still returned.
func TestStoredPairsDoNotFrameTheReply(t *testing.T) {
	vs, _ := downloadReserveServer(t, 0, 0)
	vs.readBufferSizeMB = 1
	server := httptest.NewServer(http.HandlerFunc(vs.GetOrHeadHandler))
	defer server.Close()

	framing := map[string]string{
		"Content-Length": "2", "transfer-encoding": "gzip", "Content-Range": "bytes 0-1/2",
		"Connection": "close", "Keep-Alive": "timeout=1", "Te": "trailers", "Trailer": "X-Extra",
		"Upgrade": "h2c", "Proxy-Connection": "close",
	}
	stored := map[string]string{"Content-Encoding": "identity", "Color": "blue"}
	for k, v := range framing {
		stored[k] = v
	}
	pairs, err := json.Marshal(stored)
	require.NoError(t, err)

	data := []byte("0123456789abcdef")
	for i, name := range []string{"whole", "manifest"} {
		n := &needle.Needle{Id: types.NeedleId(i + 2), Cookie: 0x1234, Data: data}
		if name == "manifest" {
			n.Data = []byte(`{"size":0,"chunks":[]}`)
			n.SetIsChunkManifest()
		}
		n.Pairs, n.PairsSize = pairs, uint16(len(pairs))
		n.SetHasPairs()
		n.Checksum = needle.NewCRC(n.Data)
		_, err := vs.store.WriteVolumeNeedle(1, n, true, false)
		require.NoError(t, err)

		for _, tc := range []struct{ method, rng string }{
			{http.MethodHead, ""},
			{http.MethodGet, ""},
			{http.MethodGet, "bytes=0-3"},
			{http.MethodGet, "bytes=0-1,4-5"},
			{http.MethodGet, "bytes=bad"},
		} {
			t.Run(fmt.Sprintf("%s %s %s", name, tc.method, tc.rng), func(t *testing.T) {
				if name == "manifest" && tc.rng != "" {
					t.Skip("an empty manifest has no ranges")
				}
				req, err := http.NewRequest(tc.method, fmt.Sprintf("%s/1,%02x00001234", server.URL, i+2), nil)
				require.NoError(t, err)
				if tc.rng != "" {
					req.Header.Set("Range", tc.rng)
				}
				resp, err := server.Client().Do(req)
				require.NoError(t, err)
				defer resp.Body.Close()
				body, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				if resp.ContentLength >= 0 && tc.method == http.MethodGet {
					require.Equal(t, strconv.Itoa(len(body)), resp.Header.Get("Content-Length"))
				}
				if tc.rng == "bytes=0-1,4-5" {
					require.Contains(t, string(body), "45")
				}
				require.Empty(t, resp.TransferEncoding)
				require.False(t, resp.Close, "the connection stays open")
				require.Equal(t, tc.rng == "bytes=0-3", resp.Header.Get("Content-Range") != "")
				for _, k := range []string{"Transfer-Encoding", "Connection", "Keep-Alive", "Te", "Trailer", "Upgrade", "Proxy-Connection"} {
					require.Empty(t, resp.Header.Values(k), k)
				}
				require.Empty(t, resp.Trailer)
				require.Equal(t, "blue", resp.Header.Get("Color"))
			})
		}
	}
}
