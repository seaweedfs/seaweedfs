package s3api

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestFetchChunkDataOfWrongSize(t *testing.T) {
	stored, err := util.GzipData(bytes.Repeat([]byte("s"), 2000))
	require.NoError(t, err)
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(stored)
	}))
	t.Cleanup(volume.Close)
	filerAddress := startFakeFiler(t, &manifestVolumeFiler{volumeServer: strings.TrimPrefix(volume.URL, "http://")})
	filerClient := wdclient.NewFilerClient([]pb.ServerAddress{filerAddress}, grpc.WithTransportCredentials(insecure.NewCredentials()), "")
	t.Cleanup(filerClient.Close)
	s3a := &S3ApiServer{option: &S3ApiServerOption{}, filerClient: filerClient}

	for _, size := range []int64{-1, util_http.MaxChunkBuffer, util_http.MaxChunkBuffer + 1, 1 << 50} {
		_, err := s3a.fetchChunkData(context.Background(), "1,0100000001", nil, true, 0, size, true)
		require.Error(t, err, "size %d", size)
	}
	reader, err := s3a.fetchChunkData(context.Background(), "1,0100000001", nil, true, 0, 2000, true)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
}

func TestDownloadChunkDataOfWrongSize(t *testing.T) {
	key := util.GenCipherKey()
	ciphertext, err := util.Encrypt(bytes.Repeat([]byte("s"), 2000), key)
	require.NoError(t, err)
	for _, hasLength := range []bool{true, false} {
		volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !hasLength {
				w.(http.Flusher).Flush()
			}
			_, _ = w.Write(ciphertext)
		}))
		data, _, err := downloadChunkDataFrom([]string{volume.URL}, "1,test", 0, util_http.MaxChunkBuffer, key)
		volume.Close()
		require.NoError(t, err)
		require.Equal(t, ciphertext, data)
		require.Less(t, cap(data), util_http.ChunkBufferAhead+1024)
	}
}
