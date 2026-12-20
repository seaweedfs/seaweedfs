package s3api

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type holdersLookupFiler struct {
	anonymousReadFiler
	holders []string
}

func (f *holdersLookupFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	locations := make(map[string]*filer_pb.Locations, len(req.VolumeIds))
	for _, volumeID := range req.VolumeIds {
		locations[volumeID] = &filer_pb.Locations{}
		for _, holder := range f.holders {
			locations[volumeID].Locations = append(locations[volumeID].Locations, &filer_pb.Location{Url: holder})
		}
	}
	return &filer_pb.LookupVolumeResponse{LocationsMap: locations}, nil
}

// The holders come back shuffled, so each case reads often enough to meet the
// bad holder first.
func TestReadChunkRangeTriesEveryHolder(t *testing.T) {
	util_http.InitGlobalHttpClient()
	const reads = 20
	start := func(status int) *httptest.Server {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if status != http.StatusOK {
				http.Error(w, "refused", status)
				return
			}
			w.WriteHeader(http.StatusPartialContent)
			w.Write([]byte("2345"))
		}))
		t.Cleanup(server.Close)
		return server
	}
	address := func(server *httptest.Server) string { return strings.TrimPrefix(server.URL, "http://") }
	healthy := start(http.StatusOK)
	down := start(http.StatusOK)
	down.Close()

	for name, bad := range map[string]*httptest.Server{
		"refusing": start(http.StatusServiceUnavailable),
		"failing":  start(http.StatusInternalServerError),
		"missing":  start(http.StatusNotFound),
		"down":     down,
	} {
		t.Run(name, func(t *testing.T) {
			s3a := newPutTestServer(t, startFakeFiler(t, &holdersLookupFiler{holders: []string{address(bad), address(healthy)}}))
			for range reads {
				reader, err := s3a.readChunkRange(context.Background(), "1,0123456789ab", 2, 4, false)
				require.NoError(t, err)
				got, err := io.ReadAll(reader)
				reader.Close()
				require.NoError(t, err)
				assert.Equal(t, "2345", string(got))
			}
		})
	}

	t.Run("no holder serves it", func(t *testing.T) {
		refusing, failing := start(http.StatusServiceUnavailable), start(http.StatusInternalServerError)
		s3a := newPutTestServer(t, startFakeFiler(t, &holdersLookupFiler{holders: []string{address(refusing), address(failing)}}))
		_, err := s3a.readChunkRange(context.Background(), "1,0123456789ab", 2, 4, false)
		require.Error(t, err)
		assert.ErrorContains(t, err, address(refusing))
		assert.ErrorContains(t, err, address(failing))
	})
}

// A holder that gave no answer is asked last by the reads that follow.
func TestReadChunkRangeRemembersUnansweringHolder(t *testing.T) {
	util_http.InitGlobalHttpClient()
	var asked atomic.Int32
	silent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		panic(http.ErrAbortHandler)
	}))
	defer silent.Close()
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusPartialContent)
		w.Write([]byte("2345"))
	}))
	defer healthy.Close()

	s3a := newPutTestServer(t, startFakeFiler(t, &holdersLookupFiler{holders: []string{
		strings.TrimPrefix(silent.URL, "http://"), strings.TrimPrefix(healthy.URL, "http://"),
	}}))
	for range 20 {
		reader, err := s3a.readChunkRange(context.Background(), "1,0123456789ab", 2, 4, false)
		require.NoError(t, err)
		reader.Close()
	}
	assert.LessOrEqual(t, asked.Load(), int32(1))
}

// A holder can take most of a token's life to fail, so each one gets its own.
func TestReadChunkRangeMintsTokenPerHolder(t *testing.T) {
	util_http.InitGlobalHttpClient()
	var minted atomic.Int32
	security.SetVolumeReadTokenProvider(func(context.Context, string) string {
		return fmt.Sprintf("token-%d", minted.Add(1))
	})
	defer security.SetVolumeReadTokenProvider(nil)

	seen := make(chan string, 2)
	var holders []string
	for range 2 {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seen <- r.Header.Get("Authorization")
			http.Error(w, "refused", http.StatusServiceUnavailable)
		}))
		defer server.Close()
		holders = append(holders, strings.TrimPrefix(server.URL, "http://"))
	}

	s3a := newPutTestServer(t, startFakeFiler(t, &holdersLookupFiler{holders: holders}))
	_, err := s3a.readChunkRange(context.Background(), "1,0123456789ab", 2, 4, false)
	require.Error(t, err)
	assert.Equal(t, security.BearerPrefix+"token-1", <-seen)
	assert.Equal(t, security.BearerPrefix+"token-2", <-seen)
}
