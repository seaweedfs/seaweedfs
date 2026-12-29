package filersink

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

func TestFetchAndWriteReturnsLastingErrors(t *testing.T) {
	prevRetryWaitTime, prevGrace, prevSleep := util.RetryWaitTime, sourceRecoveryGrace, transientBackoffSleep
	util.RetryWaitTime = 100 * time.Millisecond
	transientBackoffSleep = func(time.Duration) { time.Sleep(100 * time.Millisecond) }
	t.Cleanup(func() {
		util.RetryWaitTime, sourceRecoveryGrace, transientBackoffSleep = prevRetryWaitTime, prevGrace, prevSleep
	})

	for _, tc := range []struct {
		name              string
		readStatus        int
		writeStatus       int
		grace             time.Duration
		disableErrorRetry bool
		returns           bool
	}{
		{"upload refused by Go", http.StatusOK, http.StatusBadRequest, time.Hour, true, true},
		{"upload refused by Rust", http.StatusOK, http.StatusRequestEntityTooLarge, time.Hour, true, true},
		{"upload refused, caller replays", http.StatusOK, http.StatusBadRequest, 0, false, false},
		{"upload refused for lack of memory", http.StatusOK, http.StatusServiceUnavailable, 0, true, false},
		{"source fails past the grace", http.StatusInternalServerError, 0, 0, true, true},
		{"source fails within the grace", http.StatusInternalServerError, 0, time.Hour, true, false},
		{"source fails, caller replays", http.StatusInternalServerError, 0, 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sourceRecoveryGrace = tc.grace
			var failures atomic.Int32
			var recovered atomic.Bool
			volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && (tc.readStatus == http.StatusOK || recovered.Load()):
					w.Write([]byte("0123456789"))
				case r.Method == http.MethodGet:
					failures.Add(1)
					w.WriteHeader(tc.readStatus)
				case r.Method == http.MethodPost:
					io.Copy(io.Discard, r.Body)
					if recovered.Load() {
						w.WriteHeader(http.StatusCreated)
						w.Write([]byte(`{"size":10}`))
						return
					}
					failures.Add(1)
					w.WriteHeader(tc.writeStatus)
					w.Write([]byte(`{"error":"file over the limited 1 bytes"}`))
				}
			}))
			defer volume.Close()
			address := strings.TrimPrefix(volume.URL, "http://")

			filerSrc := &source.FilerSource{}
			require.NoError(t, filerSrc.DoInitialize(address, address, "/", true))
			fs := &FilerSink{filerSource: filerSrc}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			target := grpc.NewServer()
			filer_pb.RegisterSeaweedFilerServer(target, &cipherTargetFiler{volume: address})
			go target.Serve(listener)
			defer pb.InvalidateGrpcConnection(listener.Addr().String())
			defer target.Stop()
			require.NoError(t, fs.DoInitialize(address, listener.Addr().String(), "/dst", "", "", 0, "", grpc.WithTransportCredentials(insecure.NewCredentials()), false))
			fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))
			fs.SetDisableErrorRetry(tc.disableErrorRetry)

			returned := make(chan error, 1)
			go func() {
				_, err := fs.fetchAndWrite(&filer_pb.FileChunk{FileId: "3,01637037d6", Size: 10}, "/dst/f", nil, "")
				returned <- err
			}()
			if !tc.returns {
				// more than the attempts of one upload
				require.Eventually(t, func() bool { return failures.Load() > 3 }, 20*time.Second, 10*time.Millisecond)
				require.Empty(t, returned, "the chunk is retried")
				recovered.Store(true)
			}
			select {
			case err := <-returned:
				if !tc.returns {
					require.NoError(t, err)
					return
				}
				require.Error(t, err)
				require.NotErrorIs(t, err, errSourceChunkMissing)
			case <-time.After(20 * time.Second):
				t.Fatal("the chunk is still retried")
			}
		})
	}
}

func TestLastingErrorGateWaitsOutNetworkErrors(t *testing.T) {
	prevGrace := sourceRecoveryGrace
	sourceRecoveryGrace = time.Minute
	t.Cleanup(func() { sourceRecoveryGrace = prevGrace })

	lasting := &util_http.HTTPStatusError{StatusCode: http.StatusInternalServerError, Err: errors.New("http://unavailable.example/3,01: 500 Internal Server Error")}
	gate := &lastingErrorGate{sink: &FilerSink{disableErrorRetry: true}}
	require.False(t, gate.isLasting(lasting))
	gate.since = time.Now().Add(-2 * time.Minute)
	require.False(t, gate.isLasting(io.ErrUnexpectedEOF), "a network error is retried")
	require.False(t, gate.isLasting(lasting), "the wait starts again after a network error")
	gate.since = time.Now().Add(-2 * time.Minute)
	require.False(t, gate.isLasting(fmt.Errorf("read: %w", util_http.ErrNotFound)), "missing chunks have their own wait")
	require.True(t, gate.isLasting(lasting))
}
