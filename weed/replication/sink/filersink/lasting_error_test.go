package filersink

import (
	"context"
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
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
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
		answer            string
		grace             time.Duration
		disableErrorRetry bool
		returns           bool
	}{
		{"upload refused by Go", http.StatusOK, http.StatusBadRequest, "file over the limited 1 bytes", time.Hour, true, true},
		{"upload refused by Rust", http.StatusOK, http.StatusRequestEntityTooLarge, "too large", time.Hour, true, true},
		{"upload refused, caller replays", http.StatusOK, http.StatusBadRequest, "file over the limited 1 bytes", 0, false, false},
		{"upload refused for lack of memory", http.StatusOK, http.StatusServiceUnavailable, "upload limit", 0, true, false},
		{"upload body stalled, Go", http.StatusOK, http.StatusBadRequest, "read tcp 127.0.0.1:8080->127.0.0.1:48518: i/o timeout", 0, true, false},
		{"upload body stalled, Rust", http.StatusOK, http.StatusBadRequest, "file over the limited 268435456 bytes", 0, true, false},
		{"upload damaged within the grace", http.StatusOK, http.StatusBadRequest, "Content-MD5 did not match", time.Hour, true, false},
		{"upload damaged past the grace", http.StatusOK, http.StatusBadRequest, "Content-MD5 did not match", 0, true, true},
		{"source fails past the grace", http.StatusInternalServerError, 0, "", 0, true, true},
		{"source fails within the grace", http.StatusInternalServerError, 0, "", time.Hour, true, false},
		{"source fails, caller replays", http.StatusInternalServerError, 0, "", 0, false, false},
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
					fmt.Fprintf(w, `{"error":%q}`, tc.answer)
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
				require.ErrorIs(t, err, ErrGaveUp)
				require.NotErrorIs(t, err, errSourceChunkMissing)
			case <-time.After(20 * time.Second):
				t.Fatal("the chunk is still retried")
			}
		})
	}
}

func TestGaveUpMarksOnlyWhatIsNotRetried(t *testing.T) {
	refused, missing := errors.New("refused"), fmt.Errorf("read: %w", util_http.ErrNotFound)
	skipping, replaying := &FilerSink{disableErrorRetry: true}, &FilerSink{}

	require.NoError(t, skipping.gaveUp(nil))
	require.ErrorIs(t, skipping.gaveUp(refused), ErrGaveUp)
	require.ErrorIs(t, skipping.gaveUp(refused), refused)
	require.NotErrorIs(t, skipping.gaveUp(missing), ErrGaveUp, "the source can come back")
	require.NotErrorIs(t, replaying.gaveUp(refused), ErrGaveUp)
}

func TestFailedCleanupIsNotGivenUpOn(t *testing.T) {
	fs := &FilerSink{disableErrorRetry: true}
	refused, down := fs.gaveUp(errors.New("refused")), errors.New("target is down")

	require.NoError(t, joinCleanup(nil, nil))
	require.ErrorIs(t, joinCleanup(refused, nil), ErrGaveUp)
	require.ErrorIs(t, joinCleanup(refused, down), down)
	require.NotErrorIs(t, joinCleanup(refused, down), ErrGaveUp)
}

func TestUpdateEntryWithCorruptManifest(t *testing.T) {
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("not a manifest"))
	}))
	defer volume.Close()

	entry := func(mtime int64, chunks ...*filer_pb.FileChunk) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "x.bin", Attributes: &filer_pb.FuseAttributes{Mtime: mtime, FileSize: 20}, Chunks: chunks}
	}
	manifest := func(fileId string) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{FileId: fileId, Size: 20, IsChunkManifest: true}
	}
	rewritten := entry(200)
	rewritten.Content, rewritten.Attributes.FileSize = []byte("rewritten"), 9

	for _, tc := range []struct {
		name              string
		after             *filer_pb.Entry
		disableErrorRetry bool
		copied, gaveUp    bool
	}{
		{"old one", rewritten, false, true, false},
		{"incoming one, caller moves on", entry(200, manifest("5,05637037d6")), true, false, true},
		{"incoming one, caller replays", entry(200, manifest("5,05637037d6")), false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			copied := manifest("7,04637037d6")
			copied.SourceFileId = "5,03637037d6"
			dst, dstAddr := startRecordingFiler(t, entry(100, copied))
			fs := &FilerSink{
				filerSource:       startSourceFilerServer(t, &sourceFilerServer{entry: tc.after, volumeUrl: strings.TrimPrefix(volume.URL, "http://"), resolvable: []string{"5"}}),
				dir:               "/dst",
				grpcAddress:       dstAddr,
				grpcDialOption:    grpc.WithTransportCredentials(insecure.NewCredentials()),
				executor:          util.NewLimitedConcurrentExecutor(1),
				disableErrorRetry: tc.disableErrorRetry,
			}
			fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

			_, err := fs.UpdateEntry("/dst/x.bin", entry(100, manifest("5,03637037d6")), "", tc.after, true, nil)
			require.Equal(t, tc.copied, err == nil, "%v", err)
			require.Equal(t, tc.gaveUp, errors.Is(err, ErrGaveUp), "%v", err)
			require.Equal(t, tc.copied, dst.lastUpdate.Load() != nil)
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

func TestManifestResolveGateJudgesSourceStatus(t *testing.T) {
	prevGrace := sourceRecoveryGrace
	t.Cleanup(func() { sourceRecoveryGrace = prevGrace })

	filerSrc := startSourceFiler(t, 5, "")
	answered := func(host string, status int) error {
		return fmt.Errorf("fail to read manifest 3,01: %w", &util_http.HTTPStatusError{
			StatusCode: status, Err: fmt.Errorf("http://%s/3,01: %d", host, status)})
	}
	for _, tc := range []struct {
		name              string
		err               error
		grace             time.Duration
		disableErrorRetry bool
		incremental       bool
		retries           bool
	}{
		{"500 within the grace", answered("volume", 500), time.Hour, true, false, true},
		{"500 past the grace", answered("volume", 500), 0, true, false, false},
		{"500 past the grace, keyword in the host", answered("unavailable.example", 500), 0, true, false, false},
		{"500 past the grace, caller replays", answered("volume", 500), 0, false, false, true},
		{"503 past the grace", answered("volume", 503), 0, true, false, true},
		{"404, keyword in the host", answered("unavailable.example", 404), time.Hour, true, false, false},
		{"500 within the grace, incremental", answered("volume", 500), time.Hour, true, true, true},
		{"500 past the grace, incremental", answered("volume", 500), 0, true, true, false},
		{"500, incremental, caller replays", answered("volume", 500), time.Hour, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sourceRecoveryGrace = tc.grace
			fs := &FilerSink{filerSource: filerSrc, dir: "/dst", isIncremental: tc.incremental, disableErrorRetry: tc.disableErrorRetry}
			gate := fs.manifestResolveRetryGate("/dst/2026-07-10/f", nil, "3,01", fs.newMissingSourceChunkGate("3,01"))
			retries := true
			for i := 0; i < maxUnverifiableResolveAttempts && retries; i++ {
				retries = gate(tc.err)
			}
			require.Equal(t, tc.retries, retries)
		})
	}
}

func TestManifestReadWaitsOutFailingSource(t *testing.T) {
	for _, cipherKey := range [][]byte{nil, util.GenCipherKey()} {
		t.Run(fmt.Sprintf("encrypted %v", cipherKey != nil), func(t *testing.T) {
			manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{})
			require.NoError(t, err)
			if cipherKey != nil {
				manifest, err = util.Encrypt(manifest, cipherKey)
				require.NoError(t, err)
			}
			var reads atomic.Int32
			volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if reads.Add(1) == 1 {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				w.Write(manifest)
			}))
			defer volume.Close()

			fs := &FilerSink{
				filerSource:       startSourceFiler(t, 5, strings.TrimPrefix(volume.URL, "http://"), "5617"),
				dir:               "/dst",
				disableErrorRetry: true,
			}
			missingGate := fs.newMissingSourceChunkGate("5617,01637037d6")
			gate := fs.manifestResolveRetryGate("/dst/f", nil, "5617,01637037d6", missingGate)
			err = util.RetryUntil("resolve manifest", func() error {
				_, e := filer.ResolveOneChunkManifestWithFilerJwt(t.Context(), fs.filerSource.LookupFileId, fs.filerSource.FilerJwt(),
					&filer_pb.FileChunk{FileId: "5617,01637037d6", IsChunkManifest: true, CipherKey: cipherKey}, nil)
				return e
			}, gate)
			require.NoError(t, err)
			require.EqualValues(t, 2, reads.Load())
		})
	}
}

func TestTransportTimeoutsAreNotGivenUpOn(t *testing.T) {
	prevGrace := sourceRecoveryGrace
	sourceRecoveryGrace = 0
	t.Cleanup(func() { sourceRecoveryGrace = prevGrace })

	release := make(chan struct{})
	silent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-release }))
	defer silent.Close()
	defer close(release)

	fs := &FilerSink{filerSource: startSourceFiler(t, 5, ""), dir: "/dst", disableErrorRetry: true}
	for name, transport := range map[string]*http.Transport{
		"response headers": {ResponseHeaderTimeout: 50 * time.Millisecond},
		"connect":          {DialContext: (&net.Dialer{Timeout: time.Nanosecond}).DialContext},
	} {
		t.Run(name, func(t *testing.T) {
			defer transport.CloseIdleConnections()
			_, err := (&http.Client{Transport: transport}).Get(silent.URL)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			err = fmt.Errorf("fail to read manifest 3,01: %w", err)

			require.False(t, (&lastingErrorGate{sink: fs}).isLasting(err))
			require.True(t, fs.manifestResolveRetryGate("/dst/f", nil, "3,01", fs.newMissingSourceChunkGate("3,01"))(err))
		})
	}
}
