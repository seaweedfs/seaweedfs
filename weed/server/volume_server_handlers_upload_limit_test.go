package weed_server

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/require"
)

func newUploadLimitVolumeServer(limit, inFlight int64, timeout time.Duration) *VolumeServer {
	return &VolumeServer{
		store:                       &storage.Store{},
		concurrentUploadLimit:       limit,
		inFlightUploadDataSize:      inFlight,
		inflightUploadDataTimeout:   timeout,
		inFlightUploadDataLimitCond: sync.NewCond(new(sync.Mutex)),
		fileSizeLimitBytes:          1 << 20,
	}
}

// countingBody records how many body bytes the handler read.
type countingBody struct {
	data io.Reader
	read atomic.Int64
}

func (b *countingBody) Read(p []byte) (int, error) {
	n, err := b.data.Read(p)
	b.read.Add(int64(n))
	return n, err
}

func (b *countingBody) Close() error { return nil }

// uploadRequest builds a POST whose body is size bytes; a negative size
// sends an unknown length (as a chunked upload does).
func uploadRequest(ctx context.Context, target string, size int64) (*http.Request, *countingBody) {
	n := size
	if n < 0 {
		n = 1 << 10
	}
	body := &countingBody{data: io.LimitReader(zeroReader{}, n)}
	r := httptest.NewRequest(http.MethodPost, target, nil).WithContext(ctx)
	r.Body = body
	r.ContentLength = size
	if size >= 0 {
		r.Header.Set("Content-Length", strconv.FormatInt(size, 10))
	}
	r.Header.Set("Content-Type", "application/octet-stream")
	return r, body
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func admitUpload(vs *VolumeServer, w http.ResponseWriter, r *http.Request) (bool, int64) {
	charged := vs.uploadCharge(r)
	return vs.waitForUploadSlot(w, r, charged), charged
}

func TestUploadLimitRejectsWith503AfterTimeout(t *testing.T) {
	for _, tc := range []struct {
		name      string
		size      int64
		wantClose bool
	}{
		{name: "small body keeps the connection", size: 4, wantClose: false},
		{name: "large body closes the connection", size: 1 << 20, wantClose: true},
		{name: "unknown length closes the connection", size: -1, wantClose: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs := newUploadLimitVolumeServer(10, 10, 50*time.Millisecond)
			r, body := uploadRequest(context.Background(), "/1,0123456789abcdef", tc.size)
			w := httptest.NewRecorder()

			ok, _ := admitUpload(vs, w, r)

			require.False(t, ok)
			require.Equal(t, http.StatusServiceUnavailable, w.Code)
			require.Equal(t, "1", w.Header().Get("Retry-After"))
			if tc.wantClose {
				require.Equal(t, "close", w.Header().Get("Connection"))
			} else {
				require.Empty(t, w.Header().Get("Connection"))
			}
			require.Zero(t, body.read.Load(), "rejected upload must not read the body")
			require.Equal(t, int64(10), atomic.LoadInt64(&vs.inFlightUploadDataSize))
		})
	}
}

func TestUploadLimitRefusesASizeTheCounterCannotHold(t *testing.T) {
	for _, target := range []string{
		"/1,0123456789abcdef?type=replicate",
		"/1,0123456789abcdef?type=replicate&src=client",
	} {
		// At the limit, not over it, so only the size can refuse the forward.
		vs := newUploadLimitVolumeServer(10, 10, 50*time.Millisecond)
		r, body := uploadRequest(context.Background(), target, math.MaxInt64)
		w := httptest.NewRecorder()

		ok, _ := admitUpload(vs, w, r)

		require.False(t, ok, target)
		require.Equal(t, http.StatusServiceUnavailable, w.Code, target)
		require.Zero(t, body.read.Load(), target)
		require.Equal(t, int64(10), atomic.LoadInt64(&vs.inFlightUploadDataSize), target)
	}
}

func TestUploadLimitDoesNotOvershoot(t *testing.T) {
	vs := newUploadLimitVolumeServer(10, 8, 50*time.Millisecond)
	r, _ := uploadRequest(context.Background(), "/1,0123456789abcdef", 4)
	w := httptest.NewRecorder()

	ok, _ := admitUpload(vs, w, r)

	require.False(t, ok)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.Equal(t, int64(8), atomic.LoadInt64(&vs.inFlightUploadDataSize))
}

func TestUploadLimitAdmitsWhenSlotFrees(t *testing.T) {
	vs := newUploadLimitVolumeServer(10, 10, 5*time.Second)
	r, _ := uploadRequest(context.Background(), "/1,0123456789abcdef", 4)
	w := httptest.NewRecorder()

	waits := stats.VolumeServerHandlerCounter.WithLabelValues(stats.UploadLimitCond)
	baseline := testutil.ToFloat64(waits)
	got := make(chan bool, 1)
	go func() {
		ok, _ := admitUpload(vs, w, r)
		got <- ok
	}()
	// The waiter counts itself under the cond's lock, which it only gives up
	// inside cond.Wait: once the count moves, the release below (which takes
	// that lock) can only run while the waiter is parked, so it is the
	// broadcast that admits it.
	parkDeadline := time.Now().Add(5 * time.Second)
	for testutil.ToFloat64(waits) == baseline {
		if time.Now().After(parkDeadline) {
			t.Fatal("the upload never started waiting for a slot")
		}
		time.Sleep(time.Millisecond)
	}
	vs.releaseUploadSlot(10, 10)

	select {
	case ok := <-got:
		require.True(t, ok)
	case <-time.After(time.Second):
		t.Fatal("waiter missed the released upload slot")
	}
	require.Equal(t, int64(4), atomic.LoadInt64(&vs.inFlightUploadDataSize))
}

func TestUploadLimitAdmitsOversizedWhenIdle(t *testing.T) {
	// A 5s wait, so admitted at once and waited out stay far apart under a
	// CI-safe bound.
	vs := newUploadLimitVolumeServer(10, 0, 5*time.Second)
	r, _ := uploadRequest(context.Background(), "/1,0123456789abcdef", 100)
	w := httptest.NewRecorder()

	start := time.Now()
	ok, charged := admitUpload(vs, w, r)

	require.True(t, ok)
	require.Less(t, time.Since(start), time.Second)
	require.Equal(t, int64(100), charged)
	require.Equal(t, int64(100), atomic.LoadInt64(&vs.inFlightUploadDataSize))
}

func TestUploadLimitCountsGatewayHolderWrites(t *testing.T) {
	vs := newUploadLimitVolumeServer(10, 10, 50*time.Millisecond)
	r, _ := uploadRequest(context.Background(), "/1,0123456789abcdef?type=replicate&src=client", 4)
	w := httptest.NewRecorder()

	ok, _ := admitUpload(vs, w, r)

	require.False(t, ok)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
}

// A forward is admitted at once while the uploads in flight are within the
// limit, even when its own size takes them past it.
func TestUploadLimitLetsPrimaryForwardsThrough(t *testing.T) {
	vs := newUploadLimitVolumeServer(10, 10, 5*time.Second)
	r, _ := uploadRequest(context.Background(), "/1,0123456789abcdef?type=replicate", 4)
	w := httptest.NewRecorder()

	start := time.Now()
	ok, charged := admitUpload(vs, w, r)

	require.True(t, ok)
	require.Less(t, time.Since(start), time.Second)
	require.Equal(t, int64(4), charged)
	require.Equal(t, int64(14), atomic.LoadInt64(&vs.inFlightUploadDataSize))
}

// A forward that comes while the uploads in flight are already over the limit
// is refused at once with 503 and Retry-After, without waiting for budget and
// without its body being read, so its primary fails the write instead of
// waiting on this server.
func TestUploadLimitRefusesAForwardOverTheLimitAtOnce(t *testing.T) {
	for _, tc := range []struct {
		name      string
		size      int64
		wantClose bool
	}{
		{name: "small body keeps the connection", size: 4, wantClose: false},
		{name: "large body closes the connection", size: 1 << 20, wantClose: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs := newUploadLimitVolumeServer(10, 11, 5*time.Second)
			r, body := uploadRequest(context.Background(), "/1,0123456789abcdef?type=replicate", tc.size)
			w := httptest.NewRecorder()
			refusals := stats.VolumeServerHandlerCounter.WithLabelValues(stats.UploadLimitCond)
			baseline := testutil.ToFloat64(refusals)

			start := time.Now()
			ok, _ := admitUpload(vs, w, r)

			require.False(t, ok)
			require.Less(t, time.Since(start), time.Second, "a forward must not wait for budget")
			require.Equal(t, http.StatusServiceUnavailable, w.Code)
			require.Equal(t, "1", w.Header().Get("Retry-After"))
			require.Equal(t, "behind;wait=1.000", w.Header().Get(util_http.ReplicaStateHeader))
			if tc.wantClose {
				require.Equal(t, "close", w.Header().Get("Connection"))
			} else {
				require.Empty(t, w.Header().Get("Connection"))
			}
			require.Empty(t, w.Header().Get(util_http.WriteOutcomeHeader))
			require.Zero(t, body.read.Load(), "a refused forward must not read the body")
			require.Equal(t, int64(11), atomic.LoadInt64(&vs.inFlightUploadDataSize))
			require.Equal(t, baseline+1, testutil.ToFloat64(refusals))
		})
	}
}

// newCopyChargeVolumeServer returns an upload-limited volume server holding
// volume 1 with two copies (replication 001) and volume 2 with one (000).
func newCopyChargeVolumeServer(t *testing.T, limit int64, timeout time.Duration) *VolumeServer {
	vs := newUploadLimitVolumeServer(limit, 0, timeout)
	vs.store = newTraversalTestStore(t.TempDir())
	t.Cleanup(vs.store.Close)
	for vid, replication := range map[needle.VolumeId]string{1: "001", 2: "000"} {
		require.NoError(t, vs.store.AddVolume(vid, "", storage.NeedleMapInMemory, replication, "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
	}
	return vs
}

// A client write to a replicated volume is forwarded to the other copies,
// which admit a forward without waiting, so it reserves its length once per
// copy here.
// The forward itself, a gateway's fan-out write, a write to a single-copy
// volume or to a volume held elsewhere, and an unknown length are charged as
// before; whatever was reserved is given back in full.
func TestUploadLimitChargesAForwardedWriteForEveryCopy(t *testing.T) {
	const size = 4 << 10
	vs := newCopyChargeVolumeServer(t, 3*size, 50*time.Millisecond)
	for _, tc := range []struct {
		name   string
		target string
		size   int64
		want   int64
	}{
		{name: "client write to two copies", target: "/1,0123456789abcdef", size: size, want: 2 * size},
		{name: "primary forward", target: "/1,0123456789abcdef?type=replicate", size: size, want: size},
		{name: "gateway fan-out write", target: "/1,0123456789abcdef?type=replicate&src=client", size: size, want: size},
		{name: "client write to one copy", target: "/2,0123456789abcdef", size: size, want: size},
		{name: "volume held elsewhere", target: "/3,0123456789abcdef", size: size, want: size},
		{name: "unknown length", target: "/1,0123456789abcdef", size: -1, want: 3 * size / 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Starts idle even when an earlier case failed before its release.
			atomic.StoreInt64(&vs.inFlightUploadDataSize, 0)
			r, _ := uploadRequest(context.Background(), tc.target, tc.size)
			w := httptest.NewRecorder()

			ok, charged := admitUpload(vs, w, r)

			require.True(t, ok)
			require.Equal(t, tc.want, charged)
			require.Equal(t, tc.want, atomic.LoadInt64(&vs.inFlightUploadDataSize))
			vs.releaseUploadSlot(charged, charged)
			require.Zero(t, atomic.LoadInt64(&vs.inFlightUploadDataSize))
		})
	}
}

// With one write to a two-copy volume holding two thirds of the budget, a
// second one waits and is refused, while a single-copy write of the same
// length still fits.
func TestUploadLimitHoldsASecondForwardedWriteBack(t *testing.T) {
	const size = 4 << 10
	vs := newCopyChargeVolumeServer(t, 3*size, 50*time.Millisecond)
	first, _ := uploadRequest(context.Background(), "/1,0123456789abcdef", size)
	ok, firstCharge := admitUpload(vs, httptest.NewRecorder(), first)
	require.True(t, ok)
	require.Equal(t, int64(2*size), firstCharge)

	second, body := uploadRequest(context.Background(), "/1,0123456789abcdef", size)
	w := httptest.NewRecorder()
	ok, _ = admitUpload(vs, w, second)

	require.False(t, ok)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.Equal(t, "1", w.Header().Get("Retry-After"))
	require.Zero(t, body.read.Load())
	require.Equal(t, int64(2*size), atomic.LoadInt64(&vs.inFlightUploadDataSize))

	single, _ := uploadRequest(context.Background(), "/2,0123456789abcdef", size)
	ok, singleCharge := admitUpload(vs, httptest.NewRecorder(), single)
	require.True(t, ok)
	require.Equal(t, int64(3*size), atomic.LoadInt64(&vs.inFlightUploadDataSize))

	vs.releaseUploadSlot(singleCharge, singleCharge)
	vs.releaseUploadSlot(firstCharge, firstCharge)
	require.Zero(t, atomic.LoadInt64(&vs.inFlightUploadDataSize))
}

// A client write whose copy-scaled length would pass the limit is charged
// the limit, not more: it is admitted on an idle server, and the counter sits
// at the limit rather than over it, so a replica forward that comes while it
// is held is still admitted. A second forward, which finds the counter over
// the limit, is refused at once.
func TestUploadLimitKeepsRoomForForwardsUnderAnOversizedWrite(t *testing.T) {
	const size = 4 << 10
	vs := newCopyChargeVolumeServer(t, 3*size, 5*time.Second)
	oversized, _ := uploadRequest(context.Background(), "/1,0123456789abcdef", 2*size)
	ok, oversizedCharge := admitUpload(vs, httptest.NewRecorder(), oversized)
	require.True(t, ok)
	require.Equal(t, int64(3*size), oversizedCharge)

	forward, _ := uploadRequest(context.Background(), "/2,0123456789abcdef?type=replicate", size)
	ok, forwardCharge := admitUpload(vs, httptest.NewRecorder(), forward)
	require.True(t, ok)
	require.Equal(t, int64(size), forwardCharge)
	require.Equal(t, int64(4*size), atomic.LoadInt64(&vs.inFlightUploadDataSize))

	second, body := uploadRequest(context.Background(), "/2,0123456789abcdef?type=replicate", size)
	w := httptest.NewRecorder()
	start := time.Now()
	ok, _ = admitUpload(vs, w, second)
	require.False(t, ok)
	require.Less(t, time.Since(start), time.Second)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.Zero(t, body.read.Load())
	require.Equal(t, int64(4*size), atomic.LoadInt64(&vs.inFlightUploadDataSize))

	vs.releaseUploadSlot(forwardCharge, forwardCharge)
	vs.releaseUploadSlot(oversizedCharge, oversizedCharge)
	require.Zero(t, atomic.LoadInt64(&vs.inFlightUploadDataSize))
}

func TestUploadLimitChargesUnknownLength(t *testing.T) {
	vs := newUploadLimitVolumeServer(1<<30, 0, 50*time.Millisecond)
	vs.fileSizeLimitBytes = 64
	r, _ := uploadRequest(context.Background(), "/1,0123456789abcdef", -1)
	w := httptest.NewRecorder()

	ok, charged := admitUpload(vs, w, r)

	require.True(t, ok)
	require.Equal(t, int64(64), charged)
	require.Equal(t, int64(64), atomic.LoadInt64(&vs.inFlightUploadDataSize))
}

func TestUploadLimitChargesUnknownLengthHalfTheBudget(t *testing.T) {
	t.Run("admitted while at most half the budget is in use", func(t *testing.T) {
		vs := newUploadLimitVolumeServer(10, 4, 5*time.Second)
		vs.fileSizeLimitBytes = 100
		r, _ := uploadRequest(context.Background(), "/1,0123456789abcdef", -1)
		w := httptest.NewRecorder()

		start := time.Now()
		ok, charged := admitUpload(vs, w, r)

		require.True(t, ok)
		require.Less(t, time.Since(start), time.Second)
		require.Equal(t, int64(5), charged)
		require.Equal(t, int64(9), atomic.LoadInt64(&vs.inFlightUploadDataSize))
	})
	t.Run("waits when more than half the budget is in use", func(t *testing.T) {
		vs := newUploadLimitVolumeServer(10, 6, 50*time.Millisecond)
		vs.fileSizeLimitBytes = 100
		r, _ := uploadRequest(context.Background(), "/1,0123456789abcdef", -1)
		w := httptest.NewRecorder()

		ok, _ := admitUpload(vs, w, r)

		require.False(t, ok)
		require.Equal(t, http.StatusServiceUnavailable, w.Code)
		require.Equal(t, int64(6), atomic.LoadInt64(&vs.inFlightUploadDataSize))
	})
	t.Run("limit of one byte still charges one byte", func(t *testing.T) {
		vs := newUploadLimitVolumeServer(1, 0, 50*time.Millisecond)
		vs.fileSizeLimitBytes = 100
		r, _ := uploadRequest(context.Background(), "/1,0123456789abcdef", -1)

		require.Equal(t, int64(1), vs.uploadCharge(r))
	})
}

func TestUploadLimitZeroCountsWithoutWaiting(t *testing.T) {
	vs := newUploadLimitVolumeServer(0, 1<<40, 50*time.Millisecond)
	r, _ := uploadRequest(context.Background(), "/1,0123456789abcdef", 4)
	w := httptest.NewRecorder()

	ok, charged := admitUpload(vs, w, r)
	require.True(t, ok)
	require.Equal(t, int64(1<<40+4), atomic.LoadInt64(&vs.inFlightUploadDataSize))

	vs.releaseUploadSlot(charged, charged)
	require.Equal(t, int64(1<<40), atomic.LoadInt64(&vs.inFlightUploadDataSize))
}

func TestUploadLimitClientGoneAnswers499(t *testing.T) {
	vs := newUploadLimitVolumeServer(10, 10, 5*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	r, body := uploadRequest(ctx, "/1,0123456789abcdef", 4)
	w := httptest.NewRecorder()

	ok, _ := admitUpload(vs, w, r)

	require.False(t, ok)
	require.Equal(t, 499, w.Code)
	require.Zero(t, body.read.Load())
	require.Equal(t, int64(10), atomic.LoadInt64(&vs.inFlightUploadDataSize))
}

func TestUploadLimitClientWaitIsCapped(t *testing.T) {
	for _, tc := range []struct {
		timeout time.Duration
		want    time.Duration
	}{
		{timeout: 0, want: volumeClientUploadWaitCap},
		{timeout: 50 * time.Millisecond, want: 50 * time.Millisecond},
		{timeout: time.Minute, want: volumeClientUploadWaitCap},
	} {
		vs := newUploadLimitVolumeServer(10, 0, tc.timeout)
		require.Equal(t, tc.want, vs.clientUploadWait(), "timeout %v", tc.timeout)
	}
}

func TestUploadLimit503ReachesGoClientForLargeBody(t *testing.T) {
	vs := newUploadLimitVolumeServer(10, 10, 50*time.Millisecond)
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
	srv := httptest.NewServer(http.HandlerFunc(vs.handleUploadRequest))
	defer srv.Close()

	req, err := http.NewRequest(http.MethodPost, srv.URL+"/1,0123456789abcdef", bytes.NewReader(make([]byte, 8<<20)))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/octet-stream")

	resp, err := srv.Client().Do(req)
	require.NoError(t, err, "client must see the 503, not a write error")
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	require.Equal(t, "1", resp.Header.Get("Retry-After"))
}

// mountUploadTestVolume gives vs a store with volume 1.
func mountUploadTestVolume(t *testing.T, vs *VolumeServer) {
	vs.store = newTraversalTestStore(t.TempDir())
	t.Cleanup(vs.store.Close)
	_, err := vs.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{VolumeId: 1, Version: uint32(needle.GetCurrentVersion())})
	require.NoError(t, err)
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
}

// An upload that cannot be stored whatever its body holds is answered while
// there is no budget for it, and its body is not read.
func TestUploadIsCheckedBeforeItIsCharged(t *testing.T) {
	vs := newUploadLimitVolumeServer(10, 11, 50*time.Millisecond)
	mountUploadTestVolume(t, vs)

	for _, tc := range []struct {
		target string
		code   int
	}{
		{"/1,01637037d6", http.StatusServiceUnavailable},
		{"/notavolume,01637037d6", http.StatusBadRequest},
		{"/1", http.StatusBadRequest},
		{"/1,0163", http.StatusBadRequest},
		{"/1/01637037d6/name,02637037d6", http.StatusBadRequest},
		{"/1/01637037d6.x,02637037d6", http.StatusBadRequest},
		{"/1/01637037d6_,02637037d6", http.StatusBadRequest},
		{"/2,01637037d6?type=replicate", http.StatusInternalServerError},
	} {
		r, body := uploadRequest(context.Background(), tc.target, 4)
		w := httptest.NewRecorder()
		vs.handleUploadRequest(w, r)
		require.Equal(t, tc.code, w.Code, "%s: %s", tc.target, w.Body.String())
		require.Zero(t, body.read.Load(), tc.target)
		require.Equal(t, int64(11), atomic.LoadInt64(&vs.inFlightUploadDataSize), tc.target)
	}
}

// An upload admitted through handleUploadRequest gives its charge back when
// the handler returns, whatever the handler answered, so in-flight returns to
// its baseline.
func TestHandleUploadRequestReleasesItsCharge(t *testing.T) {
	for _, limit := range []int64{0, 10} {
		vs := newUploadLimitVolumeServer(limit, 3, 5*time.Second)
		mountUploadTestVolume(t, vs)
		// PostHandler answers 400 to the malformed query.
		r, _ := uploadRequest(context.Background(), "/1,0123456789abcdef?%zz", 4)
		w := httptest.NewRecorder()

		vs.handleUploadRequest(w, r)

		require.Equal(t, http.StatusBadRequest, w.Code, "limit %d: the request must reach PostHandler", limit)
		require.Equal(t, int64(3), atomic.LoadInt64(&vs.inFlightUploadDataSize), "limit %d", limit)
	}
}

// A rejected HTTP/1 upload with a small body keeps its pooled connection, so
// net/http would drain that body before writing the 503's headers. A client
// that declares a few bytes and withholds them must still get the 503 once the
// admission wait ends, not when it gets round to sending the body.
func TestUploadLimitAnswersAWithheldSmallBodyAtOnce(t *testing.T) {
	vs := newUploadLimitVolumeServer(10, 10, 50*time.Millisecond)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w = stats.NewStatusResponseWriter(w)
		if ok, charged := admitUpload(vs, w, r); ok {
			vs.releaseUploadSlot(charged, charged)
			w.WriteHeader(http.StatusCreated)
		}
	}))
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	require.NoError(t, err)
	defer conn.Close()
	start := time.Now()
	_, err = fmt.Fprintf(conn, "POST /1,0123456789abcdef HTTP/1.1\r\nHost: volume\r\nContent-Length: 4\r\n\r\n")
	require.NoError(t, err)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)))
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err, "no reply while the body was withheld")
	defer resp.Body.Close()
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	require.Less(t, time.Since(start), 2*time.Second)
	require.Empty(t, resp.Header.Get("Connection"), "a small body keeps the connection")
}
