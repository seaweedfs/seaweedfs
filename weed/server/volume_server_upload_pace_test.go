package weed_server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/topology"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/require"
)

// A window yields a rate only when the server had a backlog all along: it never
// ran empty and still held at least what the window finished.
func TestUploadPaceMeasuresOnlyWindowsWithABacklog(t *testing.T) {
	t0 := time.Unix(1000, 0)
	for _, tc := range []struct {
		name     string
		finishes []struct {
			at       time.Duration
			charged  int64
			inFlight int64
		}
		wantRate float64
	}{
		{
			name: "backlog all along",
			finishes: []struct {
				at       time.Duration
				charged  int64
				inFlight int64
			}{{0, 100, 900}, {time.Second, 100, 800}, {2 * time.Second, 200, 700}},
			// 400 bytes over 2 s.
			wantRate: 200,
		},
		{
			name: "ran empty once",
			finishes: []struct {
				at       time.Duration
				charged  int64
				inFlight int64
			}{{0, 100, 900}, {time.Second, 100, 0}, {2 * time.Second, 200, 700}},
		},
		{
			name: "held less than the window finished",
			finishes: []struct {
				at       time.Duration
				charged  int64
				inFlight int64
			}{{0, 100, 50}, {time.Second, 100, 50}, {2 * time.Second, 200, 50}},
		},
		{
			name: "window not over yet",
			finishes: []struct {
				at       time.Duration
				charged  int64
				inFlight int64
			}{{0, 100, 900}, {time.Second, 100, 800}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &uploadPace{target: 10 * time.Second}
			for _, f := range tc.finishes {
				p.finished(t0.Add(f.at), f.charged, f.inFlight)
			}
			require.InDelta(t, tc.wantRate, p.rate, 0.001)
		})
	}
}

// Later windows move the rate a quarter of the way to what they measured, so
// a disk that slowed down is followed within a few windows.
func TestUploadPaceFollowsASlowerDisk(t *testing.T) {
	t0 := time.Unix(1000, 0)
	p := &uploadPace{target: 10 * time.Second}
	p.finished(t0, 0, 1000)
	p.finished(t0.Add(2*time.Second), 400, 1000) // 200 B/s
	require.InDelta(t, 200, p.rate, 0.001)
	p.finished(t0.Add(4*time.Second), 200, 1000) // 100 B/s
	require.InDelta(t, 175, p.rate, 0.001)
	for i := 3; i < 20; i++ {
		p.finished(t0.Add(time.Duration(2*i)*time.Second), 200, 1000)
	}
	require.InDelta(t, 100, p.rate, 1)
}

// After a stall the low rate keeps too little held for a backlog. Windows that
// finish more than the rate says still raise it, and slower ones without a
// backlog do not lower it.
func TestUploadPaceRecoversAfterAStallWithoutABacklog(t *testing.T) {
	t0 := time.Unix(1000, 0)
	p := &uploadPace{target: 10 * time.Second}
	p.finished(t0, 0, 1000)
	p.finished(t0.Add(2*time.Second), 20, 1000) // 10 B/s
	require.InDelta(t, 10, p.rate, 0.001)
	require.False(t, p.admits(50, 100))
	for i := 2; i < 12; i++ {
		p.finished(t0.Add(time.Duration(2*i)*time.Second), 400, 0) // 200 B/s, ran empty
	}
	require.InDelta(t, 200, p.rate, 15)
	require.True(t, p.admits(50, 100))
	recovered := p.rate
	p.finished(t0.Add(24*time.Second), 20, 0)
	require.Equal(t, recovered, p.rate)
}

// With a target shorter than the window, admission keeps less held than a
// window finishes. A window still counts when the server held at least what
// it finished in the target's time, so a disk that slowed down is followed.
func TestUploadPaceFollowsASlowerDiskWithAShortTarget(t *testing.T) {
	t0 := time.Unix(1000, 0)
	for _, tc := range []struct {
		name     string
		held     int64
		wantRate float64
	}{
		// 16 bytes in 2 s is 8 B/s; the window must end holding 8, what it
		// finished in the 1 s target. The 10 held is what admission keeps at
		// the 10 B/s measured before.
		{name: "held a target's worth", held: 10, wantRate: 9.5},
		{name: "held less than a target's worth", held: 7, wantRate: 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &uploadPace{target: time.Second, rate: 10}
			p.finished(t0, 0, tc.held)
			p.finished(t0.Add(time.Second), 8, tc.held)
			p.finished(t0.Add(2*time.Second), 8, tc.held)
			require.InDelta(t, tc.wantRate, p.rate, 0.001)
		})
	}
}

func TestUploadPaceTimes(t *testing.T) {
	p := &uploadPace{target: 10 * time.Second, rate: 100}
	require.Equal(t, 6*time.Second, p.queueTime(600))
	require.True(t, p.admits(500, 500), "10 s is within the target")
	require.False(t, p.admits(500, 501))
	require.True(t, p.admits(0, 1<<40), "an idle server admits anything")
	require.Zero(t, p.excess(1000))
	require.Equal(t, 2500*time.Millisecond, p.excess(1250))
	require.Equal(t, "3", p.retryAfter(1200, 50))

	unmeasured := &uploadPace{target: 10 * time.Second}
	require.True(t, unmeasured.admits(1<<40, 1<<40), "no rate yet: no time limit")
	require.Zero(t, unmeasured.excess(1<<40))

	var off *uploadPace
	require.False(t, off.enabled())
	require.True(t, off.admits(1<<40, 1<<40))
	off.finished(time.Now(), 1, 1)
}

func TestRetryAfterSecondsIsWholeAndBounded(t *testing.T) {
	for wait, want := range map[time.Duration]string{
		0:                       "1",
		300 * time.Millisecond:  "1",
		1200 * time.Millisecond: "2",
		7 * time.Second:         "7",
		10 * time.Minute:        "30",
	} {
		require.Equal(t, want, retryAfterSeconds(wait), "wait %v", wait)
	}
}

func newPacedVolumeServer(limit, inFlight int64, rate float64) *VolumeServer {
	vs := newUploadLimitVolumeServer(limit, inFlight, 50*time.Millisecond)
	vs.SetUploadQueueTime(10 * time.Second)
	vs.uploadPace.rate = rate
	return vs
}

// A client upload that would finish beyond -uploadQueueTime is refused with
// how far beyond it would have finished. When that is more than the upload may
// wait, the queue cannot get within the limit in time and the refusal comes at
// once; otherwise it waits first, like a byte-limit refusal. The byte limit
// plays no part: it is 0 (unlimited) in one case.
func TestUploadQueueTimeRefusesAClientUploadThatWouldFinishLate(t *testing.T) {
	for _, tc := range []struct {
		name      string
		limit     int64
		charged   int64
		wantRetry string
		wantWait  bool
	}{
		{name: "far beyond, no byte limit", limit: 0, charged: 250, wantRetry: "3"},
		{name: "far beyond, byte limit", limit: 1 << 30, charged: 250, wantRetry: "3"},
		{name: "within the wait", limit: 0, charged: 20, wantRetry: "1", wantWait: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs := newPacedVolumeServer(tc.limit, 1000, 100) // 10 s held
			vs.inflightUploadDataTimeout = 500 * time.Millisecond
			r, body := uploadRequest(context.Background(), "/1,0123456789abcdef", tc.charged)
			w := httptest.NewRecorder()
			refused := testutil.ToFloat64(stats.VolumeServerHandlerCounter.WithLabelValues(stats.UploadQueueRefused))

			start := time.Now()
			ok, _ := admitUpload(vs, w, r)
			elapsed := time.Since(start)

			require.False(t, ok)
			if tc.wantWait {
				require.GreaterOrEqual(t, elapsed, 500*time.Millisecond, "0.2 s beyond can drain within the wait")
			} else {
				require.Less(t, elapsed, 250*time.Millisecond, "2.5 s beyond cannot drain within a 0.5 s wait")
			}
			require.Equal(t, http.StatusServiceUnavailable, w.Code)
			require.Equal(t, tc.wantRetry, w.Header().Get("Retry-After"))
			require.Contains(t, w.Body.String(), "-uploadQueueTime")
			require.Zero(t, body.read.Load())
			require.Equal(t, int64(1000), atomic.LoadInt64(&vs.inFlightUploadDataSize))
			require.Equal(t, refused+1, testutil.ToFloat64(stats.VolumeServerHandlerCounter.WithLabelValues(stats.UploadQueueRefused)))
		})
	}
}

func TestUploadQueueTimeAdmitsWithinTheTarget(t *testing.T) {
	vs := newPacedVolumeServer(0, 500, 100)
	r, _ := uploadRequest(context.Background(), "/1,0123456789abcdef", 500)
	w := httptest.NewRecorder()

	ok, charged := admitUpload(vs, w, r)

	require.True(t, ok)
	require.Equal(t, int64(1000), atomic.LoadInt64(&vs.inFlightUploadDataSize))
	vs.releaseUploadSlot(charged, charged)
	require.Equal(t, int64(500), atomic.LoadInt64(&vs.inFlightUploadDataSize))
}

// A refused upload is admitted as soon as finished uploads bring the queue
// back within the target.
func TestUploadQueueTimeAdmitsOnceTheQueueDrains(t *testing.T) {
	vs := newPacedVolumeServer(0, 1000, 100)
	vs.inflightUploadDataTimeout = 5 * time.Second
	r, _ := uploadRequest(context.Background(), "/1,0123456789abcdef", 250)
	w := httptest.NewRecorder()

	go func() {
		time.Sleep(50 * time.Millisecond)
		vs.releaseUploadSlot(500, 500)
	}()
	ok, _ := admitUpload(vs, w, r)

	require.True(t, ok)
	require.Equal(t, int64(750), atomic.LoadInt64(&vs.inFlightUploadDataSize))
}

// A primary's forward is never refused, however far behind the replica is, and
// its answer tells the primary by how much: what the server holds besides the
// forward, which is done by the time it is answered.
func TestUploadQueueTimeAdmitsAndMarksPrimaryForwards(t *testing.T) {
	vs := newPacedVolumeServer(0, 1500, 100) // 15 s held
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
	// Not a volume id, so PostHandler answers 400 without a store.
	r, _ := uploadRequest(context.Background(), "/notavolume,0123456789abcdef?type=replicate", 100)
	w := httptest.NewRecorder()

	vs.handleUploadRequest(w, r)

	require.Equal(t, http.StatusBadRequest, w.Code, "the forward must reach PostHandler")
	// 1500 held at 100 B/s is 15 s, 5 s beyond the target.
	require.Equal(t, "behind;wait=5.000", w.Header().Get(util_http.ReplicaStateHeader))
	require.Equal(t, int64(1500), atomic.LoadInt64(&vs.inFlightUploadDataSize))
}

// The excess is measured when the answer is written, not when the forward was
// admitted: the uploads held then were written while the forward waited.
func TestUploadQueueMarkerMeasuresWhenTheAnswerIsWritten(t *testing.T) {
	pace := &uploadPace{target: 10 * time.Second, rate: 100}
	var held atomic.Int64
	held.Store(3000) // 30 s at admission
	w := httptest.NewRecorder()
	m := &uploadQueueMarker{ResponseWriter: w, pace: pace, held: held.Load}

	held.Store(1200) // 12 s when the answer is written
	m.WriteHeader(http.StatusCreated)
	held.Store(5000)
	_, err := m.Write([]byte("{}"))
	require.NoError(t, err)

	require.Equal(t, http.StatusCreated, w.Code)
	require.Equal(t, "behind;wait=2.000", w.Header().Get(util_http.ReplicaStateHeader), "marked once, as the answer starts")
	require.Same(t, w, m.Unwrap())
}

func TestUploadQueueTimeMarksNothingWithinTheTarget(t *testing.T) {
	for name, vs := range map[string]*VolumeServer{
		"within the target": newPacedVolumeServer(0, 100, 100),
		"disabled":          newUploadLimitVolumeServer(0, 1<<30, 5*time.Second),
	} {
		vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
		r, _ := uploadRequest(context.Background(), "/notavolume,0123456789abcdef?type=replicate", 100)
		w := httptest.NewRecorder()

		vs.handleUploadRequest(w, r)

		require.Empty(t, w.Header().Get(util_http.ReplicaStateHeader), name)
	}
}

func TestReplicatedWriteFailureStatus(t *testing.T) {
	for _, tc := range []struct {
		name           string
		err            error
		wantStatus     int
		wantRetry      string
		wantRefusedPre bool
	}{
		{name: "replica behind", err: &topology.ReplicaQueueError{Replica: "r:8080", Wait: 4200 * time.Millisecond}, wantStatus: http.StatusServiceUnavailable, wantRetry: "5", wantRefusedPre: true},
		{name: "read only", err: fmt.Errorf("failed to write to local disk: %w", storage.ErrorReadOnly), wantStatus: http.StatusConflict},
		{name: "refused read only", err: fmt.Errorf("%w: %w", topology.ErrorWriteRefused, storage.ErrorReadOnly), wantStatus: http.StatusConflict, wantRefusedPre: true},
		{name: "replica failed", err: errors.New("failed to write to replicas for volume 1: context deadline exceeded"), wantStatus: http.StatusInternalServerError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			require.Equal(t, tc.wantStatus, replicatedWriteFailure(w, tc.err))
			require.Equal(t, tc.wantRetry, w.Header().Get("Retry-After"))
			if tc.wantRefusedPre {
				require.Equal(t, util_http.WriteOutcomeRefusedBeforeAppend, w.Header().Get(util_http.WriteOutcomeHeader))
			} else {
				require.Empty(t, w.Header().Get(util_http.WriteOutcomeHeader))
			}
		})
	}
}

// An upload larger than the target itself is admitted by an idle server only.
// When the uploads held finish within the wait it waits for that, although the
// server would be far beyond the target with it.
func TestUploadQueueTimeWaitsForAnIdleServer(t *testing.T) {
	vs := newPacedVolumeServer(0, 10, 100) // 0.1 s held
	vs.inflightUploadDataTimeout = 5 * time.Second
	r, _ := uploadRequest(context.Background(), "/1,0123456789abcdef", 2000)
	go func() {
		time.Sleep(50 * time.Millisecond)
		vs.releaseUploadSlot(10, 10)
	}()
	w := httptest.NewRecorder()
	ok, _ := admitUpload(vs, w, r)
	require.True(t, ok, w.Body.String())
}

// An upload whose body broke off, or was not read, counts as finished for the
// bytes that came, not for its whole charge.
func TestUploadBodyFinished(t *testing.T) {
	read := func(r io.Reader, length int64) *uploadBody {
		b := &uploadBody{ReadCloser: io.NopCloser(r), length: length}
		_, _ = io.Copy(io.Discard, b)
		return b
	}
	part := func(n int64) io.Reader { return io.LimitReader(zeroReader{}, n) }
	require.Equal(t, int64(200), read(part(100), 100).finished(200), "two copies of a whole body")
	require.Equal(t, int64(200), read(part(100), -1).finished(200), "a whole body of unknown length")
	require.Equal(t, int64(30), read(part(30), 100).finished(200), "the reader stopped early")
	cut := io.MultiReader(part(30), iotest.ErrReader(io.ErrUnexpectedEOF))
	require.Equal(t, int64(30), read(cut, -1).finished(200))
	require.Zero(t, (&uploadBody{}).finished(200))
}

type byteCounter int64

func (c *byteCounter) Write(p []byte) (int, error) {
	*c += byteCounter(len(p))
	return len(p), nil
}

// Neither a client that gives up on a large upload, nor a body that goes on after
// the upload in it, nor a form too large to parse, raises the measured rate.
func TestHandleUploadRequestCountsWhatCameOfABody(t *testing.T) {
	var form bytes.Buffer
	mw := multipart.NewWriter(&form)
	part, err := mw.CreateFormFile("file", "a.bin")
	require.NoError(t, err)
	_, _ = part.Write([]byte("data"))
	require.NoError(t, mw.Close())
	const size = 11 << 20
	for _, tc := range []struct {
		name        string
		contentType string
		body        io.Reader
		status      int
		unread      int64
	}{
		{"broken off", "", io.MultiReader(io.LimitReader(zeroReader{}, 1000), iotest.ErrReader(io.ErrUnexpectedEOF)), http.StatusBadRequest, size - 1000},
		{"left unread", mw.FormDataContentType(), io.MultiReader(bytes.NewReader(form.Bytes()), io.LimitReader(zeroReader{}, size-int64(form.Len()))), http.StatusCreated, -1},
		// net/http reads at most 10 MiB and one byte of such a form.
		{"form too large", "application/x-www-form-urlencoded", io.LimitReader(zeroReader{}, size), http.StatusBadRequest, size - 10<<20 - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs := newPacedVolumeServer(0, 0, 100)
			vs.store = newTraversalTestStore(t.TempDir())
			t.Cleanup(vs.store.Close)
			_, err := vs.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{VolumeId: 1, Version: uint32(needle.GetCurrentVersion())})
			require.NoError(t, err)
			vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
			vs.fileSizeLimitBytes = 1 << 30
			r, _ := uploadRequest(context.Background(), "/1,0123456789abcdef", size)
			if tc.contentType != "" {
				r.Header.Set("Content-Type", tc.contentType)
			}
			var came byteCounter
			r.Body = io.NopCloser(io.TeeReader(tc.body, &came))
			w := httptest.NewRecorder()
			vs.handleUploadRequest(w, r)
			require.Equal(t, tc.status, w.Code, w.Body.String())
			require.Equal(t, int64(came), vs.uploadPace.windowBytes)
			if tc.unread >= 0 {
				require.Equal(t, size-tc.unread, int64(came))
			} else {
				require.Less(t, int64(came), int64(size), "the parser stopped early")
			}
			require.Zero(t, atomic.LoadInt64(&vs.inFlightUploadDataSize))
		})
	}
}
