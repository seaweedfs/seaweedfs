package weed_server

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

const reserveTestNeedleData = 1000

// downloadReserveServer holds one local volume with one needle of
// reserveTestNeedleData bytes at /1,0100001234, and returns the size the
// needle map reports for it (data plus needle overhead).
func downloadReserveServer(t *testing.T, limit int64, timeout time.Duration) (vs *VolumeServer, needleSize int64) {
	t.Helper()
	store := storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{t.TempDir()}, []int32{10}, []util.MinFreeSpace{{}}, "",
		storage.NeedleMapInMemory, []types.DiskType{types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-store.NewVolumesChan:
			case <-store.DeletedVolumesChan:
			case <-store.NewEcShardsChan:
			case <-store.DeletedEcShardsChan:
			case <-store.StateUpdateChan:
			case <-done:
				return
			}
		}
	}()
	t.Cleanup(func() {
		store.Close()
		close(done)
	})
	require.NoError(t, store.AddVolume(1, "", storage.NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
	n := &needle.Needle{Id: 1, Cookie: 0x1234, Data: bytes.Repeat([]byte("x"), reserveTestNeedleData)}
	n.Checksum = needle.NewCRC(n.Data)
	_, err := store.WriteVolumeNeedle(1, n, true, false)
	require.NoError(t, err)

	size, found, err := store.GetVolume(1).LookupNeedle(1)
	require.NoError(t, err)
	require.True(t, found)

	return &VolumeServer{
		store:                         store,
		ReadMode:                      "local",
		guard:                         security.NewGuard(nil, "", 0, "", 0, "", ""),
		concurrentDownloadLimit:       limit,
		inflightDownloadDataTimeout:   timeout,
		inFlightDownloadDataLimitCond: sync.NewCond(&parkedLocker{parked: make(chan struct{}, 16)}),
	}, int64(size)
}

// parkedLocker is the download condition's lock, reporting each time a read
// parks in the condition's Wait. sync.Cond.Wait puts the waiter on the
// condition's notify list before it unlocks, so once a park is reported, a
// Broadcast is sure to wake that read.
type parkedLocker struct {
	sync.Mutex
	parked chan struct{}
}

func (l *parkedLocker) Unlock() {
	if calledFromCondWait() {
		select {
		case l.parked <- struct{}{}:
		default:
		}
	}
	l.Mutex.Unlock()
}

func calledFromCondWait() bool {
	pcs := make([]uintptr, 8)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for {
		frame, more := frames.Next()
		if frame.Function == "sync.(*Cond).Wait" {
			return true
		}
		if !more {
			return false
		}
	}
}

// waitForParkedRead returns once a read is waiting for download budget.
func waitForParkedRead(t *testing.T, vs *VolumeServer) {
	t.Helper()
	select {
	case <-vs.inFlightDownloadDataLimitCond.L.(*parkedLocker).parked:
	case <-time.After(5 * time.Second):
		t.Fatal("no read is waiting for download budget")
	}
}

// heldResponse blocks the first body write of a served read until release is
// closed, keeping the read (and what it reserved) in flight. A refusal, which
// sets its status before writing its error body, is not held. It offers only
// the plain ResponseWriter methods, so every body byte passes through Write.
type heldResponse struct {
	rec     *httptest.ResponseRecorder
	writing chan<- struct{}
	release <-chan struct{}
	once    sync.Once
	refused bool
}

func newHeldResponse(writing chan<- struct{}, release <-chan struct{}) *heldResponse {
	return &heldResponse{rec: httptest.NewRecorder(), writing: writing, release: release}
}

func (h *heldResponse) Header() http.Header { return h.rec.Header() }
func (h *heldResponse) WriteHeader(code int) {
	h.refused = code >= http.StatusBadRequest
	h.rec.WriteHeader(code)
}
func (h *heldResponse) Write(p []byte) (int, error) {
	if h.refused {
		return h.rec.Write(p)
	}
	h.once.Do(func() {
		h.writing <- struct{}{}
		<-h.release
	})
	return h.rec.Write(p)
}

// Reads arriving together must not all pass an admission check that none of
// them has been counted in yet: with room for two needles, a burst of eight
// serves two and refuses six.
func TestDownloadBurstIsAdmittedOnlyUpToTheLimit(t *testing.T) {
	vs, needleSize := downloadReserveServer(t, 0, 100*time.Millisecond)
	vs.concurrentDownloadLimit = 2*needleSize + needleSize/2

	const burst = 8
	writing := make(chan struct{}, burst)
	release := make(chan struct{})
	codes := make(chan int, burst)
	for i := 0; i < burst; i++ {
		go func() {
			w := newHeldResponse(writing, release)
			vs.handleGetRequest(w, httptest.NewRequest(http.MethodGet, "/1,0100001234", nil))
			codes <- w.rec.Code
		}()
	}

	// Two reads reach their body; the other six time out waiting for budget.
	for i := 0; i < 2; i++ {
		select {
		case <-writing:
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d reads were admitted, want 2", i)
		}
	}
	refused := 0
	for refused < burst-2 {
		select {
		case code := <-codes:
			require.Equal(t, http.StatusTooManyRequests, code)
			refused++
		case <-writing:
			t.Fatal("a third read was admitted over the limit")
		case <-time.After(5 * time.Second):
			t.Fatalf("%d of %d reads over the limit were refused", refused, burst-2)
		}
	}
	require.Equal(t, 2*needleSize, atomic.LoadInt64(&vs.inFlightDownloadDataSize), "in flight while two reads are held")

	close(release)
	for i := 0; i < 2; i++ {
		require.Equal(t, http.StatusOK, <-codes)
	}
	require.Zero(t, atomic.LoadInt64(&vs.inFlightDownloadDataSize), "in flight after every read ended")
}

// A read waiting for budget is served as soon as a running read gives its
// reservation back.
func TestDownloadWaitingForBudgetIsServedWhenAReadEnds(t *testing.T) {
	vs, needleSize := downloadReserveServer(t, 0, 5*time.Second)
	vs.concurrentDownloadLimit = needleSize

	writing := make(chan struct{}, 2)
	release := make(chan struct{})
	first := newHeldResponse(writing, release)
	firstDone := make(chan struct{})
	go func() {
		vs.handleGetRequest(first, httptest.NewRequest(http.MethodGet, "/1,0100001234", nil))
		close(firstDone)
	}()
	<-writing

	second := httptest.NewRecorder()
	secondDone := make(chan struct{})
	go func() {
		vs.handleGetRequest(second, httptest.NewRequest(http.MethodGet, "/1,0100001234", nil))
		close(secondDone)
	}()
	// The second read must be waiting before the first gives its budget
	// back, so that only the release's broadcast can get it served.
	waitForParkedRead(t, vs)
	select {
	case <-secondDone:
		t.Fatalf("the second read was answered %d while the budget was full", second.Code)
	default:
	}

	close(release)
	<-firstDone
	select {
	case <-secondDone:
	case <-time.After(3 * time.Second):
		t.Fatal("the waiting read was not served after the first one ended")
	}
	require.Equal(t, http.StatusOK, second.Code)
	require.Equal(t, reserveTestNeedleData, second.Body.Len())
	require.Zero(t, atomic.LoadInt64(&vs.inFlightDownloadDataSize))
}

// A needle rewritten with the same cookie while a read waits for budget is
// served from its new record, and the read is counted at that record's size
// rather than at the smaller one it reserved.
func TestDownloadReservationGrowsToTheRecordRead(t *testing.T) {
	vs, needleSize := downloadReserveServer(t, 0, 5*time.Second)
	vs.concurrentDownloadLimit = needleSize

	writing := make(chan struct{}, 2)
	releaseFirst := make(chan struct{})
	first := newHeldResponse(writing, releaseFirst)
	firstDone := make(chan struct{})
	go func() {
		vs.handleGetRequest(first, httptest.NewRequest(http.MethodGet, "/1,0100001234", nil))
		close(firstDone)
	}()
	<-writing

	releaseSecond := make(chan struct{})
	second := newHeldResponse(writing, releaseSecond)
	secondDone := make(chan struct{})
	go func() {
		vs.handleGetRequest(second, httptest.NewRequest(http.MethodGet, "/1,0100001234", nil))
		close(secondDone)
	}()
	// The second read has looked the needle up and reserved nothing yet.
	waitForParkedRead(t, vs)

	rewritten := &needle.Needle{Id: 1, Cookie: 0x1234, Data: bytes.Repeat([]byte("y"), 3*reserveTestNeedleData)}
	rewritten.Checksum = needle.NewCRC(rewritten.Data)
	_, err := vs.store.WriteVolumeNeedle(1, rewritten, true, false)
	require.NoError(t, err)
	rewrittenSize, found, err := vs.store.GetVolume(1).LookupNeedle(1)
	require.NoError(t, err)
	require.True(t, found)
	require.Greater(t, int64(rewrittenSize), needleSize)

	close(releaseFirst)
	<-firstDone
	select {
	case <-writing:
	case <-time.After(3 * time.Second):
		t.Fatal("the waiting read was not served after the first one ended")
	}
	require.Equal(t, int64(rewrittenSize), atomic.LoadInt64(&vs.inFlightDownloadDataSize), "in flight while the rewritten record is served")

	close(releaseSecond)
	<-secondDone
	require.Equal(t, http.StatusOK, second.rec.Code)
	require.Equal(t, 3*reserveTestNeedleData, second.rec.Body.Len())
	require.Zero(t, atomic.LoadInt64(&vs.inFlightDownloadDataSize), "in flight after every read ended")
}

func TestDownloadSizeToReserve(t *testing.T) {
	vs, needleSize := downloadReserveServer(t, 1<<20, time.Second)
	tests := []struct {
		name   string
		method string
		path   string
		limit  int64
		want   int64
		wantOk bool
	}{
		{name: "needle in a local volume", method: http.MethodGet, path: "/1,0100001234", limit: 1 << 20, want: needleSize, wantOk: true},
		{name: "no limit set", method: http.MethodGet, path: "/1,0100001234", limit: 0},
		{name: "head holds no data", method: http.MethodHead, path: "/1,0100001234", limit: 1 << 20},
		{name: "missing needle", method: http.MethodGet, path: "/1,0200001234", limit: 1 << 20},
		{name: "volume not on this server", method: http.MethodGet, path: "/7,0100001234", limit: 1 << 20},
		{name: "malformed volume id", method: http.MethodGet, path: "/x,0100001234", limit: 1 << 20},
		{name: "malformed file id", method: http.MethodGet, path: "/1,zz", limit: 1 << 20},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vs.concurrentDownloadLimit = tt.limit
			got, ok := vs.downloadSizeToReserve(httptest.NewRequest(tt.method, tt.path, nil))
			require.Equal(t, tt.wantOk, ok)
			require.Equal(t, tt.want, got)
		})
	}
}

// A read that reserved nothing (no limit) is still counted while it runs and
// released when it ends, as before.
func TestDownloadWithoutALimitIsStillCounted(t *testing.T) {
	vs, needleSize := downloadReserveServer(t, 0, time.Second)
	writing := make(chan struct{}, 1)
	release := make(chan struct{})
	w := newHeldResponse(writing, release)
	done := make(chan struct{})
	go func() {
		vs.handleGetRequest(w, httptest.NewRequest(http.MethodGet, "/1,0100001234", nil))
		close(done)
	}()
	<-writing
	require.Equal(t, needleSize, atomic.LoadInt64(&vs.inFlightDownloadDataSize))
	close(release)
	<-done
	require.Equal(t, http.StatusOK, w.rec.Code)
	require.Zero(t, atomic.LoadInt64(&vs.inFlightDownloadDataSize))
}

// With -inflightDownloadDataTimeout=0 a read over budget is refused at once,
// as the unreserved path refuses it, instead of waiting with no deadline.
func TestDownloadOverBudgetWithNoWaitIsRefusedAtOnce(t *testing.T) {
	vs, needleSize := downloadReserveServer(t, 0, 0)
	vs.concurrentDownloadLimit = needleSize

	writing := make(chan struct{}, 1)
	release := make(chan struct{})
	first := newHeldResponse(writing, release)
	firstDone := make(chan struct{})
	go func() {
		vs.handleGetRequest(first, httptest.NewRequest(http.MethodGet, "/1,0100001234", nil))
		close(firstDone)
	}()
	defer func() {
		close(release)
		<-firstDone
	}()
	<-writing

	second := httptest.NewRecorder()
	secondDone := make(chan struct{})
	go func() {
		vs.handleGetRequest(second, httptest.NewRequest(http.MethodGet, "/1,0100001234", nil))
		close(secondDone)
	}()
	select {
	case <-secondDone:
	case <-time.After(3 * time.Second):
		t.Fatal("a read over budget waited although no wait is configured")
	}
	require.Equal(t, http.StatusTooManyRequests, second.Code)
}

// A read without the needle's cookie is answered 404 whether or not the
// budget has room for the needle, so it learns neither that the needle exists
// nor its size.
func TestDownloadWithAWrongCookieIsNotFoundWhetherOrNotItFits(t *testing.T) {
	vs, _ := downloadReserveServer(t, 3000, 0)
	for _, inFlight := range []int64{0, 2500} {
		atomic.StoreInt64(&vs.inFlightDownloadDataSize, inFlight)
		w := httptest.NewRecorder()
		vs.handleGetRequest(w, httptest.NewRequest(http.MethodGet, "/1,01deadbeef", nil))
		require.Equal(t, http.StatusNotFound, w.Code, "in flight %d", inFlight)
		require.Equal(t, inFlight, atomic.LoadInt64(&vs.inFlightDownloadDataSize))
	}
}

// Over budget, a GET of a missing or deleted needle is answered 404 as one
// without the cookie is, so its status does not tell which needles exist. A
// deleted needle read with readDeleted is checked by its cookie.
func TestDownloadOverBudgetOfAMissingNeedleIsNotFound(t *testing.T) {
	vs, needleSize := downloadReserveServer(t, 0, 0)
	vs.concurrentDownloadLimit = needleSize
	n := &needle.Needle{Id: 2, Cookie: 0x1234, Data: []byte("deleted")}
	n.Checksum = needle.NewCRC(n.Data)
	_, err := vs.store.WriteVolumeNeedle(1, n, true, false)
	require.NoError(t, err)
	_, err = vs.store.DeleteVolumeNeedle(1, &needle.Needle{Id: 2, Cookie: 0x1234}, false)
	require.NoError(t, err)
	atomic.StoreInt64(&vs.inFlightDownloadDataSize, needleSize+1)

	for path, code := range map[string]int{
		"/1,0300001234":                  http.StatusNotFound,
		"/1,0200001234":                  http.StatusNotFound,
		"/1,02deadbeef?readDeleted=true": http.StatusNotFound,
		"/1,0200001234?readDeleted=true": http.StatusTooManyRequests,
	} {
		w := httptest.NewRecorder()
		vs.handleGetRequest(w, httptest.NewRequest(http.MethodGet, path, nil))
		require.Equal(t, code, w.Code, path)
	}
}

type readCountingBackend struct {
	backend.BackendStorageFile
	read atomic.Int64
}

func (b *readCountingBackend) ReadAt(p []byte, off int64) (int, error) {
	n, err := b.BackendStorageFile.ReadAt(p, off)
	b.read.Add(int64(n))
	return n, err
}

// A read the budget refuses checks its cookie from the needle header alone,
// also for a compressed needle, whose metadata read would load it whole: the
// payload has no room in the budget.
func TestDownloadRefusedReadsOnlyTheNeedleHeader(t *testing.T) {
	vs, _ := downloadReserveServer(t, 0, 0)
	n := &needle.Needle{Id: 2, Cookie: 0x1234, Data: bytes.Repeat([]byte("y"), 1<<20)}
	n.SetIsCompressed()
	n.Checksum = needle.NewCRC(n.Data)
	_, err := vs.store.WriteVolumeNeedle(1, n, true, false)
	require.NoError(t, err)
	v := vs.store.GetVolume(1)
	size, _, err := v.LookupNeedle(2)
	require.NoError(t, err)
	vs.concurrentDownloadLimit = int64(size)
	atomic.StoreInt64(&vs.inFlightDownloadDataSize, 1)

	counting := &readCountingBackend{BackendStorageFile: v.DataBackend}
	v.DataBackend = counting
	defer func() { v.DataBackend = counting.BackendStorageFile }()
	for path, code := range map[string]int{
		"/1,02deadbeef": http.StatusNotFound,
		"/1,0200001234": http.StatusTooManyRequests,
	} {
		counting.read.Store(0)
		w := httptest.NewRecorder()
		vs.handleGetRequest(w, httptest.NewRequest(http.MethodGet, path, nil))
		require.Equal(t, code, w.Code, path)
		require.Equal(t, int64(types.NeedleHeaderSize), counting.read.Load(), path)
	}
}

// With read JWTs required, a request without one is answered 401 before it
// is admitted: a full download budget must not answer it 429 and so tell it
// that the needle exists.
func TestDownloadWithoutReadJwtIsRefusedBeforeAdmission(t *testing.T) {
	vs, needleSize := downloadReserveServer(t, 0, 0)
	vs.concurrentDownloadLimit = needleSize
	const readKey = "read-signing-key"
	vs.guard = security.NewGuard(nil, "", 0, readKey, 60, "", "")
	atomic.StoreInt64(&vs.inFlightDownloadDataSize, needleSize)

	for _, path := range []string{"/1,0100001234", "/1,0200001234"} {
		w := httptest.NewRecorder()
		vs.handleGetRequest(w, httptest.NewRequest(http.MethodGet, path, nil))
		require.Equal(t, http.StatusUnauthorized, w.Code, path)
	}

	// With a valid read JWT the read is admitted as before, and refused for
	// the full budget.
	r := httptest.NewRequest(http.MethodGet, "/1,0100001234", nil)
	r.Header.Set("Authorization", "Bearer "+string(security.GenJwtForVolumeServer(security.SigningKey(readKey), 60, "1,0100001234")))
	w := httptest.NewRecorder()
	vs.handleGetRequest(w, r)
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	require.Equal(t, needleSize, atomic.LoadInt64(&vs.inFlightDownloadDataSize))
}
