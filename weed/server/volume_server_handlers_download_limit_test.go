package weed_server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// newDownloadLimitedServer has file 1,0123456789abcdef in a volume of
// replication 001, and is over its download limit.
func newDownloadLimitedServer(t *testing.T) *VolumeServer {
	t.Helper()
	dir := t.TempDir()
	store := storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{dir}, []int32{10}, []util.MinFreeSpace{{}}, "",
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
	require.NoError(t, store.AddVolume(1, "", storage.NeedleMapInMemory, "001", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
	n := &needle.Needle{Id: 0x01234567, Cookie: 0x89abcdef, Data: []byte("data")}
	n.Checksum = needle.NewCRC(n.Data)
	_, err := store.WriteVolumeNeedle(1, n, true, false)
	require.NoError(t, err)

	return &VolumeServer{
		store:                         store,
		ReadMode:                      "local",
		concurrentDownloadLimit:       1,
		inFlightDownloadDataSize:      2,
		inflightDownloadDataTimeout:   50 * time.Millisecond,
		inFlightDownloadDataLimitCond: sync.NewCond(new(sync.Mutex)),
	}
}

func TestCheckDownloadLimitLocalReadModeWaitsInsteadOfProxying(t *testing.T) {
	vs := newDownloadLimitedServer(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r := httptest.NewRequest(http.MethodGet, "/1,0123456789abcdef", nil).WithContext(ctx)
	w := httptest.NewRecorder()

	require.False(t, vs.checkDownloadLimit(w, r))
	require.Equal(t, http.StatusTooManyRequests, w.Code)
}

// A read over the limit goes to a replica. When there is none, or it does not
// answer, the read waits here like one of a volume without replicas: this server
// has the file.
func TestCheckDownloadLimitWaitsWhenNoReplicaAnswers(t *testing.T) {
	down := newProxyTestHTTPServer(t, http.NotFoundHandler())
	down.Close()
	for name, replicas := range map[string][]*master_pb.Location{
		"no replica left":   {{Url: "localhost:8080"}},
		"a replica is down": {{Url: "localhost:8080"}, {Url: strings.TrimPrefix(down.URL, "http://")}},
	} {
		t.Run(name, func(t *testing.T) {
			vs := newDownloadLimitedServer(t)
			vs.ReadMode = "proxy"
			vs.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
			vs.setCurrentMaster(newProxyTestMaster(t, replicas, nil))
			operation.InvalidateVolumeIdLocationCache("1")
			t.Cleanup(func() { operation.InvalidateVolumeIdLocationCache("1") })

			w := httptest.NewRecorder()
			require.False(t, vs.checkDownloadLimit(w, httptest.NewRequest(http.MethodGet, "/1,0123456789abcdef", nil)))
			require.Equal(t, http.StatusTooManyRequests, w.Code)
		})
	}
}

func TestWaitForDownloadSlotSeesReleaseBeforeWaiting(t *testing.T) {
	vs := &VolumeServer{
		concurrentDownloadLimit:       1,
		inFlightDownloadDataSize:      2,
		inflightDownloadDataTimeout:   5 * time.Second,
		inFlightDownloadDataLimitCond: sync.NewCond(new(sync.Mutex)),
	}
	r := httptest.NewRequest(http.MethodGet, "/1,0123456789abcdef", nil)
	w := httptest.NewRecorder()

	vs.inFlightDownloadDataLimitCond.L.Lock()
	got := make(chan bool, 1)
	go func() { got <- vs.waitForDownloadSlot(w, r) }()
	time.Sleep(100 * time.Millisecond)
	atomic.AddInt64(&vs.inFlightDownloadDataSize, -2)
	vs.inFlightDownloadDataLimitCond.Broadcast()
	vs.inFlightDownloadDataLimitCond.L.Unlock()

	select {
	case ok := <-got:
		require.True(t, ok)
	case <-time.After(2 * time.Second):
		t.Fatal("waiter missed the released download slot")
	}
}
