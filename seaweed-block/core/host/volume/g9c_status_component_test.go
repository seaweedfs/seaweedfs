package volume

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/replication/component"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

func TestG9C_StatusProjection_DualLaneRecoveredReplicaReadyAfterPostCloseAck(t *testing.T) {
	component.RunSubstrate(t, "memorywal", component.MemoryWAL, func(t *testing.T, c *component.Cluster) {
		// The rebuild's base read of LBA 5 is held until the status shows
		// recovering: the session seals only after its base lane completes,
		// so the intermediate state stays until the release instead of
		// racing a 24-entry rebuild to its end.
		hold := &g9cBaseHold{lba: 5, captured: make(chan struct{}), release: make(chan struct{})}
		releaseHold := sync.OnceFunc(func() { close(hold.release) })
		// A defer, not t.Cleanup: it runs before the executor shutdown that
		// Start registers, so a t.Fatal while the read is held cannot
		// deadlock that shutdown.
		defer releaseHold()

		c.WithReplicas(1).
			WithEngineDrivenRecovery().
			WithDualLaneRecovery().
			WithPrimaryStorageWrap(func(inner storage.LogicalStorage) storage.LogicalStorage {
				hold.LogicalStorage = inner
				return hold
			}).
			Start()

		const seedN = 24
		c.PrimaryWriteN(seedN)
		c.PrimarySync()
		// Recycle LSN 1: the empty replica's next LSN is no longer in the
		// WAL (R + 1 < S), so its recovery is a rebuild, not a catch-up.
		c.Primary().Store.AdvanceWALTail(2)
		// Armed before the assignment: its own probe may start the rebuild.
		hold.armed.Store(true)

		a := c.Adapter(0)
		h := &Host{cfg: Config{VolumeID: "v1", ReplicaID: "replica-0"}}
		h.view = NewAdapterProjectionView(a, "v1", "replica-0", h)
		// The current frontend authority line names another replica at the
		// same lineage. This process can become a supporting replica_ready,
		// but must never report frontend-primary-ready or frontend Healthy.
		h.recordOtherLine(&control.AssignmentFact{
			VolumeId:        "v1",
			ReplicaId:       "primary-r1",
			Epoch:           1,
			EndpointVersion: 1,
		})
		s := NewStatusServer(h.view)
		addr, err := s.Start("127.0.0.1:0")
		if err != nil {
			t.Fatalf("status start: %v", err)
		}
		defer func() { _ = s.Close(context.Background()) }()

		c.DriveAssignment(0, adapter.AssignmentInfo{
			VolumeID:        "v1",
			ReplicaID:       "replica-0",
			Epoch:           1,
			EndpointVersion: 1,
			DataAddr:        c.Replica(0).Addr,
			CtrlAddr:        c.Replica(0).Addr,
		})
		c.DriveProbeResult(0, adapter.ProbeResult{
			ReplicaID:         "replica-0",
			Success:           true,
			EndpointVersion:   1,
			TransportEpoch:    1,
			ReplicaFlushedLSN: 0,
			PrimaryTailLSN:    2,
			PrimaryHeadLSN:    seedN,
		})

		select {
		case <-hold.captured:
		case <-time.After(5 * time.Second):
			t.Fatalf("the rebuild's base lane never read lba %d; cmd=%v", hold.lba, a.CommandLog())
		}
		recovering := waitG9CStatus(t, addr, 5*time.Second, func(p StatusProjection) bool {
			return p.ReplicationRole == ReplicationRoleRecovering && !p.FrontendPrimaryReady
		})
		if recovering.Healthy {
			t.Fatalf("recovering supporting replica must not be Healthy yet: %+v", recovering)
		}
		releaseHold() // the session may complete now

		ready := waitG9CStatus(t, addr, 5*time.Second, func(p StatusProjection) bool {
			return p.ReplicationRole == ReplicationRoleReady && !p.FrontendPrimaryReady
		})
		if ready.Healthy {
			t.Fatalf("replica_ready must remain frontend-unhealthy for support-only consumers: %+v", ready)
		}
	})
}

func waitG9CStatus(t *testing.T, addr string, timeout time.Duration, ok func(StatusProjection) bool) StatusProjection {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last StatusProjection
	for time.Now().Before(deadline) {
		last = fetchG9CStatus(t, addr)
		if ok(last) {
			return last
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("status condition not met within %v; last=%+v", timeout, last)
	return StatusProjection{}
}

func fetchG9CStatus(t *testing.T, addr string) StatusProjection {
	t.Helper()
	resp, err := http.Get("http://" + addr + "/status?volume=v1")
	if err != nil {
		t.Fatalf("status get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status code=%d want 200", resp.StatusCode)
	}
	var body StatusProjection
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("status decode: %v", err)
	}
	return body
}

// g9cBaseHold wraps the primary store and, once armed, holds the first Read
// of one LBA (the rebuild's base lane) until release. Other reads pass
// through.
type g9cBaseHold struct {
	storage.LogicalStorage
	lba      uint32
	armed    atomic.Bool
	once     sync.Once
	captured chan struct{}
	release  chan struct{}
}

func (s *g9cBaseHold) Read(lba uint32) ([]byte, error) {
	data, err := s.LogicalStorage.Read(lba)
	if lba == s.lba && s.armed.Load() {
		s.once.Do(func() {
			close(s.captured)
			<-s.release
		})
	}
	return data, err
}
