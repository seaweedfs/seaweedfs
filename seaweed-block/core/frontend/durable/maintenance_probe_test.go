package durable

import (
	"context"
	"errors"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// maintenanceProbeStore is read by the maintenance loop's goroutine and
// changed by the test's: mu guards every field, and ReadHead returns a copy.
type maintenanceProbeStore struct {
	storage.ChunkRemote
	mu    sync.Mutex
	head  layout.Head
	found bool
	err   error
	reads int
}

// update changes the store under its lock.
func (s *maintenanceProbeStore) update(f func(s *maintenanceProbeStore)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f(s)
}

func (s *maintenanceProbeStore) readCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads
}

func TestMaintenanceSnapshotProbeKeepsBusyRetryAndDirtyStartGate(t *testing.T) {
	for _, dirty := range []bool{false, true} {
		t.Run(map[bool]string{false: "busy", true: "dirty-start"}[dirty], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				st := &maintenanceProbeStore{found: true, head: layout.Head{Snapshots: map[string]layout.Snapshot{"a": {}}}}
				layer := &firstAttemptLayer{}
				var passes atomic.Int32
				p := &DurableProvider{cfg: ProviderConfig{
					ChunkMaintenanceInterval: time.Hour,
					ChunkLayoutHeadFor:       func(string) (layout.StartStore, error) { return nil, nil },
					ChunkMaintenance: func(context.Context, string) error {
						if passes.Add(1) == 1 {
							return layout.ErrBusy
						}
						return nil
					},
				}}
				var start *maintenanceStart
				if dirty {
					start = &maintenanceStart{deadline: time.Now().Add(time.Hour)}
				}
				p.volumes = map[string]*volHandle{"v1": {layoutRemote: st}}
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan struct{})
				go func() {
					defer close(done)
					p.chunkMaintenanceLoop(ctx, "v1", layer, func() bool { return true }, nil, start, false, time.Time{})
				}()
				defer func() { cancel(); <-done }()
				synctest.Wait()
				st.update(func(s *maintenanceProbeStore) { delete(s.head.Snapshots, "a") })
				time.Sleep(30 * time.Second)
				synctest.Wait()
				if dirty {
					if passes.Load() != 0 {
						t.Fatal("snapshot probe bypassed first store attempt")
					}
					layer.calls.Add(1)
					time.Sleep(chunkSchedulePoll)
					synctest.Wait()
				}
				if n := passes.Load(); n != 1 {
					t.Fatalf("first pass=%d", n)
				}
				time.Sleep(30 * time.Second)
				synctest.Wait()
				if n := passes.Load(); n != 2 {
					t.Fatalf("busy retry=%d; waited for ordinary interval", n)
				}
			})
		})
	}
}

func (s *maintenanceProbeStore) ReadHead(context.Context) (layout.Head, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	h := s.head
	h.Snapshots = maps.Clone(s.head.Snapshots)
	return h, s.found, s.err
}

func (s *maintenanceProbeStore) ProbeSnapshots(ctx context.Context) (map[string]struct{}, error) {
	h, found, err := s.ReadHead(ctx)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, layout.ErrHeadAbsent
	}
	names := make(map[string]struct{}, len(h.Snapshots))
	for n := range h.Snapshots {
		names[n] = struct{}{}
	}
	return names, nil
}

func TestMaintenanceNoticesSnapshotDeleteWithoutNotification(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &maintenanceProbeStore{found: true, head: layout.Head{Snapshots: map[string]layout.Snapshot{"a": {}, "b": {}}}}
		var passes atomic.Int32
		p := &DurableProvider{cfg: ProviderConfig{
			ChunkMaintenanceInterval: time.Hour,
			ChunkLayoutHeadFor:       func(string) (layout.StartStore, error) { return nil, nil },
			ChunkMaintenance:         func(context.Context, string) error { passes.Add(1); return nil },
		}}
		p.volumes = map[string]*volHandle{"v1": {layoutRemote: st}}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			p.chunkMaintenanceLoop(ctx, "v1", &progressLoopLayer{}, func() bool { return true }, nil, nil, false, time.Time{})
		}()
		defer func() { cancel(); <-done }()
		synctest.Wait()
		if st.readCount() != 1 || passes.Load() != 0 {
			t.Fatalf("baseline: reads=%d passes=%d", st.readCount(), passes.Load())
		}
		st.update(func(s *maintenanceProbeStore) {
			delete(s.head.Snapshots, "a")
			s.err = errors.New("filer unavailable")
		})
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if passes.Load() != 0 {
			t.Fatal("failed read inferred a deletion")
		}
		st.update(func(s *maintenanceProbeStore) { s.err, s.found = nil, false })
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if passes.Load() != 0 {
			t.Fatal("absent HEAD inferred a deletion")
		}
		st.update(func(s *maintenanceProbeStore) { s.found = true })
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if passes.Load() != 1 || st.readCount() != 4 {
			t.Fatalf("delete: reads=%d passes=%d", st.readCount(), passes.Load())
		}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if passes.Load() != 1 || st.readCount() != 5 {
			t.Fatalf("unchanged: reads=%d passes=%d", st.readCount(), passes.Load())
		}
		st.update(func(s *maintenanceProbeStore) { s.head.Snapshots["c"] = layout.Snapshot{} })
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if passes.Load() != 1 {
			t.Fatal("growing snapshot set triggered cleaning")
		}
		st.update(func(s *maintenanceProbeStore) {
			delete(s.head.Snapshots, "c")
			s.head.Snapshots["d"] = layout.Snapshot{} // equal count still contains a deletion
		})
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if passes.Load() != 2 {
			t.Fatal("new snapshot's deletion was not noticed")
		}
	})
}
