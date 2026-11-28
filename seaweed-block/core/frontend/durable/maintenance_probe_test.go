package durable

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type maintenanceProbeStore struct {
	storage.ChunkRemote
	head  layout.Head
	found bool
	err   error
	reads int
}

func TestMaintenanceSnapshotProbeKeepsBusyRetryAndDirtyStartGate(t *testing.T) {
	for _, dirty := range []bool{false, true} {
		t.Run(map[bool]string{false: "busy", true: "dirty-start"}[dirty], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				st := &maintenanceProbeStore{found: true, head: layout.Head{Snapshots: map[string]layout.Snapshot{"a": {}}}}
				layer := &firstAttemptLayer{}
				passes := 0
				p := &DurableProvider{cfg: ProviderConfig{
					ChunkMaintenanceInterval: time.Hour,
					ChunkLayoutHeadFor:       func(string) (layout.StartStore, error) { return nil, nil },
					ChunkMaintenance: func(context.Context, string) error {
						passes++
						if passes == 1 {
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
					p.chunkMaintenanceLoop(ctx, "v1", layer, func() bool { return true }, nil, start)
				}()
				defer func() { cancel(); <-done }()
				synctest.Wait()
				delete(st.head.Snapshots, "a")
				time.Sleep(30 * time.Second)
				synctest.Wait()
				if dirty {
					if passes != 0 {
						t.Fatal("snapshot probe bypassed first store attempt")
					}
					layer.calls.Add(1)
					time.Sleep(chunkSchedulePoll)
					synctest.Wait()
				}
				if passes != 1 {
					t.Fatalf("first pass=%d", passes)
				}
				time.Sleep(30 * time.Second)
				synctest.Wait()
				if passes != 2 {
					t.Fatalf("busy retry=%d; waited for ordinary interval", passes)
				}
			})
		})
	}
}

func (s *maintenanceProbeStore) ReadHead(context.Context) (layout.Head, bool, error) {
	s.reads++
	return s.head, s.found, s.err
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
		passes := 0
		p := &DurableProvider{cfg: ProviderConfig{
			ChunkMaintenanceInterval: time.Hour,
			ChunkLayoutHeadFor:       func(string) (layout.StartStore, error) { return nil, nil },
			ChunkMaintenance:         func(context.Context, string) error { passes++; return nil },
		}}
		p.volumes = map[string]*volHandle{"v1": {layoutRemote: st}}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			p.chunkMaintenanceLoop(ctx, "v1", &progressLoopLayer{}, func() bool { return true }, nil, nil)
		}()
		defer func() { cancel(); <-done }()
		synctest.Wait()
		if st.reads != 1 || passes != 0 {
			t.Fatalf("baseline: reads=%d passes=%d", st.reads, passes)
		}
		delete(st.head.Snapshots, "a")
		st.err = errors.New("filer unavailable")
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if passes != 0 {
			t.Fatal("failed read inferred a deletion")
		}
		st.err = nil
		st.found = false
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if passes != 0 {
			t.Fatal("absent HEAD inferred a deletion")
		}
		st.found = true
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if passes != 1 || st.reads != 4 {
			t.Fatalf("delete: reads=%d passes=%d", st.reads, passes)
		}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if passes != 1 || st.reads != 5 {
			t.Fatalf("unchanged: reads=%d passes=%d", st.reads, passes)
		}
		st.head.Snapshots["c"] = layout.Snapshot{}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if passes != 1 {
			t.Fatal("growing snapshot set triggered cleaning")
		}
		delete(st.head.Snapshots, "c")
		st.head.Snapshots["d"] = layout.Snapshot{} // equal count still contains a deletion
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if passes != 2 {
			t.Fatal("new snapshot's deletion was not noticed")
		}
	})
}
