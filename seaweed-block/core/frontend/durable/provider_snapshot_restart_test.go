package durable_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/hostlimit"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// Each boot uses the real provider and the same persisted HEAD/local root.
// Virtual time follows the final hour of a persisted daily snapshot's age.
func TestScheduledSnapshotRestartsStillTakeTheDueSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const period = 24 * time.Hour
		f := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
		root := t.TempDir()
		var calls int
		boot := func(on bool) *durable.DurableProvider {
			var p *durable.DurableProvider
			cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: root,
				BlockSize: 4096, NumBlocks: pcBlocks, ChunkBlocks: pcChunkBlocks}
			if on {
				cfg.ChunkSnapshotPeriod = period
				cfg.ChunkScheduledSnapshot = func(ctx context.Context, id string, at time.Time, _ func(context.Context) (storage.ChunkHead, error)) error {
					_, err := p.SnapshotVolume(ctx, id, fmt.Sprintf("sched-%d", at.UnixNano()), layout.SnapshotMeta{Class: layout.ClassScheduled, CreatedNs: at.UnixNano()})
					if err == nil {
						calls++
					}
					return err
				}
			}
			f.Configure(&cfg)
			var err error
			p, err = durable.NewDurableProvider(cfg, v1View())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Close() })
			openRecovered(t, p)
			return p
		}
		p := boot(false)
		seed := time.Now().Add(-23 * time.Hour)
		if _, err := p.SnapshotVolume(context.Background(), "v1", "previous", layout.SnapshotMeta{Class: layout.ClassScheduled, CreatedNs: seed.UnixNano()}); err != nil {
			t.Fatal(err)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		step := hostlimit.Phase("v1:snapshot", period) / 2
		if step <= 0 {
			t.Fatal("test needs a positive volume offset")
		}
		if step > period/6 {
			step = period / 6
		}
		for time.Now().Before(seed.Add(period + step)) {
			p = boot(true)
			time.Sleep(step)
			synctest.Wait()
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if calls != 1 {
			t.Fatalf("%d scheduled snapshots after a period of restarts every %s (less than the offset); want 1", calls, step)
		}
	})
}

// A failed immediate attempt must not erase durable overdue history, and a
// recent manual snapshot cannot stand in for the scheduled one.
func TestScheduledSnapshotRestartPreservesOverdueFromHEAD(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const period = 24 * time.Hour
		f := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
		root := t.TempDir()
		p := restartSnapshotProvider(t, f, root, 0, nil)
		newest := time.Now().Add(-26 * time.Hour)
		for _, item := range []struct {
			name  string
			at    time.Time
			class string
		}{
			{"older", newest.Add(-period), layout.ClassScheduled},
			{"newest", newest, layout.ClassScheduled},
			{"manual", time.Now(), layout.ClassSemantic},
		} {
			if _, err := p.SnapshotVolume(context.Background(), "v1", item.name, layout.SnapshotMeta{Class: item.class, CreatedNs: item.at.UnixNano()}); err != nil {
				t.Fatal(err)
			}
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			p = restartSnapshotProvider(t, f, root, period, errors.New("filer unavailable"))
			synctest.Wait()
			st := scheduledStatus(t, p)
			if st == nil || !st.Overdue || st.LastOkNs != newest.UnixNano() || st.LastFailure == nil {
				t.Fatalf("boot %d status %+v; want persisted scheduled time %d, overdue and a failed immediate attempt", i, st, newest.UnixNano())
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			time.Sleep(30 * time.Second)
		}
	})
}

func TestScheduledSnapshotWithoutHistoryIsImmediatelyDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
		p := restartSnapshotProvider(t, f, t.TempDir(), 24*time.Hour, nil)
		synctest.Wait()
		if st := scheduledStatus(t, p); st == nil || st.LastOkNs == 0 {
			t.Fatalf("status %+v; want a first snapshot without waiting for a restartable offset", st)
		}
		h := layoutHead(t, f)
		if len(h.Snapshots) != 1 {
			t.Fatalf("HEAD holds %d snapshots; want the first scheduled snapshot", len(h.Snapshots))
		}
		for _, sn := range h.Snapshots {
			if sn.Meta.Class != layout.ClassScheduled {
				t.Fatal("first snapshot has wrong class")
			}
		}
	})
}

func restartSnapshotProvider(t *testing.T, f *testutil.LayoutFixture, root string, period time.Duration, fail error) *durable.DurableProvider {
	t.Helper()
	var p *durable.DurableProvider
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: root, BlockSize: 4096, NumBlocks: pcBlocks, ChunkBlocks: pcChunkBlocks, ChunkSnapshotPeriod: period}
	cfg.ChunkScheduledSnapshot = func(ctx context.Context, id string, at time.Time, _ func(context.Context) (storage.ChunkHead, error)) error {
		if fail != nil {
			return fail
		}
		_, err := p.SnapshotVolume(ctx, id, fmt.Sprintf("sched-%d", at.UnixNano()), layout.SnapshotMeta{Class: layout.ClassScheduled, CreatedNs: at.UnixNano()})
		return err
	}
	f.Configure(&cfg)
	var err error
	p, err = durable.NewDurableProvider(cfg, v1View())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	openRecovered(t, p)
	return p
}

func TestScheduledSnapshotProvidersSpreadAfterImmediateFirstAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const period = 24 * time.Hour
		start := time.Now()
		seen := map[int64]bool{}
		for _, vol := range []string{"v1", "v2", "v3"} {
			f := testutil.NewLayoutFixture(t, vol, pcBlocks, pcChunkBlocks)
			var p *durable.DurableProvider
			cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: pcBlocks, ChunkBlocks: pcChunkBlocks, ChunkSnapshotPeriod: period}
			cfg.ChunkScheduledSnapshot = func(ctx context.Context, id string, at time.Time, _ func(context.Context) (storage.ChunkHead, error)) error {
				_, err := p.SnapshotVolume(ctx, id, "first", layout.SnapshotMeta{Class: layout.ClassScheduled, CreatedNs: at.UnixNano()})
				return err
			}
			f.Configure(&cfg)
			var err error
			p, err = durable.NewDurableProvider(cfg, newStubView(healthyProj(frontend.Identity{VolumeID: vol, ReplicaID: "r1", Epoch: 3, EndpointVersion: 1})))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Close() })
			if _, err = p.EnsureStorage(vol); err != nil {
				t.Fatal(err)
			}
			if _, err = p.RecoverVolume(context.Background(), vol); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			found := false
			for _, st := range p.DurableStatuses() {
				if st.VolumeID != vol || st.Chunk == nil || st.Chunk.ScheduledSnapshot == nil {
					continue
				}
				found = true
				got := st.Chunk.ScheduledSnapshot
				// The bubble starts at a whole-day boundary. Compare the public
				// status with the documented per-volume phase, not another schedule.
				want := start.Add(hostlimit.Phase(vol+":snapshot", period)).UnixNano()
				if got.LastOkNs != start.UnixNano() || got.NextDueNs != want || seen[got.NextDueNs] {
					t.Fatalf("%s status %+v; want immediate first success then distinct next due %d", vol, got, want)
				}
				seen[got.NextDueNs] = true
			}
			if !found {
				t.Fatalf("%s has no scheduled status", vol)
			}
		}
	})
}
