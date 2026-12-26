package durable

import (
	"context"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// Exercises the running provider loop and its public pass result, not a timer alone.
func TestMaintenanceProgressingPastOneMinuteCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		layer := maintenanceStubLayer{}
		slot := &maintenanceSlot{}
		p := &DurableProvider{volumes: map[string]*volHandle{"v1": {chunk: layer, maintenance: slot}}, cfg: ProviderConfig{
			ChunkMaintenanceInterval: time.Hour, ChunkMaintenanceTimeout: time.Minute,
			ChunkMaintenance: func(ctx context.Context, _ string) error {
				for i := 0; i < 6; i++ {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(15 * time.Second):
					}
					layout.ReportMaintenanceStep(ctx, 1, uint64(i+1))
				}
				return nil
			},
		}}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		kick := make(chan struct{}, 1)
		go func() {
			defer close(done)
			p.chunkMaintenanceLoop(ctx, "v1", layer, func() bool { return true }, kick, nil, false, time.Time{})
		}()
		defer func() { cancel(); <-done }()
		kick <- struct{}{}
		time.Sleep(95 * time.Second)
		synctest.Wait()
		got := slot.status()
		if got.PassesOK < 1 || got.InProgress || got.LastPass.Processed != 6 {
			t.Fatalf("progressing 90s pass must complete beyond the 1min window: %+v", got)
		}
	})
}

func TestMaintenanceRepeatedPositionDoesNotHideAStall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := maintenancePass(context.Background(), maintenanceStubLayer{}, func() bool { return true }, time.Minute, func(ctx context.Context) error {
			layout.ReportMaintenanceStep(ctx, 1, 1)
			guard := time.After(2 * time.Minute)
			for {
				select {
				case <-guard:
					return errors.New("duplicate-progress test guard")
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(10 * time.Second):
					layout.ReportMaintenanceStep(ctx, 1, 1)
				}
			}
		})
		if !errors.Is(err, ErrMaintenanceNoProgress) || time.Since(start) != time.Minute {
			t.Fatalf("repeated object renewed stall: elapsed=%v err=%v", time.Since(start), err)
		}
	})
}

func TestMaintenanceSilentPassReturnsTypedNoProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := maintenancePass(context.Background(), maintenanceStubLayer{}, func() bool { return true }, time.Minute, func(ctx context.Context) error {
			<-ctx.Done()
			layout.ReportMaintenanceStep(ctx, 1, 1)
			// Even a late completion and a callback that loses its cancellation error cannot report success.
			return nil
		})
		if !errors.Is(err, ErrMaintenanceNoProgress) || time.Since(start) != time.Minute {
			t.Fatalf("silent pass: elapsed=%v err=%v", time.Since(start), err)
		}
	})
}

func TestMaintenanceReplayedPhaseCannotRenewWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := maintenancePass(context.Background(), maintenanceStubLayer{}, func() bool { return true }, time.Minute, func(ctx context.Context) error {
			old := layout.WithMaintenancePhase(ctx, layout.MaintenanceRetention)
			layout.ReportMaintenanceStep(old, 1, 100)
			time.Sleep(30 * time.Second)
			next := layout.WithMaintenancePhase(ctx, layout.MaintenanceSweep)
			layout.ReportMaintenanceStep(next, 1, 1)
			guard := time.After(2 * time.Minute)
			for {
				select {
				case <-guard:
					return errors.New("replay-progress test guard")
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(10 * time.Second):
					layout.ReportMaintenanceStep(old, 1, 999)
				}
			}
		})
		if !errors.Is(err, ErrMaintenanceNoProgress) || time.Since(start) != 90*time.Second {
			t.Fatalf("replayed phase renewed: %v %v", time.Since(start), err)
		}
	})
}

func TestMaintenanceFiniteStagesCanCompleteAcrossWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := maintenancePass(context.Background(), maintenanceStubLayer{}, func() bool { return true }, time.Minute, func(ctx context.Context) error {
			for stage := uint64(1); stage <= 3; stage++ {
				time.Sleep(30 * time.Second)
				layout.ReportMaintenanceStep(ctx, stage, 1)
			}
			return nil
		})
		if err != nil || time.Since(start) != 90*time.Second {
			t.Fatalf("finite phase advance: %v %v", time.Since(start), err)
		}
	})
}

func TestMaintenanceProgressStateDoesNotAllocatePerObject(t *testing.T) {
	allocations := func(objects uint64) float64 {
		return testing.AllocsPerRun(1, func() {
			err := maintenancePass(context.Background(), maintenanceStubLayer{}, func() bool { return true }, time.Minute, func(ctx context.Context) error {
				for i := uint64(1); i <= objects; i++ {
					layout.ReportMaintenanceStep(ctx, 1, i)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
	small, cap := allocations(32), allocations(2_900_000)
	t.Logf("watchdog allocations: 32 positions %.0f; 2900000 positions %.0f", small, cap)
	if cap > small+32 {
		t.Fatalf("progress allocates with object count: small %.0f cap %.0f", small, cap)
	}
}

type maintenanceFenceAfterAdmission struct {
	maintenanceStubLayer
	fenced atomic.Bool
}

func (l *maintenanceFenceAfterAdmission) Fenced() bool { return l.fenced.Load() }
func TestMaintenanceFenceWithNilSettlementDoesNotCountSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		layer := &maintenanceFenceAfterAdmission{}
		slot := &maintenanceSlot{}
		p := &DurableProvider{volumes: map[string]*volHandle{"v1": {chunk: layer, maintenance: slot}}, cfg: ProviderConfig{
			ChunkMaintenanceInterval: time.Hour, ChunkMaintenanceTimeout: time.Minute,
			ChunkMaintenance: func(ctx context.Context, _ string) error { layer.fenced.Store(true); <-ctx.Done(); return nil },
		}}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		kick := make(chan struct{}, 1)
		go func() {
			defer close(done)
			p.chunkMaintenanceLoop(ctx, "v1", layer, func() bool { return true }, kick, nil, false, time.Time{})
		}()
		defer func() { cancel(); <-done }()
		kick <- struct{}{}
		time.Sleep(time.Second)
		synctest.Wait()
		got := slot.status()
		if got.PassesOK != 0 || got.InProgress || got.LastPass == nil || got.LastPass.Error != context.Canceled.Error() {
			t.Fatalf("fenced nil settlement reported success: %+v", got)
		}
	})
}

// Sample live bytes while the observer/context and watchdog are still alive.
// Allocation counts alone would miss one large preallocated retention array.
func TestMaintenanceProgressRetainedBytesStayBounded(t *testing.T) {
	measure := func(objects uint64) int64 {
		runtime.GC()
		var before, live runtime.MemStats
		runtime.ReadMemStats(&before)
		err := maintenancePass(context.Background(), maintenanceStubLayer{}, func() bool { return true }, time.Minute, func(ctx context.Context) error {
			for i := uint64(1); i <= objects; i++ {
				layout.ReportMaintenanceStep(ctx, 1, i)
			}
			runtime.GC()
			runtime.ReadMemStats(&live)
			runtime.KeepAlive(ctx) // retain the observer, including any bad hidden history
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return int64(live.HeapAlloc) - int64(before.HeapAlloc)
	}
	small, cap := measure(32), measure(2_900_000)
	const noiseAndRuntimeBudget = int64(1 << 20)
	t.Logf("live watchdog HeapAlloc delta: 32 positions %d B; 2900000 positions %d B", small, cap)
	if small > noiseAndRuntimeBudget || cap > noiseAndRuntimeBudget || cap-small > noiseAndRuntimeBudget {
		t.Fatalf("progress retains volume-sized history: small=%d B cap=%d B budget=%d B", small, cap, noiseAndRuntimeBudget)
	}
}
