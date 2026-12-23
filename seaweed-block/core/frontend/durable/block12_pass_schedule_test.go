package durable

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/hostlimit"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// firstPassAt runs the maintenance loop of one volume on the test's clock
// and returns when its first pass ran, counted from the loop's start (0 and
// false: none within the time watched).
func firstPassAt(t *testing.T, id string, cfg ProviderConfig, named bool, watch time.Duration) (time.Duration, bool) {
	t.Helper()
	var at time.Duration
	var ran bool
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		start := time.Now()
		var first atomic.Int64
		first.Store(-1)
		cfg.ChunkMaintenance = func(context.Context, string) error {
			first.CompareAndSwap(-1, int64(time.Since(start)))
			return nil
		}
		p := &DurableProvider{cfg: cfg}
		go func() {
			defer close(done)
			p.chunkMaintenanceLoop(ctx, id, maintenanceStubLayer{}, func() bool { return true }, nil, nil, named, time.Time{})
		}()
		// On the test's clock: watched for the whole window, a second at a time.
		wctx, stop := context.WithTimeout(ctx, watch+time.Second)
		_ = waits.Poll(wctx, "the first pass", time.Second, func(context.Context) (bool, error) { return first.Load() >= 0, nil })
		stop()
		cancel()
		<-done
		if v := first.Load(); v >= 0 {
			at, ran = time.Duration(v), true
		}
	})
	return at, ran
}

// THE FIRST DUE OF A NAMED VOLUME: the opening's end plus the
// volume's stable phase over min(interval, the spread). It is the whole
// promise of the schedule: DUE within the spread of the loop's arm, for every
// start. A volume whose sessions are shorter than its phase over the whole
// interval (an hour by default) would otherwise never have a pass.
//
// An interval shorter than the spread keeps its own length as the range. A
// volume that is not named keeps today's first due: its phase over the whole
// interval where starts are staggered, the interval where they are not.
func TestBlock12ANamedVolumesFirstPassIsDueWithinTheSpread(t *testing.T) {
	const hour = time.Hour
	ids := []string{"v1", "sandbox-0007", "a", "pvc-3f2c9d1e", "agent/worktree/41"}
	for _, id := range ids {
		whole := hostlimit.Phase(id+":maintenance", hour)
		want := hostlimit.Phase(id+":maintenance", namedFirstPassSpread)
		if want >= namedFirstPassSpread {
			t.Fatalf("setup: the phase of %q over the spread is %s", id, want)
		}
		for _, stagger := range []bool{true, false} {
			cfg := ProviderConfig{ChunkMaintenanceInterval: hour, ChunkStagger: stagger}
			at, ran := firstPassAt(t, id, cfg, true, namedFirstPassSpread)
			if !ran || at != want {
				t.Fatalf("named %q (stagger %t, interval 1h; its phase over the hour is %s): the first pass ran=%t at %s; want it at %s, inside the spread of %s",
					id, stagger, whole, ran, at, want, namedFirstPassSpread)
			}
		}
		// An interval shorter than the spread is the range.
		short := namedFirstPassSpread / 3
		if at, ran := firstPassAt(t, id, ProviderConfig{ChunkMaintenanceInterval: short, ChunkStagger: true}, true, short); !ran || at != hostlimit.Phase(id+":maintenance", short) {
			t.Fatalf("named %q with an interval of %s: the first pass ran=%t at %s; want %s", id, short, ran, at, hostlimit.Phase(id+":maintenance", short))
		}
		// A volume that is not named: as today.
		if at, ran := firstPassAt(t, id, ProviderConfig{ChunkMaintenanceInterval: hour, ChunkStagger: true}, false, hour); !ran || at != whole {
			t.Fatalf("not named %q, staggered: the first pass ran=%t at %s; want its phase over the whole interval, %s", id, ran, at, whole)
		}
		if at, ran := firstPassAt(t, id, ProviderConfig{ChunkMaintenanceInterval: hour}, false, hour); !ran || at != hour {
			t.Fatalf("not named %q, not staggered: the first pass ran=%t at %s; want the interval, %s", id, ran, at, hour)
		}
	}
	// The case the change is for is in the list: an id whose phase over the hour is far beyond the spread.
	far := 0
	for _, id := range ids {
		if hostlimit.Phase(id+":maintenance", hour) > 2*namedFirstPassSpread {
			far++
		}
	}
	if far == 0 {
		t.Fatal("setup: no id of the list has a phase over the hour beyond the spread; the row would show nothing")
	}
}

// dirtyStartLayer starts with unprotected data, as after a kill; its cuts
// never return until released.
type dirtyStartLayer struct {
	progressLoopLayer
	release chan struct{}
}

func (l *dirtyStartLayer) Stats() storage.ChunkLayerStats {
	return storage.ChunkLayerStats{DirtyChunks: 1, CutsFailed: uint64(l.calls.Load())}
}
func (l *dirtyStartLayer) Cut(ctx context.Context) (storage.ChunkCutResult, error) {
	select {
	case <-l.release:
	case <-ctx.Done():
	}
	l.calls.Add(1)
	return storage.ChunkCutResult{}, context.DeadlineExceeded
}

// NO KILLED-START WAIT FOR A NAMED VOLUME:
// a named volume that starts with
// unprotected data has its first pass due within the spread and waits for no
// cut attempt (here no attempt ever returns). Its objects carry their
// session's number, a cut opens a new session and adopts nothing of an ended
// one, so no pass can take what a later cut needs.
//
// A volume that is NOT named keeps the wait: its first cut may adopt objects
// its predecessor uploaded, by their content names, and a pass that ran first
// would delete them.
func TestBlock12ANamedVolumeHasNoKilledStartWait(t *testing.T) {
	for _, named := range []bool{true, false} {
		t.Run(fmt.Sprintf("named=%t", named), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan struct{})
				layer := &dirtyStartLayer{release: make(chan struct{})}
				var passes atomic.Int32
				p := &DurableProvider{cfg: ProviderConfig{ChunkCaptureInterval: time.Millisecond, ChunkMaintenanceInterval: time.Hour, ChunkStagger: true,
					ChunkMaintenance: func(context.Context, string) error { passes.Add(1); return nil }}}
				kick := make(chan struct{}, 1)
				if !named {
					// A pass is ASKED FOR NOW (a kick), so that only the wait can hold it: without the kick this
					// volume's first due, its phase over the hour, would hide whether the wait is there.
					kick <- struct{}{}
				}
				go p.chunkBackground(ctx, cancel, "killed", layer, done, func() bool { return true }, nil, nil, kick, named, time.Time{})
				defer func() { cancel(); <-done }()
				// On the test's clock: the whole spread is watched, a second at a time.
				wctx, stop := context.WithTimeout(ctx, namedFirstPassSpread)
				_ = waits.Poll(wctx, "a pass", time.Second, func(context.Context) (bool, error) { return passes.Load() > 0, nil })
				stop()
				synctest.Wait()
				n := passes.Load()
				if named && n != 1 {
					t.Fatalf("a named volume started with unprotected data, no cut attempt returned: %d passes within the spread of %s; want 1 (no wait for the first cut)", n, namedFirstPassSpread)
				}
				if !named && n != 0 {
					t.Fatalf("a volume that is not named, started with unprotected data, a pass asked for at once, no cut attempt returned: %d passes within %s; want none (it waits for its first cut attempt)", n, namedFirstPassSpread)
				}
			})
		})
	}
}

// THE FIRST DUE IS COUNTED FROM THE OPENING's END, NOT FROM WHEN THE LOOP's
// WORKER HAPPENS TO RUN. The
// loop is started through the provider's own start; its worker is held after
// that (a tests-only hook where the worker begins). A named volume whose
// phase over the spread is within a second of the spread's end, with the
// worker held ONE SECOND: its first pass is due at the opening's end plus its
// phase, the ORIGINAL deadline, inside the spread; counted from the worker it
// would be a second later, outside. And a worker held longer than the phase:
// the pass is overdue when the worker runs, and runs at once. No new state,
// and nothing here bounds when a pass is done.
func TestBlock12ANamedFirstDueIsCountedFromTheOpeningNotFromTheWorker(t *testing.T) {
	id := ""
	for i := 0; i < 100000 && id == ""; i++ {
		c := fmt.Sprintf("late-%d", i)
		if ph := hostlimit.Phase(c+":maintenance", namedFirstPassSpread); ph > namedFirstPassSpread-time.Second && ph < namedFirstPassSpread-100*time.Millisecond {
			id = c
		}
	}
	if id == "" {
		t.Fatal("setup: no name with a phase in the last second of the spread")
	}
	phase := hostlimit.Phase(id+":maintenance", namedFirstPassSpread)
	for _, c := range []struct {
		held time.Duration // how long the worker is held after the opening's end
		want time.Duration // the first pass, counted from the opening's end
	}{
		{time.Second, phase},
		{phase + 10*time.Second, phase + 10*time.Second}, // overdue when the worker runs: at once
	} {
		synctest.Test(t, func(t *testing.T) {
			identity := frontend.Identity{VolumeID: id, ReplicaID: "r1", Epoch: 3, EndpointVersion: 1}
			layer := &maintenanceStubLayer{}
			h := &volHandle{chunk: layer, born: true, chunkLineage: chunkLineage{id, "r1", 3, 1}}
			var first atomic.Int64
			first.Store(-1)
			var opened time.Time
			p := &DurableProvider{volumes: map[string]*volHandle{id: h}, view: precopyQueueView{identity},
				cfg: ProviderConfig{ChunkMaintenanceInterval: time.Hour, ChunkStagger: true, ChunkCaptureIntervalSet: true,
					ChunkMaintenance: func(context.Context, string) error {
						first.CompareAndSwap(-1, int64(time.Since(opened)))
						return nil
					}}}
			chunkBackgroundStartHook = func() {
				select {
				case <-time.After(c.held): // the worker is held, on the test's clock
				}
			}
			defer func() { chunkBackgroundStartHook = nil }()
			opened = time.Now()
			p.startChunkLoop(id, h, layer) // the opening's end: the loop's arm
			wctx, stop := context.WithTimeout(context.Background(), c.held+namedFirstPassSpread+time.Second)
			_ = waits.Poll(wctx, "the first pass", 100*time.Millisecond, func(context.Context) (bool, error) { return first.Load() >= 0, nil })
			stop()
			p.stopChunkLoop(h)
			got := time.Duration(first.Load())
			if got != c.want {
				t.Fatalf("named %q (phase over the spread %s), the worker held %s after the opening's end: the first pass came %s after the opening's end; want %s (the due is the opening's end plus the phase, whatever the worker's delay; overdue runs at once)",
					id, phase, c.held, got, c.want)
			}
			if c.held == time.Second && got > namedFirstPassSpread {
				t.Fatalf("the first pass came %s after the opening's end, outside the spread of %s", got, namedFirstPassSpread)
			}
		})
	}
}
