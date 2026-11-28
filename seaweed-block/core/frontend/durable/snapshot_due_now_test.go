package durable

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

func TestScheduledSnapshotDueNowUsesExistingLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		slot := &snapshotSlot{s: newSnapshotSchedule("v1", 24*time.Hour, time.Now()), dueNow: make(chan struct{}, 1)}
		slot.s.next = time.Now().Add(24 * time.Hour)
		calls := 0
		p := &DurableProvider{volumes: map[string]*volHandle{"v1": {snapshots: slot, chunkStop: cancel, chunkDone: done}}}
		p.cfg.ChunkScheduledSnapshot = func(context.Context, string, time.Time, func(context.Context) (storage.ChunkHead, error)) error {
			calls++
			return nil
		}
		go func() {
			defer close(done)
			p.chunkSnapshotLoop(ctx, "v1", &progressLoopLayer{}, func() bool { return true }, slot, nil)
		}()
		defer func() { cancel(); <-done }()
		synctest.Wait()
		if calls != 0 {
			t.Fatal("schedule ran before due")
		}
		trigger, ok := any(p).(interface{ ScheduleSnapshotNow(string) bool })
		if !ok {
			t.Fatal("scheduled due-now hook is not wired")
		}
		if !trigger.ScheduleSnapshotNow("v1") {
			t.Fatal("running schedule refused trigger")
		}
		synctest.Wait()
		if calls != 1 {
			t.Fatalf("attempts=%d; want one existing scheduled callback", calls)
		}
		if !slot.due().After(time.Now()) {
			t.Fatal("trigger changed the subsequent daily schedule")
		}
		if trigger.ScheduleSnapshotNow("missing") {
			t.Fatal("trigger accepted unknown volume")
		}
		cancel()
		<-done
		if trigger.ScheduleSnapshotNow("v1") {
			t.Fatal("trigger accepted an ended loop")
		}
	})
}

func TestScheduledSnapshotDueNowRefusesEndedWorkerWithBackgroundAlive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		background := make(chan struct{})
		worker := make(chan struct{})
		slot := &snapshotSlot{s: newSnapshotSchedule("v1", 24*time.Hour, time.Now()), dueNow: make(chan struct{}, 1)}
		p := &DurableProvider{volumes: map[string]*volHandle{"v1": {snapshots: slot, chunkStop: cancel, chunkDone: background}}}
		current := true
		go func() {
			defer close(worker)
			p.chunkSnapshotLoop(ctx, "v1", &progressLoopLayer{}, func() bool { return current }, slot, nil)
		}()
		synctest.Wait()
		current = false
		slot.dueNow <- struct{}{}
		<-worker
		if p.ScheduleSnapshotNow("v1") {
			t.Fatal("queued into ended snapshot worker while background group stayed alive")
		}
		select {
		case <-background:
			t.Fatal("test closed aggregate background")
		default:
		}
	})
}
