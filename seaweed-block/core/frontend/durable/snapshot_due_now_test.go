package durable

import (
	"context"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"testing"
	"testing/synctest"
	"time"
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
