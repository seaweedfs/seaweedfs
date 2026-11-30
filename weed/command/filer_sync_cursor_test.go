package command

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type cursorSave struct {
	tsNs         int64
	checkpointed bool
}

func startKeepSyncCursor(t *testing.T, stored int64, failures int) (firstSeenTsNs *atomic.Int64, firstSeen chan struct{}, tick chan time.Time, saves chan cursorSave) {
	var storedOffsetTsNs atomic.Int64
	storedOffsetTsNs.Store(stored)
	firstSeenTsNs = &atomic.Int64{}
	firstSeen = make(chan struct{})
	tick = make(chan time.Time)
	saves = make(chan cursorSave, 16)
	stop := make(chan struct{})
	done := make(chan struct{})
	t.Cleanup(func() {
		close(stop)
		<-done
	})
	go func() {
		defer close(done)
		keepSyncCursor(stop, firstSeen, tick, &storedOffsetTsNs, firstSeenTsNs, func(tsNs int64, checkpointed bool) error {
			saves <- cursorSave{tsNs, checkpointed}
			if failures > 0 {
				failures--
				return errors.New("filer unavailable")
			}
			return nil
		})
	}()
	return
}

func expectCursorSave(t *testing.T, saves chan cursorSave, want cursorSave) {
	t.Helper()
	select {
	case got := <-saves:
		if got != want {
			t.Fatalf("saved %+v, want %+v", got, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("no cursor save, want %+v", want)
	}
}

func expectNoCursorSave(t *testing.T, saves chan cursorSave) {
	t.Helper()
	select {
	case got := <-saves:
		t.Fatalf("unexpected cursor save %+v", got)
	default:
	}
}

func TestKeepSyncCursorSavesOnFirstEvent(t *testing.T) {
	firstSeenTsNs, firstSeen, tick, saves := startKeepSyncCursor(t, 0, 0)
	tick <- time.Now()
	expectNoCursorSave(t, saves)

	firstSeenTsNs.Store(100)
	close(firstSeen)
	expectCursorSave(t, saves, cursorSave{99, false})

	tick <- time.Now()
	tick <- time.Now()
	expectNoCursorSave(t, saves)
}

func TestKeepSyncCursorRetriesFailedSave(t *testing.T) {
	_, _, tick, saves := startKeepSyncCursor(t, 500, 2)
	expectCursorSave(t, saves, cursorSave{500, true})
	tick <- time.Now()
	expectCursorSave(t, saves, cursorSave{500, true})
	tick <- time.Now()
	expectCursorSave(t, saves, cursorSave{500, true})

	tick <- time.Now()
	tick <- time.Now()
	expectNoCursorSave(t, saves)
}
