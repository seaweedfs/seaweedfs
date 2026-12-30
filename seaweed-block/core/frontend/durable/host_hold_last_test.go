package durable

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The last step of a clean end runs once, with the guard gone and the lock still
// held, and after no other end.
func TestHostHoldTheLastStepIsOnlyOfACleanEnd(t *testing.T) {
	for name, c := range map[string]struct {
		end  func(h *HostHold, guard string)
		runs int
	}{
		"closed clean": {func(h *HostHold, _ string) { h.storeOpening(); h.storeClosed() }, 1},
		"not closed":   {func(h *HostHold, _ string) { h.storeOpening() }, 0},
		"the guard does not go": {func(h *HostHold, guard string) {
			h.storeOpening()
			h.storeClosed()
			if err := errors.Join(os.Remove(guard), os.MkdirAll(filepath.Join(guard, "x"), 0o700)); err != nil {
				t.Fatal(err)
			}
		}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			dir, guard := t.TempDir(), filepath.Join(t.TempDir(), "guard")
			h := new(HostHold)
			if err := errors.Join(h.Take(dir, "v"), h.Guard(guard, true)); err != nil {
				t.Fatal(err)
			}
			runs := 0
			h.OnCleanEnd(func() {
				runs++
				h.mu.Lock() // whoever asks the hold something does not wait for the last step
				h.mu.Unlock()
				if _, err := os.Lstat(guard); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("the guard is still there: %v", err)
				}
				if err := new(HostHold).Take(dir, "v"); err == nil {
					t.Error("another process gets the lock before the last step has ended")
				}
			})
			c.end(h, guard)
			h.release()
			h.release()
			if runs != c.runs {
				t.Errorf("the last step ran %d times; want %d", runs, c.runs)
			}
		})
	}
}

// The clean close or the end of its time: only after the first does the last step
// run, whoever looks at the clock. Late, guard and lock stay and nothing else is done.
func TestHostHoldNoLastStepAfterTheLimit(t *testing.T) {
	for name, c := range map[string]struct {
		before func(h *HostHold)
		runs   int
	}{
		"in time":                          {func(h *HostHold) { h.CloseBy(time.Now().Add(time.Hour)) }, 1},
		"the limit was called":             {func(h *HostHold) { h.Limit() }, 0},
		"its time is over, nobody says so": {func(h *HostHold) { h.CloseBy(time.Now()) }, 0},
	} {
		t.Run(name, func(t *testing.T) {
			dir, guard, h := t.TempDir(), filepath.Join(t.TempDir(), "guard"), new(HostHold)
			if err := errors.Join(h.Take(dir, "v"), h.Guard(guard, true)); err != nil {
				t.Fatal(err)
			}
			defer LetGoForTest(h)
			runs := 0
			h.OnCleanEnd(func() { runs++ })
			h.storeOpening()
			c.before(h)
			h.storeClosed()
			h.release()
			clean, remains := h.Limit()
			_, err := os.Lstat(guard)
			next := new(HostHold)
			locked := next.Take(dir, "v")
			next.End()
			if late := c.runs == 0; runs != c.runs || clean == late || remains || errors.Is(err, os.ErrNotExist) == late || (locked != nil) != late {
				t.Errorf("the last step ran %d times, want %d; clean %t, the guard remains %t, the guard: %v, a second start: %v", runs, c.runs, clean, remains, err, locked)
			}
		})
	}
}

// The decision does not wait for the last step, which may hang; the lock does.
func TestHostHoldTheLimitWaitsForNoLastStep(t *testing.T) {
	dir, guard, h := t.TempDir(), filepath.Join(t.TempDir(), "guard"), new(HostHold)
	if err := errors.Join(h.Take(dir, "v"), h.Guard(guard, true)); err != nil {
		t.Fatal(err)
	}
	hangs, goOn, ended := make(chan struct{}), make(chan struct{}), make(chan struct{})
	h.OnCleanEnd(func() { close(hangs); <-goOn })
	h.storeOpening()
	h.storeClosed()
	go func() { h.release(); close(ended) }()
	<-hangs
	limit := make(chan [2]bool, 1)
	go func() { clean, remains := h.Limit(); limit <- [2]bool{clean, remains} }()
	select {
	case got := <-limit:
		if got != [2]bool{true, false} {
			t.Errorf("clean %t, the guard remains %t; want clean, and gone", got[0], got[1])
		}
	case <-time.After(10 * time.Second):
		t.Error("the end of the time waits for the last step")
	}
	next := new(HostHold)
	if err := next.Take(dir, "v"); err == nil {
		t.Error("another process gets the lock before the last step has ended")
	}
	next.End()
	close(goOn)
	<-ended
}
