package hostlimit

import (
	"context"
	"testing"
	"time"
)

// A hold whose work reports no progress is revoked within its no-progress
// window W: not before W, and not much after it. The window starts inside
// Admit, so "not before" is measured from before Admit and "not much after"
// from its return: the admission's own file-system work (a first admission
// publishes and syncs the host configuration) is not counted against W.
func TestStalledHoldIsRevokedWithinTheWindow(t *testing.T) {
	c := testConfig(t)
	c.NoProgress = 100 * time.Millisecond
	l := newTest(t, c)
	revoked := make(chan time.Time, 1)
	start := time.Now()
	x, err := l.Admit(context.Background(), 1, func(error) { revoked <- time.Now() })
	if err != nil {
		t.Fatal(err)
	}
	admitted := time.Now()
	defer l.Release(x)
	select {
	case at := <-revoked:
		if d := at.Sub(start); d < 80*time.Millisecond {
			t.Fatalf("revoked %s after the admission began, before the window (%s)", d, c.NoProgress)
		}
		if d := at.Sub(admitted); d > 400*time.Millisecond {
			t.Fatalf("revoked %s after the admission returned, want about the window (%s); the admission took %s", d, c.NoProgress, admitted.Sub(start))
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("a stalled hold was not revoked within its no-progress window (%s)", c.NoProgress)
	}
}

// A hold whose work keeps progressing is never revoked, however long it is
// held; once the progress stops, it is revoked within the window.
func TestProgressRenewsTheHold(t *testing.T) {
	c := testConfig(t)
	c.NoProgress = 100 * time.Millisecond
	l := newTest(t, c)
	revoked := make(chan time.Time, 1)
	x, err := l.Admit(context.Background(), 1, func(error) { revoked <- time.Now() })
	if err != nil {
		t.Fatal(err)
	}
	defer l.Release(x)
	until := time.Now().Add(6 * c.NoProgress)
	for time.Now().Before(until) {
		l.Progress(x)
		select {
		case <-revoked:
			t.Fatal("a progressing hold was revoked")
		case <-time.After(20 * time.Millisecond):
		}
	}
	stopped := time.Now()
	select {
	case at := <-revoked:
		if d := at.Sub(stopped); d > 400*time.Millisecond {
			t.Fatalf("revoked %s after the progress stopped, want within the window (%s)", d, c.NoProgress)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the hold was not revoked once its progress stopped")
	}
}
