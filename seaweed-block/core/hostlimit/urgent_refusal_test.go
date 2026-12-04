package hostlimit

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// cancelledAfterFirstCheck is a context whose first Err check passes and
// every later one reports cancellation: a cancel that lands between the
// admission's pool step and its final check.
type cancelledAfterFirstCheck struct {
	context.Context
	checks atomic.Int32
}

func (c *cancelledAfterFirstCheck) Err() error {
	if c.checks.Add(1) == 1 {
		return nil
	}
	return context.Canceled
}

// An urgent admission refused after it took its urgent-pending hold (here: a
// cancel at its final check) gives the hold back: no Normal admission stays
// refused for an urgent cut that never ran.
func TestRefusedUrgentAdmissionReleasesItsPendingHold(t *testing.T) {
	c := testConfig(t)
	l := newTest(t, c)
	ctx := &cancelledAfterFirstCheck{Context: WithClass(context.Background(), Urgent)}
	if _, err := l.Admit(ctx, 1, nil); err == nil {
		t.Fatal("the control needs an urgent admission refused at its final check")
	}
	probe, err := os.OpenFile(filepath.Join(c.Directory, urgentPendingFile), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	deadline := time.Now().Add(time.Second)
	for {
		err = tryLock(probe)
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the urgent-pending file is still held after the refused admission: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
