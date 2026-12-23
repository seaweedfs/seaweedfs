//go:build subprocess && chunkstore_integration

package main_test

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// cutRetryingBusy runs one explicit 'sw-block ops chunk cut' (args from "ops")
// for a Block12 process test. While the answer is the busy one that only says
// another capture holds the lock (cutBusyCaptureHeld), it asks again after a
// short pause, inside the caller's own --timeout; each busy answer is logged
// with the holding capture's cut id, and the total wait. Any other answer
// returns at once, so a refusal a test asserts is never retried into a take.
func (h *plannedHandoffHarness) cutRetryingBusy(t *testing.T, args ...string) (string, string, int) {
	t.Helper()
	bound := 60 * time.Second
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "--timeout" {
			if d, err := time.ParseDuration(args[i+1]); err == nil {
				bound = d
			}
		}
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()
	var out, errOut string
	var code, busy int
	_ = waits.Poll(ctx, "a cut not answered capture_held", 250*time.Millisecond, func(context.Context) (bool, error) {
		out, errOut, code = h.run(t, args...)
		id, retry := cutBusyCaptureHeld(out, code)
		if !retry {
			return true, nil
		}
		busy++
		t.Logf("CUT-BUSY: answer %d is cut_busy capture_held, held by cut %s, %s after the first ask; asking again", busy, id, time.Since(start).Round(time.Millisecond))
		return false, nil
	})
	if busy > 0 {
		t.Logf("CUT-BUSY: %d busy answers, %s waited in all; the last answer exit %d", busy, time.Since(start).Round(time.Millisecond), code)
	}
	return out, errOut, code
}
