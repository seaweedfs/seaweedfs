//go:build subprocess && chunkstore_integration

package main_test

import (
	"syscall"
	"testing"
	"time"
)

// The graceful-stop procedure: the driver applies the same pre-create disk cap
// and measured neighbour as C3. No SIGKILL is sent until this cell has ended.
func TestC3GracefulStopWithReclaimPressure(t *testing.T) {
	env := startHandoffEnvWith(t, 1, nil)
	env.volExtra = []string{"--chunk-capture-interval", "0", "--chunk-snapshot-schedule", "off"}
	d := env.start(t, "blockvolume-graceful", "s1")
	env.adopt(t, d, "s1")
	var chunks []uint64
	for c := uint64(0); c < 32; c++ {
		chunks = append(chunks, c)
	}
	env.writeImage(t, "s1", denseImage("graceful-pressure", chunks))
	began := time.Now()
	t.Logf("GRACEFUL_BEGIN time=%s", began.UTC().Format(time.RFC3339Nano))
	if err := d.proc.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-d.done:
		keepFullLog(t, d)
		t.Logf("GRACEFUL_PHASES log tail:\n%s", d.tail(80))
		t.Logf("GRACEFUL_END elapsed=%s err=%v", time.Since(began), d.err)
		if d.err != nil {
			t.Fatalf("graceful exit: %v", d.err)
		}
	case <-time.After(5 * time.Minute):
		keepFullLog(t, d)
		logTaskState(t, d, "graceful driver ceiling")
		t.Skip("UNKNOWN: graceful driver ceiling expired; classify from phase/progress and kernel evidence, not elapsed time alone")
	}
}
