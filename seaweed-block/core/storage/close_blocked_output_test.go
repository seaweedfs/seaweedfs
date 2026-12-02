package storage

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"testing"
	"time"
)

// A child bounds even a regressed Close/observer join. The sink is released
// and every child goroutine joined before reporting the assertion.
func TestWALStoreCloseDoesNotWaitForDiagnosticOutput(t *testing.T) {
	if os.Getenv("SWBLOCK_CLOSE_BLOCKED_OUTPUT_CHILD") != "1" {
		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestWALStoreCloseDoesNotWaitForDiagnosticOutput$", "-test.timeout=10s")
		cmd.Env = append(os.Environ(), "SWBLOCK_CLOSE_BLOCKED_OUTPUT_CHILD=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("bounded blocked-output child: %v\n%s", err, out)
		}
		return
	}
	s, _ := newMappedCheckpointStoreV3(t)
	r, sink, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = sink
	filled := make(chan struct{})
	go func() { defer close(filled); _, _ = sink.Write(bytes.Repeat([]byte{'x'}, 8<<20)) }()
	select {
	case <-filled:
		os.Stderr = old
		r.Close()
		sink.Close()
		t.Fatal("pipe did not provide a blocked sink")
	case <-time.After(100 * time.Millisecond):
	}
	// Keep Close active long enough to exercise a periodic observer as well
	// as its phase-entry and final diagnostics, if any are reintroduced.
	s.testCloseSnapshot = func() { time.Sleep(1100 * time.Millisecond) }
	results := make(chan error, 2)
	go func() { results <- s.Close() }()
	go func() { results <- s.Close() }()
	completed := 0
	timer := time.NewTimer(3 * time.Second)
	var closeErr error
wait:
	for completed < 2 {
		select {
		case err := <-results:
			completed++
			if err != nil {
				closeErr = err
			}
		case <-timer.C:
			break wait
		}
	}
	timer.Stop()
	beforeRelease := completed
	// Release the blocked producer and any regressed Close logger; no writer
	// is abandoned to make the success path appear bounded.
	r.Close()
	<-filled
	for completed < 2 {
		select {
		case err := <-results:
			completed++
			if err != nil {
				closeErr = err
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close did not join after releasing diagnostic sink")
		}
	}
	os.Stderr = old
	sink.Close()
	if beforeRelease != 2 || closeErr != nil {
		t.Fatalf("Close/closeComplete depended on diagnostic sink: completed=%d err=%v", beforeRelease, closeErr)
	}
	if stop := s.ChunkMapStatsV3().LastStop; stop == nil || stop.TotalNs <= 0 {
		t.Fatalf("in-memory stop phases lost: %+v", stop)
	}
}
