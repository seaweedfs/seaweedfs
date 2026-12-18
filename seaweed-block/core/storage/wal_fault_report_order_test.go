package storage

// Fault before report: the store fences itself in memory at once on a WAL
// fsync fault, but no caller sees the fault until its marker is durable. A
// concurrent Write that finds the latched fault must not return it while
// the marker is still being written.

import (
	"context"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

func TestAConcurrentWriteDoesNotReportTheFaultBeforeItsMarkerIsDurable(t *testing.T) {
	s, path, markerDir := newMarkedStore(t)
	markerPath := FaultMarkerPath(markerDir, path)
	gate := waits.NewGate(t)
	old := writeDurableStepForTest
	writeDurableStepForTest = func(p string, _ []byte, step string) {
		if p == markerPath && step == "file-synced" {
			gate.Arrive() // the marker's file is synced; its directory entry is not yet
		}
	}
	t.Cleanup(func() { writeDurableStepForTest = old })

	if _, err := s.Write(0, makeBlock(4096, 0x61)); err != nil {
		t.Fatal(err)
	}
	s.syncWALFile = func() error { return syscall.EIO }
	syncDone := make(chan error, 1)
	go func() { _, err := s.Sync(); syncDone <- err }()
	ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
	defer cancel()
	if err := gate.Arrived(ctx, "the fault marker's write reaches its file sync"); err != nil {
		t.Fatal(err)
	}
	if s.ioFault.Load() == nil {
		t.Fatal("setup: the fault is not latched in memory while its marker is written")
	}

	writeDone := make(chan error, 1)
	go func() { _, err := s.Write(1, makeBlock(4096, 0x62)); writeDone <- err }()
	// While the marker is not durable, the concurrent Write must not return.
	if err := waits.Absent(ctx, "the concurrent Write returns before the marker is durable", 300*time.Millisecond, func() bool {
		return len(writeDone) > 0
	}); err != nil {
		t.Fatalf("%v: the fault was reported before its marker was durable", err)
	}
	gate.Release()
	werr, err := waits.Recv(ctx, "the concurrent Write returns after the marker is durable", writeDone)
	if err != nil {
		t.Fatal(err)
	}
	if werr == nil {
		t.Fatal("the concurrent Write succeeded on a faulted store")
	}
	if _, err := waits.Recv(ctx, "the faulting Sync returns", syncDone); err != nil {
		t.Fatal(err)
	}
	if !markerPresent(t, markerDir, path) {
		t.Fatal("no fault marker after the fault")
	}
}
