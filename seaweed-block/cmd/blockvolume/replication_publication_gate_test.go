package main

import (
	"os"
	"strings"
	"testing"
)

// The binary keeps durable admission waiting for the replication volume:
// with a durable root it blocks readiness and sets the publication gate
// before the host starts, so a fact accepted between recovery clearing
// readiness and SetReplicationVolume is deferred, not applied with no
// replication volume.
func TestDurableStartupWaitsForReplicationPublication(t *testing.T) {
	src, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	s := string(src)
	block := strings.Index(s, `h.BlockLocalReadiness("awaiting durable recovery")`)
	gate := strings.Index(s, "h.AwaitReplicationPublication()")
	start := strings.Index(s, "h.Start()")
	publish := strings.Index(s, "h.SetReplicationVolume(replVolume)")
	if block < 0 || gate < 0 || start < 0 || publish < 0 {
		t.Fatalf("main.go: block %d, gate %d, start %d, publish %d; want all present", block, gate, start, publish)
	}
	if !(block < gate && gate < start && start < publish) {
		t.Fatalf("main.go order: block %d, gate %d, start %d, publish %d; want the gate set with the block, before the host starts and before the publication", block, gate, start, publish)
	}
	if strings.Count(s, "h.AwaitReplicationPublication()") != 1 {
		t.Fatal("main.go sets the publication gate more than once")
	}
}

// The publication replays the facts parked until then, so the binary
// publishes the replication volume only once it is configured (the
// dual-lane executor factory, the epoch table, the self fence) and before
// any frontend starts.
func TestReplicationIsPublishedAfterItsConfiguration(t *testing.T) {
	src, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	s := string(src)
	const publish = "h.SetReplicationVolume(replVolume)"
	if strings.Count(s, publish) != 1 {
		t.Fatalf("main.go publishes the replication volume %d times; want once", strings.Count(s, publish))
	}
	at := strings.Index(s, publish)
	for _, before := range []string{"replVolume.SetDualLaneExecutorFactory(", "replVolume.SetEpochTable(", "h.SetSelfFence(replListen)"} {
		i := strings.Index(s, before)
		if i < 0 {
			t.Fatalf("main.go has no %s", before)
		}
		if i > at {
			t.Errorf("main.go: %s comes after the publication (%d > %d); a fact replayed at the publication would miss it", before, i, at)
		}
	}
	if i := strings.Index(s, "awaitFrontendStart("); i < 0 || i < at {
		t.Errorf("main.go: the frontends start at %d, the publication is at %d; want the publication first", i, at)
	}
}
