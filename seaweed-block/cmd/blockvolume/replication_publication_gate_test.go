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
