package main

import (
	"strings"
	"testing"
)

func TestChunkVolumeRequiresWorkspaceLeaseBeforeStart(t *testing.T) {
	base := append(phase150RequiredBlockvolumeArgs(), "--durable-root="+t.TempDir(), "--durable-impl=walstore-chunk", "--chunk-filer=filer:18888")
	for _, extra := range [][]string{nil, {"--workspace-lease=false"}} {
		_, err := parseFlags(append(append([]string{}, base...), extra...))
		if err == nil || !strings.Contains(err.Error(), "--workspace-lease is required") || !strings.Contains(err.Error(), "forced move") {
			t.Fatalf("unleased chunk start: %v", err)
		}
	}
	if _, err := parseFlags(append(base, "--workspace-lease")); err != nil {
		t.Fatalf("leased chunk start: %v", err)
	}
	plain := append(phase150RequiredBlockvolumeArgs(), "--durable-root="+t.TempDir(), "--durable-impl=walstore")
	if _, err := parseFlags(plain); err != nil {
		t.Fatalf("plain walstore unexpectedly requires a workspace lease: %v", err)
	}
}
