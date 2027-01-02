package main

import (
	"strings"
	"testing"
)

func TestParseFlags_WriteThroughNeedsADiskAndAQuorum(t *testing.T) {
	if f, err := parseFlags(requiredBlockvolumeArgs()); err != nil || f.writeThrough {
		t.Fatalf("the default: write through=%v, %v; want off", f.writeThrough, err)
	}
	root := []string{"--durable-root", t.TempDir()}
	for _, c := range []struct {
		name string
		args []string
		ok   bool
	}{
		{"alone", nil, false},
		{"with no profile", root, false},
		{"with best-effort", append(root, "--replication-ack", "best-effort"), false},
		{"with no disk", []string{"--replication-ack", "sync-quorum"}, false},
		{"with sync-quorum", append(root, "--replication-ack", "sync-quorum"), true},
		{"with sync-all", append(root, "--replication-ack", "sync-all"), true},
	} {
		f, err := parseFlags(append(append(requiredBlockvolumeArgs(), "--write-through"), c.args...))
		if c.ok && (err != nil || !f.writeThrough) {
			t.Errorf("%s: write through=%v, %v; want on", c.name, f.writeThrough, err)
		}
		if !c.ok && (err == nil || !strings.Contains(err.Error(), "--write-through requires --durable-root and --replication-ack sync-quorum or sync-all")) {
			t.Errorf("%s: %v; want it refused", c.name, err)
		}
	}
}
