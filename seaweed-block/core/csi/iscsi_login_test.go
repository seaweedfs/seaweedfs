package csi

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

// The records of targets are on the node, and a node that boots logs in to each
// "automatic" one, which is the default of some distributions. The pod of the
// volume may run on another node by then.
func TestANodeThatBootsLogsInToNoVolume(t *testing.T) {
	bin := t.TempDir()
	calls := filepath.Join(bin, "calls")
	if err := os.WriteFile(filepath.Join(bin, "iscsiadm"), []byte("#!/bin/sh\necho \"$*\" >> \""+calls+"\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	if err := (&realISCSIUtil{}).Login(context.Background(), "iqn.2026-05.example.v3:v1", "192.0.2.1:3260"); err != nil {
		t.Fatal(err)
	}
	ran, err := os.ReadFile(calls)
	if err != nil {
		t.Fatal(err)
	}
	const target = "-m node -T iqn.2026-05.example.v3:v1 -p 192.0.2.1:3260 "
	if want := target + "--op=update -n node.startup -v manual\n" + target + "--login\n"; string(ran) != want {
		t.Fatalf("iscsiadm ran as %q, want %q", ran, want)
	}
}
