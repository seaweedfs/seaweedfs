//go:build linux

package csi

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// connectedAs runs Connect of the production node server for nodeID against a
// fake nvme binary and returns the identity it was given.
func connectedAs(t *testing.T, nodeID string) nvmeHostIdentity {
	t.Helper()
	bin := t.TempDir()
	args := filepath.Join(bin, "args")
	script := "#!/bin/sh\nprintf '%s\\n' \"$@\" > '" + args + "'\n"
	if err := os.WriteFile(filepath.Join(bin, "nvme"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	if err := NewDefaultNodeServer(nodeID, "").nvmeUtil.Connect(context.Background(), FrontendTransportTCP, "10.0.0.1:4420", nvmeSubsysNQN); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(args)
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	want := []string{"connect", "-t", "tcp", "-a", "10.0.0.1", "-s", "4420", "-n", nvmeSubsysNQN, "--hostnqn", "", "--hostid", ""}
	if len(got) != len(want) {
		t.Fatalf("nvme ran with %q", got)
	}
	for i := range want {
		if want[i] != "" && got[i] != want[i] {
			t.Fatalf("nvme ran with %q", got)
		}
	}
	return nvmeHostIdentity{nqn: got[10], id: got[12]}
}

func TestEachNodeConnectsWithItsOwnNVMeHostIdentity(t *testing.T) {
	a := connectedAs(t, "node-a")
	if !regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-8[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(a.id) {
		t.Errorf("hostid %q is not a UUID", a.id)
	}
	if a.nqn != "nqn.2014-08.org.nvmexpress:uuid:"+a.id {
		t.Errorf("hostnqn %q does not carry hostid %q", a.nqn, a.id)
	}
	if again := connectedAs(t, "node-a"); again != a {
		t.Errorf("after a restart the node is %v, before %v", again, a)
	}
	if b := connectedAs(t, "node-b"); b.nqn == a.nqn || b.id == a.id {
		t.Errorf("two nodes share an identity: %v and %v", a, b)
	}
}

// The identity must not change with a release: a node that is connected would be
// another host to its volumes.
func TestTheNVMeHostIdentityOfANodeIsFixed(t *testing.T) {
	const id = "6c3a01c6-c1ea-8696-a737-755887b61f9e"
	if got := nodeNVMeHostIdentity("node-a"); got.id != id {
		t.Errorf("hostid of node-a = %s, want %s", got.id, id)
	}
}
