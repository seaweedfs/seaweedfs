//go:build linux

package csi

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
)

// connectedAs returns the identity that the node server for nodeID connects with.
func connectedAs(t *testing.T, nodeID string) nvmeHostIdentity {
	t.Helper()
	got := connectArgs(t, nodeID, false)
	return nvmeHostIdentity{nqn: got[10], id: got[12]}
}

// connectArgs runs Connect of the production node server for nodeID against a
// fake nvme binary. It returns what that was given, and checks all but the
// identity.
func connectArgs(t *testing.T, nodeID string, replicated bool) []string {
	t.Helper()
	bin := t.TempDir()
	args := filepath.Join(bin, "args")
	script := "#!/bin/sh\nprintf '%s\\n' \"$@\" > '" + args + "'\n"
	if err := os.WriteFile(filepath.Join(bin, "nvme"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	if err := NewDefaultNodeServer(nodeID, "").nvmeUtil.Connect(context.Background(), FrontendTransportTCP, "127.0.0.1:4420", nvmeSubsysNQN, replicated); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(args)
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	want := []string{"connect", "-t", "tcp", "-a", "127.0.0.1", "-s", "4420", "-n", nvmeSubsysNQN, "--hostnqn", "", "--hostid", ""}
	if replicated {
		want = append(want, "--ctrl-loss-tmo=180", "--reconnect-delay=2") // docs/operator-guide.md, "Host connect settings"
	}
	if len(got) != len(want) {
		t.Fatalf("nvme ran with %q", got)
	}
	for i := range want {
		if want[i] != "" && got[i] != want[i] {
			t.Fatalf("nvme ran with %q", got)
		}
	}
	return got
}

// A replicated volume has another primary soon, so its host gives up on the
// old address sooner. A single replica comes back there or nowhere.
func TestOnlyAReplicatedVolumeIsGivenUpSoonerThanTheKernelWould(t *testing.T) {
	connectArgs(t, "node-a", true)
	connectArgs(t, "node-a", false)
	for factor, want := range map[string]bool{"1": false, "3": true} {
		mn := newMockNVMeUtil()
		_, err := newTestNodeWithNVMe(newMockISCSIUtil(), mn, newMockMountUtil()).NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
			VolumeId: "v1", StagingTargetPath: t.TempDir(), VolumeCapability: testVolumeCapability(),
			VolumeContext:  map[string]string{"replicationFactor": factor},
			PublishContext: map[string]string{"protocol": "nvme", "nvmeAddr": "127.0.0.1:4420", "nqn": nvmeSubsysNQN},
		})
		if err != nil {
			t.Fatalf("with %s replicas: %v", factor, err)
		}
		if len(mn.connectReplicated) != 1 || mn.connectReplicated[0] != want {
			t.Errorf("with %s replicas connected as replicated: %v, want [%v]", factor, mn.connectReplicated, want)
		}
	}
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
