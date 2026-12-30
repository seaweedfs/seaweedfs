package main

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// Block 1.2: a NAMED volume's process is given a name, an exact version
// and a store, and NO master. The flags say so before anything is opened.

const namedFlagID = "00112233445566778899aabbccddeeff"

func namedArgs(t *testing.T, extra ...string) []string {
	t.Helper()
	return append([]string{
		"--server-id=m02", "--replica-id=r1", "--data-addr=127.0.0.1:19101", "--ctrl-addr=127.0.0.1:19102",
		"--durable-root=" + t.TempDir(), "--durable-impl=walstore-chunk", "--chunk-filer=filer:18888",
		"--named-volume=n1", "--at=" + namedFlagID + ",3",
	}, extra...)
}

func TestNamedVolumeFlagsNeedNoMasterAndNoLease(t *testing.T) {
	root := t.TempDir()
	f, err := parseFlags([]string{
		"--server-id=m02", "--replica-id=r1", "--data-addr=127.0.0.1:19101", "--ctrl-addr=127.0.0.1:19102",
		"--durable-root=" + root, "--durable-impl=walstore-chunk", "--chunk-filer=filer:18888",
		"--named-volume=n1", "--at=" + namedFlagID + ",3",
	})
	if err != nil {
		t.Fatalf("a named volume's flags with no --master and no --workspace-lease: %v", err)
	}
	id, _ := layout.ParseVolumeID(namedFlagID)
	if f.namedVolume != "n1" || f.volumeID != "n1" || f.namedOpen != (layout.At{VolumeID: id, Gen: 3}) {
		t.Fatalf("parsed name %q, served volume %q, version %+v; want n1, n1, (%s, 3)", f.namedVolume, f.volumeID, f.namedOpen, namedFlagID)
	}
	if f.masterAddr != "" || f.workspaceLease {
		t.Fatalf("a named volume got a master %q or a lease %t", f.masterAddr, f.workspaceLease)
	}
	// The local directory is NOT built from the flags: it is opened only
	// after the record is read, under the record's full id.
	if f.durableRoot != root {
		t.Fatalf("the durable root became %q at parse time; want the base %q untouched", f.durableRoot, root)
	}
}

func TestNamedVolumeFlagsRefuseTheMastersFlags(t *testing.T) {
	for name, c := range map[string]struct {
		args []string
		want string
	}{
		"with --master":          {namedArgs(t, "--master=127.0.0.1:9333"), "--master"},
		"with --layout-id":       {namedArgs(t, "--layout-id="+namedFlagID), "--layout-id"},
		"with --workspace-lease": {namedArgs(t, "--workspace-lease"), "--workspace-lease"},
		"with --volume-id":       {namedArgs(t, "--volume-id=n1"), "--volume-id"},
	} {
		_, err := parseFlags(c.args)
		if err == nil || !strings.Contains(err.Error(), "--named-volume") || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v; want a refusal naming --named-volume and %s (no fallback to the master's path)", name, err, c.want)
		}
	}
}

func TestNamedVolumeFlagsNeedAnExactVersion(t *testing.T) {
	base := func(at ...string) []string {
		a := []string{
			"--server-id=m02", "--replica-id=r1", "--data-addr=127.0.0.1:19101", "--ctrl-addr=127.0.0.1:19102",
			"--durable-root=" + t.TempDir(), "--durable-impl=walstore-chunk", "--chunk-filer=filer:18888", "--named-volume=n1",
		}
		return append(a, at...)
	}
	for name, at := range map[string][]string{
		"no --at":             nil,
		"no generation":       {"--at=" + namedFlagID},
		"generation 0":        {"--at=" + namedFlagID + ",0"},
		"not a number":        {"--at=" + namedFlagID + ",x"},
		"a short id":          {"--at=" + namedFlagID[:31] + ",3"},
		"an upper-case id":    {"--at=" + strings.ToUpper(namedFlagID) + ",3"},
		"a leading zero":      {"--at=" + namedFlagID + ",03"},
		"the zero id":         {"--at=" + strings.Repeat("0", 32) + ",3"},
		"a name not a record": {"--at=" + namedFlagID + ",3", "--named-volume=a/b"},
	} {
		if _, err := parseFlags(base(at...)); err == nil || !strings.Contains(err.Error(), "--at") && !strings.Contains(err.Error(), "--named-volume") {
			t.Errorf("%s: %v; want a refusal", name, err)
		}
	}
	// --at alone means nothing.
	plain := append(phase150RequiredBlockvolumeArgs(), "--at="+namedFlagID+",3")
	if _, err := parseFlags(plain); err == nil || !strings.Contains(err.Error(), "--at") {
		t.Errorf("--at without --named-volume: %v; want a refusal", err)
	}
}

func TestNamedVolumeFlagsNeedTheStoreAndADurableRoot(t *testing.T) {
	for name, args := range map[string][]string{
		"no durable root": {"--server-id=m02", "--replica-id=r1", "--data-addr=127.0.0.1:19101", "--ctrl-addr=127.0.0.1:19102",
			"--named-volume=n1", "--at=" + namedFlagID + ",3"},
		"another durable impl": {"--server-id=m02", "--replica-id=r1", "--data-addr=127.0.0.1:19101", "--ctrl-addr=127.0.0.1:19102",
			"--durable-root=" + t.TempDir(), "--durable-impl=walstore", "--named-volume=n1", "--at=" + namedFlagID + ",3"},
	} {
		if _, err := parseFlags(args); err == nil || !strings.Contains(err.Error(), "--named-volume") {
			t.Errorf("%s: %v; want a refusal naming --named-volume", name, err)
		}
	}
}

// Control: an unnamed chunk volume's flags are as they were: the master and
// the lease are still required.
func TestUnnamedChunkVolumeFlagsStillNeedTheMasterAndTheLease(t *testing.T) {
	args := []string{"--server-id=m02", "--volume-id=v1", "--replica-id=r1", "--data-addr=127.0.0.1:19101", "--ctrl-addr=127.0.0.1:19102",
		"--durable-root=" + t.TempDir(), "--durable-impl=walstore-chunk", "--chunk-filer=filer:18888", "--workspace-lease"}
	if _, err := parseFlags(args); err == nil || !strings.Contains(err.Error(), "--master") {
		t.Fatalf("an unnamed chunk volume with no --master: %v; want it required", err)
	}
	if _, err := parseFlags(append(args[:len(args)-1:len(args)-1], "--master=127.0.0.1:9333")); err == nil || !strings.Contains(err.Error(), "--workspace-lease is required") {
		t.Fatalf("an unnamed chunk volume with no --workspace-lease: %v; want it required", err)
	}
}

// A named volume is served over NVMe/TCP: --iscsi-listen with --named-volume
// is refused at flag parse, before anything is opened. An unnamed volume with
// --iscsi-listen parses as before.
func TestNamedVolumeFlagsRefuseTheISCSIListener(t *testing.T) {
	_, err := parseFlags(namedArgs(t, "--iscsi-listen=127.0.0.1:3260", "--iscsi-iqn=iqn.2026-12.io.seaweedfs:n1"))
	if err == nil || !strings.Contains(err.Error(), "--named-volume") || !strings.Contains(err.Error(), "--iscsi-listen") || !strings.Contains(err.Error(), "NVMe/TCP") {
		t.Fatalf("a named volume with --iscsi-listen: %v; want a refusal naming --named-volume, --iscsi-listen and NVMe/TCP", err)
	}
	unnamed := []string{"--server-id=m02", "--volume-id=v1", "--replica-id=r1", "--data-addr=127.0.0.1:19101", "--ctrl-addr=127.0.0.1:19102",
		"--durable-root=" + t.TempDir(), "--durable-impl=walstore-chunk", "--chunk-filer=filer:18888", "--workspace-lease", "--master=127.0.0.1:9333",
		"--iscsi-listen=127.0.0.1:3260", "--iscsi-iqn=iqn.2026-12.io.seaweedfs:v1"}
	if _, err := parseFlags(unnamed); err != nil {
		t.Fatalf("an unnamed volume with --iscsi-listen: %v; want it parsed as before", err)
	}
}

// A network address only with --nvme-login, and never the
// old permission beside rights.
func TestNVMeLoginFlagOpensANetworkAddress(t *testing.T) {
	args := func(listen string, more ...string) []string {
		return namedArgs(t, append([]string{"--nvme-listen=" + listen, "--nvme-subsysnqn=nqn.2026-12.io.seaweedfs:n1", "--chunk-control-endpoint", "--status-addr=127.0.0.1:9203"}, more...)...)
	}
	for _, listen := range []string{"127.0.0.1:4420", "10.0.0.1:4420", "[fd00::1]:4420"} {
		if f, err := parseFlags(args(listen, "--attach-rights", "--nvme-login")); err != nil || !f.nvmeLogin {
			t.Errorf("%s with a login: %v", listen, err)
		}
	}
	for name, a := range map[string][]string{
		"a network address without a login": args("10.0.0.1:4420", "--attach-rights"),
		"a login without rights":            args("127.0.0.1:4420", "--nvme-login"),
		"the old permission beside a login": args("10.0.0.1:4420", "--attach-rights", "--nvme-login", "--allow-external-nvme-bind"),
		"every address":                     args("0.0.0.0:4420", "--attach-rights", "--nvme-login"),
		"no address":                        args(":4420", "--attach-rights", "--nvme-login"),
		"a name":                            args("storage-1:4420", "--attach-rights", "--nvme-login"),
	} {
		if _, err := parseFlags(a); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// --attach-rights is for a named volume over NVMe/TCP on loopback: the name of a
// host is all that a login shows.
func TestAttachRightsFlagNeedsANamedVolumeOnLoopback(t *testing.T) {
	with := []string{"--attach-rights", "--nvme-listen=127.0.0.1:0", "--nvme-subsysnqn=nqn.2026-12.io.seaweedfs:n1", "--chunk-control-endpoint", "--status-addr=127.0.0.1:0"}
	if f, err := parseFlags(namedArgs(t, with...)); err != nil || !f.attachRights {
		t.Fatalf("on loopback: %v", err)
	}
	for name, args := range map[string][]string{
		"no named volume":      append([]string{"--master=127.0.0.1:9333", "--server-id=m02", "--replica-id=r1", "--volume-id=v1", "--data-addr=127.0.0.1:19101", "--ctrl-addr=127.0.0.1:19102", "--durable-root=" + t.TempDir(), "--durable-impl=walstore-chunk", "--chunk-filer=filer:18888"}, with...),
		"no NVMe listener":     namedArgs(t, "--attach-rights", "--chunk-control-endpoint", "--status-addr=127.0.0.1:0"),
		"no control endpoint":  namedArgs(t, with[0], with[1], with[2], with[4]),
		"external status":      namedArgs(t, append(with, "--allow-external-status-bind")...),
		"external NVMe":        namedArgs(t, with[0], "--nvme-listen=10.0.0.1:4420", with[2], with[3], with[4], "--allow-external-nvme-bind"),
		"RDMA":                 namedArgs(t, append(with, "--nvme-transport=rdma")...),
		"a ublk device beside": namedArgs(t, append(with, "--ublk-device=1")...),
	} {
		if _, err := parseFlags(args); err == nil || !strings.Contains(err.Error(), "--attach-rights") {
			t.Errorf("%s: %v; want a refusal that names --attach-rights", name, err)
		}
	}
}
