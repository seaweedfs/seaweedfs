//go:build linux && subprocess && chunkstore_integration && systemd_integration

package main_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc"
)

// Under the shipped unit's restart policy (Restart=on-failure,
// RestartPreventExitStatus=78 79), a holder that meets a local store or a
// HEAD written by a newer format exits 78 with its reason and systemd does
// not start it again: zero restarts after the restart interval, and the
// store's bytes and HEAD's record unchanged. The control: a process of the
// same unit policy that exits 1 is restarted.
func TestSystemdNewerFormatExits78WithoutRestart(t *testing.T) {
	if os.Getenv("GAP1_SYSTEMD_AUTHORIZED") != "1" {
		t.Fatal("explicit real-systemd qualification authorization required; no skip counts as proof")
	}
	if os.Geteuid() != 0 {
		t.Fatal("systemd qualification needs root")
	}
	if os.Getenv("CHUNKSTORE_WEED") == "" {
		t.Fatal("real CHUNKSTORE_WEED binary required")
	}
	if err := os.MkdirAll(durable.HostVolumeLockDir, 0o700); err != nil {
		t.Fatalf("host volume lock directory: %v", err)
	}
	fixture := newGAP1Fixture(t)
	root := fixture.root
	bin := filepath.Join(root, "bin")
	if err := os.Mkdir(bin, 0755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"blockvolume", "blockmaster"} {
		if pre := os.Getenv("SWB_PREBUILT_BIN"); pre != "" { // a host without a Go toolchain: binaries of the same commit
			raw, err := os.ReadFile(filepath.Join(pre, name))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(bin, name), raw, 0o755); err != nil {
				t.Fatal(err)
			}
			continue
		}
		buildCtx, buildCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		cmd := exec.CommandContext(buildCtx, "go", "build", "-p", "4", "-o", filepath.Join(bin, name), "../"+name)
		cmd.WaitDelay = time.Second
		out, err := cmd.CombinedOutput()
		buildCancel()
		if err != nil {
			t.Fatalf("real binary build: %v %s", err, out)
		}
	}
	shipped := gap1ShippedPolicy(t)
	stem := fmt.Sprintf("newerfmt-%d", time.Now().UnixNano())

	// Control: the same unit policy restarts a process that exits 1.
	control1 := stem + "-exit1"
	fixture.start(t, control1, true, "/bin/sh", "-c", "exit 1")
	waitGAP1(t, "control: an exit 1 was not restarted under the shipped policy", 30*time.Second, func() bool {
		return gap1Unit(t, control1)["NRestarts"] != "0"
	})
	restarts := gap1Unit(t, control1)["NRestarts"] // read before the stop, which resets it
	gap1Systemctl(t, "stop", control1)
	t.Logf("control: exit 1 restarted (NRestarts=%s) under Restart=%s RestartPreventExitStatus=%s", restarts, shipped["Restart"], shipped["RestartPreventExitStatus"])

	cluster := startWorkspaceWeedAt(t, filepath.Join(root, "weed"))
	gap1PreserveFailure(t, root, cluster.dir)
	volume := stem
	base := "/" + stem
	masterAddr := leaseBinaryAddress(t)
	target, masterListen := gap1TargetAddresses(t, masterAddr)
	dataAddr, ctrlAddr, statusAddr, nvmeAddr := leaseBinaryAddress(t), leaseBinaryAddress(t), leaseBinaryAddress(t), leaseBinaryAddress(t)
	cfg := fmt.Sprintf("nodes:\n  - server_id: s1\n    data_addr: %s\n    ctrl_addr: %s\n  - server_id: s2\n    data_addr: %s\n    ctrl_addr: %s\nvolumes:\n  - id: %s\n    size_bytes: 262144\n    replication_factor: 1\n    placements:\n      - server_id: s1\n        replica_id: r1\n        source: existing_replica\n", dataAddr, ctrlAddr, target.dataAddr, target.ctrlAddr, volume)
	spec := filepath.Join(root, "cluster.yaml")
	if err := os.WriteFile(spec, []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	tlsDir := gap1WriteTLS(t, root, target)
	fixture.start(t, stem+"-master", false, filepath.Join(bin, "blockmaster"),
		"--listen", masterListen, "--tls-cert", filepath.Join(tlsDir, "master.crt"), "--tls-key", filepath.Join(tlsDir, "master.key"),
		"--tls-client-ca", filepath.Join(tlsDir, "ca.crt"), "--role-file", filepath.Join(tlsDir, "roles"), "--audit-log", filepath.Join(tlsDir, "audit.log"), "--authority-store", filepath.Join(root, "auth"), "--lifecycle-store", filepath.Join(root, "life"),
		"--cluster-spec", spec, "--lifecycle-product-loop-interval", "200ms", "--expected-slots-per-volume", "1",
		"--workspace-rpc", "--chunk-filer", cluster.filerGRPC, "--chunk-path", base)
	w4WaitTCP(t, masterAddr, 20*time.Second)
	admin, err := link.ClientCredentials(link.TLSFiles{Cert: filepath.Join(tlsDir, "admin.crt"), Key: filepath.Join(tlsDir, "admin.key"), CA: filepath.Join(tlsDir, "ca.crt")}, "")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(masterAddr, admin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	var layoutID layout.VolumeID
	waitGAP1(t, "master never resolved the volume's layout identity", 20*time.Second, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		id, e := lifecycleclient.ResolveVolume(ctx, control.NewLifecycleServiceClient(conn), volume)
		layoutID = id
		return e == nil
	})
	store := filepath.Join(root, "store")
	args := []string{"--master", masterAddr, "--server-id", "s1",
		"--master-tls-cert", filepath.Join(tlsDir, "s1.crt"), "--master-tls-key", filepath.Join(tlsDir, "s1.key"), "--master-ca", filepath.Join(tlsDir, "ca.crt"),
		"--volume-id", volume, "--replica-id", "r1", "--layout-id", layoutID.String(),
		"--data-addr", dataAddr, "--ctrl-addr", ctrlAddr, "--heartbeat-interval", "200ms", "--t1-readiness", "--status-addr", statusAddr,
		"--durable-root", store, "--fault-marker-dir", store + "-faults", "--durable-impl", "walstore-chunk", "--durable-blocks", "64",
		"--chunk-filer", cluster.filerGRPC, "--chunk-path", base, "--chunk-control-endpoint", "--workspace-lease",
		"--nvme-listen", nvmeAddr, "--nvme-subsysnqn", "nqn.2026-11.test:" + stem}
	bootstrap := stem + "-bootstrap"
	fixture.start(t, bootstrap, false, filepath.Join(bin, "blockvolume"), args...)
	waitGAP1(t, "bootstrap did not attach under a real lease", 60*time.Second, func() bool { return gap1Operational(t, statusAddr, volume) })
	gap1Systemctl(t, "stop", bootstrap)
	waitGAP1(t, "bootstrap still running", 30*time.Second, func() bool { return gap1Unit(t, bootstrap)["MainPID"] == "0" })

	// refusedOnce starts a restarting unit and requires it to exit 78 with
	// reason, then stay down past the restart interval with zero restarts.
	refusedOnce := func(unit, reason string) {
		t.Helper()
		fixture.start(t, unit, true, filepath.Join(bin, "blockvolume"), args...)
		waitGAP1(t, unit+": never exited 78", 120*time.Second, func() bool {
			u := gap1Unit(t, unit)
			return u["MainPID"] == "0" && u["ExecMainStatus"] == "78"
		})
		time.Sleep(12 * time.Second) // past RestartSec (shipped 5s), twice
		u := gap1Unit(t, unit)
		if u["NRestarts"] != "0" || u["ExecMainStatus"] != "78" || u["MainPID"] != "0" {
			t.Fatalf("%s: restarted or running after its 78: %+v", unit, u)
		}
		out, _ := exec.Command("journalctl", "-u", unit, "--no-pager", "-o", "cat").CombinedOutput()
		if want := "exiting status=78 reason=" + reason; !strings.Contains(string(out), want) {
			t.Fatalf("%s: journal lacks %q:\n%s", unit, want, out)
		}
		t.Logf("%s: exit 78 %s, NRestarts=0 after %s", unit, reason, shipped["RestartSec"])
		gap1Systemctl(t, "reset-failed", unit)
	}

	// 1. The local store written by a newer format: both descriptor slots
	// carry the chunk-state marker above what this binary reads.
	var storeFile string // the one file under the durable root that starts with the store's superblock magic
	if err := filepath.Walk(store, func(p string, fi os.FileInfo, err error) error {
		if err != nil || !fi.Mode().IsRegular() || fi.Size() < 8192 {
			return err
		}
		head := make([]byte, 4)
		if f, err := os.Open(p); err == nil {
			_, _ = f.Read(head)
			_ = f.Close()
		}
		if string(head) == "SWBK" {
			if storeFile != "" {
				t.Fatalf("two stores under %s: %s, %s", store, storeFile, p)
			}
			storeFile = p
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if storeFile == "" {
		t.Fatalf("no store under %s", store)
	}
	original, err := os.ReadFile(storeFile)
	if err != nil {
		t.Fatal(err)
	}
	marked := append([]byte(nil), original...)
	for _, off := range []int{0, 4096} { // descriptor slots A and B, 4096 bytes each, CRC32C in the last 4
		slot := marked[off : off+4096]
		binary.LittleEndian.PutUint16(slot[306:], 9) // a chunk-state format newer than any this binary reads
		binary.LittleEndian.PutUint64(slot[312:], 1)
		binary.LittleEndian.PutUint32(slot[4092:], crc32.Checksum(slot[:4092], crc32.MakeTable(crc32.Castagnoli)))
	}
	if err := os.WriteFile(storeFile, marked, 0o644); err != nil {
		t.Fatal(err)
	}
	refusedOnce(stem+"-store", "store_format_newer")
	if after, err := os.ReadFile(storeFile); err != nil || !bytes.Equal(after, marked) {
		t.Fatalf("the refused open changed the store (%v)", err)
	}
	if err := os.WriteFile(storeFile, original, 0o644); err != nil {
		t.Fatal(err)
	}

	// 2. A HEAD written by a newer version.
	ref := chunkstore.VolumeRef{Name: volume, ID: layoutID}
	cl := cluster.client(t, "")
	dir := path.Join(base, ref.Dir())
	ctx := context.Background()
	entry, err := cl.LookupEntry(ctx, dir, "HEAD")
	if err != nil {
		t.Fatal(err)
	}
	var head map[string]any
	if err := json.Unmarshal(entry.Content, &head); err != nil {
		t.Fatalf("HEAD record: %v", err)
	}
	head["version"] = 9
	newer, err := json.Marshal(head)
	if err != nil {
		t.Fatal(err)
	}
	entry.Content = newer
	if err := cl.UpdateEntry(ctx, dir, entry, nil); err != nil {
		t.Fatal(err)
	}
	refusedOnce(stem+"-head", "head_newer_version")
	if after, err := cl.LookupEntry(ctx, dir, "HEAD"); err != nil || !bytes.Equal(after.Content, newer) {
		t.Fatalf("the refused start changed HEAD (%v)", err)
	}
}
