//go:build subprocess

package main_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// startG8Master starts a blockmaster that assigns volume v1 (r1 on s1, r2 on
// s2) from a static topology, under the ack profile ack: a volume of another
// profile refuses to serve. On a static topology a lost primary is not replaced.
func startG8Master(t *testing.T, bins l2bins, art, ack string) (*proc, string) {
	t.Helper()
	return runG8Master(t, bins, art, "--topology", write2SlotTopology(t, art),
		"--freshness-window", "800ms", "--pending-grace", "100ms", "--launcher-replication-ack", ack)
}

// startG8FailoverMaster starts a blockmaster that replaces a lost primary of
// v1. That takes a cluster spec, the lifecycle loop, and an ack profile that
// waits for a replica; and the master must have logged "creation complete",
// since a volume that loses its primary before that waits for it.
func startG8FailoverMaster(t *testing.T, bins l2bins, art, r1Data, r1Ctrl, r2Data, r2Ctrl string) (*proc, string) {
	t.Helper()
	spec := filepath.Join(art, "cluster-spec.yaml")
	body := fmt.Sprintf(`nodes:
  - {server_id: s1, data_addr: %q, ctrl_addr: %q}
  - {server_id: s2, data_addr: %q, ctrl_addr: %q}
volumes:
  - id: v1
    size_bytes: 1048576
    replication_factor: 2
    placements:
      - {server_id: s1, replica_id: r1}
      - {server_id: s2, replica_id: r2}
`, r1Data, r1Ctrl, r2Data, r2Ctrl)
	if err := os.WriteFile(spec, []byte(body), 0o644); err != nil {
		t.Fatalf("cluster spec: %v", err)
	}
	return runG8Master(t, bins, art, "--cluster-spec", spec, "--lifecycle-store", filepath.Join(art, "master-lifecycle"),
		"--lifecycle-product-loop-interval", "200ms", "--freshness-window", "2s", "--launcher-replication-ack", "sync-quorum")
}

// waitG8Primary waits until replica serves v1 at epoch or a later one, and
// also (if set) holds.
func waitG8Primary(t *testing.T, status, replica string, epoch float64, also func() bool) {
	t.Helper()
	serves := func(b map[string]any) bool {
		h, _ := b["Healthy"].(bool)
		rid, _ := b["ReplicaID"].(string)
		e, _ := b["Epoch"].(float64)
		return h && rid == replica && e >= epoch && (also == nil || also())
	}
	if b := pollStatus(t, status, 30*time.Second, serves); !serves(b) {
		t.Fatalf("%s is not the primary of v1 at epoch %v or later; status=%v", replica, epoch, b)
	}
}

// waitG8Replica waits until the replica at status can acknowledge writes.
func waitG8Replica(t *testing.T, status string) {
	t.Helper()
	ready := func(b map[string]any) bool { return b["ReplicationRole"] == "replica_ready" }
	if b := pollStatus(t, status, 30*time.Second, ready); !ready(b) {
		t.Fatalf("the replica of v1 is not ready; status=%v", b)
	}
}

// logged reports whether p has logged s.
func (p *proc) logged(s string) bool {
	b, _ := os.ReadFile(p.logPath)
	return bytes.Contains(b, []byte(s))
}

func runG8Master(t *testing.T, bins l2bins, art string, args ...string) (*proc, string) {
	t.Helper()
	storeDir := filepath.Join(art, "master-store")
	_ = os.MkdirAll(storeDir, 0o755)
	logPath := filepath.Join(art, "master-g8.log")
	lf, err := os.Create(logPath)
	if err != nil {
		t.Fatalf("master log: %v", err)
	}
	cmd := exec.Command(bins.master, append([]string{
		"--authority-store", storeDir,
		"--listen", "127.0.0.1:0",
		"--expected-slots-per-volume", "2",
		"--t0-print-ready",
	}, args...)...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		lf.Close()
		t.Fatalf("master stdout pipe: %v", err)
	}
	cmd.Stderr = lf
	if err := cmd.Start(); err != nil {
		lf.Close()
		t.Fatalf("master start: %v", err)
	}
	p := &proc{cmd: cmd, logPath: logPath}
	t.Cleanup(func() { p.stop(t); lf.Close() })

	ready := readMasterReadyLine(t, stdout)
	return p, ready
}

func readMasterReadyLine(t *testing.T, stdout interface{ Read([]byte) (int, error) }) string {
	t.Helper()
	buf := make([]byte, 512)
	n, _ := stdout.Read(buf)
	go func() {
		for {
			b := make([]byte, 1024)
			if _, err := stdout.Read(b); err != nil {
				return
			}
		}
	}()
	var rl struct {
		Component, Phase, Addr string
	}
	if err := json.Unmarshal(buf[:n], &rl); err != nil {
		t.Fatalf("parse master ready %q: %v", buf[:n], err)
	}
	if rl.Addr == "" {
		t.Fatalf("master ready: empty addr (line=%q)", buf[:n])
	}
	return rl.Addr
}

func TestG8B_L2PrimaryKill_ReassignsAuthorityToReplica(t *testing.T) {
	if testing.Short() {
		t.Skip("L2 subprocess failover test; -short skip")
	}
	bins := buildG54Binaries(t)
	art := t.TempDir()

	r1Data, r1Status := pickAddr(t), pickAddr(t)
	r2Data, r2Status := pickAddr(t), pickAddr(t)
	r1Ctrl, r2Ctrl := pickAddr(t), pickAddr(t)
	master, masterAddr := startG8FailoverMaster(t, bins, art, r1Data, r1Ctrl, r2Data, r2Ctrl)

	r1 := startG54Volume(t, bins, art, volOpts{
		masterAddr: masterAddr,
		serverID:   "s1", replicaID: "r1",
		dataAddr: r1Data, ctrlAddr: r1Ctrl,
		statusAddr:  r1Status,
		durableRoot: filepath.Join(art, "r1-store"),
		logTag:      "g8-r1", replicationAck: "sync-quorum",
	})
	_ = startG54Volume(t, bins, art, volOpts{
		masterAddr: masterAddr,
		serverID:   "s2", replicaID: "r2",
		dataAddr: r2Data, ctrlAddr: r2Ctrl,
		statusAddr:  r2Status,
		durableRoot: filepath.Join(art, "r2-store"),
		logTag:      "g8-r2", replicationAck: "sync-quorum",
	})

	waitG8Primary(t, r1Status, "r1", 1, func() bool { return master.logged("creation complete") })
	r2Initial := pollStatus(t, r2Status, 10*time.Second, func(b map[string]any) bool {
		_, ok := b["Healthy"]
		return ok
	})
	if r2Initial == nil {
		t.Fatal("r2: no initial status response")
	}
	if h, _ := r2Initial["Healthy"].(bool); h {
		t.Fatalf("r2 must not be primary before r1 kill; status=%v", r2Initial)
	}

	r1.stop(t)

	waitG8Primary(t, r2Status, "r2", 2, nil)
}

func TestG8B_L2PrimaryKill_NewPrimaryReadsAcknowledgedISCSIWrite(t *testing.T) {
	if testing.Short() {
		t.Skip("L2 subprocess failover data-continuity test; -short skip")
	}
	bins := buildG54Binaries(t)
	art := t.TempDir()

	iqn := "iqn.2026-05.example.g8:v1"
	r1Data, r1Status, r1Iscsi := pickAddr(t), pickAddr(t), pickAddr(t)
	r2Data, r2Status, r2Iscsi := pickAddr(t), pickAddr(t), pickAddr(t)
	r1Ctrl, r2Ctrl := pickAddr(t), pickAddr(t)
	master, masterAddr := startG8FailoverMaster(t, bins, art, r1Data, r1Ctrl, r2Data, r2Ctrl)

	r1 := startG54Volume(t, bins, art, volOpts{
		masterAddr: masterAddr,
		serverID:   "s1", replicaID: "r1",
		dataAddr: r1Data, ctrlAddr: r1Ctrl,
		statusAddr:  r1Status,
		iscsiAddr:   r1Iscsi,
		iscsiIQN:    iqn,
		durableRoot: filepath.Join(art, "g8b-data-r1-store"),
		logTag:      "g8b-data-r1", replicationAck: "sync-quorum",
	})
	_ = startG54Volume(t, bins, art, volOpts{
		masterAddr: masterAddr,
		serverID:   "s2", replicaID: "r2",
		dataAddr: r2Data, ctrlAddr: r2Ctrl,
		statusAddr:  r2Status,
		iscsiAddr:   r2Iscsi,
		iscsiIQN:    iqn,
		durableRoot: filepath.Join(art, "g8b-data-r2-store"),
		logTag:      "g8b-data-r2", replicationAck: "sync-quorum",
	})

	waitG8Primary(t, r1Status, "r1", 1, func() bool { return master.logged("creation complete") })

	const durableBlockSize = 4096
	payload := bytes.Repeat([]byte{0x5a}, durableBlockSize)
	copy(payload, []byte("g8-acknowledged-write-before-primary-kill"))
	c1 := dialG8Iscsi(t, r1Iscsi, iqn)
	c1.write10(t, 7, payload)
	c1.syncCache10(t) // the disk has a write cache: only a flushed write must survive its primary
	c1.close(t)

	r1.stop(t)

	waitG8Primary(t, r2Status, "r2", 2, nil)

	c2 := dialG8Iscsi(t, r2Iscsi, iqn)
	got := c2.read10(t, 7, 1, durableBlockSize)
	c2.close(t)
	if !bytes.Equal(got, payload) {
		t.Fatalf("new primary read mismatch after failover: got prefix=%x want prefix=%x", got[:32], payload[:32])
	}
}

func TestG8C_L2OldPrimaryReturn_RemainsStaleAfterFailover(t *testing.T) {
	if testing.Short() {
		t.Skip("L2 subprocess failover test; -short skip")
	}
	bins := buildG54Binaries(t)
	art := t.TempDir()

	r1Data, r1Status := pickAddr(t), pickAddr(t)
	r2Data, r2Status := pickAddr(t), pickAddr(t)
	r1Ctrl, r2Ctrl := pickAddr(t), pickAddr(t)
	master, masterAddr := startG8FailoverMaster(t, bins, art, r1Data, r1Ctrl, r2Data, r2Ctrl)
	r1Store := filepath.Join(art, "r1-store")
	r2Store := filepath.Join(art, "r2-store")

	r1 := startG54Volume(t, bins, art, volOpts{
		masterAddr: masterAddr,
		serverID:   "s1", replicaID: "r1",
		dataAddr: r1Data, ctrlAddr: r1Ctrl,
		statusAddr:  r1Status,
		durableRoot: r1Store,
		logTag:      "g8c-r1-initial", replicationAck: "sync-quorum",
	})
	_ = startG54Volume(t, bins, art, volOpts{
		masterAddr: masterAddr,
		serverID:   "s2", replicaID: "r2",
		dataAddr: r2Data, ctrlAddr: r2Ctrl,
		statusAddr:  r2Status,
		durableRoot: r2Store,
		logTag:      "g8c-r2", replicationAck: "sync-quorum",
	})

	waitG8Primary(t, r1Status, "r1", 1, func() bool { return master.logged("creation complete") })
	r1.stop(t)

	waitG8Primary(t, r2Status, "r2", 2, nil)

	r1ReturnStatus := pickAddr(t)
	_ = startG54Volume(t, bins, art, volOpts{
		masterAddr: masterAddr,
		serverID:   "s1", replicaID: "r1",
		dataAddr: r1Data, ctrlAddr: r1Ctrl,
		statusAddr:  r1ReturnStatus,
		durableRoot: r1Store,
		logTag:      "g8c-r1-return", replicationAck: "sync-quorum",
	})

	// The master has told the returned r1 of r2's line once r1 shows its epoch.
	r1Returned := pollStatus(t, r1ReturnStatus, 30*time.Second, func(b map[string]any) bool {
		epoch, _ := b["Epoch"].(float64)
		return epoch >= 2
	})
	if epoch, _ := r1Returned["Epoch"].(float64); epoch < 2 {
		t.Fatalf("returned r1 did not learn of r2's line; status=%v", r1Returned)
	}
	if h, _ := r1Returned["Healthy"].(bool); h {
		t.Fatalf("returned old primary must remain stale/non-Healthy after r2 failover; status=%v", r1Returned)
	}

	waitG8Primary(t, r2Status, "r2", 2, nil)
}
