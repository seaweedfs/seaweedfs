//go:build subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestRF3WipedPrimaryRefusesAndASurvivorServesItsData: the line's primary of
// an RF3 volume is answered from its own store record, never as a replica
// rebuilt from its peers. Through the production binaries:
//
//  1. r1 serves at epoch 1; block A is written and flushed (acknowledged).
//  2. r1 is killed, its state directory wiped, and it is restarted while it
//     still holds the line (inside the freshness window).
//  3. r1 exits 78 store_lost and writes nothing into its state directory:
//     it never serves its empty store.
//  4. The gate fails over to a survivor at epoch 2, and A reads back there.
func TestRF3WipedPrimaryRefusesAndASurvivorServesItsData(t *testing.T) {
	bins := buildG54Binaries(t)
	h := &plannedHandoffHarness{dir: t.TempDir(), t: t}
	h.masterAddr = handoffAddress(t)
	type host struct {
		id, rid, data, ctrl, status, nvme, root string
		d                                       *daemon
		args                                    []string
	}
	hosts := make([]*host, 3)
	var nodes, placements strings.Builder
	for i := range hosts {
		id := fmt.Sprintf("s%d", i+1)
		hosts[i] = &host{id: id, rid: fmt.Sprintf("r%d", i+1), data: handoffAddress(t), ctrl: handoffAddress(t), status: handoffAddress(t), nvme: handoffAddress(t), root: filepath.Join(h.dir, "vol-"+id)}
		fmt.Fprintf(&nodes, "  - server_id: %s\n    data_addr: %s\n    ctrl_addr: %s\n", id, hosts[i].data, hosts[i].ctrl)
		fmt.Fprintf(&placements, "      - server_id: %s\n        replica_id: %s\n", id, hosts[i].rid)
	}
	spec := filepath.Join(h.dir, "cluster-spec.yaml")
	if err := os.WriteFile(spec, []byte("nodes:\n"+nodes.String()+"volumes:\n  - id: v1\n    size_bytes: 268435456\n    replication_factor: 3\n    placements:\n"+placements.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	// A 10 s freshness window: the wiped primary's restart (step 2) asks the
	// master while it still holds the line.
	master := h.start(t, "blockmaster", bins.master,
		"--authority-store", filepath.Join(h.dir, "master", "authority"), "--lifecycle-store", filepath.Join(h.dir, "master", "lifecycle"),
		"--cluster-spec", spec, "--expected-slots-per-volume", "3", "--lifecycle-product-loop-interval", "200ms",
		"--freshness-window", "10s", "--launcher-replication-ack", "sync-quorum", "--listen", h.masterAddr)
	master.waitLog(t, 30*time.Second, "blockmaster: lock acquired")
	for _, b := range hosts {
		lockDir := b.root + ".locks"
		if err := os.MkdirAll(lockDir, 0o700); err != nil {
			t.Fatal(err)
		}
		b.args = []string{"--volume-lock-dir-test-only", lockDir, "--master", h.masterAddr, "--server-id", b.id, "--volume-id", "v1",
			"--replica-id", b.rid, "--data-addr", b.data, "--ctrl-addr", b.ctrl, "--status-addr", b.status,
			"--durable-root", b.root, "--durable-impl", "walstore", "--durable-blocks", "65536", "--durable-blocksize", "4096",
			"--heartbeat-interval", "200ms", "--t1-readiness", "--replication-ack", "sync-quorum",
			"--nvme-listen", b.nvme, "--nvme-subsysnqn", plannedHandoffNQN}
		b.d = h.start(t, "blockvolume-"+b.id, bins.volume, b.args...)
	}
	p1, survivors := hosts[0], hosts[1:]

	// 1. r1 serves with both replicas healthy; A is acknowledged, and the
	// gate has seen both survivors ready on the stores r1 attested.
	h.waitPrimaryAt(t, p1.status, 1)
	waitPeersHealthyAt(t, p1.status, 1, survivors[0].rid, survivors[1].rid)
	acked := bytes.Repeat([]byte{0xa1}, 4096)
	c := dialNVMe(t, p1.nvme, plannedHandoffNQN)
	c.write(t, 0, acked)
	c.flush(t) // the acknowledgement
	c.close()
	poll(t, 60*time.Second, "the gate never saw r2 and r3 ready behind r1", func() bool {
		data, _ := os.ReadFile(master.log)
		for _, l := range strings.Split(string(data), "\n") {
			if strings.Contains(l, "promotion gate volume=v1 current=r1") && strings.Contains(l, "{r2 true") && strings.Contains(l, "{r3 true") {
				return true
			}
		}
		return false
	})

	// 2. r1 is killed, wiped and restarted while it still holds the line.
	p1.d.kill(t)
	if err := os.RemoveAll(p1.root); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(p1.root, 0o755); err != nil {
		t.Fatal(err)
	}
	p1.d = h.start(t, "blockvolume-"+p1.id+"-wiped", bins.volume, p1.args...)

	// 3. It refuses: exit 78 store_lost, nothing written.
	err := p1.d.wait(60 * time.Second)
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 78 || !p1.d.has("store_lost") {
		t.Fatalf("the wiped primary's restart: %v, want exit 78 store_lost\n%s", err, p1.d.tail(40))
	}
	if entries, err := os.ReadDir(p1.root); err != nil || len(entries) != 0 {
		t.Fatalf("the refused primary wrote into its state directory: %v %v", entries, err)
	}

	// 4. A survivor serves at epoch 2 and A reads back there.
	var p2 *host
	poll(t, 120*time.Second, "no survivor became primary at epoch 2", func() bool {
		for _, b := range survivors {
			if statusIsPrimaryAt(b.status, 2) {
				p2 = b
				return true
			}
		}
		return false
	})
	rc := dialNVMe(t, p2.nvme, plannedHandoffNQN)
	defer rc.close()
	if got := rc.read(t, 0, len(acked)); !bytes.Equal(got, acked) {
		t.Fatalf("block A did not read back on %s", p2.rid)
	}
}
