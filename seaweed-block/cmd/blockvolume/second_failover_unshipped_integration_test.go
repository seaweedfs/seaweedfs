//go:build subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// TestSecondFailoverKeepsTheWriteAcknowledgedAtTheSameLSN: a primary's
// local writes that were never shipped must not win a later failover over
// an acknowledged write at the same LSN. RF3 sync-quorum, production
// binaries:
//
//  1. r1 serves at epoch 1 with both replicas healthy; nothing is
//     acknowledged yet.
//  2. r1 is killed. The gate fences the two survivors at 2 and promotes
//     one (A); block B is written at LBA 0 and acknowledged on A with the
//     other survivor (B).
//  3. While r1 is down, `unshipped` blocks are written at LBA 0 into r1's
//     own store and synced: the state of a primary that made its writes
//     durable locally and died before shipping them (an epoch-1 entry at
//     A's LSN, and beyond it with two).
//  4. r1 restarts and returns as a replica of A, holding those epoch-1
//     entries.
//  5. A is killed. The epoch-3 fenced round needs both other replicas.
//     Whoever is promoted must read back B at LBA 0.
func TestSecondFailoverKeepsTheWriteAcknowledgedAtTheSameLSN(t *testing.T) {
	for _, unshipped := range []int{1, 2} {
		t.Run(fmt.Sprintf("%d unshipped", unshipped), func(t *testing.T) {
			secondFailoverUnshipped(t, unshipped)
		})
	}
}

func secondFailoverUnshipped(t *testing.T, unshipped int) {
	bins := buildG54Binaries(t)
	// Ports: random loopback ones, or consecutive ones from
	// SWB_SF_PORT_BASE when the host reserves a range for this test.
	nextPort := handoffAddress
	if base, err := strconv.Atoi(os.Getenv("SWB_SF_PORT_BASE")); err == nil && base > 0 {
		n := base + 20*(unshipped-1) // each run its own 16 ports
		nextPort = func(*testing.T) string { n++; return fmt.Sprintf("127.0.0.1:%d", n-1) }
	}
	h := &plannedHandoffHarness{dir: t.TempDir(), t: t}
	h.masterAddr = nextPort(t)
	type host struct {
		id, rid, data, ctrl, status, nvme, root string
		d                                       *daemon
		args                                    []string
	}
	hosts := make([]*host, 3)
	var nodes, placements strings.Builder
	for i := range hosts {
		id := fmt.Sprintf("s%d", i+1)
		hosts[i] = &host{id: id, rid: fmt.Sprintf("r%d", i+1), data: nextPort(t), ctrl: nextPort(t), status: nextPort(t), nvme: nextPort(t), root: filepath.Join(h.dir, "vol-"+id)}
		fmt.Fprintf(&nodes, "  - server_id: %s\n    data_addr: %s\n    ctrl_addr: %s\n", id, hosts[i].data, hosts[i].ctrl)
		fmt.Fprintf(&placements, "      - server_id: %s\n        replica_id: %s\n", id, hosts[i].rid)
	}
	spec := filepath.Join(h.dir, "cluster-spec.yaml")
	if err := os.WriteFile(spec, []byte("nodes:\n"+nodes.String()+"volumes:\n  - id: v1\n    size_bytes: 268435456\n    replication_factor: 3\n    placements:\n"+placements.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	master := h.start(t, "blockmaster", bins.master,
		"--authority-store", filepath.Join(h.dir, "master", "authority"), "--lifecycle-store", filepath.Join(h.dir, "master", "lifecycle"),
		"--cluster-spec", spec, "--expected-slots-per-volume", "3", "--lifecycle-product-loop-interval", "200ms",
		"--freshness-window", "2s", "--launcher-replication-ack", "sync-quorum", "--listen", h.masterAddr)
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
	others := func(p *host) []*host {
		var out []*host
		for _, b := range hosts {
			if b != p {
				out = append(out, b)
			}
		}
		return out
	}
	promotedAmong := func(epoch uint64, cands []*host) *host {
		var got *host
		poll(t, 120*time.Second, fmt.Sprintf("no survivor became primary at epoch %d", epoch), func() bool {
			for _, b := range cands {
				if statusIsPrimaryAt(b.status, epoch) {
					got = b
					return true
				}
			}
			return false
		})
		return got
	}

	// 1. r1 serves at epoch 1 with both replicas healthy.
	p := hosts[0]
	h.waitPrimaryAt(t, p.status, 1)
	waitPeersHealthyAt(t, p.status, 1, others(p)[0].rid, others(p)[1].rid)

	// 2. r1 is killed.
	p.d.kill(t)

	// A is promoted at 2 among the two survivors; B is acknowledged.
	a := promotedAmong(2, others(p))
	var b *host
	for _, o := range others(p) {
		if o != a {
			b = o
		}
	}
	waitPeersHealthyAt(t, a.status, 2, b.rid)
	acked := bytes.Repeat([]byte{0xb2}, 4096)
	ca := dialNVMe(t, a.nvme, plannedHandoffNQN)
	ca.write(t, 0, acked)
	ca.flush(t) // the acknowledgement, counted with b
	if got := ca.read(t, 0, len(acked)); !bytes.Equal(got, acked) {
		t.Fatalf("block B did not read back on %s", a.rid)
	}
	ca.close()

	// 3. r1's unshipped epoch-1 entries, written into its store while it is
	// down: what a primary that synced locally and died before shipping holds.
	stale := bytes.Repeat([]byte{0xee}, 4096)
	ws, err := storage.OpenWALStore(filepath.Join(p.root, "v1.bin"))
	if err != nil {
		t.Fatalf("open r1's store: %v", err)
	}
	if _, err := ws.Recover(); err != nil {
		t.Fatalf("recover r1's store: %v", err)
	}
	for i := 0; i < unshipped; i++ {
		if _, err := ws.Write(0, stale); err != nil {
			t.Fatalf("write r1's unshipped entry: %v", err)
		}
	}
	if _, err := ws.Sync(); err != nil {
		t.Fatalf("sync r1's store: %v", err)
	}
	_, _, head := ws.Boundaries()
	if err := ws.Close(); err != nil {
		t.Fatalf("close r1's store: %v", err)
	}
	t.Logf("r1's store now ends at LSN %d (%d unshipped epoch-1 entries)", head, unshipped)

	// 4. r1 returns as a replica of A with its unshipped epoch-1 entries.
	// Wait until the gate's probe of A reads r1 from its store (a valid
	// table): its answer is the evidence the next decision would use. The
	// scenario needs r1 holding an epoch-1 entry at or above A's write;
	// otherwise this run proves nothing and fails as not reached.
	p.d = h.start(t, "blockvolume-"+p.id+"-restart", bins.volume, p.args...)
	ev := regexp.MustCompile(`\{` + p.rid + ` (true|false) (\d+) (\d+) .*? (\d+) (\d+) (true|false) (true|false) \[`)
	bev := regexp.MustCompile(`\{` + b.rid + ` (true|false) (\d+) (\d+) .*? (\d+) (\d+) (true|false) (true|false) \[`)
	var seen []string
	var bseen []string
	poll(t, 90*time.Second, "the gate never read r1 from its store behind "+a.rid, func() bool {
		data, _ := os.ReadFile(master.log)
		for _, l := range strings.Split(string(data), "\n") {
			if !strings.Contains(l, "promotion gate volume=v1 current="+a.rid) {
				continue
			}
			if m := ev.FindStringSubmatch(l); m != nil && m[7] == "true" {
				seen = m
				bseen = bev.FindStringSubmatch(l)
			}
		}
		return seen != nil
	})
	t.Logf("behind %s, r1 answers ready=%s durable_lsn=%s last_data_epoch=%s table_valid=%s; %s answers %v", a.rid, seen[1], seen[3], seen[4], seen[7], b.rid, bseen)
	pLSN, _ := strconv.ParseUint(seen[3], 10, 64)
	pEpoch, _ := strconv.ParseUint(seen[4], 10, 64)
	var bLSN uint64
	if bseen != nil {
		bLSN, _ = strconv.ParseUint(bseen[3], 10, 64)
	}
	if pEpoch != 1 || pLSN == 0 || pLSN < bLSN {
		t.Fatalf("scenario not reached: r1 holds durable_lsn=%d at data epoch %d (want an epoch-1 entry at or above %s's %d)", pLSN, pEpoch, b.rid, bLSN)
	}

	// 5. A is killed: whoever is promoted at 3 must hold B.
	a.d.kill(t)
	p3 := promotedAmong(3, []*host{p, b})
	t.Logf("promoted at epoch 3: %s", p3.rid)
	if data, err := os.ReadFile(master.log); err == nil {
		for _, l := range strings.Split(string(data), "\n") {
			if strings.Contains(l, "volume=v1") && (strings.Contains(l, "fencing round at 3") || strings.Contains(l, "current="+a.rid+" ") && strings.Contains(l, "decision=")) && !strings.Contains(l, "keep_current") {
				t.Logf("master: %s", l)
			}
		}
	}
	c3 := dialNVMe(t, p3.nvme, plannedHandoffNQN)
	defer c3.close()
	if got := c3.read(t, 0, len(acked)); !bytes.Equal(got, acked) {
		t.Fatalf("the write acknowledged at epoch 2 is lost on %s (LBA 0 reads %#x, want %#x)", p3.rid, got[0], acked[0])
	}
}
