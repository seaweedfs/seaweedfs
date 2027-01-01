//go:build subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestFencingRoundHealContinuesThePrimary runs the heal of a failed fencing
// round through the production binaries: an RF3 sync-quorum volume whose
// primary r1 stops long enough to be judged lost. The fencing round reaches
// r2, but r3 cannot make its floor durable (a regular file stands where its
// durable root was, so the floor record write fails with ENOTDIR, root too),
// so it does not answer: one fenced survivor, two needed, nothing is
// published, and r1 does not answer the heal. When r1 resumes, the master
// continues it at the epoch of the round on its own evidence; a write after that reads back
// with the one before it.
func TestFencingRoundHealContinuesThePrimary(t *testing.T) { fencingRoundHeal(t, false, "dual-lane") }

// TestFencingRoundSurvivorRejoins is the same scenario carried one step
// further: once r3 can persist again, both replicas serve r1 as healthy
// peers of the primary, even across a short host scheduling pause (at the
// epoch of the heal, or later when the pause made the gate fence r1 once more).
func TestFencingRoundSurvivorRejoins(t *testing.T) { fencingRoundHeal(t, true, "dual-lane") }

// TestFencingRoundLegacyRejoinLeavesTheSurvivorDegraded runs the rejoin in
// the default recovery mode (legacy), which refuses a rebuild: r3, which
// missed B while it could not persist, needs one to rejoin, so r1 refuses it
// (legacy_rebuild_refused) and keeps serving with r2, and r3 serves nothing.
func TestFencingRoundLegacyRejoinLeavesTheSurvivorDegraded(t *testing.T) {
	fencingRoundHeal(t, true, "legacy")
}

func fencingRoundHeal(t *testing.T, rejoin bool, recoveryMode string) {
	if isWindows() {
		t.Skip("SIGSTOP: Linux only")
	}
	bins := buildG54Binaries(t)
	h := &plannedHandoffHarness{dir: t.TempDir(), t: t}
	h.masterAddr = handoffAddress(t)
	type host struct {
		id, data, ctrl, status, nvme, root string
		d                                  *daemon
		args                               []string
	}
	hosts := make([]*host, 3)
	dataAddress := handoffAddress
	if recoveryMode == "dual-lane" {
		dataAddress = handoffDualLaneAddress
	}
	var nodes, placements strings.Builder
	for i := range hosts {
		id := fmt.Sprintf("s%d", i+1)
		hosts[i] = &host{id: id, data: dataAddress(t), ctrl: handoffAddress(t), status: handoffAddress(t), nvme: handoffAddress(t), root: filepath.Join(h.dir, "vol-"+id)}
		fmt.Fprintf(&nodes, "  - server_id: %s\n    data_addr: %s\n    ctrl_addr: %s\n", id, hosts[i].data, hosts[i].ctrl)
		fmt.Fprintf(&placements, "      - server_id: %s\n        replica_id: r%d\n", id, i+1)
	}
	spec := filepath.Join(h.dir, "cluster-spec.yaml")
	if err := os.WriteFile(spec, []byte("nodes:\n"+nodes.String()+"volumes:\n  - id: v1\n    size_bytes: 268435456\n    replication_factor: 3\n    placements:\n"+placements.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	master := h.start(t, "blockmaster", bins.master,
		"--authority-store", filepath.Join(h.dir, "master", "authority"), "--lifecycle-store", filepath.Join(h.dir, "master", "lifecycle"),
		"--cluster-spec", spec, "--expected-slots-per-volume", "3", "--lifecycle-product-loop-interval", "200ms",
		// Keep the production default (30s). A 2s override turns a short
		// scheduling pause during rejoin into another real fencing round,
		// after which waiting for the old epoch can never succeed.
		"--launcher-replication-ack", "sync-quorum", "--listen", h.masterAddr)
	master.waitLog(t, 30*time.Second, "blockmaster: lock acquired")
	for i, b := range hosts {
		lockDir := b.root + ".locks"
		if err := os.MkdirAll(lockDir, 0o700); err != nil {
			t.Fatal(err)
		}
		b.args = []string{"--volume-lock-dir-test-only", lockDir, "--master", h.masterAddr, "--server-id", b.id, "--volume-id", "v1",
			"--replica-id", fmt.Sprintf("r%d", i+1), "--data-addr", b.data, "--ctrl-addr", b.ctrl, "--status-addr", b.status,
			"--durable-root", b.root, "--durable-impl", "walstore", "--durable-blocks", "65536", "--durable-blocksize", "4096",
			"--heartbeat-interval", "200ms", "--t1-readiness", "--replication-ack", "sync-quorum", "--recovery-mode", recoveryMode,
			"--nvme-listen", b.nvme, "--nvme-subsysnqn", plannedHandoffNQN}
		b.d = h.start(t, "blockvolume-"+b.id, bins.volume, b.args...)
		// Registered after the daemon's own cleanup, so it runs first: a
		// stopped child is resumed before it is cancelled.
		d := b.d
		t.Cleanup(func() { _ = d.proc.Signal(syscall.SIGCONT) })
	}
	r1, r2, r3 := hosts[0], hosts[1], hosts[2]
	// r3's floor fault: its durable root moved aside and a regular file put
	// at its path, so a new file under it fails with ENOTDIR (for root as
	// well); the files r3 already holds open keep working.
	aside := r3.root + ".aside"
	breakFloor := func() {
		if err := os.Rename(r3.root, aside); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(r3.root, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	healFloor := func() {
		if err := os.Remove(r3.root); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(aside, r3.root); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		if st, err := os.Stat(aside); err == nil && st.IsDir() {
			_ = os.Remove(r3.root)
			_ = os.Rename(aside, r3.root)
		}
	})

	// 1. r1 serves at epoch 1 with both replicas healthy behind it.
	h.waitPrimaryAt(t, r1.status, 1)
	waitPeersHealthy(t, r1.status, 1)
	a := bytes.Repeat([]byte{0xa1}, 4096)
	c := dialNVMe(t, r1.nvme, plannedHandoffNQN)
	c.write(t, 0, a)
	c.flush(t)
	if got := c.read(t, 0, 4096); !bytes.Equal(got, a) {
		t.Fatal("block A did not read back at epoch 1")
	}
	c.close()
	// The gate has seen both replicas ready on the stores r1 attested (its
	// probe of a ready primary logs each candidate's readiness).
	poll(t, 30*time.Second, "the gate never saw r2 and r3 ready on attested stores", func() bool {
		data, _ := os.ReadFile(master.log)
		for _, l := range strings.Split(string(data), string(rune(10))) {
			if strings.Contains(l, "promotion gate volume=v1 current=r1") && strings.Contains(l, "{r2 true") && strings.Contains(l, "{r3 true") {
				return true
			}
		}
		return false
	})

	// 2. r3 can no longer persist a floor; r1 stops: a fencing round gets
	// only r2, publishes nothing, and r1 cannot answer the heal. The round is
	// at 2, or later when the gate on a loaded host continued r1 before this.
	breakFloor()
	before := master.logSize(t)
	if err := r1.d.proc.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	round := master.fencedTooFew(t, 60*time.Second, before)
	poll(t, 30*time.Second, "the round did not ask r1", func() bool {
		return bytes.Contains(master.logFrom(before), []byte("heal: primary r1 did not answer ready"))
	})
	r3.d.waitLog(t, 30*time.Second, "fencing round=")
	healed := fmt.Sprintf("heal: continuing r1 at epoch %d", round)
	if master.has(healed) || master.has("direct_reassign") {
		t.Fatal("a line was published while the fencing round had too few survivors")
	}
	for _, b := range []*host{r2, r3} {
		if e := statusEpoch(t, b.status); e != round-1 {
			t.Fatalf("%s is at epoch %d while nothing may be published; want %d", b.id, e, round-1)
		}
	}

	// 3. r1 resumes: the remembered round heals it at the epoch of the round.
	if err := r1.d.proc.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	master.waitLog(t, 60*time.Second, healed)
	h.waitPrimaryAt(t, r1.status, round)
	if master.has("direct_reassign=r2") || master.has("direct_reassign=r3") {
		t.Fatal("a survivor was promoted instead of the heal")
	}

	// 4. A write at that epoch reads back with the one before it.
	b := bytes.Repeat([]byte{0xb2}, 4096)
	c = dialNVMe(t, r1.nvme, plannedHandoffNQN)
	c.write(t, 1, b)
	c.flush(t)
	if got := c.read(t, 0, 8192); !bytes.Equal(got, append(append([]byte(nil), a...), b...)) {
		t.Fatalf("blocks A and B did not read back at epoch %d", round)
	}
	c.close()

	if !rejoin {
		return
	}
	// 5. r3 can persist again: both replicas rejoin r1.
	healFloor()
	if recoveryMode == "legacy" {
		// r3 missed B: its rejoin needs a rebuild, which r1 refuses. r1 keeps
		// serving with r2, and r3 serves nothing.
		legacyRejoinIsRefused(t, r1.d, "r1", r1.status, "r3", "[0-9]+")
		if _, ok := statusPrimaryEpoch(r1.status); !ok {
			t.Fatal("r1 stopped serving as primary after refusing r3's rebuild")
		}
		waitRejoinConverged(t, r1.status, round, func() string {
			return "r2 log tail:\n" + r2.d.tail(40)
		}, "r2")
		c = dialNVMe(t, r1.nvme, plannedHandoffNQN)
		got := c.read(t, 0, 8192)
		c.close()
		if !bytes.Equal(got, append(append([]byte(nil), a...), b...)) {
			t.Fatal("blocks A and B did not read back on r1 after it refused r3")
		}
		staleReplicaServesNothing(t, "r3", r3.status, r3.nvme)
		if master.has("direct_reassign=r3") {
			t.Fatal("the degraded r3 was promoted")
		}
		return
	}
	// A deterministic slow-host control: longer than the former 2s test
	// window, but below the production freshness window. Do not mistake it
	// for a second primary failure. Cleanup already resumes a stopped child.
	if err := r1.d.proc.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	time.Sleep(6 * time.Second)
	if err := r1.d.proc.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	// The property is the rejoin: both replicas serve r1 as healthy peers,
	// r1 stays the primary, and nothing written is lost. The epoch is not
	// part of it: on a loaded host the resumed r1 may answer the gate's probe
	// not ready, and the gate then fences once more and continues r1 at the
	// next epoch, which is the designed answer to a primary that is not
	// ready, not a failure of the rejoin.
	epoch := waitRejoinConverged(t, r1.status, round, func() string {
		return "r2 log tail:\n" + r2.d.tail(40) + "\nr3 log tail:\n" + r3.d.tail(40)
	}, "r2", "r3")
	if epoch > round {
		t.Logf("a further fencing round continued r1 at epoch %d after the pause", epoch)
	}
	if master.has("direct_reassign=r2") || master.has("direct_reassign=r3") {
		t.Fatal("a replica was promoted instead of r1 being continued")
	}
	c = dialNVMe(t, r1.nvme, plannedHandoffNQN)
	defer c.close()
	if got := c.read(t, 0, 8192); !bytes.Equal(got, append(append([]byte(nil), a...), b...)) {
		t.Fatal("blocks A and B did not read back after the rejoin")
	}
}

// logSize is the length of the child's log so far.
func (d *daemon) logSize(t *testing.T) int64 {
	t.Helper()
	st, err := os.Stat(d.log)
	if err != nil {
		t.Fatal(err)
	}
	return st.Size()
}

// logFrom is what the child logged after the first from bytes.
func (d *daemon) logFrom(from int64) []byte {
	data, _ := os.ReadFile(d.log)
	return data[min(from, int64(len(data))):]
}

var tooFewFenced = regexp.MustCompile(`fencing round at (\d+): 1 fenced survivors, need 2`)

// fencedTooFew waits for a fencing round that got one survivor of the two it
// needs, in what blockmaster logged after the first from bytes, and returns
// the round's epoch.
func (d *daemon) fencedTooFew(t *testing.T, timeout time.Duration, from int64) uint64 {
	t.Helper()
	var epoch uint64
	poll(t, timeout, "no fencing round with one survivor", func() bool {
		m := tooFewFenced.FindSubmatch(d.logFrom(from))
		if m == nil {
			return false
		}
		epoch, _ = strconv.ParseUint(string(m[1]), 10, 64)
		return true
	})
	return epoch
}

// waitRejoinConverged polls until the primary at statusAddr is a healthy
// primary at some epoch e >= minEpoch and every replica in rids is a healthy
// peer at that same e, all read in one pass; it returns e. Reading the epoch
// once and then waiting for that exact epoch would fail if a further round
// moved it in between.
// On failure it reports the last answer and dump(), the replicas' own logs:
// the primary's answer alone cannot tell a replica that never caught up from
// one that never answered.
func waitRejoinConverged(t *testing.T, statusAddr string, minEpoch uint64, dump func() string, rids ...string) uint64 {
	t.Helper()
	c := &http.Client{Timeout: 5 * time.Second}
	get := func(path string) []byte {
		resp, err := c.Get("http://" + statusAddr + path)
		if err != nil {
			return nil
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return b
	}
	var last string
	for end := time.Now().Add(120 * time.Second); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		var st struct{ Epoch uint64 }
		sb := get("/status?volume=v1")
		if json.Unmarshal(sb, &st) != nil || st.Epoch < minEpoch || !statusPrimary(sb, st.Epoch) {
			last = string(sb)
			continue
		}
		pb := get("/status/peers?volume=v1")
		last = string(pb)
		var ps struct {
			Peers []struct {
				ReplicaID string
				State     string
				Epoch     uint64
			}
		}
		if json.Unmarshal(pb, &ps) != nil {
			continue
		}
		healthy := map[string]bool{}
		for _, p := range ps.Peers {
			if p.State == "healthy" && p.Epoch == st.Epoch {
				healthy[p.ReplicaID] = true
			}
		}
		all := true
		for _, r := range rids {
			all = all && healthy[r]
		}
		if all {
			return st.Epoch
		}
	}
	t.Fatalf("the primary and %v never converged on one epoch >= %d; last answer: %s\n%s", rids, minEpoch, last, dump())
	return 0
}

// statusEpoch is the epoch a host's /status reports.
func statusEpoch(t *testing.T, statusAddr string) uint64 {
	t.Helper()
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get("http://" + statusAddr + "/status?volume=v1")
	if err != nil {
		t.Fatalf("status %s: %v", statusAddr, err)
	}
	defer resp.Body.Close()
	var st struct{ Epoch uint64 }
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatalf("status %s: %v", statusAddr, err)
	}
	return st.Epoch
}

// waitPeersHealthy waits until the primary's /status/peers lists r2 and r3
// healthy at epoch: the primary ships to both and counts them again.
func waitPeersHealthy(t *testing.T, statusAddr string, epoch uint64) {
	t.Helper()
	c := &http.Client{Timeout: 5 * time.Second}
	var last string
	end := time.Now().Add(90 * time.Second)
	for time.Now().Before(end) {
		if resp, err := c.Get("http://" + statusAddr + "/status/peers?volume=v1"); err == nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			resp.Body.Close()
			last = string(body)
			var st struct {
				Peers []struct {
					ReplicaID string
					State     string
					Epoch     uint64
				}
			}
			if json.Unmarshal(body, &st) == nil {
				healthy := map[string]bool{}
				var states []string
				for _, p := range st.Peers {
					states = append(states, fmt.Sprintf("%s=%s@%d", p.ReplicaID, p.State, p.Epoch))
					if p.State == "healthy" && p.Epoch == epoch {
						healthy[p.ReplicaID] = true
					}
				}
				last = strings.Join(states, ", ")
				if healthy["r2"] && healthy["r3"] {
					return
				}
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("the primary's peers never were r2 and r3 healthy at epoch %d; last: %s", epoch, last)
}
