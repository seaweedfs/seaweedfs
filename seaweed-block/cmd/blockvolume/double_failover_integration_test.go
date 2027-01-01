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
	"strings"
	"testing"
	"time"
)

// TestDoubleFailoverReadsBackEveryAckedWrite runs two failovers of an RF3
// sync-quorum volume through the production binaries and reads back every
// acknowledged write on the last primary:
//
//  1. r1 serves at epoch 1; block A is written and flushed (acknowledged).
//  2. r1 is killed. The gate fences the two survivors at 2 and promotes one
//     of them (P2); block B is written and flushed on P2.
//  3. r1 restarts and rejoins P2 at epoch 2 as a healthy replica (a rebuild,
//     so every host runs --recovery-mode dual-lane). At RF3 sync_quorum a
//     fenced decision needs two survivors, so without the rejoin the second
//     failover could not be decided.
//  4. P2 is killed. The gate fences the two survivors at 3 and promotes one
//     of them (P3); block C is written and flushed on P3.
//  5. A, B and C all read back on P3.
func TestDoubleFailoverReadsBackEveryAckedWrite(t *testing.T) {
	runDoubleFailover(t, "dual-lane")
}

// TestDoubleFailoverLegacyLeavesTheOldPrimaryDegraded runs the same cluster in
// the default recovery mode (legacy), which refuses a rebuild:
//
//  1. and 2. as above: A on r1, r1 killed, a survivor promoted at 2 (P2), B
//     on P2.
//  3. r1 restarts. It needs a rebuild to rejoin P2, so P2 refuses it
//     (legacy_rebuild_refused) and lists it degraded; A and B read back on P2.
//  4. P2 is killed. r1 still answers the fencing round, so the gate decides,
//     but it promotes the replica that holds B: A and B read back there, and
//     r1, which never received B, neither serves as primary nor answers a
//     read. With r1 degraded the new primary is the only replica that can
//     acknowledge, so a write W is not acknowledged; reads continue.
func TestDoubleFailoverLegacyLeavesTheOldPrimaryDegraded(t *testing.T) {
	runDoubleFailover(t, "legacy")
}

func runDoubleFailover(t *testing.T, recoveryMode string) {
	bins := buildG54Binaries(t)
	h := &plannedHandoffHarness{dir: t.TempDir(), t: t}
	h.masterAddr = handoffAddress(t)
	type host struct {
		id, rid, data, ctrl, status, nvme, root string
		d                                       *daemon
		args                                    []string
	}
	hosts := make([]*host, 3)
	dataAddress := handoffAddress
	if recoveryMode == "dual-lane" {
		dataAddress = handoffDualLaneAddress
	}
	var nodes, placements strings.Builder
	for i := range hosts {
		id := fmt.Sprintf("s%d", i+1)
		hosts[i] = &host{id: id, rid: fmt.Sprintf("r%d", i+1), data: dataAddress(t), ctrl: handoffAddress(t), status: handoffAddress(t), nvme: handoffAddress(t), root: filepath.Join(h.dir, "vol-"+id)}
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
			"--heartbeat-interval", "200ms", "--t1-readiness", "--replication-ack", "sync-quorum", "--recovery-mode", recoveryMode,
			"--nvme-listen", b.nvme, "--nvme-subsysnqn", plannedHandoffNQN}
		b.d = h.start(t, "blockvolume-"+b.id, bins.volume, b.args...)
	}
	rids := func(hs []*host) []string {
		var out []string
		for _, b := range hs {
			out = append(out, b.rid)
		}
		return out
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
	// gateSawReady waits until the gate's probe of a ready primary p has
	// seen both other replicas ready on the stores p attested.
	gateSawReady := func(p *host) {
		o := others(p)
		poll(t, 60*time.Second, fmt.Sprintf("the gate never saw %s and %s ready behind %s", o[0].rid, o[1].rid, p.rid), func() bool {
			data, _ := os.ReadFile(master.log)
			for _, l := range strings.Split(string(data), "\n") {
				if strings.Contains(l, "promotion gate volume=v1 current="+p.rid) && strings.Contains(l, "{"+o[0].rid+" true") && strings.Contains(l, "{"+o[1].rid+" true") {
					return true
				}
			}
			return false
		})
	}
	// promotedAmong waits for one of cands to serve as primary at epoch.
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
	writeAcked := func(p *host, lba uint64, fill byte) []byte {
		data := bytes.Repeat([]byte{fill}, 4096)
		c := dialNVMe(t, p.nvme, plannedHandoffNQN)
		defer c.close()
		c.write(t, lba, data)
		c.flush(t) // the acknowledgement
		return data
	}
	readBack := func(p *host, want []byte, what string) {
		c := dialNVMe(t, p.nvme, plannedHandoffNQN)
		defer c.close()
		if got := c.read(t, 0, len(want)); !bytes.Equal(got, want) {
			t.Fatalf("%s did not read back on %s", what, p.rid)
		}
	}

	// 1. r1 serves at epoch 1 with both replicas healthy; A is acknowledged.
	p1 := hosts[0]
	again := 0
	poll(t, 2*time.Minute, "s1 never became primary at epoch 1 with both replicas healthy", func() bool {
		ready := statusIsPrimaryAt(p1.status, 1)
		for _, b := range hosts {
			select {
			case <-b.d.done:
				// 75 asks for another start, for example when the master did not answer.
				if code := exitCode(b.d.err); code != 75 {
					t.Fatalf("%s exited %d in the setup; its log ends:\n%s", b.id, code, b.d.tail(40))
				}
				t.Logf("%s exited 75 in the setup, starting it again; its log ends:\n%s", b.id, b.d.tail(3))
				again++
				b.d = h.start(t, fmt.Sprintf("blockvolume-%s-again%d", b.id, again), bins.volume, b.args...)
				ready = false
			default:
			}
			if b != p1 {
				state, _ := peerStatusAt(p1.status, b.rid)
				ready = ready && state == "healthy"
			}
		}
		return ready
	})
	h.waitPrimaryAt(t, p1.status, 1)
	waitPeersHealthyAt(t, p1.status, 1, rids(others(p1))...)
	acked := writeAcked(p1, 0, 0xa1)
	readBack(p1, acked, "block A")
	gateSawReady(p1)

	// 2. r1 is killed: a survivor is promoted at 2 on a fenced round; B.
	p1.d.kill(t)
	p2 := promotedAmong(2, others(p1))
	// sync_quorum: B is acknowledged only with the other survivor counted.
	for _, b := range others(p1) {
		if b != p2 {
			waitPeersHealthyAt(t, p2.status, 2, b.rid)
		}
	}
	acked = append(acked, writeAcked(p2, 1, 0xb2)...)
	readBack(p2, acked, "blocks A and B")

	// 3. r1 restarts and rejoins P2 at epoch 2 (two survivors are needed
	// for the next fenced decision).
	p1.d = h.start(t, "blockvolume-"+p1.id+"-restart", bins.volume, p1.args...)
	if recoveryMode == "legacy" {
		legacyRejoinIsRefused(t, p2.d, p2.rid, p2.status, p1.rid, "2")
		readBack(p2, acked, "blocks A and B")
		// 4. P2 is killed. The degraded r1 still answers the fencing round,
		// so the gate decides, but it promotes the replica that holds B,
		// never r1.
		p2.d.kill(t)
		p3 := promotedAmong(3, others(p2))
		if p3 == p1 {
			t.Fatalf("the degraded %s, which never received B, was promoted at epoch 3", p1.rid)
		}
		readBack(p3, acked, "blocks A and B")
		staleReplicaServesNothing(t, p1.rid, p1.status, p1.nvme)
		// With P2 dead and r1 degraded, p3 is the only replica that can
		// acknowledge, so under sync_quorum a write W must not be
		// acknowledged within the host's I/O bound (nvmeIODeadline per
		// command): an acknowledged W would be held by one replica. The
		// refusal must be p3's answer for want of a second replica (see
		// quorumRefusal; it names r1 or the dead P2, whichever it meets
		// first), not a transport failure. W is not acknowledged,
		// so it is not required to read back.
		c := dialNVMe(t, p3.nvme, plannedHandoffNQN)
		werr := c.tryWrite(2, bytes.Repeat([]byte{0xc3}, 4096))
		if werr == nil {
			werr = c.tryFlush()
		}
		c.close()
		if werr == nil {
			t.Fatalf("write W was acknowledged on %s with %s degraded and P2 dead: one replica holds it under sync_quorum", p3.rid, p1.rid)
		}
		var witness string
		for end := time.Now().Add(5 * time.Second); witness == "" && time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
			witness = strings.TrimRight(p3.d.line("replication fan-out failed lba=2 "), "\r")
		}
		if err := quorumRefusal(werr, witness, 2, p1.rid, p2.rid); err != nil {
			t.Fatalf("write W on %s: %v", p3.rid, err)
		}
		t.Logf("write W on %s was refused: %v; %s", p3.rid, werr, witness)
		// Reads continue after the refused write.
		readBack(p3, acked, "blocks A and B after the refused write")
		return
	}
	waitPeersHealthyAt(t, p2.status, 2, rids(others(p2))...)
	gateSawReady(p2)

	// 4. P2 is killed: a survivor is promoted at 3 on a fenced round; C.
	p2.d.kill(t)
	p3 := promotedAmong(3, others(p2))
	for _, b := range others(p2) {
		if b != p3 {
			waitPeersHealthyAt(t, p3.status, 3, b.rid)
		}
	}
	acked = append(acked, writeAcked(p3, 2, 0xc3)...)

	// 5. Every acknowledged write reads back on the last primary.
	readBack(p3, acked, "blocks A, B and C")
}

// legacyRejoinIsRefused checks a legacy rejoin: the primary logs that the
// replica needs a rebuild at an epoch matching epochPattern and refuses it
// with the typed reason (/status/peers has no reason field), and lists it
// degraded. The log line is matched whole: operators are told to look for
// it, so rewording it must change this test.
func legacyRejoinIsRefused(t *testing.T, primary *daemon, primaryRID, primaryStatus, rid, epochPattern string) {
	t.Helper()
	line := strings.TrimRight(primary.waitLog(t, 120*time.Second, "adapter: replica "+rid+" needs a rebuild at epoch="), "\r")
	want := regexp.MustCompile(`adapter: replica ` + regexp.QuoteMeta(rid) + ` needs a rebuild at epoch=` + epochPattern + ` EV=[0-9]+; refused: legacy_rebuild_refused$`)
	if !want.MatchString(line) {
		t.Fatalf("%s did not refuse the rebuild %s needs with the documented line; got %q, want a match of %s", primaryRID, rid, line, want)
	}
	t.Logf("refusal line: %s", line)
	poll(t, 30*time.Second, fmt.Sprintf("%s never listed %s degraded with RebuildRefused=legacy_rebuild_refused after refusing its rebuild", primaryRID, rid), func() bool {
		state, refused := peerStatusAt(primaryStatus, rid)
		return state == "degraded" && refused == "legacy_rebuild_refused"
	})
}

// staleReplicaServesNothing checks that a replica left degraded neither
// serves as primary nor answers an NVMe read.
func staleReplicaServesNothing(t *testing.T, rid, statusAddr, nvmeAddr string) {
	t.Helper()
	if epoch, ok := statusPrimaryEpoch(statusAddr); ok {
		t.Fatalf("the stale replica %s serves as primary at epoch %d", rid, epoch)
	}
	if c, err := dialNVMeErr(nvmeAddr, plannedHandoffNQN); err == nil {
		data, rerr := c.tryRead(0, 4096)
		c.close()
		if rerr == nil {
			t.Fatalf("the stale replica %s answered a read (%d bytes)", rid, len(data))
		}
	}
}

// statusPrimaryEpoch reports the epoch at which the host at statusAddr serves
// as a healthy primary (false when it does not, or is unreachable).
func statusPrimaryEpoch(statusAddr string) (uint64, bool) {
	resp, err := (&http.Client{Timeout: 2 * time.Second}).Get("http://" + statusAddr + "/status?volume=v1")
	if err != nil {
		return 0, false
	}
	defer resp.Body.Close()
	var st struct {
		Epoch         uint64
		Healthy       bool
		AuthorityRole string
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&st) != nil || !st.Healthy || st.AuthorityRole != "primary" {
		return 0, false
	}
	return st.Epoch, true
}

// peerStatusAt returns the state and the rebuild refusal the primary at
// statusAddr lists for rid (both "" when it is not listed or the primary
// does not answer).
func peerStatusAt(statusAddr, rid string) (state, rebuildRefused string) {
	resp, err := (&http.Client{Timeout: 2 * time.Second}).Get("http://" + statusAddr + "/status/peers?volume=v1")
	if err != nil {
		return "", ""
	}
	defer resp.Body.Close()
	var st struct {
		Peers []struct {
			ReplicaID      string
			State          string
			RebuildRefused string
		}
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&st) != nil {
		return "", ""
	}
	for _, p := range st.Peers {
		if p.ReplicaID == rid {
			return p.State, p.RebuildRefused
		}
	}
	return "", ""
}

// statusIsPrimaryAt reports whether the host at statusAddr serves as a
// healthy primary at epoch (an unreachable host is not).
func statusIsPrimaryAt(statusAddr string, epoch uint64) bool {
	resp, err := (&http.Client{Timeout: 2 * time.Second}).Get("http://" + statusAddr + "/status?volume=v1")
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return statusPrimary(b, epoch)
}

// waitPeersHealthyAt waits until the primary's /status/peers lists every
// replica in rids healthy at epoch: the primary ships to them and counts them.
func waitPeersHealthyAt(t *testing.T, statusAddr string, epoch uint64, rids ...string) {
	t.Helper()
	c := &http.Client{Timeout: 5 * time.Second}
	var last string
	end := time.Now().Add(120 * time.Second)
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
				for _, p := range st.Peers {
					if p.State == "healthy" && p.Epoch == epoch {
						healthy[p.ReplicaID] = true
					}
				}
				all := true
				for _, r := range rids {
					all = all && healthy[r]
				}
				if all {
					return
				}
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("the primary at %s never had %v healthy at epoch %d; last: %s", statusAddr, rids, epoch, last)
}
