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
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// rf3Host is one blockvolume of an RF3 sync-quorum cluster.
type rf3Host struct {
	id, rid, data, ctrl, status, nvme, root string
	d                                       *daemon
	args                                    []string
}

// rf3Cluster is an RF3 sync-quorum volume v1 on three blockvolumes and one
// blockmaster, production binaries.
type rf3Cluster struct {
	t      *testing.T
	h      *plannedHandoffHarness
	bins   l2bins
	master *daemon
	hosts  []*rf3Host
}

// startRF3SyncQuorum starts the cluster in recoveryMode ("legacy", the
// default, refuses a rebuild; "dual-lane" rebuilds, on the data port + 1).
// Ports are random loopback ones, or consecutive ones from
// SWB_SF_PORT_BASE + offset (at most 20) when the host reserves a range for
// these tests.
func startRF3SyncQuorum(t *testing.T, offset int, recoveryMode string) *rf3Cluster {
	t.Helper()
	nextPort := handoffAddress
	dataPort := handoffAddress
	if recoveryMode == "dual-lane" {
		dataPort = handoffDualLaneAddress
	}
	if base, err := strconv.Atoi(os.Getenv("SWB_SF_PORT_BASE")); err == nil && base > 0 {
		n := base + offset
		nextPort = func(*testing.T) string { n++; return fmt.Sprintf("127.0.0.1:%d", n-1) }
		dataPort = func(*testing.T) string { n += 2; return fmt.Sprintf("127.0.0.1:%d", n-2) } // n-1 for the dual-lane listener
	}
	c := &rf3Cluster{t: t, bins: buildG54Binaries(t), h: &plannedHandoffHarness{dir: t.TempDir(), t: t}}
	c.h.masterAddr = nextPort(t)
	c.hosts = make([]*rf3Host, 3)
	var nodes, placements strings.Builder
	for i := range c.hosts {
		id := fmt.Sprintf("s%d", i+1)
		c.hosts[i] = &rf3Host{id: id, rid: fmt.Sprintf("r%d", i+1), data: dataPort(t), ctrl: nextPort(t), status: nextPort(t), nvme: nextPort(t), root: filepath.Join(c.h.dir, "vol-"+id)}
		fmt.Fprintf(&nodes, "  - server_id: %s\n    data_addr: %s\n    ctrl_addr: %s\n", id, c.hosts[i].data, c.hosts[i].ctrl)
		fmt.Fprintf(&placements, "      - server_id: %s\n        replica_id: %s\n", id, c.hosts[i].rid)
	}
	spec := filepath.Join(c.h.dir, "cluster-spec.yaml")
	if err := os.WriteFile(spec, []byte("nodes:\n"+nodes.String()+"volumes:\n  - id: v1\n    size_bytes: 268435456\n    replication_factor: 3\n    placements:\n"+placements.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	c.master = c.h.start(t, "blockmaster", c.bins.master,
		"--authority-store", filepath.Join(c.h.dir, "master", "authority"), "--lifecycle-store", filepath.Join(c.h.dir, "master", "lifecycle"),
		"--cluster-spec", spec, "--expected-slots-per-volume", "3", "--lifecycle-product-loop-interval", "200ms",
		"--freshness-window", "2s", "--launcher-replication-ack", "sync-quorum", "--listen", c.h.masterAddr)
	c.master.waitLog(t, 30*time.Second, "blockmaster: lock acquired")
	for _, b := range c.hosts {
		lockDir := b.root + ".locks"
		if err := os.MkdirAll(lockDir, 0o700); err != nil {
			t.Fatal(err)
		}
		b.args = []string{"--volume-lock-dir-test-only", lockDir, "--master", c.h.masterAddr, "--server-id", b.id, "--volume-id", "v1",
			"--replica-id", b.rid, "--data-addr", b.data, "--ctrl-addr", b.ctrl, "--status-addr", b.status,
			"--durable-root", b.root, "--durable-impl", "walstore", "--durable-blocks", "65536", "--durable-blocksize", "4096",
			"--heartbeat-interval", "200ms", "--t1-readiness", "--replication-ack", "sync-quorum",
			"--nvme-listen", b.nvme, "--nvme-subsysnqn", plannedHandoffNQN, "--recovery-mode", recoveryMode}
		b.d = c.h.start(t, "blockvolume-"+b.id, c.bins.volume, b.args...)
	}
	// A failed run says why: the tails of every process's log (the logs
	// are in the test's temporary directory, removed after it).
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		// The gate logs every tick; its lines would hide the rest.
		if data, err := os.ReadFile(c.master.log); err == nil {
			var other []string
			for _, l := range strings.Split(string(data), "\n") {
				if l != "" && !strings.Contains(l, "promotion gate volume=") {
					other = append(other, l)
				}
			}
			if len(other) > 60 {
				other = other[len(other)-60:]
			}
			t.Logf("blockmaster log (last 60 lines other than the gate's):\n%s", strings.Join(other, "\n"))
		}
		t.Logf("blockmaster log tail:\n%s", c.master.tail(10))
		for _, b := range c.hosts {
			t.Logf("%s log tail:\n%s", b.rid, b.d.tail(40))
		}
	})
	return c
}

func (c *rf3Cluster) others(p *rf3Host) []*rf3Host {
	var out []*rf3Host
	for _, b := range c.hosts {
		if b != p {
			out = append(out, b)
		}
	}
	return out
}

// promotedAmong waits for one of cands to serve as primary at epoch.
func (c *rf3Cluster) promotedAmong(epoch uint64, cands []*rf3Host) *rf3Host {
	var got *rf3Host
	poll(c.t, 120*time.Second, fmt.Sprintf("no survivor became primary at epoch %d", epoch), func() bool {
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

// waitCreated waits for the master to end the volume's creation: before
// that, it decides no replacement, so a primary killed earlier is never
// replaced.
func (c *rf3Cluster) waitCreated(t *testing.T) {
	t.Helper()
	c.master.waitLog(t, 60*time.Second, "blockmaster: volume=v1 creation complete")
}

func (c *rf3Cluster) restart(p *rf3Host) {
	p.d = c.h.start(c.t, "blockvolume-"+p.id+"-restart", c.bins.volume, p.args...)
}

// writeUnshipped writes n blocks of fill at LBA 0 into a stopped host's own
// store with the product's WAL writer and syncs them: the state of a
// primary that made its writes durable locally and died before shipping
// them. It returns the store's end.
func (c *rf3Cluster) writeUnshipped(p *rf3Host, fill byte, n int) uint64 {
	return c.writeUnshippedTo(p, fill, n, 0)
}

// writeUnshippedTo is writeUnshipped writing at least n blocks and, past
// them, as many as it takes to end at end (0: no end).
func (c *rf3Cluster) writeUnshippedTo(p *rf3Host, fill byte, n int, end uint64) uint64 {
	c.t.Helper()
	ws, err := storage.OpenWALStore(filepath.Join(p.root, "v1.bin"))
	if err != nil {
		c.t.Fatalf("open %s's store: %v", p.rid, err)
	}
	if _, err := ws.Recover(); err != nil {
		c.t.Fatalf("recover %s's store: %v", p.rid, err)
	}
	for i := 0; ; i++ {
		if _, _, h := ws.Boundaries(); i >= n && h >= end {
			break
		}
		if _, err := ws.Write(0, bytes.Repeat([]byte{fill}, 4096)); err != nil {
			c.t.Fatalf("write %s's unshipped entry: %v", p.rid, err)
		}
	}
	if _, err := ws.Sync(); err != nil {
		c.t.Fatalf("sync %s's store: %v", p.rid, err)
	}
	_, _, head := ws.Boundaries()
	if err := ws.Close(); err != nil {
		c.t.Fatalf("close %s's store: %v", p.rid, err)
	}
	return head
}

// gateEvidence is a candidate's answer in the gate's log line: ready,
// durable end, data epoch, valid table.
type gateEvidence struct {
	ready      bool
	lsn, epoch uint64
	valid      bool
}

func parseGateEvidence(line, rid string) (gateEvidence, bool) {
	re := regexp.MustCompile(`\{` + rid + ` (true|false) (\d+) (\d+) .*? (\d+) (\d+) (true|false) (true|false) \[`)
	m := re.FindStringSubmatch(line)
	if m == nil {
		return gateEvidence{}, false
	}
	lsn, _ := strconv.ParseUint(m[3], 10, 64)
	epoch, _ := strconv.ParseUint(m[4], 10, 64)
	return gateEvidence{ready: m[1] == "true", lsn: lsn, epoch: epoch, valid: m[7] == "true"}, true
}

// evidenceBehind waits until the gate's probe of primary reads p from its
// store (a valid table) and returns p's and q's answers on that line.
func (c *rf3Cluster) evidenceBehind(primary, p, q *rf3Host) (gateEvidence, gateEvidence) {
	var pe, qe gateEvidence
	poll(c.t, 90*time.Second, "the gate never read "+p.rid+" from its store behind "+primary.rid, func() bool {
		data, _ := os.ReadFile(c.master.log)
		found := false
		for _, l := range strings.Split(string(data), "\n") {
			if !strings.Contains(l, "promotion gate volume=v1 current="+primary.rid) {
				continue
			}
			if e, ok := parseGateEvidence(l, p.rid); ok && e.valid {
				pe, found = e, true
				qe, _ = parseGateEvidence(l, q.rid)
			}
		}
		return found
	})
	return pe, qe
}

// peersHealthyWithin reports whether the primary at statusAddr lists every
// replica in rids healthy at epoch within d (waitPeersHealthyAt without the
// failure), and the last /status/peers answer.
func peersHealthyWithin(statusAddr string, epoch uint64, d time.Duration, rids ...string) (bool, string) {
	c := &http.Client{Timeout: 5 * time.Second}
	var last string
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		resp, err := c.Get("http://" + statusAddr + "/status/peers?volume=v1")
		if err != nil {
			continue
		}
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
		if json.Unmarshal(body, &st) != nil {
			continue
		}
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
			return true, last
		}
	}
	return false, last
}

// durableEndAt is the durable end (DurableLSN) the host at statusAddr reports
// for v1 once its frontier is known.
func durableEndAt(t *testing.T, statusAddr string) uint64 {
	t.Helper()
	c := &http.Client{Timeout: 5 * time.Second}
	var end uint64
	poll(t, 60*time.Second, "no known durable end at "+statusAddr, func() bool {
		resp, err := c.Get("http://" + statusAddr + "/status/durable?volume=v1")
		if err != nil {
			return false
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		var st struct {
			Volumes []struct {
				FrontierKnown bool
				DurableLSN    uint64
			}
		}
		if json.Unmarshal(body, &st) != nil || len(st.Volumes) != 1 || !st.Volumes[0].FrontierKnown {
			return false
		}
		end = st.Volumes[0].DurableLSN
		return true
	})
	return end
}

// logDecision logs the master's promotion decisions on epoch from the line
// of primary (everything but keep_current).
func (c *rf3Cluster) logDecision(primary *rf3Host, epoch uint64) {
	data, err := os.ReadFile(c.master.log)
	if err != nil {
		return
	}
	for _, l := range strings.Split(string(data), "\n") {
		if strings.Contains(l, "volume=v1") && (strings.Contains(l, fmt.Sprintf("fencing round at %d", epoch)) || strings.Contains(l, "current="+primary.rid+" ") && strings.Contains(l, "decision=")) && !strings.Contains(l, "keep_current") {
			c.t.Logf("master: %s", l)
		}
	}
}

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
//  3. While r1 is down, blocks are written at LBA 0 into r1's own store
//     and synced: the state of a primary that made its writes durable
//     locally and died before shipping them. Its end is set from B's
//     durable end as the gate reads it: equal with one (a tie), one past
//     it with two (a longer stale tail).
//  4. r1 restarts and returns as a replica of A, holding those epoch-1
//     entries.
//  5. A is killed. The epoch-3 fenced round needs both other replicas.
//     Whoever is promoted must read back B at LBA 0.
//
// In the default recovery mode (legacy) A refuses to rebuild r1, so r1
// keeps its epoch-1 entries until the gate reads them, and a run that does
// not see them fails as not reached. In dual-lane mode A may rebuild r1 to
// its own log first; such a run is skipped, never passed.
func TestSecondFailoverKeepsTheWriteAcknowledgedAtTheSameLSN(t *testing.T) {
	for i, row := range []struct {
		mode      string
		unshipped int
	}{{"legacy", 1}, {"legacy", 2}, {"dual-lane", 1}, {"dual-lane", 2}} {
		t.Run(fmt.Sprintf("%s %d unshipped", row.mode, row.unshipped), func(t *testing.T) {
			secondFailoverUnshipped(t, 20*i, row.mode, row.unshipped)
		})
	}
}

func secondFailoverUnshipped(t *testing.T, offset int, recoveryMode string, unshipped int) {
	c := startRF3SyncQuorum(t, offset, recoveryMode)

	// 1. r1 serves at epoch 1 with both replicas healthy.
	p := c.hosts[0]
	c.h.waitPrimaryAt(t, p.status, 1)
	waitPeersHealthyAt(t, p.status, 1, c.others(p)[0].rid, c.others(p)[1].rid)
	c.waitCreated(t)

	// 2. r1 is killed; A is promoted at 2 among the two survivors; B is
	// acknowledged.
	p.d.kill(t)
	a := c.promotedAmong(2, c.others(p))
	var b *rf3Host
	for _, o := range c.others(p) {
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

	// 3. r1's unshipped epoch-1 entries, ending at B's end (one) or one past
	// it (two).
	bEnd := durableEndAt(t, b.status)
	head := c.writeUnshippedTo(p, 0xee, 1, bEnd+uint64(unshipped)-1)
	t.Logf("r1's store now ends at LSN %d (unshipped epoch-1 entries; %s's durable end %d)", head, b.rid, bEnd)

	// 4. r1 returns as a replica of A. The scenario needs r1 holding an
	// epoch-1 entry at or above B's end; otherwise this run proves nothing:
	// it fails as not reached, or is skipped where a rebuild may have
	// replaced r1's log first (dual-lane).
	c.restart(p)
	pe, be := c.evidenceBehind(a, p, b)
	t.Logf("behind %s, r1 answers %+v; %s answers %+v", a.rid, pe, b.rid, be)
	if pe.epoch != 1 || pe.lsn == 0 || pe.lsn < be.lsn {
		if recoveryMode == "dual-lane" {
			t.Skipf("not reached (%s): r1 holds durable_lsn=%d at data epoch %d, rebuilt before the gate read it", recoveryMode, pe.lsn, pe.epoch)
		}
		t.Fatalf("scenario not reached: r1 holds durable_lsn=%d at data epoch %d (want an epoch-1 entry at or above %s's %d)", pe.lsn, pe.epoch, b.rid, be.lsn)
	}

	// 5. A is killed: whoever is promoted at 3 must hold B.
	a.d.kill(t)
	p3 := c.promotedAmong(3, []*rf3Host{p, b})
	t.Logf("promoted at epoch 3: %s", p3.rid)
	c.logDecision(a, 3)
	c3 := dialNVMe(t, p3.nvme, plannedHandoffNQN)
	defer c3.close()
	if got := c3.read(t, 0, len(acked)); !bytes.Equal(got, acked) {
		t.Fatalf("the write acknowledged at epoch 2 is lost on %s (LBA 0 reads %#x, want %#x)", p3.rid, got[0], acked[0])
	}
}

// TestFigureEightKeepsAnInheritedEntryAcknowledgedAfterAPromotion is Raft's
// figure 8 on RF3 sync-quorum: an entry of an earlier epoch that a primary
// inherited and acknowledged before any entry of its own epoch. Ranking
// survivors by (data epoch, end) alone does not keep it: another survivor's
// longer tail of a later, failed epoch outranks the replica that took the
// acknowledgement. The primary must write an entry of its own epoch, on K
// replicas, before it acknowledges anything.
//
//  1. r1 serves at epoch 1 and is killed; one block 0xe1 is written at LBA 0
//     into its store while it is down (unshipped, epoch 1).
//  2. Y is promoted at 2 among the other two and killed at once; two blocks
//     0x22 are written at LBA 0 into its store while it is down (unshipped,
//     epoch 2).
//  3. r1 restarts; the epoch-3 round fences r1 and Z. Once the other
//     survivor is healthy behind the epoch-3 primary (a catch-up or a
//     rebuild), LBA 0 is read and a guest Sync (no new write) is issued;
//     it must be acknowledged, so what was read is acknowledged.
//  4. The epoch-3 primary is killed and Y restarts; whoever is promoted at
//     4 must read the same bytes at LBA 0.
//
// A run in which the survivor never becomes healthy, or the Sync is not
// acknowledged, exercises no acknowledgement and fails as not reached (it
// would pass the same way with or without the fix).
func TestFigureEightKeepsAnInheritedEntryAcknowledgedAfterAPromotion(t *testing.T) {
	// The other survivor's log may have diverged from the epoch-3 primary's,
	// so it rejoins by a rebuild: dual-lane.
	c := startRF3SyncQuorum(t, 80, "dual-lane")

	// 1. r1 at epoch 1, killed, with an unshipped epoch-1 entry.
	r1 := c.hosts[0]
	c.h.waitPrimaryAt(t, r1.status, 1)
	waitPeersHealthyAt(t, r1.status, 1, c.others(r1)[0].rid, c.others(r1)[1].rid)
	c.waitCreated(t)
	r1.d.kill(t)
	t.Logf("r1's store now ends at LSN %d (one unshipped epoch-1 entry)", c.writeUnshipped(r1, 0xe1, 1))

	// 2. Y promoted at 2, killed at once, with two unshipped epoch-2 entries.
	y := c.promotedAmong(2, c.others(r1))
	var z *rf3Host
	for _, o := range c.others(r1) {
		if o != y {
			z = o
		}
	}
	y.d.kill(t)
	t.Logf("%s's store now ends at LSN %d (two unshipped epoch-2 entries)", y.rid, c.writeUnshipped(y, 0x22, 2))

	// 3. r1 restarts; the epoch-3 round fences r1 and Z.
	c.restart(r1)
	p3 := c.promotedAmong(3, []*rf3Host{r1, z})
	t.Logf("promoted at epoch 3: %s", p3.rid)
	c.logDecision(y, 3)
	var r3 *rf3Host
	for _, o := range []*rf3Host{r1, z} {
		if o != p3 {
			r3 = o
		}
	}
	// The Sync needs the other survivor healthy behind the epoch-3 primary
	// (K = 1 of 2 peers, the third is down): a catch-up, or a rebuild of a
	// survivor whose log diverged.
	if ok, last := peersHealthyWithin(p3.status, 3, 240*time.Second, r3.rid); !ok {
		t.Fatalf("scenario not reached: %s never healthy behind %s at epoch 3 in 240s (last: %.300s)", r3.rid, p3.rid, last)
	}
	cp := dialNVMe(t, p3.nvme, plannedHandoffNQN)
	read := cp.read(t, 0, 4096)
	synced := make(chan error, 1)
	go func() { synced <- cp.tryFlush() }()
	var syncErr error
	select {
	case syncErr = <-synced:
	case <-time.After(30 * time.Second):
		syncErr = fmt.Errorf("no answer in 30s")
	}
	cp.close()
	if syncErr != nil {
		t.Fatalf("scenario not reached: the epoch-3 Sync on %s was not acknowledged with %s healthy (%v)", p3.rid, r3.rid, syncErr)
	}
	t.Logf("the epoch-3 Sync on %s was acknowledged with LBA 0 = %#x (the other survivor: %s)", p3.rid, read[0], r3.rid)

	// 4. The epoch-3 primary is killed and Y restarts: the epoch-4 primary
	// must hold what the epoch-3 Sync acknowledged.
	p3.d.kill(t)
	c.restart(y)
	p4 := c.promotedAmong(4, []*rf3Host{r3, y})
	t.Logf("promoted at epoch 4: %s", p4.rid)
	c.logDecision(p3, 4)
	c4 := dialNVMe(t, p4.nvme, plannedHandoffNQN)
	defer c4.close()
	if got := c4.read(t, 0, 4096); !bytes.Equal(got, read) {
		t.Fatalf("what the epoch-3 Sync acknowledged is lost on %s (LBA 0 reads %#x, want %#x)", p4.rid, got[0], read[0])
	}
}
