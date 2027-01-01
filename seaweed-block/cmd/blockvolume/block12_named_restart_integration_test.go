//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The restart rows of a NAMED volume, against a real filer, by the real
// binaries, with NO MASTER PROCESS AT ALL (none is started here; a listener
// stands where this harness would put one and counts).

// namedProc is one named volume n1, created by the real command, and what a
// test needs to start its process and look at its record.
type namedProc struct {
	h           *plannedHandoffHarness
	env         *handoffEnv
	cat         *chunkstore.BCatalog
	client      *chunkstore.SWFS
	id          layout.VolumeID
	at          string // the created (id, generation)
	base, locks string
	masterConns *atomic.Int64
}

// bvAddrs are one process's listen addresses.
type bvAddrs struct{ data, ctrl, status, nvme string }

func newNamedProc(t *testing.T) *namedProc {
	t.Helper()
	return newNamedProcOn(t, startWorkspaceWeed(t))
}

// newNamedProcWithFaults is newNamedProc behind the fault front of the store:
// the front acts on the record of n1 (its updates and its reads).
func newNamedProcWithFaults(t *testing.T) (*namedProc, *faultFiler) {
	t.Helper()
	return newNamedProcWithFaultsOf(t, false)
}

func newNamedProcWithFaultsOf(t *testing.T, large bool) (*namedProc, *faultFiler) {
	t.Helper()
	if testListenHost() != "127.0.0.1" {
		t.Fatal("the filer front requires loopback")
	}
	var f *faultFiler
	cluster := startWorkspaceWeedWith(t, t.TempDir(), w4WeedOpts{VolumeSizeLimitMB: 256, VolumeMax: 32,
		FilerBind: "127.0.0.2", FilerFront: func(c *w4WeedCluster) { f = newFaultFiler(t, c) }})
	p := newNamedProcOf(t, cluster, large)
	entry, err := layout.NamedRecordEntry("n1")
	if err != nil {
		t.Fatal(err)
	}
	f.id, f.dir, f.name = p.id, path.Join(p.env.chunkPath, layout.NamedRecordDir), entry
	return p, f
}

func newNamedProcOn(t *testing.T, cluster *w4WeedCluster) *namedProc {
	t.Helper()
	return newNamedProcOf(t, cluster, false)
}

// newNamedProcOf creates n1 with 256 MiB, or with 257 GiB if large.
func newNamedProcOf(t *testing.T, cluster *w4WeedCluster, large bool) *namedProc {
	t.Helper()
	h := newPlannedHandoffHarness(t)
	env := &handoffEnv{h: h, cluster: cluster, chunkPath: fmt.Sprintf("/named-%d", time.Now().UnixNano())}
	ln, err := net.Listen("tcp", h.masterAddr)
	if err != nil {
		t.Fatalf("the listener where a master would stand: %v", err)
	}
	conns := &atomic.Int64{}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			conns.Add(1)
			_ = c.Close()
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	// The invocations are literal for the CLI's argument guard.
	var out, errOut string
	var code int
	poll(t, time.Minute, "the store never answered named-create", func() bool {
		if large {
			out, errOut, code = env.h.run(t, "ops", "chunk", "named-create", "--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--name", "n1", "--size-bytes", "275951648768")
		} else {
			out, errOut, code = env.h.run(t, "ops", "chunk", "named-create", "--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--name", "n1", "--size-bytes", "268435456")
		}
		// It sent nothing, so the same command can be tried again.
		return !strings.Contains(out, `"code":"store_sync_unknown"`)
	})
	var created map[string]any
	_ = json.Unmarshal([]byte(out), &created)
	if code != 0 || created["outcome"] != "CREATED" {
		t.Fatalf("named-create: exit %d: %s %s", code, out, errOut)
	}
	id, err := layout.ParseVolumeID(created["id"].(string))
	if err != nil {
		t.Fatal(err)
	}
	p := &namedProc{h: h, env: env, id: id, at: id.String() + ",1", masterConns: conns,
		base: filepath.Join(h.dir, "named-root"), locks: filepath.Join(h.dir, "named-locks")}
	for _, d := range []string{p.base, p.locks} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	p.client = env.cluster.client(t, env.chunkPath)
	if p.cat, err = chunkstore.NewBCatalog(p.client, p.client, env.chunkPath); err != nil {
		t.Fatal(err)
	}
	return p
}

func (p *namedProc) own() bvAddrs {
	return bvAddrs{data: p.h.dataAddr, ctrl: p.h.ctrlAddr, status: p.h.statusAddr, nvme: p.h.nvmeAddr}
}

// args is a named process's command line: server and root say which host it
// plays; no master address is given (the flag is refused beside the name).
func (p *namedProc) args(server, root string, a bvAddrs, extra ...string) []string {
	return append([]string{"--volume-lock-dir-test-only", p.locks, "--named-volume", "n1", "--at", p.at,
		"--server-id", server, "--replica-id", "r1",
		"--data-addr", a.data, "--ctrl-addr", a.ctrl, "--status-addr", a.status,
		"--durable-root", root, "--durable-impl", "walstore-chunk",
		"--chunk-filer", p.env.cluster.filerGRPC, "--chunk-path", p.env.chunkPath, "--chunk-control-endpoint",
		"--nvme-listen", a.nvme, "--nvme-subsysnqn", plannedHandoffNQN}, extra...)
}

func (p *namedProc) record(t *testing.T) layout.Head {
	t.Helper()
	_, rec, err := p.cat.OpenNamed(context.Background(), "n1")
	if err != nil {
		t.Fatalf("the record of n1: %v", err)
	}
	return rec
}

// storeBack waits until the record can be read again through this test's
// own client (a store that returned behind the fault front: the front's
// connection to it is retried on its own schedule).
func (p *namedProc) storeBack(t *testing.T) {
	t.Helper()
	ctx, cancel := waits.Deadline(t, context.Background(), 90*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "the record of n1 is readable again", 200*time.Millisecond, func(ctx context.Context) (bool, error) {
		_, _, err := p.cat.OpenNamed(ctx, "n1")
		return err == nil, err
	}); err != nil {
		t.Fatal(err)
	}
}

// recordBytes is the record's entry as the store holds it.
func (p *namedProc) recordBytes(t *testing.T) []byte {
	t.Helper()
	entry, err := layout.NamedRecordEntry("n1")
	if err != nil {
		t.Fatal(err)
	}
	e, err := p.client.LookupEntry(context.Background(), path.Join(p.env.chunkPath, layout.NamedRecordDir), entry)
	if err != nil {
		t.Fatal(err)
	}
	return append(append([]byte(nil), e.Content...), e.Extended["swb.layout.gen"]...)
}

// scheduleOff runs a holder with no scheduled snapshot: the fault fixtures of
// the stop verdict aim at the stop's final cut, and a scheduled snapshot of the
// holder's own could take their fault or leave the final cut nothing to publish.
var scheduleOff = []string{"--chunk-snapshot-schedule", "off"}

// waitScheduledTaken waits, bounded, until the record holds a scheduled
// snapshot and no open session. A live holder's first scheduled snapshot is
// due at once after its first guest write and writes the record on its own;
// once it is taken (or the record already carries one), the holder writes no
// record of its own again before its next slot, so bytes taken after this
// stay the holder's until the test's own step.
func (p *namedProc) waitScheduledTaken(t *testing.T) map[string]uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "a scheduled snapshot taken and no session open in the record", 200*time.Millisecond, func(context.Context) (bool, error) {
		rec := p.record(t)
		if rec.Activity.Session != "" {
			return false, nil
		}
		for _, snap := range rec.Snapshots {
			if snap.Meta.Class == layout.ClassScheduled {
				return true, nil
			}
		}
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
	return scheduledSnapshots(p.record(t))
}

// scheduledSnapshots is the record's scheduled snapshots: name -> generation.
func scheduledSnapshots(rec layout.Head) map[string]uint64 {
	out := map[string]uint64{}
	for name, snap := range rec.Snapshots {
		if snap.Meta.Class == layout.ClassScheduled {
			out[name] = snap.Gen
		}
	}
	return out
}

// requireNoNewScheduled fails, named, when the record holds a scheduled
// snapshot the wait did not see: the holder's next slot fell inside the
// test's window (the 'no own write before the next slot' is a timing
// assumption), a crossed window, not a data mismatch.
func (p *namedProc) requireNoNewScheduled(t *testing.T, seen map[string]uint64) {
	t.Helper()
	for name, gen := range scheduledSnapshots(p.record(t)) {
		if g, ok := seen[name]; !ok || g != gen {
			t.Fatalf("WINDOW CROSSED (next slot): the scheduled snapshot %q (generation %d) was taken after the wait, inside the test's window", name, gen)
		}
	}
}

// headWritesOf is the lines of d's log that record a write of the record of
// volume id, of any cause, INFO or WARN.
func headWritesOf(t *testing.T, d *daemon, id layout.VolumeID) []string {
	t.Helper()
	b, err := os.ReadFile(d.log)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, line := range strings.Split(string(b), "\n") {
		if strings.Contains(line, "head_write=") && strings.Contains(line, "volume_id="+id.String()) {
			out = append(out, line)
		}
	}
	return out
}

// sessionWrites counts the lines of d's log recording a session's begin or
// commit of the record of volume id.
func sessionWrites(t *testing.T, d *daemon, id layout.VolumeID) int {
	t.Helper()
	n := 0
	for _, l := range headWritesOf(t, d, id) {
		if strings.Contains(l, "head_write=session-begin ") || strings.Contains(l, "head_write=commit ") {
			n++
		}
	}
	return n
}

// serve waits until the process d serves NVMe at addr and returns a
// connected initiator; it fails at once if d ends first.
func (p *namedProc) serve(t *testing.T, d *daemon, addr string) *nvmeInitiator {
	t.Helper()
	var c *nvmeInitiator
	poll(t, 90*time.Second, "the named volume never served NVMe", func() bool {
		select {
		case <-d.done:
			t.Fatalf("the named volume's process ended before it served (%v); its log ends:\n%s", d.err, d.tail(40))
		default:
		}
		var err error
		c, err = dialNVMeErr(addr, plannedHandoffNQN)
		return err == nil
	})
	return c
}

// serveTimed is serve with a 50 ms step, for the rows that PRINT SECONDS
// (the harness's poll steps by a whole second).
func (p *namedProc) serveTimed(t *testing.T, d *daemon, addr string) *nvmeInitiator {
	t.Helper()
	ctx, cancel := waits.Deadline(t, context.Background(), 90*time.Second)
	defer cancel()
	var c *nvmeInitiator
	err := waits.Poll(ctx, "the named volume serves NVMe", 50*time.Millisecond, func(context.Context) (bool, error) {
		select {
		case <-d.done:
			return false, fmt.Errorf("the named volume's process ended before it served (%v)", d.err)
		default:
		}
		var derr error
		c, derr = dialNVMeErr(addr, plannedHandoffNQN)
		return derr == nil, nil
	})
	if err != nil {
		t.Fatalf("%v; its log ends:\n%s", err, d.tail(40))
	}
	return c
}

func (p *namedProc) noMaster(t *testing.T) {
	t.Helper()
	if n := p.masterConns.Load(); n != 0 {
		t.Fatalf("the listener where a master would stand counted %d connections; want 0", n)
	}
}

// exited waits for d to end and returns its exit code (-1: it did not exit
// with a status).
func exited(t *testing.T, d *daemon, within time.Duration, what string) int {
	t.Helper()
	select {
	case <-d.done:
	case <-time.After(within):
		t.Fatalf("%s is still running after %s; its log ends:\n%s", what, within, d.tail(30))
	}
	var exit *exec.ExitError
	if errors.As(d.err, &exit) {
		return exit.ExitCode()
	}
	if d.err == nil {
		return 0
	}
	return -1
}

// An ORDINARY restart (a stop by signal, then a
// start) and a KILL-NINE restart of a named volume, with no master: each
// serves by rule 4 (the same --at; this copy's own restart) and the
// acknowledged block reads back. The seconds are PRINTED: from the start to
// the first served I/O (the ordinary restart), and from the kill to the
// first served I/O of the relaunch (kill-nine).
func TestBlock12Named_RestartsServeWithNoMaster(t *testing.T) {
	p := newNamedProc(t)
	a := p.own()
	block := bytes.Repeat([]byte("named-restart-ok"), 4096/16)
	vol := p.h.start(t, "named-first", p.h.volume, p.args("s1", p.base, a)...)
	c := p.serve(t, vol, a.nvme)
	c.write(t, 11, block)
	c.flush(t)
	c.close()
	if rec := p.record(t); rec.State != layout.StateLive || rec.Holder != "s1/r1" || rec.Version < layout.HeadVersion1 {
		t.Fatalf("before the stop the record is state %s holder %q version %d; want Live, s1/r1, version 1", rec.State, rec.Holder, rec.Version)
	}

	// The ordinary restart.
	vol.term(t, 60*time.Second)
	started := time.Now()
	again := p.h.start(t, "named-after-stop", p.h.volume, p.args("s1", p.base, a)...)
	c = p.serveTimed(t, again, a.nvme)
	got := c.read(t, 11, len(block))
	ordinary := time.Since(started)
	if !bytes.Equal(got, block) {
		t.Fatal("after the ordinary restart the acknowledged block does not read back")
	}
	block2 := bytes.Repeat([]byte("acked-before-k9!"), 4096/16)
	c.write(t, 12, block2)
	c.flush(t)
	c.close()
	p.noMaster(t)
	t.Logf("NAMED-RESTART: an ordinary restart with no master served its first I/O %.2f s after the start", ordinary.Seconds())

	// Kill-nine, then the relaunch (what the unit's restart does).
	killed := time.Now()
	again.kill(t)
	relaunch := p.h.start(t, "named-after-kill", p.h.volume, p.args("s1", p.base, a)...)
	c = p.serveTimed(t, relaunch, a.nvme)
	got, got2 := c.read(t, 11, len(block)), c.read(t, 12, len(block2))
	afterKill := time.Since(killed)
	c.close()
	if !bytes.Equal(got, block) || !bytes.Equal(got2, block2) {
		t.Fatal("after kill-nine and the relaunch an acknowledged block does not read back")
	}
	if rec := p.record(t); rec.State != layout.StateLive || rec.Holder != "s1/r1" {
		t.Fatalf("the record after the relaunch: state %s holder %q; want Live, s1/r1", rec.State, rec.Holder)
	}
	p.noMaster(t)
	t.Logf("NAMED-KILL9: kill -9 at t0; the relaunch (the same --at, no master) served its first I/O at t0 + %.2f s; both acknowledged blocks read back", afterKill.Seconds())
}

// While a named volume's process serves:
//   - a SECOND PROCESS ON THE SAME HOST AND ROOT is refused before any record
//     write and never serves;
//   - a SECOND HOST (another server id, its own empty root) started at the
//     same --at over the LIVE record is refused before any write, for good
//     (exit 78), and creates nothing local.
//
// The record's bytes do not change through either, and the holder goes on
// serving.
func TestBlock12NamedAttack_SecondProcessAndSecondHostOverALiveRecord(t *testing.T) {
	p := newNamedProc(t)
	a := p.own()
	block := bytes.Repeat([]byte("the-holder-keeps"), 4096/16)
	vol := p.h.start(t, "named-holder", p.h.volume, p.args("s1", p.base, a)...)
	c := p.serve(t, vol, a.nvme)
	c.write(t, 5, block)
	c.flush(t)
	if rec := p.record(t); rec.State != layout.StateLive || rec.Holder != "s1/r1" {
		t.Fatalf("the record while the holder serves: state %s holder %q", rec.State, rec.Holder)
	}
	// The holder writes its record on its own while it serves (its first
	// scheduled snapshot, right after the first guest write): the bytes are
	// taken once that is in the record. After each attack the record stays
	// under the holder's CLAIM, any session open in it was begun in the
	// holder's own log (the second process has the same server and replica
	// ids: the holder field proves nothing between the two), and its bytes are
	// unchanged (a foreign write keeping all of that is seen only by them).
	sched := p.waitScheduledTaken(t)
	before := p.recordBytes(t)
	claim := p.record(t).ClaimID
	holderOwns := func(what string) {
		t.Helper()
		rec := p.record(t)
		if rec.ClaimID != claim || rec.State != layout.StateLive || rec.Holder != "s1/r1" {
			t.Fatalf("%s: the record is under claim %q, state %s, holder %q; want the holder's claim %q, Live, s1/r1", what, rec.ClaimID, rec.State, rec.Holder, claim)
		}
		if s := rec.Activity.Session; s != "" && !vol.has(fmt.Sprintf("session=%q", s)) {
			t.Fatalf("%s: the record's open session %q was not begun in the holder's log", what, s)
		}
		// A foreign write keeping the claim, the state and the holder and
		// leaving no open session is seen only by the bytes.
		p.requireNoNewScheduled(t, sched)
		if !bytes.Equal(p.recordBytes(t), before) {
			t.Fatalf("%s: the record's bytes changed though it stayed under the holder's claim", what)
		}
	}
	other := func() bvAddrs {
		return bvAddrs{data: handoffAddress(t), ctrl: handoffAddress(t), status: handoffAddress(t), nvme: handoffAddress(t)}
	}

	// The same host, the same root: a second process.
	b := other()
	second := p.h.start(t, "named-second-process", p.h.volume, p.args("s1", p.base, b)...)
	if code := exited(t, second, 90*time.Second, "the second process on the same host and root"); code != 1 || !second.has("named_open_failed") || !second.has("already has a live process on this host") {
		t.Fatalf("the second process on the same root ended with %d; want exit 1 named_open_failed, refused for the live process on this host; its log ends:\n%s", code, second.tail(20))
	}
	if _, err := dialNVMeErr(b.nvme, plannedHandoffNQN); err == nil {
		t.Fatal("the second process on the same root served NVMe")
	}
	// Its log records no write of this record at all, of any cause, INFO or
	// WARN (an unknown outcome is logged as WARN); the holder's own claim
	// in its log shows the check reads the right lines.
	if w := headWritesOf(t, second, p.id); len(w) != 0 {
		t.Fatalf("the second process on the same root wrote the record: %q", w)
	}
	claimed := false
	for _, l := range headWritesOf(t, vol, p.id) {
		claimed = claimed || strings.Contains(l, "head_write=claim")
	}
	if !claimed {
		t.Fatal("the holder's log records no claim of the record: the check of the second process's log reads nothing")
	}
	holderOwns("after the second process on the same root")

	// Another host: its own server id, lock directory and empty root, the same
	// --at. A process takes its host's lock before it reads the record, so with
	// the first host's directory the lock would answer and not the record.
	otherRoot := filepath.Join(p.h.dir, "another-host-root")
	if err := os.MkdirAll(otherRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	h2, there := other(), *p
	there.locks = filepath.Join(p.h.dir, "another-host-locks")
	if err := os.MkdirAll(there.locks, 0o700); err != nil {
		t.Fatal(err)
	}
	host2 := p.h.start(t, "named-second-host", p.h.volume, there.args("s2", otherRoot, h2)...)
	if code := exited(t, host2, 90*time.Second, "the second host over the Live record"); code != 78 || !host2.has("named_open_refused") {
		t.Fatalf("the second host over the Live record ended with %d; want exit 78 named_open_refused; its log ends:\n%s", code, host2.tail(20))
	}
	// Nothing of the volume is created on the refused host: the only thing
	// in its root is the process's own exit record (.last-exit-*.json).
	es, err := os.ReadDir(otherRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range es {
		if e.IsDir() || !strings.HasPrefix(e.Name(), ".last-exit-") {
			t.Fatalf("the refused second host left %q in its root; want nothing but its exit record", e.Name())
		}
	}
	holderOwns("after the refused second host")

	// The holder goes on serving.
	select {
	case <-vol.done:
		t.Fatalf("the holder ended (%v); its log ends:\n%s", vol.err, vol.tail(30))
	default:
	}
	c.write(t, 6, block)
	c.flush(t)
	if got := c.read(t, 5, len(block)); !bytes.Equal(got, block) {
		t.Fatal("the holder's block does not read back after the two refused starts")
	}
	c.close()
	p.noMaster(t)
	t.Logf("NAMED-ATTACK: a second process on the same root and a second host over the Live record were both refused; the record stayed under the holder's claim with only its own sessions; the holder went on serving")
}

// EVERY CUT IS ADMITTED WITH NO MASTER, the TIMER's too. A named
// volume's process with the cut timer at its real interval (5 minutes: the
// shortest the process accepts; no test build with a shorter floor exists)
// and no master: after a guest write, with NO cut command and no schedule,
// the record shows a COMMITTED cut past the write within the interval plus
// a margin. The seconds from the write are printed. (A first guest write and
// an explicit cut commit the first cut before the measured write: the quiet
// opening writes no record until a guest write; the measured cut is the timer's.)
func TestBlock12Named_TheTimerCutsWithNoMaster(t *testing.T) {
	const interval, margin = 5 * time.Minute, 90 * time.Second
	p := newNamedProc(t)
	a := p.own()
	vol := p.h.start(t, "named-timer", p.h.volume, p.args("s1", p.base, a, "--chunk-capture-interval", "5m")...)
	c := p.serve(t, vol, a.nvme)
	guestWriteAndCut(t, p, vol, c, a.status, 22)
	var attached layout.Head
	poll(t, 60*time.Second, "the attach's own first cut never appeared in the record", func() bool {
		attached = p.record(t)
		return attached.Current != nil && *attached.Current != layout.EmptyRoot
	})
	block := bytes.Repeat([]byte("cut-by-the-timer"), 4096/16)
	c.write(t, 21, block)
	c.flush(t)
	wrote := time.Now()
	var cut layout.Head
	poll(t, interval+margin, fmt.Sprintf("no committed cut past the guest's write within %s of it (the timer's interval %s plus %s)", interval+margin, interval, margin), func() bool {
		select {
		case <-vol.done:
			t.Fatalf("the process ended while the timer's cut was awaited (%v); its log ends:\n%s", vol.err, vol.tail(30))
		default:
		}
		cut = p.record(t)
		return cut.Current != nil && *cut.Current != *attached.Current && cut.Position > attached.Position
	})
	after := time.Since(wrote)
	if cut.State != layout.StateLive || cut.Holder != "s1/r1" {
		t.Fatalf("the record after the timer's cut: state %s holder %q; want Live, s1/r1", cut.State, cut.Holder)
	}
	if got := c.read(t, 21, len(block)); !bytes.Equal(got, block) {
		t.Fatal("the block does not read back after the timer's cut")
	}
	c.close()
	p.noMaster(t)
	t.Logf("NAMED-TIMER-CUT: with no master and no cut command, the timer (interval %s) committed a cut past the guest's write %.0f s after the write (position %d to %d, generation %d to %d)", interval, after.Seconds(), attached.Position, cut.Position, attached.Gen, cut.Gen)
}

// THE STORE IS AWAY AT A RESTART. A named volume's process is
// killed; the store's filer is taken away; the process is started: it
// REFUSES TO START (the restartable exit 75: it cannot read its record), it
// serves nothing, and it changes neither its local copy's directory listing
// nor, as seen once the store is back, the record. The store returns; the
// process is launched again (what the unit's restart of an exit 75 does): it
// serves by rule 4 with no master and the acknowledged block reads back.
// THE NUMBER PRINTED: the seconds from the store's return to the first served
// I/O, and WHICH it timed: the unit's restart of a process that exits while
// the store is away, NOT a live holder recovering.
func TestBlock12Named_StoreAwayAtRestartRefusesThenServes(t *testing.T) {
	p := newNamedProc(t)
	a := p.own()
	block := bytes.Repeat([]byte("kept-while-away!"), 4096/16)
	vol := p.h.start(t, "named-before", p.h.volume, p.args("s1", p.base, a)...)
	c := p.serve(t, vol, a.nvme)
	c.write(t, 31, block)
	c.flush(t)
	c.close()
	if rec := p.record(t); rec.State != layout.StateLive || rec.Holder != "s1/r1" || rec.Version < layout.HeadVersion1 {
		t.Fatalf("before the kill the record is state %s holder %q version %d; want Live, s1/r1, version 1", rec.State, rec.Holder, rec.Version)
	}
	vol.kill(t)
	before := p.recordBytes(t)
	local := func() string {
		t.Helper()
		es, err := os.ReadDir(filepath.Join(p.base, p.id.String()))
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, e := range es {
			names = append(names, e.Name())
		}
		return strings.Join(names, " ")
	}
	localBefore := local()

	// The store goes away; a start is refused, restartably.
	p.env.cluster.stopProc(t, "filer")
	away := p.h.start(t, "named-store-away", p.h.volume, p.args("s1", p.base, a)...)
	if code := exited(t, away, 120*time.Second, "the named process started with the store away"); code != 75 || !away.has("named_store_unavailable") {
		t.Fatalf("the start with the store away ended with %d; want exit 75 named_store_unavailable; its log ends:\n%s", code, away.tail(20))
	}
	if _, err := dialNVMeErr(a.nvme, plannedHandoffNQN); err == nil {
		t.Fatal("the process started with the store away served NVMe")
	}
	if got := local(); got != localBefore {
		t.Fatalf("the refused start changed the local copy's directory: %q, was %q", got, localBefore)
	}

	// The store returns; the unit's restart.
	p.env.cluster.restartProc(t, "filer")
	w4WaitTCP(t, p.env.cluster.filerGRPC, 60*time.Second)
	returned := time.Now()
	if !bytes.Equal(p.recordBytes(t), before) {
		t.Fatal("the record changed while the store was away or by the refused start")
	}
	back := p.h.start(t, "named-store-back", p.h.volume, p.args("s1", p.base, a)...)
	c = p.serveTimed(t, back, a.nvme)
	got := c.read(t, 31, len(block))
	served := time.Since(returned)
	c.close()
	if !bytes.Equal(got, block) {
		t.Fatal("after the store's return the acknowledged block does not read back")
	}
	p.noMaster(t)
	t.Logf("NAMED-STORE-AWAY: a start with the store away exits 75 named_store_unavailable and writes nothing; TIMED: THE UNIT's RESTART of that exit (not a live holder recovering): the store back at t0, the relaunch served its first I/O at t0 + %.2f s; the acknowledged block read back", served.Seconds())
}

// THE GRACEFUL STOP, with no master. SIGTERM after an
// acknowledged write: the process closes the guests, runs ONE final cut and
// exits 0; the record is LIVE and still names this copy (a stop is not a
// detach); THE WRITE IS COVERED: a cold read of the record's current image,
// from the store alone, holds the block. A restart on the same disk serves
// by rule 4 and reads it. Then a second stop with nothing new written: exit
// 0 again and the record is not written (coverage is required, not another
// write). The seconds from the signal to the exit are printed.
func TestBlock12Named_GracefulStopCoversTheAcknowledgedWrite(t *testing.T) {
	p := newNamedProc(t)
	a := p.own()
	ctx := context.Background()
	vol := p.h.start(t, "named-to-stop", p.h.volume, p.args("s1", p.base, a)...)
	c := p.serve(t, vol, a.nvme)
	block := bytes.Repeat([]byte("covered-at-stop!"), 4096/16)
	c.write(t, 51, block)
	c.flush(t)
	c.close()
	before := p.record(t)
	signalled := time.Now()
	vol.term(t, 60*time.Second)
	took := time.Since(signalled)
	if vol.err != nil || !vol.has("COVERED") {
		t.Fatalf("the stopped process ended with %v; want exit 0 and its line saying COVERED; its log ends:\n%s", vol.err, vol.tail(30))
	}
	after := p.record(t)
	if after.State != layout.StateLive || after.Holder != "s1/r1" || after.Epoch != before.Epoch {
		t.Fatalf("the record after the stop: state %s holder %q epoch %d; want LIVE, still s1/r1 at epoch %d", after.State, after.Holder, after.Epoch, before.Epoch)
	}
	ref, _, err := p.cat.OpenNamed(ctx, "n1")
	if err != nil {
		t.Fatal(err)
	}
	st, err := p.cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := layout.NewNamedReader(path.Join(p.env.chunkPath, layout.NamedObjectsDir), p.id, st.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	img, err := reader.Open(ctx, *after.Current)
	if err != nil {
		t.Fatalf("a cold open of the record's current image: %v", err)
	}
	chunkRef, zero, err := img.Resolve(ctx, 0) // block 51 is in chunk 0
	if err != nil || zero {
		t.Fatalf("the current image has no chunk 0 (zero %t): %v", zero, err)
	}
	chunk, err := reader.ReadRef(ctx, chunkRef)
	if err != nil || len(chunk) < 52*4096 || !bytes.Equal(chunk[51*4096:52*4096], block) {
		t.Fatalf("a cold read of the record's current image after the stop: %d bytes, %v; want the acknowledged block: the stop exited 0 with the write NOT covered", len(chunk), err)
	}
	again := p.h.start(t, "named-after-the-stop", p.h.volume, p.args("s1", p.base, a)...)
	c = p.serve(t, again, a.nvme)
	if got := c.read(t, 51, len(block)); !bytes.Equal(got, block) {
		t.Fatal("after the stop and a restart on the same disk the block does not read back")
	}
	c.close()
	// Nothing new written: the second stop covers by what is already
	// committed: NO NEW IMAGE (the record's current root and position are as
	// they were; the cut's own session may open and roll back, which is not
	// a commit).
	idle := p.record(t)
	again.term(t, 60*time.Second)
	last := p.record(t)
	if again.err != nil || !again.has("COVERED") || last.Current == nil || *last.Current != *idle.Current || last.Position != idle.Position || last.State != layout.StateLive {
		t.Fatalf("a stop with nothing new written ended with %v; the record's image moved %t (position %d, was %d); want exit 0, COVERED, and NO new image; its log ends:\n%s", again.err, last.Current == nil || *last.Current != *idle.Current, last.Position, idle.Position, again.tail(20))
	}
	p.noMaster(t)
	t.Logf("NAMED-STOP: SIGTERM after an acknowledged write: exit 0 %.2f s after the signal; the record stayed Live for s1/r1 (generation %d to %d) and a cold read of its current image holds the block; a second stop with nothing new committed no new image (record generation %d to %d: the cut's session opened and rolled back)", took.Seconds(), before.Gen, after.Gen, idle.Gen, last.Gen)
}

// THE EXITS OF A NAMED START, at process level, no master.
// A STALE --at (the record is Detached at another generation): exit 78, for
// good: the shipped units do not restart 78. An opening write whose RESULT IS
// UNKNOWN (the claim lands, its answer is lost, and the record cannot be
// read to settle it): exit 75, which the units restart; the restart, with
// the same --at and the store answering again, serves (the claim had landed:
// this copy's restart, rule 4) and the record names this copy.
func TestBlock12Named_TheExitsOfAStart(t *testing.T) {
	p, f := newNamedProcWithFaults(t)
	a := p.own()
	// A stale --at.
	fresh := p.at
	p.at = p.id.String() + ",9"
	stale := p.h.start(t, "named-stale-at", p.h.volume, p.args("s1", p.base, a)...)
	if code := exited(t, stale, 90*time.Second, "the named process started at a stale version"); code != 78 || !stale.has("named_open_refused") {
		t.Fatalf("a start at a stale version ended with %d; want exit 78 named_open_refused; its log ends:\n%s", code, stale.tail(20))
	}
	p.at = fresh
	born := p.recordBytes(t)

	// The claim lands, its answer is lost, the settling read gets no answer.
	f.mu.Lock()
	f.holdRdAtFault = true // the record's reads answer until the claim is sent; after it they hang
	f.mu.Unlock()
	f.arm(faultApplyLoseReply)
	began := time.Now()
	unknown := p.h.start(t, "named-unknown-claim", p.h.volume, p.args("s1", p.base, a)...)
	code := exited(t, unknown, 180*time.Second, "the named process whose opening write has an unknown result")
	took := time.Since(began)
	f.mu.Lock()
	f.holdRdAtFault = false
	f.mu.Unlock()
	f.setHoldReads(false)
	if code != 75 || !unknown.has("opening_stopped") {
		t.Fatalf("an opening write with an unknown result ended with %d; want exit 75 opening_stopped (restarted by the unit); the front saw %v; its log ends:\n%s", code, f.log(), unknown.tail(30))
	}
	if _, err := dialNVMeErr(a.nvme, plannedHandoffNQN); err == nil {
		t.Fatal("the process whose opening write was not accepted served NVMe")
	}
	landed := p.record(t)
	if bytes.Equal(p.recordBytes(t), born) || landed.State != layout.StateLive || landed.Holder != "s1/r1" {
		t.Fatalf("the claim whose answer was lost did not land (state %s holder %q): this test's fault no longer makes the case; the front saw %v", landed.State, landed.Holder, f.log())
	}
	// The unit's restart of the exit 75: the same --at, the store answers.
	again := p.h.start(t, "named-after-unknown", p.h.volume, p.args("s1", p.base, a)...)
	c := p.serve(t, again, a.nvme)
	block := bytes.Repeat([]byte("after-unknown-ok"), 4096/16)
	c.write(t, 61, block)
	c.flush(t)
	if got := c.read(t, 61, len(block)); !bytes.Equal(got, block) {
		t.Fatal("the restart after the unknown opening write does not serve")
	}
	c.close()
	if rec := p.record(t); rec.State != layout.StateLive || rec.Holder != "s1/r1" || rec.Epoch != landed.Epoch {
		t.Fatalf("the record after the restart: state %s holder %q epoch %d; want Live, s1/r1, the SAME epoch %d (a restart of this copy, not a second claim)", rec.State, rec.Holder, rec.Epoch, landed.Epoch)
	}
	p.noMaster(t)
	t.Logf("NAMED-EXITS: a stale --at exited 78 named_open_refused; an opening write whose answer was lost exited 75 opening_stopped after %.1f s with the claim landed; the restart with the same --at served at the same epoch %d", took.Seconds(), landed.Epoch)
}

// Cases a and b, at process level, no master. A graceful stop
// whose final cut does not commit says ONE OF TWO THINGS and is gone by
// itself well inside a unit's 30 s stop budget:
//
//	(a) THE STORE IS AWAY from the start of the stop: the exit line says NOT
//	    COMMITTED, PROVED; when the store is back the record's bytes are as
//	    they were;
//	(b) THE FINAL COMMIT LANDS AND ITS REPLY IS LOST (and the record cannot
//	    be read to settle it): the exit line says UNFINISHED, OUTCOME UNKNOWN,
//	    neither "aborted" nor success; the commit is in the record.
//
// In both a restart on the same disk reads the acknowledged block.
func TestBlock12Named_AStopThatDoesNotCommitSaysProvedOrUnknown(t *testing.T) {
	for _, landsUnanswered := range []bool{false, true} {
		name := map[bool]string{false: "a: the store away from the start of the stop", true: "b: the final commit lands, its reply lost"}[landsUnanswered]
		t.Run(name, func(t *testing.T) {
			p, f := newNamedProcWithFaults(t)
			a := p.own()
			vol := p.h.start(t, "named-to-stop", p.h.volume, p.args("s1", p.base, a, scheduleOff...)...)
			c := p.serve(t, vol, a.nvme)
			block := bytes.Repeat([]byte("kept-at-the-stop"), 4096/16)
			c.write(t, 71, block)
			c.flush(t)
			c.close()
			before := p.recordBytes(t)
			atArm := sessionWrites(t, vol, p.id)
			if landsUnanswered {
				f.armCommit(faultApplyLoseReply) // the final cut's commit, by kind: a session of the holder's begun before cannot take it
				f.setHoldReads(true)
			} else {
				p.env.cluster.stopProc(t, "filer")
			}
			signalled := time.Now()
			vol.term(t, 29*time.Second) // gone by itself inside the unit's stop budget
			took := time.Since(signalled)
			code := exited(t, vol, time.Second, "the stopped named process")
			var hit []aimedCommit
			if landsUnanswered {
				// Whether the fault was aimed comes before the verdict: a front
				// that saw nothing is named, not reported as a wrong exit.
				f.requireNotBlind(t, sessionWrites(t, vol, p.id)-atArm)
				hit = f.requireFinalCommitAimed(t) // the lost reply took the final cut's commit
				f.setHoldReads(false)
			} else {
				p.env.cluster.restartProc(t, "filer")
				_, port, _ := net.SplitHostPort(p.env.cluster.filerGRPC)
				w4WaitTCP(t, net.JoinHostPort("127.0.0.2", port), 60*time.Second) // the real filer behind the front
				p.storeBack(t)
			}
			after := p.record(t)
			log := vol.tail(40)
			if landsUnanswered {
				if code != 75 || !vol.has("stop_outcome_unknown") || !strings.Contains(log, "UNFINISHED, OUTCOME UNKNOWN") || strings.Contains(strings.ToLower(log), "aborted") {
					t.Fatalf("exit %d; want 75 stop_outcome_unknown saying UNFINISHED, OUTCOME UNKNOWN and never 'aborted'; the front saw %v; its log ends:\n%s", code, f.log(), log)
				}
				if after.Position <= hit[0].base || after.State != layout.StateLive || after.Holder != "s1/r1" {
					t.Fatalf("the final commit whose reply was lost (session %s) is not in the record (position %d, was %d when it began; state %s); the front saw %v", hit[0].session, after.Position, hit[0].base, after.State, f.log())
				}
			} else {
				if code != 75 || !vol.has("stop_not_committed") || !strings.Contains(log, "NOT COMMITTED, PROVED") {
					t.Fatalf("exit %d; want 75 stop_not_committed saying NOT COMMITTED, PROVED; its log ends:\n%s", code, log)
				}
				if !bytes.Equal(p.recordBytes(t), before) {
					t.Fatal("the stop with the store away changed the record")
				}
			}
			again := p.h.start(t, "named-after-the-stop", p.h.volume, p.args("s1", p.base, a, scheduleOff...)...)
			c = p.serve(t, again, a.nvme)
			if got := c.read(t, 71, len(block)); !bytes.Equal(got, block) {
				t.Fatal("after the stop that did not commit, a restart on the same disk lost the acknowledged block")
			}
			c.close()
			p.noMaster(t)
			t.Logf("NAMED-STOP-VERDICT (%s): exit %d %.1f s after the signal; the restart on the same disk read the acknowledged block", name, code, took.Seconds())
		})
	}
}

// Case c, at process level, no master. THE FINAL COMMIT IS DELAYED
// PAST THE EXIT AND RACES THE RESTART. Every send of the stop's commit is
// held on its way to the store, unapplied and unanswered (the layer sends
// it again after each step's bound: a FACT of the first run of this test,
// where one held send was followed 2 s later by a second that landed, and
// the stop rightly exited 0); the process exits at its own bound saying
// UNFINISHED, OUTCOME UNKNOWN (the record is unchanged then, which proves
// nothing). Both orders:
//
//	the commit lands BEFORE the restart's own write: the record carries it,
//	and the restart serves;
//	the commit arrives AFTER the restart's own write: it is refused on the
//	generation, and the record is the restart's.
//
// In both the acknowledged block reads back after the restart.
func TestBlock12Named_AFinalCommitDelayedPastTheExitRacesTheRestart(t *testing.T) {
	for _, commitFirst := range []bool{true, false} {
		name := map[bool]string{true: "the delayed commit lands before the restart's write", false: "the delayed commit arrives after the restart's write"}[commitFirst]
		t.Run(name, func(t *testing.T) {
			p, f := newNamedProcWithFaults(t)
			a := p.own()
			vol := p.h.start(t, "named-to-stop", p.h.volume, p.args("s1", p.base, a, scheduleOff...)...)
			c := p.serve(t, vol, a.nvme)
			block := bytes.Repeat([]byte("kept-in-the-race"), 4096/16)
			c.write(t, 81, block)
			c.flush(t)
			c.close()
			before := p.record(t)
			var plan []headFault // every send of the final cut's commit is held, by kind: a session of the holder's begun before cannot take it
			for i := 0; i < 40; i++ {
				plan = append(plan, faultHoldLate)
			}
			atArm := sessionWrites(t, vol, p.id)
			f.armCommit(plan...)
			signalled := time.Now()
			vol.term(t, 29*time.Second)
			took := time.Since(signalled)
			code := exited(t, vol, time.Second, "the stopped named process")
			// Whether the fault was aimed comes before the verdict: a front that
			// saw nothing is named, not reported as a wrong exit. Every send of
			// the final cut's commit was held; base is the record's position
			// when the final cut's session began.
			f.requireNotBlind(t, sessionWrites(t, vol, p.id)-atArm)
			hit := f.requireFinalCommitAimed(t)
			base := hit[0].base
			log := vol.tail(40)
			if code != 75 || !vol.has("stop_outcome_unknown") || !strings.Contains(log, "UNFINISHED, OUTCOME UNKNOWN") || strings.Contains(strings.ToLower(log), "aborted") {
				t.Fatalf("exit %d; want 75 stop_outcome_unknown saying UNFINISHED, OUTCOME UNKNOWN and never 'aborted'; the front saw %v; its log ends:\n%s", code, f.log(), log)
			}
			atExit := p.record(t)
			if atExit.Position != base {
				t.Fatalf("the held commit (session %s) is already in the record at the exit (position %d, was %d when it began): the front no longer holds it; it saw %v", hit[0].session, atExit.Position, base, f.log())
			}
			f.arm() // nothing is held from here on
			accepted := func(answers []error) (n int) {
				for _, err := range answers {
					if err == nil {
						n++
					}
				}
				return n
			}
			if commitFirst {
				if answers := f.releaseHeld(); len(answers) == 0 || answers[0] != nil || accepted(answers) != 1 {
					t.Fatalf("the delayed sends of the commit released before the restart: answers %v; want the first accepted and every other refused", answers)
				}
				if landed := p.record(t); landed.Position <= base || landed.State != layout.StateLive || landed.Holder != "s1/r1" {
					t.Fatalf("the delayed commit landed but the record is at position %d (was %d when its session began), state %s", landed.Position, base, landed.State)
				}
			}
			again := p.h.start(t, "named-after-the-race", p.h.volume, p.args("s1", p.base, a, scheduleOff...)...)
			c = p.serve(t, again, a.nvme)
			if !commitFirst {
				restarted := p.recordBytes(t)
				answers := f.releaseHeld()
				if len(answers) == 0 || accepted(answers) != 0 {
					t.Fatalf("the delayed sends of the commit released AFTER the restart's own write: answers %v; want every one REFUSED on the generation", answers)
				}
				if !bytes.Equal(p.recordBytes(t), restarted) {
					t.Fatal("the delayed commit, refused after the restart's write, changed the record")
				}
			}
			if got := c.read(t, 81, len(block)); !bytes.Equal(got, block) {
				t.Fatal("after the race the restart on the same disk lost the acknowledged block")
			}
			c.close()
			if rec := p.record(t); rec.State != layout.StateLive || rec.Holder != "s1/r1" || rec.Epoch != before.Epoch {
				t.Fatalf("the record after the race: state %s holder %q epoch %d; want Live, s1/r1, epoch %d", rec.State, rec.Holder, rec.Epoch, before.Epoch)
			}
			p.noMaster(t)
			t.Logf("NAMED-STOP-RACE (%s): the stop exited 75 stop_outcome_unknown %.1f s after the signal with the record unchanged; the restart read the acknowledged block", name, took.Seconds())
		})
	}
}

// TWO INCARNATIONS OF ONE COPY, no master. The holder serves; a
// BYTE COPY of its local root is started as the same server (a replacement
// machine given the same server id and the same disk image, the original
// still up): it has its own lock directory, so the host lock does not meet
// it. The copy restarts by its own record write (rule 4: the record is Live
// and names this copy). From that write on THE OLDER INCARNATION's RECORD
// WRITE IS REFUSED (its cut through its own entry, with its own token: the
// epoch is the same for both, a restart keeps it), the record's bytes do not
// change by it, the older process ends nonzero, and the newer one serves on:
// its acknowledged block, and the block acknowledged before the copy, read
// back.
func TestBlock12NamedAttack_TwoIncarnationsOfOneCopy(t *testing.T) {
	p := newNamedProc(t)
	a := p.own()
	older := p.h.start(t, "named-older", p.h.volume, p.args("s1", p.base, a)...)
	c := p.serve(t, older, a.nvme)
	before := bytes.Repeat([]byte("before-the-copy!"), 4096/16)
	c.write(t, 91, before)
	c.flush(t)
	token := startIncarnation(t, older)
	if rec := p.record(t); rec.State != layout.StateLive || rec.Holder != "s1/r1" || rec.Version != 1 {
		t.Fatalf("the record before the copy: version %d state %s holder %q; want version 1, Live, s1/r1", rec.Version, rec.State, rec.Holder)
	}

	// The byte copy of the local root, taken while the older one runs, and
	// its own lock directory: another machine.
	copyRoot, copyLocks := p.base+"-copy", p.locks+"-copy"
	if out, err := exec.Command("cp", "-a", p.base, copyRoot).CombinedOutput(); err != nil {
		t.Fatalf("copy %s: %v: %s", p.base, err, out)
	}
	if err := os.MkdirAll(copyLocks, 0o700); err != nil {
		t.Fatal(err)
	}
	b := bvAddrs{data: handoffAddress(t), ctrl: handoffAddress(t), status: handoffAddress(t), nvme: handoffAddress(t)}
	own := p.locks
	p.locks = copyLocks
	args := p.args("s1", copyRoot, b)
	p.locks = own
	newer := p.h.start(t, "named-newer-copy", p.h.volume, args...)
	c2 := p.serve(t, newer, b.nvme)
	restarted := p.record(t)
	if restarted.State != layout.StateLive || restarted.Holder != "s1/r1" || startIncarnation(t, newer) != token {
		t.Fatalf("the record after the copy's start: state %s holder %q, its token %s; want Live, s1/r1 and the SAME token %s (a restart of this copy keeps the epoch)", restarted.State, restarted.Holder, startIncarnation(t, newer), token)
	}
	after := bytes.Repeat([]byte("after-the-copy!!"), 4096/16)
	c2.write(t, 92, after)
	c2.flush(t)

	// The older incarnation's record write: a cut through ITS entry, with its token.
	// The bytes are taken once the newer holder's own first scheduled snapshot
	// is in the record, so only the older incarnation's write could change them.
	sched := p.waitScheduledTaken(t)
	record := p.recordBytes(t)
	out, errOut, code := p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", a.status, "--at", token, "--timeout", "60s")
	if code == 0 {
		t.Fatalf("the older incarnation's cut after the newer one's restart write was TAKEN: %s %s", out, errOut)
	}
	p.requireNoNewScheduled(t, sched)
	if !bytes.Equal(p.recordBytes(t), record) {
		t.Fatalf("the older incarnation's refused cut changed the record: %s %s", out, errOut)
	}
	olderCode := exited(t, older, 90*time.Second, "the older incarnation after its refused record write")
	if olderCode == 0 {
		t.Fatalf("the older incarnation ended with status 0 after its record write was refused; its log ends:\n%s", older.tail(30))
	}
	if _, err := dialNVMeErr(a.nvme, plannedHandoffNQN); err == nil {
		t.Fatal("the older incarnation still serves NVMe after its record write was refused")
	}
	c.close()

	// The newer one serves on.
	select {
	case <-newer.done:
		t.Fatalf("the newer incarnation ended (%v); its log ends:\n%s", newer.err, newer.tail(30))
	default:
	}
	if got := c2.read(t, 92, len(after)); !bytes.Equal(got, after) {
		t.Fatal("the newer incarnation's acknowledged block does not read back")
	}
	if got := c2.read(t, 91, len(before)); !bytes.Equal(got, before) {
		t.Fatal("the block acknowledged before the copy does not read back from the newer incarnation")
	}
	c2.close()
	p.noMaster(t)
	t.Logf("NAMED-TWO-INCARNATIONS: a byte copy of the holder's root started as the same server restarted by its own record write (generation %d, the same token %s); the older incarnation's cut was refused (%s), the record's bytes did not change by it, the older process ended with status %d, and the newer one read back both acknowledged blocks", restarted.Gen, token, trimTo(out+" "+errOut, 160), olderCode)
}

// At process level, no master. THE ENTRY BEFORE THE OPENING IS
// ACCEPTED. Every send of the process's claim is held on its way to the
// store, so the process stands inside its opening, not yet the holder. A
// cut, a snapshot and a detach sent to its entry then, each naming the
// incarnation the claim would make, are REFUSED (the command's status is
// printed, whatever it is: not served, or no listener yet), the record's
// bytes are the born record's, and nothing is served. The opening then ends
// by itself with the restartable 75, the record still the born one.
// (The other half, a request DURING TEARDOWN after the unbind, is shown at
// unit level only: TestBlock12NamedControlWritesOnlyWhileBound.)
func TestBlock12Named_TheEntryBeforeTheOpeningIsAcceptedRefuses(t *testing.T) {
	p, f := newNamedProcWithFaults(t)
	a := p.own()
	born := p.recordBytes(t)
	held := make([]headFault, 60)
	for i := range held {
		held[i] = faultHoldLate
	}
	f.arm(held...)
	vol := p.h.start(t, "named-opening-held", p.h.volume, p.args("s1", p.base, a)...)
	poll(t, 60*time.Second, "the process never sent its claim", func() bool { return len(f.log()) > 0 })
	would := p.id.String() + ",1" // the incarnation the held claim would make
	var answers []string
	note := func(what, out, errOut string, code int) {
		if code == 0 {
			t.Fatalf("a %s sent to the entry BEFORE the opening was accepted was TAKEN: %s %s", what, out, errOut)
		}
		answers = append(answers, fmt.Sprintf("%s: exit %d %s", what, code, trimTo(out+" "+errOut, 120)))
	}
	out, errOut, code := p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", a.status, "--at", would, "--timeout", "10s")
	note("cut", out, errOut, code)
	out, errOut, code = p.env.h.run(t, "ops", "chunk", "snapshot", "--volume", "n1", "--status-addr", a.status, "--at", would, "--name", "s1", "--timeout", "10s")
	note("snapshot", out, errOut, code)
	out, errOut, code = p.env.h.run(t, "ops", "chunk", "detach", "--volume", "n1", "--status-addr", a.status, "--at", would, "--timeout", "10s")
	note("detach", out, errOut, code)
	if !bytes.Equal(p.recordBytes(t), born) {
		t.Fatalf("the record changed while the opening was held; the entry answered %v; the front saw %v", answers, f.log())
	}
	if _, err := dialNVMeErr(a.nvme, plannedHandoffNQN); err == nil {
		t.Fatal("the process served NVMe before its opening was accepted")
	}
	if code := exited(t, vol, 180*time.Second, "the named process whose claim is never answered"); code != 75 {
		t.Fatalf("the process whose claim was never answered ended with %d; want 75; its log ends:\n%s", code, vol.tail(30))
	}
	f.arm()
	if !bytes.Equal(p.recordBytes(t), born) {
		t.Fatal("the record is not the born one after the process left with its claim never applied")
	}
	p.noMaster(t)
	t.Logf("NAMED-ENTRY-BEFORE-OPENING: with the claim held, the entry refused %v; the record stayed the born one; the process then exited 75", answers)
}

// objects counts every entry under the volume's object directory in the
// store (ids/<id>/...), directories not counted.
func (p *namedProc) objects(t *testing.T) int {
	t.Helper()
	var walk func(dir string) int
	walk = func(dir string) (n int) {
		after := ""
		for {
			es, err := p.client.ListEntries(context.Background(), dir, "", after, 1000)
			if err != nil {
				t.Fatalf("list %s: %v", dir, err)
			}
			for _, e := range es {
				if e.IsDirectory {
					n += walk(path.Join(dir, e.Name))
				} else {
					n++
				}
				after = e.Name
			}
			if len(es) < 1000 {
				return n
			}
		}
	}
	return walk(path.Join(p.env.chunkPath, layout.NamedObjectsDir, p.id.String()))
}

// At process level, no master: THE MAINTENANCE PASS's TWO
// REFUSALS, read from the running process's own log (its pass every 2 s).
//
//	(a)  an OPEN SESSION whose tag cannot be read: the record is damaged
//	     UNDER the running holder by a raw write that keeps the holder, the
//	     claim and the epoch (the pass's top read still finds the record its
//	     own): every pass's named clean says so and deletes nothing;
//	(b)  a SCHEDULED SNAPSHOT whose keep label cannot be read: it is in the
//	     record BEFORE the holder starts (the holder's retention judges THE
//	     RECORD ITS OWN WRITES MADE, the binding's: a snapshot written under
//	     it by someone else is not seen by it: FACT of this test's first
//	     run): every pass logs retention's refusal, once, retires nothing,
//	     and THE CLEAN OF THE SAME PASS STILL RUNS.
//
// In both, after one quiet pass (the cut's own garbage collected), the
// store's objects are counted before and after three more passes (equal),
// the record's bytes do not change, and the process goes on serving.
func TestBlock12Named_MaintenanceRefusalsThroughTheProcess(t *testing.T) {
	for _, c := range []struct {
		name      string
		before    bool // the damage is in the record before the holder starts
		damage    func(h *layout.Head)
		clean     string // what every named-clean line of the observed passes says
		retention bool   // every observed pass also logs retention's refusal
	}{
		{"T22 an open session whose tag cannot be read", false, func(h *layout.Head) {
			h.Activity = layout.Activity{Kind: layout.ActSnap, Session: "not-a-session-tag"}
		}, "open session", false},
		{"T23 a scheduled snapshot whose keep label cannot be read", true, func(h *layout.Head) {
			h.Snapshots = map[string]layout.Snapshot{"sched-unreadable-keep": {Root: *h.Current, Position: h.Position, Gen: h.Gen + 1,
				Meta: layout.SnapshotMeta{CreatedNs: time.Now().UnixNano(), Class: layout.ClassScheduled, Labels: map[string]string{retain.LabelScheduleKeep: "many"}}}}
		}, "err=<nil>", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			p := newNamedProc(t)
			a := p.own()
			damage := func() {
				ref, h, err := p.cat.OpenNamed(ctx, "n1")
				if err != nil {
					t.Fatal(err)
				}
				st, err := p.cat.Store(ref)
				if err != nil {
					t.Fatal(err)
				}
				next := h
				c.damage(&next)
				next.Gen = h.Gen + 1
				if err := st.UpdateHead(ctx, h.Gen, next, layout.CauseCommit); err != nil {
					t.Fatalf("the raw write that damages the record: %v", err)
				}
				p.at = fmt.Sprintf("%s,%d", p.id, next.Gen)
			}
			if c.before {
				damage() // the born record carries it; the start is at that version
			}
			vol := p.h.start(t, "named-maintained", p.h.volume, p.args("s1", p.base, a, "--chunk-maintenance-interval", "2s")...)
			g := p.serve(t, vol, a.nvme)
			block := bytes.Repeat([]byte("kept-by-the-pass"), 4096/16)
			g.write(t, 97, block)
			g.flush(t)
			token := startIncarnation(t, vol)
			if out, errOut, code := p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", a.status, "--at", token, "--timeout", "60s"); code != 0 {
				t.Fatalf("the cut that puts the block's objects in the store: exit %d: %s %s", code, out, errOut)
			}
			// The cut may first be answered cut_busy capture_held. A likely holder is
			// the first SCHEDULED snapshot, due at once on a volume with no scheduled
			// history (core/frontend/durable/chunk_snapshot_schedule.go,
			// snapshotScheduleFromHead): a capture session (s-3, snapshots 0->1) does
			// commit before this cut's own, but no busy answer has yet named its id, so
			// the cause stays a hypothesis. The helper waits a busy answer out; then
			// every capture session this process began must have ended.
			requireCaptureSessionsClosed(t, vol, 60*time.Second)
			// ...and the first scheduled snapshot, due at once, has been taken: a
			// session not yet begun is not covered by the wait above, and the
			// record bytes below must stay the holder's.
			sched := p.waitScheduledTaken(t)
			// passes returns the named-clean lines and retention's refusal
			// lines the process logged after the log's first from bytes.
			passes := func(from int) (cleans, refusals []string) {
				b, _ := os.ReadFile(vol.log)
				if len(b) < from {
					return nil, nil
				}
				for _, line := range strings.Split(string(b[from:]), "\n") {
					switch {
					case strings.Contains(line, "maintenance volume=n1 clean=named"):
						cleans = append(cleans, line)
					case strings.Contains(line, "named retention refused"):
						refusals = append(refusals, line)
					}
				}
				return cleans, refusals
			}
			size := func() int {
				b, err := os.ReadFile(vol.log)
				if err != nil {
					t.Fatal(err)
				}
				return len(b)
			}
			// One quiet pass after the cut: its own garbage is collected.
			afterCut := size()
			poll(t, 60*time.Second, "no maintenance pass after the cut found nothing to delete", func() bool {
				cleans, _ := passes(afterCut)
				return len(cleans) > 0 && strings.Contains(cleans[len(cleans)-1], "deleted=0")
			})
			if !c.before {
				damage() // under the running holder
			}
			objects := p.objects(t)
			if objects == 0 {
				t.Fatal("the store holds no object of the volume after a committed cut: the count would show nothing")
			}
			record := p.recordBytes(t)
			mark := size()
			var cleans, refusals []string
			poll(t, 60*time.Second, "three maintenance passes were not logged", func() bool {
				cleans, refusals = passes(mark)
				return len(cleans) >= 3
			})
			for _, line := range cleans {
				if !strings.Contains(line, "deleted=0") || !strings.Contains(line, c.clean) {
					t.Fatalf("a named clean of an observed pass: %q; want deleted=0 and %q", line, c.clean)
				}
			}
			if c.retention {
				if d := len(refusals) - len(cleans); len(refusals) == 0 || d < -1 || d > 1 {
					t.Fatalf("retention's refusal was logged %d times over %d passes; want once a pass; lines: %q", len(refusals), len(cleans), refusals)
				}
				if rec := p.record(t); len(rec.Snapshots) != 1 {
					t.Fatalf("the snapshot with the unreadable keep label was retired: the record names %d snapshots", len(rec.Snapshots))
				}
			} else if len(refusals) != 0 {
				t.Fatalf("retention refused on a record with no snapshot: %q", refusals)
			}
			if after := p.objects(t); after != objects {
				t.Fatalf("the store's objects of the volume: %d after the passes, %d before: something was deleted or added", after, objects)
			}
			p.requireNoNewScheduled(t, sched)
			if !bytes.Equal(p.recordBytes(t), record) {
				t.Fatal("a refused maintenance pass changed the record")
			}
			select {
			case <-vol.done:
				t.Fatalf("the holder ended (%v); its log ends:\n%s", vol.err, vol.tail(30))
			default:
			}
			if got := g.read(t, 97, len(block)); !bytes.Equal(got, block) {
				t.Fatal("the acknowledged block does not read back after the refused passes")
			}
			g.close()
			p.noMaster(t)
			said := ""
			if len(refusals) > 0 {
				said = trimTo(refusals[0][strings.Index(refusals[0], "maintenance"):], 200)
			}
			t.Logf("NAMED-MAINTENANCE-REFUSAL (%s): %d passes observed, each: %s; retention's refusal logged %d times (%s); %d objects before and after; the record's bytes unchanged; the holder served on", c.name, len(cleans), trimTo(cleans[0][strings.Index(cleans[0], "clean=named"):], 200), len(refusals), said, objects)
		})
	}
}
