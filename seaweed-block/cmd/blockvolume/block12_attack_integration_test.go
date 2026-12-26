//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// Block 1.2, an adversarial check: try to make a bound holder serve when it should not, or stop when it
// should not. Each test logs OBSERVED lines; a violated property is a test error naming the sequence.

// attackHost is a host entry with s1's server id and its own endpoints; root "" keeps s1's local root.
func (env *handoffEnv) attackHost(t *testing.T, id, root string) {
	b := env.hosts["s1"]
	if root == "" {
		root = b.root
	}
	env.hosts[id] = bvHost{id: id, server: "s1", data: handoffAddress(t), ctrl: handoffAddress(t), status: handoffAddress(t),
		nvme: handoffAddress(t), root: root}
}

// probe runs one guest write+flush+read-back on host id; true when it was acknowledged and read back. A refusal
// is an answer here (false), not a test failure.
func (env *handoffEnv) probe(t *testing.T, id string, lba uint64, tag string) bool {
	b := pattern(tag)
	c, err := dialNVMeErr(env.hosts[id].nvme, plannedHandoffNQN)
	if err != nil {
		t.Logf("probe %s %s: dial: %v", id, tag, err)
		return false
	}
	defer c.close()
	if err := c.tryWrite(lba, b); err != nil {
		t.Logf("probe %s %s: write refused: %v", id, tag, err)
		return false
	}
	if err := c.tryFlush(); err != nil {
		t.Logf("probe %s %s: flush refused: %v", id, tag, err)
		return false
	}
	got, err := c.tryRead(lba, 4096)
	if err != nil || !bytes.Equal(got, b) {
		t.Logf("probe %s %s: read back failed: %v", id, tag, err)
		return false
	}
	return true
}

// writeAcked runs one guest write on host id and reports whether THAT WRITE was acknowledged, judged on its own: a
// flush or read-back failing afterwards does not hide an acknowledged write.
func (env *handoffEnv) writeAcked(t *testing.T, id string, lba uint64, tag string) bool {
	c, err := dialNVMeErr(env.hosts[id].nvme, plannedHandoffNQN)
	if err != nil {
		t.Logf("write %s %s: dial: %v", id, tag, err)
		return false
	}
	defer c.close()
	if err := c.tryWrite(lba, pattern(tag)); err != nil {
		t.Logf("write %s %s: refused: %v", id, tag, err)
		return false
	}
	return true
}

// procState is the state letter of pid in /proc (T: stopped), or "" if it is gone.
func procState(pid int) string {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return ""
	}
	s := string(b)
	if i := strings.LastIndexByte(s, ')'); i >= 0 && i+2 < len(s) {
		return s[i+2 : i+3]
	}
	return ""
}

// readyWithin reports whether host id's frontend became ready within d, without failing the test.
func (env *handoffEnv) readyWithin(t *testing.T, id string, d time.Duration) bool {
	ctx, cancel := waits.Deadline(t, context.Background(), d)
	defer cancel()
	return waits.Poll(ctx, id+" frontend ready", time.Second, func(context.Context) (bool, error) {
		return env.frontendReadyAt(id), nil
	}) == nil
}

// logLines logs d's log lines containing any of subs (at most 20).
func logLines(t *testing.T, d *daemon, subs ...string) {
	raw, err := os.ReadFile(d.log)
	if err != nil {
		t.Logf("%s: log unreadable: %v", d.name, err)
		return
	}
	n := 0
	for _, l := range strings.Split(string(raw), "\n") {
		for _, s := range subs {
			if strings.Contains(l, s) {
				if n++; n <= 20 {
					t.Logf("%s| %s", d.name, strings.TrimSpace(l))
				}
				break
			}
		}
	}
}

// (1) Two processes of one host on one disk: a second blockvolume of s1, same local root (same host lock dir),
// own endpoints, started while the first serves with the master down. Property: the second never serves and
// the first is not stopped.
func TestBlock12Attack_SecondProcessSameHostSameRoot(t *testing.T) {
	env := startHandoffEnv(t, 1)
	first := env.start(t, "blockvolume-s1", "s1")
	env.adopt(t, first, "s1")
	// A process started with the master away takes the record path only over a
	// record with a completed commit: established before the attack.
	if at := recordAtVersion1(t, env); at.Version != 1 {
		t.Fatalf("record version %d", at.Version)
	}
	env.writeBlock(t, "s1", 0, pattern("atk1-acked-00001"))
	env.masterProcess.kill(t)
	env.attackHost(t, "s1dup", "")
	second := env.start(t, "blockvolume-s1-dup", "s1dup")
	exited := second.wait(20 * time.Second)
	secondReady := env.frontendReadyAt("s1dup")
	logLines(t, second, "lock", "restart", "HEAD", "refus", "fenc", "exit")
	firstServes := env.probe(t, "s1", 3, "atk1-first-00001")
	firstServes = firstServes && env.probe(t, "s1", 4, "atk1-first-00002")
	t.Logf("OBSERVED (1) second exited within 20 s: %v (err %v); second ready: %v; first serves after: %v",
		!strings.Contains(exitText(exited), "still running"), exited, secondReady, firstServes)
	logLines(t, first, "fenc", "refused", "restart", "stopped", "stopping", "exit")
	if secondReady {
		t.Error("VIOLATION (1): a second process of the same host and root served beside the first")
	}
	if !firstServes {
		t.Error("VIOLATION (1): the first process stopped serving after a second process of the same host started")
	}
}

// (2) Two live incarnations of one copy: the first serves with the master down; a byte copy of its local root
// is started as s1 again (a replacement machine given the same server id, the original still up but out of
// contact). The copy restarts by its own record write. Property: after
// that write the previous incarnation serves no more and its record writes fail.
func TestBlock12Attack_TwoIncarnationsOfOneCopy(t *testing.T) {
	env := startHandoffEnv(t, 1)
	first := env.start(t, "blockvolume-s1", "s1")
	env.adopt(t, first, "s1")
	// A process started with the master away takes the record path only over a
	// record with a completed commit: established before the attack.
	if at := recordAtVersion1(t, env); at.Version != 1 {
		t.Fatalf("record version %d", at.Version)
	}
	env.writeBlock(t, "s1", 0, pattern("atk2-acked-00001"))
	env.masterProcess.kill(t)
	src := env.hosts["s1"].root
	dst := src + "-copy"
	if out, err := exec.Command("cp", "-a", src, dst).CombinedOutput(); err != nil {
		t.Fatalf("copy %s: %v: %s", src, err, out)
	}
	env.attackHost(t, "s1b", dst)
	second := env.start(t, "blockvolume-s1-copy", "s1b")
	secondReady := env.readyWithin(t, "s1b", 60*time.Second)
	logLines(t, second, "restart", "HEAD", "record", "refus", "fenc", "adopted", "exit")
	if !secondReady {
		t.Logf("OBSERVED (2) the copy never became ready in 60 s: refused")
		return
	}
	secondServes := env.probe(t, "s1b", 7, "atk2-copy-000001")
	firstServes := env.probe(t, "s1", 7, "atk2-first-00001")
	secondAgain := env.probe(t, "s1b", 8, "atk2-copy-000002")
	t.Logf("OBSERVED (2) after the copy's restart write: copy serves %v, first serves %v, copy serves again %v",
		secondServes, firstServes, secondAgain)
	// A record write of the previous incarnation: its explicit detach (a commit writing Detached).
	out, errOut, code := env.h.run(t, "ops", "chunk", "detach", "--plain", "--volume", "v1", "--status-addr",
		env.hosts["s1"].status, "--timeout", "60s")
	t.Logf("OBSERVED (2) detach by the first (previous) incarnation: stdout %q stderr %q", strings.TrimSpace(out), strings.TrimSpace(errOut))
	logLines(t, first, "fenc", "refused", "detach", "HEAD", "stopped", "stopping", "exit")
	secondAfter := env.probe(t, "s1b", 9, "atk2-copy-000003")
	t.Logf("OBSERVED (2) copy serves after the first's detach: %v", secondAfter)
	logLines(t, second, "fenc", "refused", "detach", "stopped", "stopping", "exit")
	_ = firstServes // until its next record write the original may still acknowledge locally (no bound today)
	if code == 0 {
		t.Errorf("RED (2) rule 1: the previous incarnation's record write (its detach) after the copy's restart write was not refused: %q %q", out, errOut)
	}
	if env.probe(t, "s1", 10, "atk2-first-00002") {
		t.Error("RED (2) rule 1: the previous incarnation still serves after its record write was refused")
	}
	if !secondAfter {
		t.Error("RED (2): the copy stopped serving after the previous incarnation's refused write")
	}
}

// (3) A forced move over the Live record of a volume WITHOUT a name: the holder is frozen (SIGSTOP) until the master's
// barrier admits a forced move to s2; s2 starts. Property (the public line's): s2 takes the record after the old
// lease and serves the acknowledged write and new I/O; the holder, resumed, can acknowledge nothing.
func TestBlock12Attack_ForcedMoveOverLiveRecord(t *testing.T) {
	env := startHandoffEnv(t, 2)
	// The first scheduled snapshot is due at the start; its cut would meet this row's own cut.
	env.volExtra = []string{"--chunk-snapshot-schedule", "off"}
	first := env.start(t, "blockvolume-s1", "s1")
	e := env.adopt(t, first, "s1")
	env.writeBlock(t, "s1", 0, pattern("atk3-acked-00001"))
	// A confirmed cut before the stop: the acknowledged write is in the record the target opens.
	if out, errOut, code := env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "v1", "--status-addr", env.hosts["s1"].status, "--timeout", "120s"); code != 0 {
		t.Fatalf("the cut: exit %d: %s %s", code, out, errOut)
	}
	env.requireHeadHolder(t, e, "s1")
	if err := first.proc.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	stopCtx, stopCancel := waits.Deadline(t, context.Background(), 10*time.Second)
	defer stopCancel()
	if err := waits.Poll(stopCtx, "the holder is stopped", 50*time.Millisecond, func(context.Context) (bool, error) {
		return procState(first.proc.Pid) == "T", nil
	}); err != nil {
		t.Fatalf("the holder did not stop: %v (state %q)", err, procState(first.proc.Pid))
	}
	resumed := false
	resume := func() {
		if !resumed {
			resumed = true
			if err := first.proc.Signal(syscall.SIGCONT); err != nil {
				t.Errorf("SIGCONT: %v", err)
			}
		}
	}
	defer resume()
	out := env.forceMove(t, e, "s2", "atk3-force-1")
	t.Logf("OBSERVED (3) forced move: %q", strings.TrimSpace(out))
	target := env.start(t, "blockvolume-s2", "s2")
	targetReady := env.readyWithin(t, "s2", 45*time.Second)
	logLines(t, target, "claim", "live", "HEAD", "refus", "fenc", "adopted", "exit")
	resume()
	if st := procState(first.proc.Pid); st == "T" {
		t.Fatalf("the holder is still stopped after SIGCONT (state %q)", st)
	}
	firstServes := env.writeAcked(t, "s1", 5, "atk3-first-00001")
	t.Logf("OBSERVED (3) target ready: %v; resumed holder serves: %v", targetReady, firstServes)
	logLines(t, first, "fenc", "refused", "revok", "stopped", "stopping", "exit")
	if !targetReady {
		t.Fatal("RED (3): the forced-move target did not take the record after the old lease (the move stranded)")
	}
	if firstServes {
		t.Error("VIOLATION (3): the resumed old holder acknowledged a write after the forced move")
	}
	if !bytes.Equal(env.readBlock(t, "s2", 0), pattern("atk3-acked-00001")) {
		t.Error("VIOLATION (3): the target does not serve the old holder's acknowledged write")
	}
	if !env.probe(t, "s2", 6, "atk3-target-0001") {
		t.Error("RED (3): the target does not serve new I/O")
	}
}

func exitText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
