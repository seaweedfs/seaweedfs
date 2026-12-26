//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
	"os"
	"strings"
	"testing"
	"time"
)

// A volume WITHOUT a name (a master-leased workspace volume) keeps the public line's lease: with the master away its
// holder stops acknowledging when its lease ends and exits (75, lease_expired). A named volume, bound by its record,
// serves with no master at all (the named process rows).

// serveFor writes, flushes and reads back blocks back to back for d on host s1, failing at the first refusal, and
// returns how long it served.
func serveFor(t *testing.T, env *handoffEnv, d time.Duration, tag string) time.Duration {
	t.Helper()
	start := time.Now()
	for i := 0; time.Since(start) < d; i++ {
		b := pattern(fmt.Sprintf("b12-%s-%07d", tag, i)) // 16 bytes: tags are 4 letters
		lba := uint64(1 + i%64)
		env.writeBlock(t, "s1", lba, b) // write + flush
		if !bytes.Equal(env.readBlock(t, "s1", lba), b) {
			t.Fatalf("%s: write %d did not read back after %s", tag, i, time.Since(start).Round(time.Second))
		}
		if i%10 == 0 {
			t.Logf("%s: served %s (write %d)", tag, time.Since(start).Round(time.Second), i)
		}
	}
	return time.Since(start)
}

// unnamedStopsAtItsLease kills the master and probes the holder once a second: it must stop acknowledging within
// bound (a 30 s lease and 20 s skew: about 20 s on the public line) and exit 75 (lease_expired). It returns how long
// the holder still acknowledged.
func unnamedStopsAtItsLease(t *testing.T, env *handoffEnv, first *daemon, bound time.Duration) time.Duration {
	t.Helper()
	killed := time.Now()
	env.masterProcess.kill(t)
	last, i := time.Duration(0), 0
	ctx, cancel := waits.Deadline(t, context.Background(), bound)
	defer cancel()
	if err := waits.Poll(ctx, "the holder stops acknowledging at its lease's end", time.Second, func(context.Context) (bool, error) {
		i++
		if env.writeAcked(t, "s1", uint64(1+i%64), fmt.Sprintf("b12-lease-%06d", i)) {
			last = time.Since(killed)
			return false, nil
		}
		return true, nil
	}); err != nil {
		t.Fatalf("the holder still acknowledged %s after the master went away (%v); want it stopped at its lease's end", bound, err)
	}
	err := first.wait(bound)
	if err == nil || !strings.Contains(exitText(err), "exit status 75") || !strings.Contains(first.line("blockvolume: exiting status="), "status=75 reason=lease_expired") {
		t.Fatalf("the holder after its lease ended: %v, final line %q; want exit 75 with reason=lease_expired; log:\n%s", err, first.line("blockvolume: exiting status="), first.tail(20))
	}
	return last
}

// (a) Started with the master up and the lease granted, then the master is lost: the holder stops acknowledging at
// its lease's end and exits; the acknowledged write survives a restart under the returned master.
func TestBlock12Step1_AnUnnamedHolderStopsAtItsLeasesEndWithTheMasterAway(t *testing.T) {
	env := startHandoffEnv(t, 1)
	first := env.start(t, "blockvolume-s1", "s1")
	env.adopt(t, first, "s1")
	acked := pattern("b12-acked-live-1")
	env.writeBlock(t, "s1", 0, acked)
	last := unnamedStopsAtItsLease(t, env, first, 60*time.Second)
	t.Logf("RESULT (a) last acknowledgement %s after the master went away (lease 30 s, skew 20 s)", last.Round(time.Second))
}

// waitsForTheMasterThenServes asserts the rule for an OLD-birth
// volume restarted with the master away: its own line says it awaits the
// master, it is not ready, and for waits.MaxAbsent it neither exits nor writes
// its record; then the master returns and it serves. It returns the seconds
// from the master's return to readiness.
func waitsForTheMasterThenServes(t *testing.T, env *handoffEnv, d *daemon, volumeID []byte, name string) float64 {
	t.Helper()
	d.waitLog(t, 30*time.Second, "chunk layer awaiting master authority")
	if env.frontendReadyAt("s1") {
		t.Fatal("an old-birth holder is ready with the master away (it starts only with the master)")
	}
	if err := waits.Absent(context.Background(), "an old-birth holder exits or writes its record with the master away", waits.MaxAbsent, func() bool {
		select {
		case <-d.done:
			return true
		default:
		}
		return recordWrites(t, d, volumeID) != 0
	}); err != nil {
		t.Fatal(err)
	}
	returned := time.Now()
	env.masterProcess = env.h.start(t, name, env.h.master, env.masterArgs...)
	env.masterProcess.waitLog(t, 30*time.Second, "blockmaster: lock acquired, reloaded=")
	poll(t, 90*time.Second, "the old-birth holder never served after the master returned", func() bool { return env.frontendReadyAt("s1") })
	return time.Since(returned).Seconds()
}

// (b) Done (a): killed with SIGKILL and started again on the same disk with the master down; it restarts by its
// own record write and serves every acknowledged write, with no operator step.
func TestBlock12Step1_KillNineRestartWaitsForTheMasterThenServes(t *testing.T) {
	env := startHandoffEnv(t, 1)
	first := env.start(t, "blockvolume-s1", "s1")
	env.adopt(t, first, "s1")
	// A restart without the master takes the record path only over a record
	// with a completed commit: established BEFORE the tested acknowledgement.
	at := recordAtVersion1(t, env)
	t.Logf("FACT before the acknowledged write: record version %d, gen %d, with a Current image", at.Version, at.Gen)
	acked := pattern("b12-acked-rest-1")
	env.writeBlock(t, "s1", 0, acked)
	env.masterProcess.kill(t)
	first.kill(t)
	again := env.start(t, "blockvolume-s1-again", "s1")
	secs := waitsForTheMasterThenServes(t, env, again, at.VolumeID, "blockmaster-back")
	t.Logf("RESULT (b) kill -9, master down: waits for the master; served %.1f s after the master returned", secs)
	if !bytes.Equal(env.readBlock(t, "s1", 0), acked) {
		t.Fatal("an acknowledged write is missing after the restart")
	}
	serveFor(t, env, 10*time.Second, "rest")
}

// (c) The master goes away: the holder stops at its lease's end and exits. The master returns: a new process of the
// same copy is granted the volume again and serves the acknowledged write and new I/O.
func TestBlock12Step1_AnUnnamedHolderServesAgainOnlyUnderTheReturnedMaster(t *testing.T) {
	env := startHandoffEnv(t, 1)
	first := env.start(t, "blockvolume-s1", "s1")
	env.adopt(t, first, "s1")
	acked := pattern("b12-acked-back-1")
	env.writeBlock(t, "s1", 0, acked)
	unnamedStopsAtItsLease(t, env, first, 60*time.Second)
	env.masterProcess = env.h.start(t, "blockmaster-back", env.h.master, env.masterArgs...)
	env.masterProcess.waitLog(t, 30*time.Second, "blockmaster: lock acquired, reloaded=")
	again := env.start(t, "blockvolume-s1-again", "s1")
	env.adopt(t, again, "s1")
	if !bytes.Equal(env.readBlock(t, "s1", 0), acked) {
		t.Fatal("the acknowledged write did not survive the lease's end and the restart")
	}
	env.writeBlock(t, "s1", 1, pattern("b12-after-back-1"))
	t.Log("RESULT (c) the holder stopped at its lease's end; under the returned master a new process serves")
}

// recordAtVersion1 waits until the record shows a completed commit (version 1
// with a Current image) and returns it: a restart without the master then
// takes the record path (a marked store over a version-0 record would not).
func recordAtVersion1(t *testing.T, env *handoffEnv) layoutHeadRecord {
	t.Helper()
	var at layoutHeadRecord
	poll(t, 90*time.Second, "the record never reached version 1 with a Current image (no completed commit)", func() bool {
		out, _ := env.h.command(t, env.chunkShow()...)
		h, err := parseLayoutHead(out)
		cur := strings.TrimSpace(string(h.Current))
		at = h
		return err == nil && h.Version == 1 && cur != "" && cur != "null"
	})
	return at
}

// (e1) THE RECORD IS VERSION 1 AT THE KILL: the test waits for the first
// completed commit (the record at version 1 with a Current image) BEFORE the
// tested acknowledgement, then writes, then kills. The store away at the restart: refused, no I/O. The store back, the
// master still away: the holder restarts by its own record write and serves.
// It prints the seconds from the store's return to the first served I/O. The
// holder that serves is a new process started after the store returned, so no
// back-off of the refused process bounds it; its patience is the startup's.
func TestBlock12Step1_StoreAwayAtRestartRecordAtVersion1WaitsForTheMaster(t *testing.T) {
	env := startHandoffEnv(t, 1)
	first := env.start(t, "blockvolume-s1", "s1")
	env.adopt(t, first, "s1")
	at := recordAtVersion1(t, env) // before the tested acknowledgement
	t.Logf("FACT before the acknowledged write: record version %d, gen %d, with a Current image", at.Version, at.Gen)
	acked := pattern("b12-acked-stor-1")
	env.writeBlock(t, "s1", 0, acked)
	env.masterProcess.kill(t)
	first.kill(t)
	env.cluster.stopProc(t, "filer")
	down := env.start(t, "blockvolume-s1-store-down", "s1")
	waited := down.wait(20 * time.Second)
	if env.frontendReadyAt("s1") || listening(env.hosts["s1"].nvme) {
		t.Fatal("the restart served with the store away")
	}
	down.kill(t)
	t.Logf("RESULT (e1) store away: no I/O, never ready (after 20 s: %v)", waited)
	env.cluster.restartProc(t, "filer")
	w4WaitTCP(t, env.cluster.filerGRPC, 30*time.Second)
	backProc := env.start(t, "blockvolume-s1-store-back", "s1")
	secs := waitsForTheMasterThenServes(t, env, backProc, at.VolumeID, "blockmaster-back")
	t.Logf("RESULT (e1) store back, master away: waits for the master; served %.1f s after the master returned", secs)
	if !bytes.Equal(env.readBlock(t, "s1", 0), acked) {
		t.Fatal("an acknowledged write is missing after the master returned")
	}
	serveFor(t, env, 10*time.Second, "stor")
}

// (e2) THE RECORD IS VERSION 0 AT THE KILL: the first commit is prevented (no
// scheduled snapshot, no maintenance pass); the test checks version 0, no
// Current and the local marker 1 before the restart. The store back, the
// master away: the holder is NOT ready, has NOT exited, and its log says it
// awaits the master (a marked store over a version-0 record).
// Then the master returns and it serves. Both halves are asserted.
func TestBlock12Step1_StoreAwayAtRestartRecordAtVersion0WaitsForTheMaster(t *testing.T) {
	env := startHandoffEnv(t, 1)
	first := startUnscheduled(t, env, "blockvolume-s1", "s1")
	env.adopt(t, first, "s1")
	out, _ := env.h.command(t, env.chunkShow()...)
	claimed, err := parseLayoutHead(out)
	if err != nil {
		t.Fatal(err)
	}
	acked := pattern("b12-acked-stor-0")
	env.writeBlock(t, "s1", 0, acked)
	first.kill(t)
	// The record AFTER the kill (the master is still up to answer the read):
	// version 0, no Current, the claim's generation.
	before := requireNoCut(t, env, claimed, 0)
	env.masterProcess.kill(t)
	if m := storeMarker(t, env.hosts["s1"].root); m != 1 {
		t.Fatalf("before the restart the local store's marker is %d; want 1 (a level-1 attach)", m)
	}
	t.Logf("FACT at the kill: record version %d, gen %d, no Current; the local store's marker is 1", before.Version, before.Gen)
	env.cluster.stopProc(t, "filer")
	down := startUnscheduled(t, env, "blockvolume-s1-store-down", "s1")
	_ = down.wait(20 * time.Second)
	if env.frontendReadyAt("s1") || listening(env.hosts["s1"].nvme) {
		t.Fatal("the restart served with the store away")
	}
	down.kill(t)
	env.cluster.restartProc(t, "filer")
	w4WaitTCP(t, env.cluster.filerGRPC, 30*time.Second)
	back := startUnscheduled(t, env, "blockvolume-s1-store-back", "s1")
	const awaits = "chunk layer awaiting master authority"
	// The wait state, POSITIVELY first: the holder's own line says it awaits the
	// master, and it is not ready. (A holder that opened on its record without
	// the master never prints this line and serves instead: this wait fails.)
	awaited := back.waitLog(t, 30*time.Second, awaits)
	if env.frontendReadyAt("s1") {
		t.Fatal("the holder is ready while its line says it awaits the master")
	}
	// Only then, for waits.MaxAbsent (1 s: at least one of its once-a-second
	// record polls): it does NOT serve, NOT exit and NOT write its record. The
	// master's return below shows it was waiting, not stuck.
	if err := waits.Absent(context.Background(), "the waiting holder serves, exits or writes its record with the master away", waits.MaxAbsent, func() bool {
		select {
		case <-back.done:
			return true
		default:
		}
		return recordWrites(t, back, before.VolumeID) != 0
	}); err != nil {
		t.Fatalf("%v; the cause would be wrong", err)
	}
	if env.frontendReadyAt("s1") {
		t.Fatal("the holder served with the master away over a marked store and a version-0 record: the cause is wrong")
	}
	if n := recordWrites(t, back, before.VolumeID); n != 0 {
		t.Fatalf("the waiting holder wrote its record %d times with the master away; want none until the assignment", n)
	}
	t.Logf("RESULT (e2) store back, master away: not ready, still running, no record write; its line: %s", strings.TrimSpace(awaited))
	t.Log("LIMIT: an old-birth volume killed between its first attach and its first completed cut does not restart without the master")
	returned := time.Now()
	env.masterProcess = env.h.start(t, "blockmaster-back", env.h.master, env.masterArgs...)
	env.masterProcess.waitLog(t, 30*time.Second, "blockmaster: lock acquired, reloaded=")
	poll(t, 90*time.Second, "the holder never served after the master returned", func() bool { return env.frontendReadyAt("s1") })
	if !bytes.Equal(env.readBlock(t, "s1", 0), acked) {
		t.Fatal("an acknowledged write is missing after the master returned")
	}
	t.Logf("RESULT (e2) master back: first served I/O %.1f s after the master returned", time.Since(returned).Seconds())
}

// recordWrites counts the process's writes of the volume's record (its log
// names the record by volume_id).
func recordWrites(t *testing.T, d *daemon, volumeID []byte) int {
	t.Helper()
	data, _ := os.ReadFile(d.log)
	id := hex.EncodeToString(volumeID)
	n := 0
	for _, l := range strings.Split(string(data), "\n") {
		if strings.Contains(l, "layout: HEAD write") && strings.Contains(l, "volume_id="+id) {
			n++
		}
	}
	return n
}
