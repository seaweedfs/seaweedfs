//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// THE QUIET OPENING, by the real binaries against a real filer (rows 1 and
// 8 as a process). A named volume's process with the daily schedule on (no
// scheduled history: its first take is due at once) and a two-second
// maintenance pass:
//   - its FIRST START: the record is at exactly the born generation + 1 (the
//     claim) with no snapshot, and stays there with no automatic cut through
//     the due take and three maintenance passes;
//   - a graceful stop and a RESTART: exactly the stop's record + 1 (the
//     restart write), then the same;
//   - then ONE guest write through NVMe, flushed: the automatic work resumes
//     (a scheduled snapshot is taken and a cut commits the write), and the
//     probe of the quiet lives reads an automatic start (its control).
func TestBlock12Named_QuietOpeningWritesNoRecordUntilAGuestWrite(t *testing.T) {
	p := newNamedProc(t)
	a := p.own()
	born := p.record(t)
	first := p.h.start(t, "quiet-first", p.h.volume, p.args("s1", p.base, a, quietArgs...)...)
	c := p.serve(t, first, a.nvme)
	c.close()
	quietLife(t, p, first, a.status, "the first start", born.Gen+1, true)

	first.term(t, 60*time.Second)
	stopped := p.record(t)
	again := p.h.start(t, "quiet-restart", p.h.volume, p.args("s1", p.base, a, quietArgs...)...)
	c = p.serve(t, again, a.nvme)
	opened := quietLife(t, p, again, a.status, "the restart", stopped.Gen+1, true)

	block := bytes.Repeat([]byte("quiet-ends-here!"), 4096/16)
	c.write(t, 7, block)
	c.flush(t)
	c.close()
	ctx, cancel := waits.Deadline(t, context.Background(), 60*time.Second)
	defer cancel()
	err := waits.Poll(ctx, "the automatic work after the guest write", 200*time.Millisecond, func(context.Context) (bool, error) {
		h := p.record(t)
		scheduled := 0
		for _, s := range h.Snapshots {
			if s.Meta.Class == layout.ClassScheduled {
				scheduled++
			}
		}
		return scheduled > 0 && h.Position > opened.Position && automaticCuts(t, a.status) > 0, nil
	})
	if err != nil {
		h := p.record(t)
		t.Fatalf("after one guest write through NVMe the record is at position %d (opening %d) with %d snapshot(s) and %d automatic cut(s) started; want a scheduled take, the write cut, and the probe's count above zero (%v); log ends:\n%s",
			h.Position, opened.Position, len(h.Snapshots), automaticCuts(t, a.status), err, again.tail(30))
	}
	started := readNamedChunkStats(t, a.status).CutsStarted
	t.Logf("QUIET-COUNTS after one guest write: automatic SNAPSHOT starts %d, all automatic starts %d (CutsStarted %v); generation %d", started[storage.CutReasonSnapshot], automaticCuts(t, a.status), started, p.record(t).Gen)
	p.noMaster(t)
	t.Logf("NAMED-QUIET: the start (generation %d) and the restart (generation %d) wrote no record and started no automatic cut through three maintenance passes each; %s", born.Gen+1, stopped.Gen+1, fmt.Sprintf("after one NVMe write the record reached generation %d", p.record(t).Gen))
}

// quietLife requires that the record is EXACTLY at generation want, with no
// snapshot (and, if idle, no session named: an idle record's activity is
// {Kind: idle}), when first read after d serves,
// so no write before the sample is accepted. It then waits until d's log
// shows three maintenance passes of this life (a due take falls before the
// first) and requires that, throughout, the record stayed at want with no
// snapshot and the process started NO automatic cut FROM ITS OPENING: its
// CutsStarted (from /status/durable at statusAddr; the counters are per
// process) must be PRESENT (a missing field is not read as zero) and its
// starts for every reason but the explicit command ZERO, at the first sample
// and throughout. TestBlock12Named_QuietOpeningWritesNoRecordUntilAGuestWrite
// is the control that the same probe sees a start: after the guest write it
// reads the automatic count above zero.
func quietLife(t *testing.T, p *namedProc, d *daemon, statusAddr, what string, want uint64, idle bool) layout.Head {
	t.Helper()
	at := p.record(t)
	if at.Gen != want || len(at.Snapshots) != 0 || idle && at.Activity.Session != "" {
		t.Fatalf("%s: the record is at generation %d with %d snapshot(s) and activity %+v; want exactly generation %d, none and idle; log ends:\n%s", what, at.Gen, len(at.Snapshots), at.Activity, want, d.tail(30))
	}
	automatic := func() uint64 { return automaticCuts(t, statusAddr) }
	passes, cuts := logCount(d, "clean=named"), automatic()
	if cuts != 0 {
		t.Fatalf("%s: the process already started %d automatic cut(s) since its opening; want none on a quiet volume; log ends:\n%s", what, cuts, d.tail(30))
	}
	ctx, cancel := waits.Deadline(t, context.Background(), 60*time.Second)
	defer cancel()
	moved := false
	err := waits.Poll(ctx, what+": three maintenance passes", 200*time.Millisecond, func(context.Context) (bool, error) {
		if h := p.record(t); h.Gen != want || len(h.Snapshots) != 0 || automatic() != cuts {
			moved = true
			return true, nil
		}
		return logCount(d, "clean=named") >= passes+3, nil
	})
	if err != nil {
		t.Fatalf("%s: %v; log ends:\n%s", what, err, d.tail(30))
	}
	if h, now := p.record(t), automatic(); moved || h.Gen != want || len(h.Snapshots) != 0 || now != cuts {
		t.Fatalf("%s: the record moved from generation %d to %d (snapshots %d), automatic cuts started %d -> %d, with no guest I/O; want none on a quiet volume; log ends:\n%s", what, want, h.Gen, len(h.Snapshots), cuts, now, d.tail(30))
	}
	started := readNamedChunkStats(t, statusAddr).CutsStarted
	t.Logf("QUIET-COUNTS %s: generation %d through three maintenance passes; automatic SNAPSHOT starts %d, all automatic starts %d (CutsStarted %v)", what, want, started[storage.CutReasonSnapshot], automatic(), started)
	return at
}

// automaticCuts is the process's cuts started since its start, every reason
// but the explicit command (CutsStarted from /status/durable). The field must
// be present: a status without it fails, never reads as zero.
func automaticCuts(t *testing.T, statusAddr string) uint64 {
	t.Helper()
	started := readNamedChunkStats(t, statusAddr).CutsStarted
	if started == nil {
		t.Fatal("/status/durable carries no CutsStarted: the automatic cuts cannot be counted")
	}
	var n uint64
	for reason, c := range started {
		if reason != storage.CutReasonCommand {
			n += c
		}
	}
	return n
}

// quietArgs: the daily schedule on (no scheduled history: its first take is
// due at once) and a two-second maintenance pass. The cut timer stays the
// named default (5 min; the process refuses less): the unit rows force a
// periodic due, the process rows the due take.
var quietArgs = []string{"--chunk-snapshot-schedule", "daily:3", "--chunk-maintenance-interval", "2s"}

// ROW 3 (A2, the opening's settlement), as a process. A quiet holder's
// explicit cut opens its session (the record names it; a named volume has
// no explicit snapshot command) and every send of the write that would end
// it (the no-op cut's rollback) is held; the process is killed. The restart
// on the same disk finds the record naming that stale session of this host:
// its ONE restart write (exactly the stale generation + 1) closes it, and
// from there the volume is quiet: no record write and no automatic cut
// through three maintenance passes.
func TestBlock12Named_QuietRestartOverAStaleSessionClosesItThenWritesNothing(t *testing.T) {
	p, f := newNamedProcWithFaults(t)
	a := p.own()
	born := p.record(t)
	first := p.h.start(t, "quiet-stale-first", p.h.volume, p.args("s1", p.base, a, quietArgs...)...)
	c := p.serve(t, first, a.nvme)
	c.close()
	quietLife(t, p, first, a.status, "the first start", born.Gen+1, true)
	held := []headFault{faultNone} // the session's begin lands; every send of the write that ends it is held
	for i := 0; i < 30; i++ {
		held = append(held, faultHoldLate)
	}
	f.arm(held...)
	token := startIncarnation(t, first)
	go func() { // the command waits on its held write; it ends with the kill
		_, _, _ = p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", a.status, "--at", token, "--timeout", "30s")
	}()
	poll(t, 30*time.Second, "the cut's session never opened on the record", func() bool { return p.record(t).Activity.Session != "" })
	first.kill(t)
	f.arm() // nothing is held from here on; the held write is never applied
	stale := p.record(t)
	if stale.Activity.Session == "" || stale.Gen != born.Gen+2 {
		t.Fatalf("fixture: after the kill the record is at generation %d naming %+v; want the claim's + 1 (%d) naming the cut's session", stale.Gen, stale.Activity, born.Gen+2)
	}
	again := p.h.start(t, "quiet-stale-restart", p.h.volume, p.args("s1", p.base, a, quietArgs...)...)
	c = p.serve(t, again, a.nvme)
	c.close()
	quietLife(t, p, again, a.status, "after the restart closed the stale session", stale.Gen+1, true)
	p.noMaster(t)
}

// ROW 4 (A2, the settlement of an unknown write), as a process. On a quiet
// restart an explicit cut's first record write (its session's begin) lands
// and its reply is lost: the command answers exit 3 outcome_unknown, and the
// fault front shows THIS write, at the restart's generation, as the one
// whose reply was lost. The row claims ONLY that the unknown write LANDED
// (the record names the session, at exactly the restart's generation + 1)
// and that from there no record write and no automatic cut follow through
// three maintenance passes. That the session then stays open until a real
// begin (a guest write's cut, a restart) is a STATED LIMIT of the quiet
// opening, as of the drop head: an idle cut returns before any begin. The
// old-read or resend of a write that did NOT land is not this row.
func TestBlock12Named_QuietUnknownCommandWriteLanded(t *testing.T) {
	p, f := newNamedProcWithFaults(t)
	a := p.own()
	first := p.h.start(t, "quiet-unknown-first", p.h.volume, p.args("s1", p.base, a, quietArgs...)...)
	c := p.serve(t, first, a.nvme)
	c.close()
	first.term(t, 60*time.Second)
	stopped := p.record(t)
	again := p.h.start(t, "quiet-unknown-restart", p.h.volume, p.args("s1", p.base, a, quietArgs...)...)
	c = p.serve(t, again, a.nvme)
	c.close()
	opened := quietLife(t, p, again, a.status, "the quiet restart", stopped.Gen+1, true)
	seen := len(f.log())
	f.arm(faultApplyLoseReply) // the cut's first record write lands; its reply is lost
	out, errOut, code := p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", a.status, "--at", startIncarnation(t, again), "--timeout", "30s")
	if code != 3 || !strings.Contains(out+errOut, "outcome_unknown") {
		t.Fatalf("the explicit cut with its first write's reply lost answered exit %d %s; want exit 3 outcome_unknown", code, trimTo(out+" "+errOut, 200))
	}
	fault := fmt.Sprintf("fault=%d expect=%d next=%d", faultApplyLoseReply, opened.Gen, opened.Gen+1)
	fresh := f.log()[seen:]
	if len(fresh) == 0 || !strings.Contains(fresh[0], fault) {
		t.Fatalf("fixture: the front's first record write after arming is %q; want %q", fresh, fault)
	}
	landed := p.record(t)
	if landed.Gen != opened.Gen+1 || landed.Activity.Session == "" {
		t.Fatalf("the unknown write did not land: the record is at generation %d (opening %d) with activity %+v; want the next generation naming the cut's session", landed.Gen, opened.Gen, landed.Activity)
	}
	quietLife(t, p, again, a.status, "after the unknown write landed", landed.Gen, false)
	p.noMaster(t)
	t.Logf("NAMED-QUIET-UNKNOWN: the unknown begin landed at generation %d (session %q); no record write and no automatic cut followed (the open session is the stated limit)", landed.Gen, landed.Activity.Session)
}

// logCount is the number of lines of d's log that contain s.
func logCount(d *daemon, s string) int {
	b, err := os.ReadFile(d.log)
	if err != nil {
		return 0
	}
	return strings.Count(string(b), s)
}
