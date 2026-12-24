//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"errors"
	"fmt"
	"math/rand"
	"os/exec"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// THE KILL WITH GUEST WRITES IN FLIGHT, ON A NAMED VOLUME, with the real
// binaries and no master. The timer is off and no checkpoint is asked for,
// so no checkpoint covers the guest's writes. A guest writer sends fresh
// blocks, many of them more than once, and flushes after every few writes.
// At a random point the serving process is killed (SIGKILL) with the writer
// still sending. It is started again BY THE SAME NAME ON THE SAME LOCAL ROOT
// (no restore); the record's image must not have moved between the round's
// first write and the kill, so the restart cannot take the guest's content
// from the store. Then every block the guest wrote is read (killCheck):
//
//   - an ANSWERED write (its write command returned success), FLUSHED OR NOT,
//     reads back as written: README, "One system, four ideas", point 2, says
//     a process kill does not lose an answered write. An answered unflushed
//     write that is missing is a finding against that sentence, not a
//     reason to relax this row;
//   - a write sent and not answered may read as the content before it or as
//     the sent one, per 4 KiB block, never a mix, never an older content.
//
// WHERE IT KILLS. Each attempt PRESELECTS one guest command, at random, and
// the writer itself sends SIGKILL the moment that command's request has
// wholly left (header and data), bracketing the call under its lock, then
// reads the command's REAL answer (the connection is not closed here):
//   - a WRITE after at least one completed flush and at least one later
//     answered write (an answered, unflushed write is in flight with it);
//   - a FLUSH (every 4 writes) after at least one completed flush, covering
//     four answered writes: "flush sent, not answered" is the other place a
//     promise can go wrong. Counted on its own, never toward the writes.
//
// The answer read after the signal decides: a lost connection that
// returned after the bracket qualifies; a success came too early (still
// bound by the read back, the attempt NOT JUDGED); a failed completion is
// red. Its red controls are TestKillCheckRule (the read back),
// TestKillAnswerEnd and TestKillJudge (the kill's evidence). Every attempt
// is read back and checked. A run needs 5 judged write kills and 2 judged
// flush kills, in at most 30 attempts (every third aims at a flush). This
// samples two guest-visible boundaries, not a rate at random times, and no
// stage inside the volume's log.
//
// WHAT THIS ROW SHOWS NOTHING ABOUT: power loss. A killed process leaves
// what it handed the kernel in the page cache; the power-loss rows
// (block12_named_powerloss_integration_test.go) are the ones that drop it.
func TestBlock12Named_KillWithWritesInFlight(t *testing.T) {
	const (
		want      = 5   // judged kills at a write
		wantFlush = 2   // judged kills at a flush, counted apart
		attempts  = 30  // at most
		region    = 256 // blocks the writer picks from: most are written more than once
		every     = 4   // a flush after this many writes
	)
	p := newNamedProc(t)
	a := p.own()
	args := p.args("s1", p.base, a, "--chunk-capture-interval", "0", "--chunk-snapshot-schedule", "off")
	seed := time.Now().UnixNano()
	rnd := rand.New(rand.NewSource(seed))
	t.Logf("seed %d", seed)
	h := killHistory{}
	judged, judgedFlush, flushedAll, unflushedAll, checkedAll := 0, 0, 0, 0, 0
	vol := p.h.start(t, "named-kill-0", p.h.volume, args...)
	for n := 1; n <= attempts && (judged < want || judgedFlush < wantFlush); n++ {
		// The command this attempt kills at: write number 4f+p (f >= 1 flushes
		// done, p >= 1 answered writes after the last), or flush number g >= 2.
		kase, wf, wp, fg := "write", 1+rnd.Intn(200), 1+rnd.Intn(every-1), 0
		if n%3 == 0 || (judged >= want && judgedFlush < wantFlush) {
			kase, fg = "flush", 2+rnd.Intn(200)
		}
		if judgedFlush >= wantFlush && judged < want {
			kase = "write"
		}
		c := p.serve(t, vol, a.nvme)
		before := p.record(t)
		var (
			mu      sync.Mutex // the writer's state, the history and the signal
			killing bool
			sigFrom time.Time // just before the signal is sent
			sigTo   time.Time // its call returned
			r       = killRound{kase: kase}
			flushes int // completed this attempt
			cur     struct {
				op   string
				left bool
			}
			answeredOpen int // this round's answered writes no flush has covered yet
		)
		done := make(chan struct{})
		wr := rand.New(rand.NewSource(rnd.Int63()))
		// step runs one command: submit (the request wholly leaves), then its
		// answer. It returns false when the writer is to stop.
		var serr error
		step := func(op string, target bool, submit func() error, answer func() error, onAnswer func()) bool {
			mu.Lock()
			if killing {
				mu.Unlock()
				return false
			}
			cur.op, cur.left = op, false
			mu.Unlock()
			err := submit()
			ret := time.Now() // before the lock: a return that waits on it keeps its time
			mu.Lock()
			if err != nil {
				switch end := killAnswerEnd(err, false, ret, sigFrom, sigTo, killing); end {
				case "lost": // a request cut off by the kill: it never wholly left
				case "before":
					r.errBefore = fmt.Errorf("%s request: %w", op, err)
				default:
					r.ambiguous = fmt.Sprintf("%s request: %v", op, err)
				}
				mu.Unlock()
				return false
			}
			if killing {
				r.sentAfter++
			} else {
				cur.left = true
			}
			if target && !killing {
				// The chosen command has wholly left: the evidence, then the
				// signal, bracketed, at once; its real answer is read below.
				r.unflushedAcks, r.open, r.openLeft = answeredOpen, cur.op, cur.left
				killing, sigFrom = true, time.Now()
				serr = vol.proc.Signal(syscall.SIGKILL)
				sigTo = time.Now()
			}
			mu.Unlock()
			err = answer()
			ret = time.Now()
			var se *nvmeStatusError
			completion := errors.As(err, &se)
			mu.Lock()
			defer mu.Unlock()
			switch end := killAnswerEnd(err, completion, ret, sigFrom, sigTo, killing); end {
			case "answered":
			case "completion":
				r.completion = fmt.Errorf("%s: %w", op, err)
				return false
			case "lost":
				if op == kase && cur.left {
					r.openLost = true
				}
				return false
			case "before":
				r.errBefore = fmt.Errorf("%s answer: %w", op, err)
				return false
			default:
				r.ambiguous = fmt.Sprintf("%s answer: %v", op, err)
				return false
			}
			if killing {
				r.answeredAfter++
			}
			onAnswer() // an answer is an answer: the read back holds it to it
			cur.op = ""
			return !killing
		}
		go func() { // the guest writer
			defer close(done)
			for seq := 0; ; seq++ {
				lba := uint64(wr.Intn(region))
				b := killBlock(n, seq, lba)
				mu.Lock()
				h.sent(lba, b) // may reach the disk from here on
				mu.Unlock()
				var cmd nvme.CapsuleCommand
				target := kase == "write" && seq == every*wf+wp
				if !step("write", target, func() error { cmd = c.ioCmd(0x01, lba, 1); return killSubmitWrite(c, cmd, b) },
					func() error { return c.tryStatus("Write") },
					func() { h.answered(lba); answeredOpen++ }) {
					return
				}
				if (seq+1)%every == 0 {
					target := kase == "flush" && flushes+1 == fg
					if !step("flush", target, func() error { fc := c.ioCmd(0x00, 0, 0); return c.w.SendHeaderOnly(0x4, &fc, 64) },
						func() error { return c.tryStatus("Flush") },
						func() {
							h.flushed()
							flushes++
							if !killing {
								r.flushedAcks += answeredOpen
							}
							answeredOpen = 0
						}) {
						return
					}
				}
			}
		}()
		select {
		case <-done: // the writer killed at its chosen command, or failed before it
		case <-time.After(5 * time.Minute):
			t.Fatalf("attempt %d: the writer did not reach its chosen %s within 5 min", n, kase)
		}
		mu.Lock()
		killed := killing
		mu.Unlock()
		if !killed {
			if r.errBefore == nil && r.completion == nil {
				t.Fatalf("attempt %d: the writer ended before its chosen %s with no error (%+v)", n, kase, r)
			}
			_, _, ferr := killJudge(r)
			t.Fatalf("attempt %d: %v", n, ferr)
		}
		if serr != nil {
			t.Fatalf("attempt %d: SIGKILL: %v", n, serr)
		}
		select {
		case <-vol.done:
		case <-time.After(60 * time.Second):
			t.Fatalf("attempt %d: the process was not reaped within 60 s of SIGKILL", n)
		}
		var exit *exec.ExitError
		if errors.As(vol.err, &exit) {
			ws, ok := exit.Sys().(syscall.WaitStatus)
			r.sigkill = ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL
		}
		c.close()
		if after := p.record(t); (before.Current == nil) != (after.Current == nil) || (before.Current != nil && *before.Current != *after.Current) {
			t.Fatalf("NOT JUDGED: attempt %d: the record's image moved between the round's first write and the kill (%v -> %v): a checkpoint may cover the writes", n, before.Current, after.Current)
		}

		// Started again by the same name on the same root; every block the guest wrote is read.
		vol = p.h.start(t, fmt.Sprintf("named-kill-%d", n), p.h.volume, args...)
		rc := p.serve(t, vol, a.nvme)
		seen := map[uint64][]byte{}
		got, err := killCheck(h, func(lba uint64) ([]byte, error) {
			_ = rc.io.SetDeadline(time.Now().Add(30 * time.Second))
			b, err := rc.tryRead(lba, 4096)
			seen[lba] = b
			return b, err
		})
		rc.close()
		if err != nil {
			t.Fatalf("attempt %d, after the restart by name: %v", n, err)
		}
		if got.total() == 0 || got.total() != len(h) {
			t.Fatalf("attempt %d: %d blocks compared of %d expected", n, got.total(), len(h))
		}
		r.checked = got.answeredUnflushed
		ok, why, ferr := killJudge(r)
		if ferr != nil {
			t.Fatalf("attempt %d: %v (evidence %+v)", n, ferr, r)
		}
		verdict := "JUDGED at a " + kase
		switch {
		case ok && kase == "flush":
			judgedFlush++
		case ok:
			judged++
			flushedAll, unflushedAll, checkedAll = flushedAll+r.flushedAcks, unflushedAll+r.unflushedAcks, checkedAll+got.total()
		default:
			verdict = "NOT JUDGED (at a " + kase + "): " + why
		}
		t.Logf("attempt %d: %s. AT THE SIGNAL: %d writes of this round flushed and answered, %d answered not flushed, outstanding %q (wholly sent %t, its answer lost to the kill %t); after it: %d requests left, %d answers came; SIGKILL %t. After the restart %d of %d blocks compared equal: %d last answered and flushed, %d last answered and NOT flushed, %d last sent and not answered",
			n, verdict, r.flushedAcks, r.unflushedAcks, r.open, r.openLeft, r.openLost, r.sentAfter, r.answeredAfter, r.sigkill, got.total(), len(h), got.flushed, got.answeredUnflushed, got.unanswered)
		h.settle(seen) // what the restarted process serves is what the next attempt builds on
	}
	if judged < want || judgedFlush < wantFlush {
		t.Fatalf("NOT JUDGED: %d judged kills at a write of %d wanted, %d at a flush of %d, in %d attempts", judged, want, judgedFlush, wantFlush, attempts)
	}
	vol.term(t, 60*time.Second)
	if vol.err != nil {
		t.Fatalf("the polite stop ended with %v; want exit 0; its log ends:\n%s", vol.err, vol.tail(30))
	}
	p.noMaster(t)
	t.Logf("NAMED KILL WITH WRITES IN FLIGHT: %d judged kills by SIGKILL at a write wholly sent and unanswered, %d at a flush wholly sent and unanswered; %d answered and flushed and %d answered NOT flushed at the signals, none covered by a checkpoint; %d blocks compared after those restarts, each its last answered content or a later sent one; polite stop exit 0. Not a power-loss row.",
		judged, judgedFlush, flushedAll, unflushedAll, checkedAll)
}

// killSubmitWrite sends a one-block write's request whole: the command, and
// its data after the volume's R2T. Its answer is the caller's (tryStatus).
// It is tryWrite (snapshot_ladder_f1_integration_test.go) up to its last line.
func killSubmitWrite(c *nvmeInitiator, cmd nvme.CapsuleCommand, data []byte) error {
	if err := c.w.SendHeaderOnly(0x4, &cmd, 64); err != nil {
		return fmt.Errorf("nvme Write: %w", err)
	}
	ch, err := c.r.Dequeue()
	if err != nil || ch.Type != 0x9 {
		if err != nil {
			return fmt.Errorf("nvme Write: want R2T: %w", err)
		}
		return fmt.Errorf("nvme Write: want R2T, got type %v", ch)
	}
	var r2t nvme.R2THeader
	if err := c.r.Receive(&r2t); err != nil {
		return fmt.Errorf("nvme R2T: %w", err)
	}
	h2c := nvme.H2CDataHeader{CCCID: cmd.CID, TAG: r2t.TAG, DATAL: uint32(len(data))}
	if err := c.w.SendWithData(0x6, 0, &h2c, 16, data); err != nil {
		return fmt.Errorf("nvme H2CData: %w", err)
	}
	return nil
}
