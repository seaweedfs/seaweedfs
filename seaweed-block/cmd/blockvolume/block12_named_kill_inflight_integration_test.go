//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"context"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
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
// Its red control is TestKillCheckRule. An attempt where no write was in
// flight at the kill, or no block was compared, is NOT JUDGED (a fatal
// inconclusive), not a pass. Five kills per run.
//
// WHAT THIS ROW SHOWS NOTHING ABOUT: power loss. A killed process leaves
// what it handed the kernel in the page cache; the power-loss rows
// (block12_named_powerloss_integration_test.go) are the ones that drop it.
func TestBlock12Named_KillWithWritesInFlight(t *testing.T) {
	const (
		rounds = 5
		region = 256 // blocks the writer picks from: most are written more than once
		every  = 4   // a flush after this many writes
	)
	p := newNamedProc(t)
	a := p.own()
	args := p.args("s1", p.base, a, "--chunk-capture-interval", "0", "--chunk-snapshot-schedule", "off")
	seed := time.Now().UnixNano()
	rnd := rand.New(rand.NewSource(seed))
	t.Logf("seed %d", seed)
	h := killHistory{}
	var all killCounts
	flightAnswered, flightUnanswered, answeredAll := 0, 0, 0
	vol := p.h.start(t, "named-kill-0", p.h.volume, args...)
	for round := 1; round <= rounds; round++ {
		c := p.serve(t, vol, a.nvme)
		before := p.record(t)
		type end struct {
			sent, answered, flushes int
			err                     error
		}
		done := make(chan end, 1)
		wr := rand.New(rand.NewSource(rnd.Int63()))
		go func() { // the guest writer: it owns c and h until it sends on done
			var e end
			defer func() { done <- e }()
			for seq := 0; ; seq++ {
				lba := uint64(wr.Intn(region))
				b := killBlock(round, seq, lba)
				h.sent(lba, b) // sent before it is issued
				e.sent++
				_ = c.io.SetDeadline(time.Now().Add(30 * time.Second))
				if e.err = c.tryWrite(lba, b); e.err != nil {
					return
				}
				h.answered(lba)
				e.answered++
				if (seq+1)%every == 0 {
					if e.err = c.tryFlush(); e.err != nil {
						return
					}
					h.flushed()
					e.flushes++
				}
			}
		}()
		// A random point, 300 ms to 2.3 s into the round.
		ctx, cancel := waits.Deadline(t, context.Background(), time.Duration(300+rnd.Intn(2000))*time.Millisecond)
		<-ctx.Done()
		cancel()
		vol.kill(t)
		var e end
		select {
		case e = <-done: // the kill ends the writer: its next command fails
		case <-time.After(60 * time.Second):
			t.Fatalf("round %d: the guest writer did not end within 60 s of the kill", round)
		}
		c.close()
		fa, fu := h.inFlight()
		if fa+fu == 0 {
			t.Fatalf("NOT JUDGED: round %d: no write was in flight at the kill (%d sent, %d answered, %d flushes)", round, e.sent, e.answered, e.flushes)
		}
		if after := p.record(t); (before.Current == nil) != (after.Current == nil) || (before.Current != nil && *before.Current != *after.Current) {
			t.Fatalf("NOT JUDGED: round %d: the record's image moved between the round's first write and the kill (%v -> %v): a checkpoint may cover the writes", round, before.Current, after.Current)
		}
		flightAnswered, flightUnanswered, answeredAll = flightAnswered+fa, flightUnanswered+fu, answeredAll+e.answered
		t.Logf("round %d: SIGKILL after %d writes sent, %d answered, %d flushes; IN FLIGHT AT THE KILL: %d answered not flushed, %d sent not answered (the writer's end: %v); no checkpoint since the round began",
			round, e.sent, e.answered, e.flushes, fa, fu, e.err)

		// Started again by the same name on the same root.
		vol = p.h.start(t, fmt.Sprintf("named-kill-%d", round), p.h.volume, args...)
		r := p.serve(t, vol, a.nvme)
		seen := map[uint64][]byte{}
		got, err := killCheck(h, func(lba uint64) ([]byte, error) {
			_ = r.io.SetDeadline(time.Now().Add(30 * time.Second))
			b, err := r.tryRead(lba, 4096)
			seen[lba] = b
			return b, err
		})
		r.close()
		if err != nil {
			t.Fatalf("round %d, after the restart by name: %v", round, err)
		}
		if got.total() == 0 || got.total() != len(h) {
			t.Fatalf("NOT JUDGED: round %d: %d blocks compared of %d expected", round, got.total(), len(h))
		}
		all.flushed, all.answeredUnflushed, all.unanswered = all.flushed+got.flushed, all.answeredUnflushed+got.answeredUnflushed, all.unanswered+got.unanswered
		t.Logf("round %d: after the restart %d of %d expected blocks compared equal: %d last answered and flushed, %d last answered and NOT flushed, %d last sent and not answered (old or new, not torn)",
			round, got.total(), len(h), got.flushed, got.answeredUnflushed, got.unanswered)
		// What the restarted process serves is what the next round builds on.
		h.settle(seen)
	}
	vol.term(t, 60*time.Second)
	if vol.err != nil {
		t.Fatalf("the polite stop ended with %v; want exit 0; its log ends:\n%s", vol.err, vol.tail(30))
	}
	p.noMaster(t)
	t.Logf("NAMED KILL WITH WRITES IN FLIGHT: %d kills, each with writes in flight (%d answered not flushed, %d sent not answered in all); %d answered writes, none covered by a checkpoint; compared after the restarts: %d answered and flushed, %d answered and NOT flushed, %d unanswered; polite stop exit 0. Not a power-loss row.",
		rounds, flightAnswered, flightUnanswered, answeredAll, all.flushed, all.answeredUnflushed, all.unanswered)
}
