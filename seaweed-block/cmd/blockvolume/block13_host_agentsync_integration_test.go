//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// POST /agentsync {volume, seen, right}: "in_store" with a position, when all that
// was written before the call is in the object store.

func (h *hosted) inStore(t *testing.T, when string, right string) uint64 {
	t.Helper()
	began := time.Now()
	a := h.call(t, "agentsync", h.saveCall(1, right))
	if a.Outcome != "in_store" || a.Right != right || a.Position == nil {
		t.Fatalf("%s: %+v; want in_store, right %s, with a position", when, a, right)
	}
	if now := h.record(t).Position; now < *a.Position {
		t.Fatalf("%s: in the store up to %d, and the record says %d", when, *a.Position, now)
	}
	t.Logf("AGENTSYNC %s: position %d, %.2f s", when, *a.Position, time.Since(began).Seconds())
	return *a.Position
}

// requireElsewhere ends the server and its volume for good, restores the volume on
// another server with another disk and reads these blocks there.
func (h *hosted) requireElsewhere(t *testing.T, written map[uint64][]byte) {
	t.Helper()
	r := h.running(t, 1)
	gonePid := watched(t, r)
	h.m.kill(t) // first: it would start the volume again
	if err := syscall.Kill(r.pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	poll(t, 30*time.Second, "the killed volume does not end", gonePid)
	h.remove(t, hostSetupFile) // the other server has no set-up and no guard of the volume
	h.remove(t, h.w.guard())
	p, gone := h.w.p, h.record(t)
	root, locks := filepath.Join(p.h.dir, "elsewhere"), filepath.Join(p.h.dir, "elsewhere-locks")
	for _, dir := range []string{root, locks} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	v := p.h.start(t, "elsewhere", p.h.volume, append(p.restoreArgs("s9", root, locks, h.w.a, fmt.Sprintf("%s,%d,%d", p.id, gone.Gen, gone.History()), gone.Holder, "off"), scheduleOff...)...)
	c := p.serve(t, v, h.w.a.nvme)
	defer c.close()
	requireAll(t, c, written)
}

// The server is lost with its disk right after the answer. A restore elsewhere has
// every block from before the last call; the guest never asked for a sync itself.
func TestBlock13Host_AgentSyncOutlivesTheServer(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	h.upWithRights(t)
	a := h.attached(t, "attach", h.attachCall(1, "none"))
	c, written, last := a.mustDial(t), map[uint64][]byte{}, uint64(0)
	for i := range uint64(20) {
		lba := i * 997
		written[lba] = fill(fmt.Sprintf("before-%09d", i))
		c.write(t, lba, written[lba])
		p := h.inStore(t, fmt.Sprintf("write %d", i), a.Right)
		if p <= last {
			t.Fatalf("write %d is in the store up to %d, as the one before it: %d", i, p, last)
		}
		last = p
	}
	if p := h.inStore(t, "nothing written", a.Right); p < last {
		t.Errorf("a call without a write: %d, was %d", p, last)
	}
	other := h.call(t, "agentsync", h.saveCall(1, a.Right+"0"))
	requireNo(t, "a call with another right", other, "not_done", "right_mismatch")

	c.close()
	h.requireElsewhere(t, written)
}

// A call that comes while a save runs, with a write that this save does not have,
// is answered by the next one. Then 20 calls at once, each after a write of its own:
// each answer has at least that write. Then the server is lost.
func TestBlock13Host_AgentSyncManyAtOnce(t *testing.T) {
	w, f := newWishedWithFaults(t)
	h := newHosted(t, w, true)
	h.upWithRights(t)
	a := h.attached(t, "attach", h.attachCall(1, "none"))
	c, written := a.mustDial(t), map[uint64][]byte{}
	before := h.inStore(t, "before", a.Right)

	write := func(lba uint64, text string) {
		t.Helper()
		written[lba] = fill(text)
		c.write(t, lba, written[lba])
	}
	f.holdCommit()
	write(30011, "in-the-1st-save!")
	first := h.later("agentsync", h.saveCall(1, a.Right))
	select {
	case <-f.saveHeld(): // its content is fixed
	case <-time.After(30 * time.Second):
		t.Fatal("NOT VALID: the first save never came to its end")
	}
	write(40009, "after-1st-fixed!")
	second := h.later("agentsync", h.saveCall(1, a.Right))
	select {
	case b := <-second:
		t.Fatalf("a save runs without the write of this call, and it is answered: %+v", b)
	case <-time.After(300 * time.Millisecond):
	}
	f.passHeldWrites()
	b1, b2 := answered(t, first, time.Minute, "the first call"), answered(t, second, time.Minute, "the call during the save")
	if b1.Outcome != "in_store" || b1.Position == nil || *b1.Position != before+1 {
		t.Fatalf("NOT VALID: the first save: %+v; want in_store at %d, without the second write", b1, before+1)
	}
	if b2.Outcome != "in_store" || b2.Position == nil {
		t.Fatalf("the call during the save: %+v; want in_store", b2)
	} else if *b2.Position < before+2 {
		t.Fatalf("the call during the save: in the store up to %d, and its write is %d", *b2.Position, before+2)
	}
	t.Logf("AGENTSYNC a call during a save: the save has %d, the call %d", *b1.Position, *b2.Position)
	before += 2

	var calls []chan hostAnswer
	for i := range uint64(20) {
		written[i*997] = fill(fmt.Sprintf("at-once-%08d", i))
		c.write(t, i*997, written[i*997])
		calls = append(calls, h.later("agentsync", h.saveCall(1, a.Right)))
	}
	for i, call := range calls {
		b := answered(t, call, 2*time.Minute, fmt.Sprintf("call %d of 20", i))
		if b.Outcome != "in_store" || b.Position == nil {
			t.Errorf("call %d of 20: %+v; want in_store", i, b)
		} else if own := before + uint64(i) + 1; *b.Position < own {
			t.Errorf("call %d of 20: in the store up to %d, and its write is %d", i, *b.Position, own)
		}
	}
	if all := h.inStore(t, "after all", a.Right); all != before+20 {
		t.Errorf("20 writes moved the position from %d to %d: it does not count writes, and the test shows nothing", before, all)
	}
	h.shows(t, 30*time.Second, a.Right, "open") // the right is as before
	c.close()
	h.requireElsewhere(t, written)
}

// The store does not answer. The call ends with a no and can be sent again: by its
// save, which gives up after 2 s; by a stop, when it waits behind a save; and by the
// end of the process. Its answer says which it was: a save that gave up before the
// stop or the kill makes the case NOT VALID.
func TestBlock13Host_AgentSyncWhileTheStoreIsAway(t *testing.T) {
	for _, by := range []string{"the store", "stop", "kill"} {
		t.Run(by, func(t *testing.T) {
			w, f := newWishedWithFaults(t)
			h := newHosted(t, w, true)
			h.upWithRights(t)
			a := h.attached(t, "attach", h.attachCall(1, "none"))
			c := a.mustDial(t)
			defer c.close()
			h.inStore(t, "before", a.Right)
			before := h.record(t).Position
			away := func(on bool) { f.setHoldWrites(on); f.setHoldReads(on) }
			away(true)
			defer away(false)
			c.write(t, keptBlock, keptBytes)
			pid := h.running(t, 1).pid
			call := h.later("agentsync", h.saveCall(1, a.Right))
			select {
			case <-f.saveHeld():
			case b := <-call:
				t.Fatalf("the store is away: %+v; and the call's save was never there", b)
			case <-time.After(30 * time.Second):
				t.Fatal("NOT VALID: the call's save never came to the store")
			}
			held := time.Now()
			no := func(what string, b hostAnswer, outcome, reason string) {
				t.Helper()
				t.Logf("AGENTSYNC the store is away, %s, %s: %s %s", by, what, b.Outcome, b.Reason)
				if reason != "not_in_store" && b.Reason == "not_in_store" {
					t.Fatalf("NOT VALID: %s ended by its save before the %s", what, by)
				}
				if b.Outcome != outcome || b.Reason != reason || !b.Again || b.Position != nil {
					t.Errorf("the store is away: %+v; want %s, %s, and that it can be sent again", b, outcome, reason)
				}
			}
			switch by {
			case "the store":
				no("the call", answered(t, call, time.Minute, "the call without a store"), "not_done", "not_in_store")
			case "stop":
				waiting := h.later("agentsync", h.saveCall(1, a.Right))
				select {
				case b := <-waiting:
					t.Fatalf("the store is away: %+v; a save runs, and the call did not wait for the next one", b)
				case <-time.After(300 * time.Millisecond):
				}
				stop := h.later("stop", h.seen(1))
				no("the call behind the save", answered(t, waiting, time.Minute, "the call behind the save"), "not_done", "stopping")
				if b := answered(t, call, time.Minute, "the call whose save ran"); b.Outcome != "not_done" && b.Outcome != "not_known" || !b.Again || b.Position != nil {
					t.Errorf("the store is away: %+v; want no yes, and that it can be sent again", b)
				}
				b := answered(t, stop, 2*time.Minute, "the stop")
				for end := time.Now().Add(90 * time.Second); b.Outcome == "at_work" && time.Now().Before(end); {
					b = h.call(t, "stop", h.seen(b.N))
				}
				if b.Outcome != "stopped" || b.Covered == "yes" {
					t.Errorf("the stop: %+v; want stopped, and not that all is in the store", b)
				}
			case "kill":
				if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
					t.Fatal(err)
				}
				if late := time.Since(held); late >= storage.ChunkHeadOperationTimeout {
					t.Fatalf("NOT VALID: the kill came %s after the store had the save", late)
				}
				no("the call", answered(t, call, time.Minute, "the call whose process ended"), "not_known", "agentsync_not_answered")
			}
			f.setHoldReads(false) // for the test's own reading; nothing can be saved yet
			if now := h.record(t).Position; now != before {
				t.Errorf("the record's position is %d, was %d: the test shows nothing", now, before)
			}
			if by != "the store" {
				return
			}
			away(false)
			var last hostAnswer
			poll(t, time.Minute, "the store is back, and the same call never says in_store", func() bool {
				last = h.call(t, "agentsync", h.saveCall(1, a.Right))
				return last.Outcome == "in_store"
			})
			if last.Position == nil || *last.Position <= before {
				t.Errorf("the store is back: %+v; want a position over %d", last, before)
			}
		})
	}
}
