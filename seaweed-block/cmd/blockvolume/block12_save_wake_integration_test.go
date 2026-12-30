//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"fmt"
	"net/http"
	"testing"
	"time"
)

// SAVE AND WAKE, with the real program and a real filer: the disk after a wake
// is the disk of the save, and a save ends with its process. The rules of the
// target itself are in core/frontend/nvme/save_wake_test.go.

func (p *attachProc) target(t *testing.T, more map[string]any) map[string]any {
	t.Helper()
	more["volumeID"], more["at"] = "n1", fmt.Sprintf("%s,%d", p.id, p.record(t).Epoch)
	return more
}

// mustSave goes on without the call, to show what the program does.
func (p *attachProc) mustSave(t *testing.T, a bvAddrs, right string) {
	t.Helper()
	if r := p.callRoute(t, http.MethodPost, a.status, "/chunk/save", p.target(t, map[string]any{"right": right})); r.status != http.StatusOK || r.Right != right {
		t.Errorf("save of %s: %d %s; want it saved", right, r.status, r.body)
	}
}

func (p *attachProc) wake(t *testing.T, a bvAddrs, expect, label string) attachReply {
	t.Helper()
	return p.call(t, http.MethodPost, a.status, p.target(t, map[string]any{"expect": expect, "host": label, "wake": true}))
}

// Half of the blocks are flushed before the save, half are not;
// three checkpoints are made while the machine sleeps, the second one by the
// volume's own snapshot schedule, and after each one the name from before the
// sleep tries to log in.
func TestBlock12Save_TheDiskOfAWakeIsTheDiskOfTheSave(t *testing.T) {
	const blocks = 128
	p := newAttachProc(t)
	a := p.own()
	v := p.up(t, "save-wake", a, append(p.args("s1", p.base, a, p.attachFlag(t)...), "--chunk-snapshot-schedule", "daily:3"))
	h := p.mustAttach(t, a, "none", "vm-a")
	c := h.mustDial(t, a)
	defer c.close()
	content := func(i uint64) []byte { return block(fmt.Sprintf("block-%09d\n", i)) }
	for i := range uint64(blocks) {
		c.write(t, i*16, content(i))
		if i == blocks/2 {
			c.flush(t)
		}
	}
	before := p.waitScheduledTaken(t) // the first one is due at the first write
	p.mustSave(t, a, h.Right)
	p.mustShow(t, a, h.Right, "saved")
	for i := range 3 {
		if i == 1 {
			// A "now" in the second of a snapshot that is there makes no new one.
			poll(t, 10*time.Second, "the clock did not leave the first scheduled snapshot's second", func() bool {
				_, taken := before["sched-"+time.Now().UTC().Format("20060102T150405Z")]
				return !taken
			})
			if r := p.callRoute(t, http.MethodPost, a.status, "/chunk/schedule/now", p.target(t, map[string]any{})); r.status != http.StatusOK {
				t.Fatalf("the snapshot schedule was not asked: %d %s", r.status, r.body)
			}
			poll(t, 60*time.Second, "no scheduled snapshot was taken while the machine sleeps", func() bool {
				return len(scheduledSnapshots(p.record(t))) > len(before) && p.record(t).Activity.Session == ""
			})
			h.mustRefuse(t, a, "the name from before the sleep")
			continue
		}
		if out, errOut, code := p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", a.status, "--at", startIncarnation(t, v), "--timeout", "60s"); code != 0 {
			t.Fatalf("a checkpoint while the machine sleeps: exit %d: %s %s", code, out, errOut)
		}
		h.mustRefuse(t, a, "the name from before the sleep")
	}
	w := p.wake(t, a, h.Right, "vm-a")
	if w.status != http.StatusOK || w.Right == h.Right || w.HostNQN == "" || w.HostNQN == h.HostNQN || w.Address != a.nvme {
		t.Fatalf("wake: %d, code %q, right %q; want it done with a new right and a new name", w.status, w.Code, w.Right)
	}
	d := w.mustDial(t, a)
	defer d.close()
	for i := range uint64(blocks) {
		if !bytes.Equal(d.read(t, i*16, 4096), content(i)) {
			t.Fatalf("after the wake block %d is not the one of the save", i*16)
		}
	}
	if r := p.wake(t, a, h.Right, "vm-a"); r.Code != "right_mismatch" || r.Right != w.Right {
		t.Errorf("a second wake with the same image: %d %s; want right_mismatch", r.status, r.body)
	}
	p.requireNoNames(t, a.status)
}

// A save does not outlive its process, neither a clean stop nor a kill.
// Its image is not used; an attach without a wake has every block of it.
func TestBlock12Save_AStopEndsTheSave(t *testing.T) {
	p := newAttachProc(t)
	a := p.own()
	args := append(p.args("s1", p.base, a, p.attachFlag(t)...), scheduleOff...)
	v := p.up(t, "save-start-0", a, args)
	right, tag := "none", block("before-the-save!")
	for i, stop := range []func(){func() { v.term(t, 30*time.Second) }, func() { v.kill(t) }} {
		h := p.mustAttach(t, a, right, "vm-a")
		c := h.mustDial(t, a)
		c.write(t, uint64(i), tag)
		p.mustSave(t, a, h.Right)
		c.close()
		stop()
		v = p.up(t, fmt.Sprintf("save-start-%d", i+1), a, args)
		p.mustShow(t, a, h.Right, "ended")
		h.mustRefuse(t, a, "the host of before the stop")
		if r := p.wake(t, a, h.Right, "vm-a"); r.Code != "not_saved" {
			t.Errorf("wake after stop %d: %d %s; want not_saved", i, r.status, r.body)
		}
		right = h.Right
	}
	c := p.mustAttach(t, a, right, "vm-a").mustDial(t, a)
	defer c.close()
	for i := range uint64(2) {
		if !bytes.Equal(c.read(t, i, 4096), tag) {
			t.Errorf("the block of save %d does not read back", i)
		}
	}
	p.requireNoNames(t, a.status)
}
