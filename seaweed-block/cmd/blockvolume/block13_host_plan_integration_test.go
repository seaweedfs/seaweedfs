//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

const lostWholeName = "d9:0123456789abcdef"

// targetList has the answer of this server to GET /list in a file, as an operator takes it.
func (h *hosted) targetList(t *testing.T) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "target.json")
	if out, err := exec.Command("curl", "-sS", "--fail", "-o", file, "--unix-socket", hostDoor, "http://host/list").CombinedOutput(); err != nil {
		t.Fatalf("the list of the target: %v: %s", err, out)
	}
	return file
}

// plan runs the first step of the shipped command for the lost disk, with this list.
func (h *hosted) plan(t *testing.T, list string) (plan, said string, code int) {
	t.Helper()
	dir := t.TempDir()
	volumes, plan := filepath.Join(dir, "volumes.json"), filepath.Join(dir, "plan.json")
	b, _ := json.Marshal([]map[string]any{{"id": h.id.String(), "args": theirs}})
	if err := os.WriteFile(volumes, b, 0o600); err != nil {
		t.Fatal(err)
	}
	env := h.w.p.env
	out, errOut, code := env.h.run(t, "ops", "chunk", "recover-plan", "--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath,
		"--holder", lostWholeName, "--to-disk", h.disk, "--target-list", list, "--volumes", volumes, "--out", plan, "--names-from-take-disk")
	return plan, out + errOut, code
}

// planOf makes the plan with this list, and gives the function that prints its one call.
func (h *hosted) planOf(t *testing.T, list string) func() map[string]any {
	t.Helper()
	plan, said, code := h.plan(t, list)
	if code != 0 {
		t.Fatalf("the plan: exit %d, %s", code, said)
	}
	return func() map[string]any {
		t.Helper()
		out, errOut, code := h.w.p.env.h.run(t, "ops", "chunk", "recover-plan", "--from", plan, "--checked-off")
		var a struct{ Calls []map[string]any }
		if err := json.Unmarshal([]byte(out), &a); err != nil || code != 0 || len(a.Calls) != 1 {
			t.Fatalf("the calls: exit %d, %s%s (%v); want one", code, out, errOut, err)
		}
		return a.Calls[0]
	}
}

// lostServer is another server's process that holds the volume under a disk's
// whole name.
func lostServer(t *testing.T, w *wished, name string) *daemon {
	t.Helper()
	return w.p.h.start(t, name, w.p.h.volume, w.p.args(lostWholeName, w.p.base, w.a, scheduleOff...)...)
}

// The volume of a lost server comes back with the call as the plan prints it,
// and the old server is refused after that.
func TestBlock13Host_ThePlansCallIsSentAsItIsPrinted(t *testing.T) {
	w := newWished(t)
	v := lostServer(t, w, "lost-server")
	w.serveAndSave(t, v, keptBytes)
	v.kill(t)
	shown := w.p.record(t)
	h := newHosted(t, w, true)
	call := h.planOf(t, h.targetList(t))()
	h.requireRestored(t, h.call(t, "start", call), 1, shown, keptBytes)
	record := h.recordBytes(t)
	h.elsewhere(t, func() {
		guard := filepath.Join(guardPlace, h.id.String()) // this server's; the old one has none after its reboot
		if err := os.Rename(guard, guard+"-here"); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := os.Rename(guard+"-here", guard); err != nil {
				t.Error(err)
			}
		}()
		old := lostServer(t, w, "lost-server-again")
		if code := exited(t, old, 90*time.Second, "the old server started again after the restore"); code != 78 || !old.has("opening_refused") {
			t.Errorf("the old server started again ended with %d; want exit 78, opening_refused; its log ends:\n%s", code, old.tail(5))
		}
		if now := h.record(t); !strings.Contains(old.tail(20), "copy id "+now.ClaimID+", at history") || !strings.Contains(old.tail(20), now.Holder) {
			t.Errorf("the refusal does not say that the record names %s, copy %s; the log ends:\n%s", now.Holder, now.ClaimID, old.tail(20))
		}
		t.Logf("OLD SERVER, refused:\n%s", old.tail(20))
	})
	if string(h.recordBytes(t)) != string(record) {
		t.Error("the old server changed the record")
	}
}

// The volume was on the target before and left it: the target keeps the wish, and it says gone.
// The plan's call restores it there all the same.
func TestBlock13Host_ThePlansCallForAVolumeThatWasHereBefore(t *testing.T) {
	h, _, shown := lostAfterItWasHere(t)
	call := h.planOf(t, h.targetList(t))()
	was, record := h.wishBytes(t), h.recordBytes(t)
	b := h.call(t, "start", call)
	t.Logf("THE PLAN'S CALL says seen %v; the answer: %s %s, number %d; the wish is as it was: %t, the record: %t",
		call["seen"], b.Outcome, b.Reason, b.N, bytes.Equal(h.wishBytes(t), was), bytes.Equal(h.recordBytes(t), record))
	h.requireRestored(t, b, 4, shown, keptBytes)
}

// The list was taken before the volume came to the target and left it again: the plan's call is
// refused and nothing is written. A new list and a new plan start it, with the call as it is printed.
func TestBlock13Host_ThePlansCallIsRefusedIfTheListIsOld(t *testing.T) {
	h, old, shown := lostAfterItWasHere(t)
	call := h.planOf(t, old)()
	t.Logf("THE CALL OF THE OLD LIST says seen %v", call["seen"])
	h.requireRefused(t, "start", call, "another_number")
	h.requireRestored(t, h.call(t, "start", h.planOf(t, h.targetList(t))()), 4, shown, keptBytes)
}

// The volume is gone from the target, and another disk of the target is not here: there is no
// plan. The server refuses that start too, because the volume needs ports, so the plan asks for
// no more than the server does. When the disk is no more expected, the first call starts it.
func TestBlock13Host_ThePlanNeedsEveryDiskAsTheStartDoes(t *testing.T) {
	h, _, shown := lostAfterItWasHere(t)
	call := h.planOf(t, h.targetList(t))()
	away := h.disk + "-away"
	permit := filepath.Join(permitPlace, away)
	t.Cleanup(func() { h.remove(t, permit) })
	if err := os.WriteFile(permit, fmt.Appendf(nil, `{"format":1,"id":%q,"number":"1","serial":"","path":%q}`, away, filepath.Join(filepath.Dir(h.w.d.at), "away")), 0o600); err != nil {
		t.Fatal(err)
	}
	if a := h.requireRefused(t, "start", call, "disk_not_here"); !strings.Contains(a.Detail, away) {
		t.Errorf("the refusal does not name disk %s: %s", away, a.Detail)
	}
	if plan, said, code := h.plan(t, h.targetList(t)); code == 0 || !strings.Contains(said, "--target-list") || !strings.Contains(said, away) {
		t.Errorf("the plan with disk %s not here: exit %d, %s; want a refusal that names the disk", away, code, said)
	} else if _, err := os.Lstat(plan); err == nil {
		t.Error("there is a plan")
	}
	if err := os.Remove(permit); err != nil {
		t.Fatal(err)
	}
	h.requireRestored(t, h.call(t, "start", call), 4, shown, keptBytes)
}

// lostAfterItWasHere has a volume that served on this server and left it, and that a lost
// server holds now. before is the target's list from the time when it did not know the volume.
func lostAfterItWasHere(t *testing.T) (h *hosted, before string, shown layout.Head) {
	t.Helper()
	w := newWished(t)
	h = newHosted(t, w, true)
	before = h.targetList(t)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.servedOnce(t, a, 7, fill("before-the-sleep"))
	h.detached(t, 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	h.requireGone(t, 3, "after it left")
	h.elsewhere(t, func() {
		args := w.p.args(lostWholeName, w.p.base, w.a, scheduleOff...)
		args[slices.Index(args, "--at")+1] = fmt.Sprintf("%s,%d", h.id, h.record(t).Gen)
		v := w.p.h.start(t, "lost-server", w.p.h.volume, args...)
		w.serveAndSave(t, v, keptBytes)
		v.kill(t)
	})
	shown = h.record(t)
	if shown.Holder != lostWholeName+"/r1" {
		t.Fatalf("the record is held by %q; want the lost server", shown.Holder)
	}
	return h, before, shown
}

// The old server was seen off, came back and opened its volume before the calls
// were printed. The plan has the record from before, so the call is refused and
// the old server goes on serving, alone.
func TestBlock13Host_ThePlansCallIsRefusedIfTheServerCameBack(t *testing.T) {
	w := newWished(t)
	v := lostServer(t, w, "lost-server")
	w.serveAndSave(t, v, keptBytes)
	v.kill(t)
	shown := w.p.record(t)
	h := newHosted(t, w, true)
	call := h.planOf(t, h.targetList(t))
	h.elsewhere(t, func() {
		w.p.serve(t, lostServer(t, w, "lost-server-again"), w.a.nvme).close()
	})
	now := h.record(t).Gen
	t.Logf("RECORD the plan's call names generation %v; after the old server's start it is %d", call()["restore"], now)
	if now != shown.Gen+1 {
		t.Fatalf("the old server's start moved the record from %d to %d; want one further", shown.Gen, now)
	}
	h.requireOlderThanTheRecord(t, call())
	h.requireBlocks(t, w.a.nvme, map[uint64][]byte{keptBlock: keptBytes})
	if now := h.record(t); now.State != layout.StateLive || now.Holder != lostWholeName+"/r1" {
		t.Errorf("the record is held by %q; want the old server", now.Holder)
	}
}

func (h *hosted) wishBytes(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(h.file())
	if err != nil {
		t.Fatal(err)
	}
	return b
}
